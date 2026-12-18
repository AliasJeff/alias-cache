#!/usr/bin/env python3
"""Concurrent clients under real failovers, and a check that what they saw
could have happened in some sequential order.

    python3 scripts/lincheck.py selftest
    python3 scripts/lincheck.py run --target alias-cache
    python3 scripts/lincheck.py run --target redis --redis-server $(which redis-server)
    python3 scripts/lincheck.py check history.jsonl

`run` starts three alias-cache nodes, or a redis master with a replica, and
has several clients write and read while the node that takes the writes is
killed, frozen with SIGSTOP, and other nodes are restarted. Every call is
recorded with the time it started and ended. A call that got no answer is a
call of its own: it may still be done later, by a node that was frozen or by
the leader a follower forwarded it to, so it is never sent again unless the
server said MOVED.

Afterwards:

  - a key only one client writes never shows a value older than the write
    that client last saw acknowledged;
  - INCR on a counter never hands out the same number twice, and a counter
    one client owns goes up by one per call;
  - on keys every client writes, reads and writes are checked for
    linearizability with the search of Wing and Gong.

`selftest` checks the checker: against looking at every possible order on
random histories, and on cases with a known answer. Two runs with a known
answer too. A stand-in that forgets its last few hundred writes when it is
killed has to fail, and does. Redis has to pass, and does: it replicates
asynchronously, but on one machine a master that is killed has already
handed its acknowledged writes to the kernel, and nothing is lost even with
the replica stopped for seconds. alias-cache has to pass both.

The first of these runs is what found a restarted leader answering reads
from behind: it came back as leader on its stored vote, before it knew what
the cluster had committed while it was down. A counter one ahead of the
calls its client made is what found a follower telling a client "Connection
refused" for a write the leader had taken and done before it died.
"""

from __future__ import annotations

import argparse
import bisect
import collections
import itertools
import json
import math
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Callable, TypeVar

T = TypeVar("T")
HOST = "127.0.0.1"
MASTER_NAME = "alias-cache"
SHARED_KEYS = 4
READ_TIMEOUT = 2.0
CALL_TIMEOUT = 10.0


class RedisError(RuntimeError):
    pass


# A request that reached a server and got no answer: it may or may not have
# been done. A request that never left the client certainly was not.
class SentAndLost(Exception):
    pass


class NotSent(Exception):
    pass


@dataclass(frozen=True)
class Call:
    """One call as the client saw it. `end` is None when no answer came."""

    key: str
    kind: str  # set, get, del, incr
    value: object  # what a read or INCR returned, what a SET wrote
    start: float
    end: float | None
    ok: bool
    attempts: int = 1  # how many times the client had to send it
    node: int = -1  # the node that answered it

    def line(self) -> str:
        return json.dumps([self.key, self.kind, self.value, self.start, self.end, self.ok])


def encode(arguments: tuple[str, ...]) -> bytes:
    parts = [f"*{len(arguments)}\r\n".encode()]
    for argument in arguments:
        value = argument.encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


def read_reply(stream: BinaryIO) -> object:
    marker = stream.read(1)
    if not marker:
        raise ConnectionError("server closed the connection")
    line = stream.readline()
    if not line.endswith(b"\r\n"):
        raise ConnectionError("incomplete RESP line")
    line = line[:-2]
    if marker == b"+":
        return line.decode()
    if marker == b"-":
        raise RedisError(line.decode(errors="replace"))
    if marker == b":":
        return int(line)
    if marker == b"$":
        length = int(line)
        if length < 0:
            return None
        value = stream.read(length)
        if len(value) != length or stream.read(2) != b"\r\n":
            raise ConnectionError("incomplete RESP bulk string")
        return value
    if marker == b"*":
        count = int(line)
        if count < 0:
            return None
        return [read_reply(stream) for _ in range(count)]
    raise ValueError(f"unsupported RESP2 frame marker: {marker!r}")


def ask(port: int, *arguments: str) -> object:
    """One request on a fresh connection, the way a probe would."""
    with socket.create_connection((HOST, port), timeout=2.0) as connection:
        connection.sendall(encode(arguments))
        with connection.makefile("rb") as stream:
            return read_reply(stream)


def parse_address(address: str) -> tuple[str, int]:
    host, _, port = address.rpartition(":")
    return host or HOST, int(port)


def now() -> float:
    """The clock calls are stamped with. Not the wall clock: it steps back
    by a fraction of a millisecond now and then, and the checks put calls in
    order by when they began, so a step would turn a read into a stale one
    that was answered before the write it is held to."""
    return time.monotonic()


def may_have_run(error: str) -> bool:
    """Whether a request the server answered with this error may have been
    done. A node that had no leader to hand it to, or could not reach the
    one it had, did nothing with it. Anything else is not known: a node
    that could not say whether the leader answered may have had the work
    done and the reply lost."""
    return not error.startswith("ERR raft leader is not known") and "Connection refused" not in error


class Client:
    """One client's connections. It sends everything to the node it is on,
    follows MOVED, and moves on when a node stops answering. `writers` are
    the addresses that take writes; with `reads_from` set, reads go there
    instead, the way a client that reads from a replica does."""

    def __init__(self, addresses: list[str], writers: list[int]):
        self.addresses = addresses  # shared: a failover may swap an entry
        self.writers = writers
        self.reads_from: int | None = None
        self.at = 0
        self.connections: dict[int, BinaryIO] = {}
        self.trouble: dict[str, int] = {}
        self.recent: collections.deque[tuple[float, str]] = collections.deque([], maxlen=60)
        self.answered_by = -1  # the node that answered the last call

    def close(self) -> None:
        for stream in self.connections.values():
            try:
                stream.close()
            except OSError:
                pass
        self.connections.clear()

    def round_trip(self, arguments: tuple[str, ...], index: int) -> object:
        if index not in self.connections:
            try:
                connected = socket.create_connection(
                    parse_address(self.addresses[index]), timeout=READ_TIMEOUT
                )
                connected.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError as error:
                raise NotSent(str(error)) from error
            self.connections[index] = connected.makefile("rwb")
        stream = self.connections[index]
        try:
            stream.write(encode(arguments))
            stream.flush()
            return read_reply(stream)
        except RedisError:
            raise
        except (ConnectionError, OSError, ValueError) as error:
            raise SentAndLost(str(error)) from error

    def call(
        self, *arguments: str, repeatable: bool = True
    ) -> tuple[object, list[tuple[float, float | None]]]:
        """Send until answered. Returns the reply (None when there was none)
        and every attempt that left the client, as when it began and when it
        was answered (None when never). An
        attempt that got no answer may still be done by the server at any
        time after it began, so each one is the server's to account for.

        A call that must not be made twice is given up as soon as one attempt
        fails after being sent: an error may come back after the server did
        the work and lost the reply. Only MOVED is safe to repeat, the server
        having done nothing."""
        deadline = now() + CALL_TIMEOUT
        attempts: list[tuple[float, float | None]] = []
        while True:
            start = now()
            reading = arguments[0] == "GET" and self.reads_from is not None
            index = self.reads_from if reading else self.writers[self.at]
            try:
                reply = self.round_trip(arguments, index)
                end = now()
                attempts.append((start, end))
                self.answered_by = index
                return reply, attempts
            except RedisError as error:
                text = str(error)
                if text.startswith("MOVED "):
                    self.go_to(text.split()[1])
                    continue
                self.note(text)
                if may_have_run(text):
                    attempts.append((start, None))
                if not repeatable:
                    return None, attempts
            except SentAndLost as error:
                self.note(f"no answer after sending: {error}")
                attempts.append((start, None))
                if not repeatable:
                    return None, attempts
            except NotSent as error:
                self.note(f"could not connect: {error}")
            self.drop(index)
            if not reading:
                self.at = (self.at + 1) % len(self.writers)
            if now() >= deadline:
                return None, attempts
            time.sleep(0.002)

    def drop(self, index: int) -> None:
        stream = self.connections.pop(index, None)
        if stream is not None:
            try:
                stream.close()
            except OSError:
                pass

    def note(self, text: str) -> None:
        # Counted by shape: the port in "connection refused" is not the point.
        shape = " ".join(part if not part.replace(".", "").isdigit() else "N" for part in text.split())
        self.trouble[shape] = self.trouble.get(shape, 0) + 1
        self.recent.append((now(), shape))

    def go_to(self, address: str) -> None:
        if address in self.addresses:
            index = self.addresses.index(address)
            if index in self.writers:
                self.at = self.writers.index(index)


def wait_for(description: str, check: Callable[[], T | None], seconds: float = 20.0) -> T:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result is not None and result is not False:
            return result
        time.sleep(0.02)
    raise RuntimeError(f"timed out waiting for {description}")


def reserve_ports(count: int) -> list[int]:
    listeners = []
    try:
        for _ in range(count):
            listener = socket.socket()
            listener.bind((HOST, 0))
            listeners.append(listener)
        return [listener.getsockname()[1] for listener in listeners]
    finally:
        for listener in listeners:
            listener.close()


class AliasCluster:
    """Three nodes of the release binary, node 1 bootstrapping."""

    name = "alias-cache"

    def __init__(self, binary: Path, workdir: Path):
        self.binary = binary
        self.workdir = workdir
        self.client_ports = reserve_ports(3)
        self.raft_ports = reserve_ports(3)
        self.addresses = [f"{HOST}:{port}" for port in self.client_ports]
        self.processes: dict[int, subprocess.Popen[bytes]] = {}
        self.logs: dict[int, BinaryIO] = {}

    def start_node(self, node_id: int, bootstrap: bool = False) -> None:
        command = [
            str(self.binary),
            "--node-id",
            str(node_id),
            "--client-addr",
            f"{HOST}:{self.client_ports[node_id - 1]}",
            "--raft-addr",
            f"{HOST}:{self.raft_ports[node_id - 1]}",
            "--data-dir",
            str(self.workdir / f"node-{node_id}"),
        ]
        for peer, (client_port, raft_port) in enumerate(
            zip(self.client_ports, self.raft_ports), start=1
        ):
            command.extend(["--peer", f"{peer}={HOST}:{raft_port}/{HOST}:{client_port}"])
        if bootstrap:
            command.append("--bootstrap")
        if node_id in self.logs:
            self.logs[node_id].close()
        log = (self.workdir / f"node-{node_id}.log").open("ab")
        self.logs[node_id] = log
        self.processes[node_id] = subprocess.Popen(
            command, stdout=log, stderr=subprocess.STDOUT
        )

    def start(self) -> None:
        for node_id in (1, 2, 3):
            self.start_node(node_id, bootstrap=node_id == 1)
        self.wait_whole()

    def alive(self, node_id: int) -> bool:
        process = self.processes.get(node_id)
        return process is not None and process.poll() is None

    def leader(self, skip: set[int] | None = None) -> int | None:
        for node_id in (1, 2, 3):
            if skip and node_id in skip:
                continue
            if not self.alive(node_id):
                continue
            try:
                reply = ask(
                    self.client_ports[node_id - 1],
                    "SENTINEL",
                    "GET-MASTER-ADDR-BY-NAME",
                    MASTER_NAME,
                )
            except (ConnectionError, OSError, RedisError, ValueError):
                continue
            if isinstance(reply, list) and len(reply) == 2 and reply[0] == HOST.encode():
                port = int(reply[1])
                if port in self.client_ports:
                    leader = self.client_ports.index(port) + 1
                    if self.alive(leader):
                        return leader
        return None

    def wait_whole(self) -> None:
        wait_for(
            "three nodes and a leader",
            lambda: all(self.alive(node) for node in (1, 2, 3)) and self.leader(),
        )

    def kill(self, node_id: int) -> None:
        os.kill(self.processes[node_id].pid, signal.SIGKILL)
        self.processes[node_id].wait()

    def freeze(self, node_id: int, seconds: float) -> None:
        os.kill(self.processes[node_id].pid, signal.SIGSTOP)
        time.sleep(seconds)
        os.kill(self.processes[node_id].pid, signal.SIGCONT)

    def stop_node(self, node_id: int) -> None:
        process = self.processes[node_id]
        process.terminate()
        try:
            process.wait(20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def resurrect(self, node_id: int) -> None:
        self.start_node(node_id)

    def promote(self, was_leader: int) -> None:
        pass

    def stop(self) -> None:
        for process in self.processes.values():
            if process.poll() is None:
                process.terminate()
        for process in self.processes.values():
            try:
                process.wait(20)
            except subprocess.TimeoutExpired:
                process.kill()
        for log in self.logs.values():
            log.close()


class RedisPair:
    """A redis master and a replica of it, nothing persisted."""

    name = "redis"

    def __init__(self, server: Path, workdir: Path):
        self.server = server
        self.workdir = workdir
        self.ports = reserve_ports(2)
        self.addresses = [f"{HOST}:{self.ports[0]}", ""]  # the master, and its replica
        self.master = 1
        self.processes: dict[int, subprocess.Popen[bytes]] = {}
        self.logs: dict[int, BinaryIO] = {}

    def start_node(self, node_id: int) -> None:
        command = [
            str(self.server),
            "--port",
            str(self.ports[node_id - 1]),
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            str(self.workdir),
        ]
        if node_id != self.master:
            command.extend(["--replicaof", HOST, str(self.ports[self.master - 1])])
            self.addresses[1] = f"{HOST}:{self.ports[node_id - 1]}"
        if node_id in self.logs:
            self.logs[node_id].close()
        log = (self.workdir / f"node-{node_id}.log").open("ab")
        self.logs[node_id] = log
        self.processes[node_id] = subprocess.Popen(
            command, stdout=log, stderr=subprocess.STDOUT
        )

    def start(self) -> None:
        self.start_node(1)
        wait_for("the master", self.reachable)
        self.start_node(2)
        self.wait_whole()

    def reachable(self, node_id: int = 1) -> bool:
        try:
            return ask(self.ports[node_id - 1], "PING") == "PONG"
        except (ConnectionError, OSError, RedisError, ValueError):
            return False

    def alive(self, node_id: int) -> bool:
        process = self.processes.get(node_id)
        return process is not None and process.poll() is None

    def leader(self, skip: set[int] | None = None) -> int | None:
        return self.master if self.alive(self.master) else None

    def replica_linked(self) -> bool:
        replica = 3 - self.master
        if not self.alive(replica) or not self.alive(self.master):
            return False
        try:
            reply = ask(self.ports[replica - 1], "INFO", "replication")
        except (ConnectionError, OSError, RedisError, ValueError):
            return False
        if not isinstance(reply, bytes):
            return False
        values = dict(line.split(":", 1) for line in reply.decode().splitlines() if ":" in line)
        return values.get("master_link_status") == "up"

    def wait_whole(self) -> None:
        wait_for("the master and a linked replica", self.replica_linked)

    def kill(self, node_id: int) -> None:
        os.kill(self.processes[node_id].pid, signal.SIGKILL)
        self.processes[node_id].wait()

    def freeze(self, node_id: int, seconds: float) -> None:
        os.kill(self.processes[node_id].pid, signal.SIGSTOP)
        time.sleep(seconds)
        os.kill(self.processes[node_id].pid, signal.SIGCONT)

    def stop_node(self, node_id: int) -> None:
        self.processes[node_id].terminate()
        self.processes[node_id].wait(20)

    def resurrect(self, node_id: int) -> None:
        self.start_node(node_id)

    def promote(self, was_leader: int) -> None:
        # What sentinel would do, by hand: the replica is told to stand
        # alone and the clients are pointed at it.
        self.master = 3 - was_leader
        ask(self.ports[self.master - 1], "REPLICAOF", "NO", "ONE")
        self.addresses[:] = [
            f"{HOST}:{self.ports[self.master - 1]}",
            f"{HOST}:{self.ports[was_leader - 1]}",
        ]

    def stop(self) -> None:
        for process in self.processes.values():
            if process.poll() is None:
                process.terminate()
        for process in self.processes.values():
            try:
                process.wait(20)
            except subprocess.TimeoutExpired:
                process.kill()
        for log in self.logs.values():
            log.close()


class LossyServer:
    """A stand-in for a store that can lose what it acknowledged: when
    "killed", the last few hundred writes are gone and every connection is
    dropped. It does the RESP the clients use and nothing more."""

    name = "lossy"

    def __init__(self, workdir: Path, forget: int = 300):
        self.workdir = workdir
        self.forget = forget
        listener = socket.socket()
        listener.bind((HOST, 0))
        listener.listen(64)
        self.port = listener.getsockname()[1]
        self.listener = listener
        self.addresses = [f"{HOST}:{self.port}"]
        self.processes = {1: None}
        self.lock = threading.Lock()
        self.data: dict[str, object] = {}
        self.undone: list[tuple[str, object]] = []
        self.sockets: set[socket.socket] = set()
        self.serving = True
        self.node = 1
        self.thread = threading.Thread(target=self.serve, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def serve(self) -> None:
        while self.serving:
            try:
                connection, _ = self.listener.accept()
            except OSError:
                return
            with self.lock:
                self.sockets.add(connection)
            threading.Thread(target=self.talk, args=(connection,), daemon=True).start()

    def talk(self, connection: socket.socket) -> None:
        connection.settimeout(None)
        try:
            with connection, connection.makefile("rwb") as stream:
                while True:
                    try:
                        reply = self.answer(read_reply(stream))
                        stream.write(reply)
                        stream.flush()
                    except (ConnectionError, OSError, ValueError):
                        return
        except OSError:
            # Closed by the "failover" on the way out.
            return

    def answer(self, request: object) -> bytes:
        command, *arguments = request
        key = arguments[0].decode()
        with self.lock:
            before = self.data.get(key)
            if command == b"SET":
                self.data[key] = arguments[1]
                reply = b"+OK\r\n"
            elif command == b"GET":
                value = self.data.get(key)
                reply = b"$-1\r\n" if value is None else b"$%d\r\n%s\r\n" % (len(value), value)
            elif command == b"DEL":
                reply = b":%d\r\n" % (key in self.data)
                self.data.pop(key, None)
            else:
                after = int(before or 0) + 1
                self.data[key] = str(after).encode()
                reply = b":%d\r\n" % after
            if command != b"GET":
                self.undone.append((key, before))
                del self.undone[: -self.forget]
        return reply

    def alive(self, node_id: int) -> bool:
        return self.serving

    def leader(self, skip: set[int] | None = None) -> int | None:
        return self.node

    def wait_whole(self) -> None:
        pass

    def kill(self, node_id: int) -> None:
        # Whoever "takes over" holds what is left.
        self.node += 1
        with self.lock:
            for key, before in reversed(self.undone):
                if before is None:
                    self.data.pop(key, None)
                else:
                    self.data[key] = before
            self.undone.clear()
            for connection in self.sockets:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            self.sockets.clear()

    def freeze(self, node_id: int, seconds: float) -> None:
        time.sleep(seconds)

    def stop_node(self, node_id: int) -> None:
        pass

    def resurrect(self, node_id: int) -> None:
        pass

    def promote(self, was_leader: int) -> None:
        pass

    def stop(self) -> None:
        self.serving = False
        self.listener.close()


def written(kind: str, arguments: tuple[str, ...]) -> object:
    """What a write puts there: a SET's value, nothing for a DEL or an INCR
    that was not answered."""
    return arguments[2] if kind == "set" else None


def workload(client: Client, index: int, records: list[Call], stop: threading.Event, pace: float) -> None:
    """What one client does until told to stop: it writes its own key and
    reads it back, counts on a counter of its own, and writes and reads keys
    every client writes."""

    def call(key: str, kind: str, *arguments: str, repeatable: bool = True) -> object:
        reply, attempts = client.call(*arguments, repeatable=repeatable)
        for attempt in attempts if reply is None else attempts[:-1]:
            # An attempt that was not answered. If the call is a write, it
            # may turn up at any time from here on.
            if kind != "get":
                records.append(Call(key, kind, written(kind, arguments), attempt[0], None, False))
        if reply is None:
            return None
        start, end = attempts[-1]
        if kind == "get" and isinstance(reply, bytes):
            # A counter read back as a bulk string: keep it a number.
            reply = reply.decode()
            if reply.isdigit():
                reply = int(reply)
        value = written(kind, arguments) if kind in ("set", "del") else reply
        records.append(Call(key, kind, value, start, end, True, len(attempts), client.answered_by))
        return reply

    own = f"own-{index}"
    counter = f"counter-{index}"
    round_ = 0
    while not stop.is_set():
        round_ += 1
        tag = f"{index}:{round_}"
        # Each round opens by reading what the last round left, so that a
        # write that goes missing after it was acknowledged is seen.
        call(own, "get", "GET", own)
        call(own, "set", "SET", own, tag)
        call(own, "get", "GET", own)
        if round_ % 4 == 0:
            call(own, "del", "DEL", own)
            call(own, "get", "GET", own)
        # INCR is never repeated: a second try would count twice.
        call(counter, "incr", "INCR", counter, repeatable=False)
        # Each key everyone writes is read on its own as often as it is
        # written: every other pass over the keys only reads.
        key = f"shared-{round_ % SHARED_KEYS}"
        if (round_ // SHARED_KEYS) % 2 == 0:
            call(key, "set", "SET", key, tag)
        call(key, "get", "GET", key)
        call("shared-counter", "incr", "INCR", "shared-counter", repeatable=False)
        time.sleep(pace)
    # What is there at the end, once the cluster is whole again. (The
    # counter every client writes is read once they are all done, in `run`.)
    call(own, "get", "GET", own)
    call(counter, "get", "GET", counter)


# --- the check -------------------------------------------------------------


class Undecided(Exception):
    """The search took more steps than allowed. Not a verdict either way."""


def linearizable(calls: list[Call], steps_allowed: int = 300_000) -> bool:
    """Whether the reads and writes of one key could have happened in some
    sequential order that agrees with real time.

    The search of Wing and Gong: a call can be first when nothing else ended
    before it began; among those, a write can always go first and a read can
    when it returned what is there. Take one that can, go on with the rest,
    and when nothing can, back up and take another.

    Each step only looks at the calls that began before the earliest answered
    call still to be placed had ended: nothing later can go before that one.
    A call that got no answer is taken to end never: it may have been done at
    any time after it began, so the search may place it last, which is the
    same as not having been done.

    A write that got no answer is never placed on its own. It is placed
    right before the first read that shows its value and nothing else does,
    which is wherever it could have mattered: any order with it somewhere
    else can do with it there. Each retry is still a call of its own: two
    attempts of one SET may both be done, at different times.

    A history that is not linearizable can take a long time to run out of
    orders. Past `steps_allowed` steps it gives up with `Undecided` rather
    than keep going: never a "yes" that was not earned."""
    calls = sorted(
        (call for call in calls if call.ok or call.kind != "get"), key=lambda call: call.start
    )
    # A write with no answer that no read from then on shows is left out:
    # wherever it went it could only stand in the way of a read. Under
    # failovers a client has thousands of attempts without an answer, and
    # two or three of them were done late.
    latest: dict[object, float] = {}
    for call in calls:
        if call.ok and call.kind == "get":
            latest[call.value] = max(latest.get(call.value, -1.0), call.end)
    calls = [
        call
        for call in calls
        if call.ok or call.kind == "incr" or latest.get(call.value, -1.0) >= call.start
    ]
    n = len(calls)
    starts = [call.start for call in calls]
    ends = [math.inf if call.end is None else call.end for call in calls]
    values = [call.value for call in calls]
    writes = [call.kind != "get" for call in calls]
    answered = 0
    for index, call in enumerate(calls):
        if call.ok:
            answered |= 1 << index
    # Writes with no answer, by what they would write, oldest begun first.
    # A read that shows such a value and cannot be shown otherwise takes
    # the oldest one that could have been done before it. Nothing else is
    # done with them: a write with no answer only ever matters as the last
    # write before a read that shows it, and one that goes anywhere else
    # may as well not have been done.
    lost: dict[object, list[int]] = {}
    for index, call in enumerate(calls):
        if not call.ok and call.kind != "incr":
            lost.setdefault(call.value, []).append(index)
    # When the last read that could show each of them was answered.
    needed_until = [math.inf] * n
    for value, indexes in lost.items():
        for index in indexes:
            needed_until[index] = latest[value]

    def firsts(remaining: int, floor: float) -> tuple[list[int], float]:
        # The first call still to be placed that has an answer: everything
        # that began before it ended may go first, unless one of the others
        # ended before it began. A call that began after it ended cannot.
        # So a call can go first when the earliest end among the others is
        # not before it began: the two earliest ends say. And nothing that
        # ended before a write with no answer already placed here began may
        # follow it: such a call is bound to have come first.
        still_answered = remaining & answered
        if not still_answered:
            return [], math.inf
        anchor = (still_answered & -still_answered).bit_length() - 1
        first = (still_answered & -still_answered).bit_length() - 1
        last = bisect.bisect_right(starts, ends[anchor])
        # The calls still to be placed from `first` to `last`, lowest bit by
        # lowest bit: a step must not cost the whole length of the history.
        bits = (remaining & masks[last]) >> first
        open_calls = []
        while bits:
            low = bits & -bits
            open_calls.append(first + low.bit_length() - 1)
            bits ^= low
        lowest = second = math.inf
        for index in open_calls:
            if ends[index] <= lowest:
                second, lowest = lowest, ends[index]
            elif ends[index] < second:
                second = ends[index]
        if lowest <= floor:
            return [], lowest
        can_go = [
            index
            for index in open_calls
            if answered >> index & 1
            and ends[index] > floor
            and starts[index] <= (lowest if ends[index] > lowest else second)
        ]
        # The earliest answered first, the way they really went.
        can_go.sort(key=lambda index: ends[index])
        return can_go, lowest

    # masks[i] keeps the first i calls.
    masks = [(1 << index) - 1 for index in range(n + 1)]
    whole = masks[n]
    can_go, earliest = firsts(whole, -math.inf)
    # [what is left, what the key holds, which calls could go first, tried
    # so far, when the earliest answered one still to be placed ended, when
    # the latest write with no answer placed here began]
    stack: list[list] = [[whole, None, can_go, 0, earliest, -math.inf]]
    dead_ends: set[tuple[int, object]] = set()
    steps = 0
    while stack:
        steps += 1
        if steps > steps_allowed:
            raise Undecided
        frame = stack[-1]
        remaining, state = frame[0], frame[1]
        if not remaining & answered:
            return True
        if (remaining, state, frame[5]) in dead_ends:
            stack.pop()
            continue
        moved = False
        while frame[3] < len(frame[2]):
            index = frame[2][frame[3]]
            frame[3] += 1
            rest = remaining & ~(1 << index)
            after = state
            floor = frame[5]
            if writes[index]:
                after = values[index]
            elif values[index] != state:
                # Shown by a write that got no answer, if one could have
                # been done before this read and is not past its uses.
                shown = next(
                    (
                        lost_index
                        for lost_index in lost.get(values[index], ())
                        if remaining >> lost_index & 1
                    ),
                    None,
                )
                if shown is None or starts[shown] >= ends[index] or needed_until[shown] < frame[4]:
                    continue
                rest &= ~(1 << shown)
                after = values[index]
                floor = max(floor, starts[shown])
            can_go, earliest = firsts(rest, floor)
            stack.append([rest, after, can_go, 0, earliest, floor])
            moved = True
            break
        if not moved:
            if len(dead_ends) < 400_000:
                dead_ends.add((remaining, state, frame[5]))
            stack.pop()
    return False


def witness(calls: list[Call]) -> list[Call]:
    """A short part of a history that is not linearizable on its own: the
    shortest tail of the shortest prefix that already fails."""
    calls = sorted(calls, key=lambda call: call.start)

    def fails(part: list[Call]) -> bool:
        return not linearizable(part, steps_allowed=200_000)

    low, high = 0, len(calls)
    while low < high:
        middle = (low + high) // 2
        if fails(calls[:middle]):
            high = middle
        else:
            low = middle + 1
    prefix = calls[:high]
    low, high = 0, len(prefix)
    while low < high:
        middle = (low + high) // 2
        if fails(prefix[middle:]):
            high = middle
        else:
            low = middle + 1
    return prefix[low:]


def stale_reads(calls: list[Call], window: bool = False) -> list[str]:
    """A key one client writes: a read shows what the client last saw
    acknowledged, or what one of its own writes that got no answer wrote. An
    unanswered write may be done at any time after it began, so once sent its
    value can turn up at any later read.

    `window`: the calls are the newest of a longer run, so what the key held
    before them is not known. Reads are judged from the first acknowledged
    write on; what a read before it shows may be older than the window."""
    unanswered: set[object] = set()
    possible = {None} if not window else None
    problems = []
    for call in sorted(calls, key=lambda call: call.start):
        value = call.value if call.kind == "set" else None
        if call.kind in ("set", "del"):
            if call.ok:
                possible = unanswered | {value}
            else:
                unanswered.add(value)
                if possible is not None:
                    possible.add(value)
        elif call.ok and possible is not None and call.value not in possible:
            problems.append(
                f"{call.key}: GET at {call.start:.6f} returned {call.value!r}; the last "
                f"acknowledged write left it at {sorted(map(repr, possible))}"
            )
    return problems


def counter_trouble(calls: list[Call], one_client: bool, window: bool = False) -> list[str]:
    """A counter starts at 0 for the run. INCR never hands out a number
    twice. What a read shows once every call is in is at least the calls
    answered and at most the calls sent: one that got no answer may have been
    done, at any time after it began, or not. On a counter one client owns
    the calls cannot overtake one another, so every answered one shows that
    too, and the numbers never go back.

    `window`: the calls are the newest of a longer run. The first INCR
    answered stands for all that came before it, and the rest are counted
    from it; a counter everyone writes can only be held to its lower bound."""
    problems = []
    handed_out: dict[object, float] = {}
    previous = 0
    base = 0
    since = float("-inf")
    sent = 0
    answered = 0
    for call in sorted(calls, key=lambda call: call.start):
        if call.kind == "incr":
            if call.start > since:
                sent += 1
            if not call.ok:
                continue
            if call.value in handed_out:
                problems.append(
                    f"{call.key}: INCR at {call.start:.6f} returned {call.value}, which the "
                    f"INCR at {handed_out[call.value]:.6f} had already returned"
                )
            handed_out[call.value] = call.start
            if window and since == float("-inf"):
                base, since, previous, sent, answered = call.value, call.start, call.value, 0, 0
                continue
            answered += 1
            # Calls of other clients may be done out of the order they
            # began, so along the way only a counter one client owns can be
            # held to a number.
            if one_client and not answered <= call.value - base <= sent:
                problems.append(
                    f"{call.key}: INCR at {call.start:.6f} returned {call.value} with "
                    f"{len(handed_out)} of {sent} INCRs answered"
                )
            if one_client and call.value <= previous:
                problems.append(
                    f"{call.key}: INCR at {call.start:.6f} returned {call.value} after {previous}"
                )
            previous = max(previous, call.value)
    # What a read shows: at least the INCRs answered by the time it began,
    # at most the ones sent by the time it was answered. One still on its
    # way then may land before or after it.
    increments = sorted(
        (call for call in calls if call.kind == "incr" and call.start > since),
        key=lambda call: call.start,
    )
    for call in calls:
        if call.kind != "get" or not call.ok or call.start <= since:
            continue
        answered = sum(1 for incr in increments if incr.ok and incr.end <= call.start)
        sent = sum(1 for incr in increments if incr.start <= call.end)
        low, high = base + answered, base + sent
        if window and not one_client:
            # What the counter stood at before the window is only known to
            # be at least nothing.
            low = answered
            if not low <= call.value:
                problems.append(
                    f"{call.key}: read at {call.start:.6f} shows {call.value} with "
                    f"{answered} of {sent} INCRs answered"
                )
            continue
        if not low <= call.value <= high:
            problems.append(
                f"{call.key}: read at {call.start:.6f} shows {call.value} with {answered} of "
                f"{sent} INCRs answered"
            )
    return problems


def trouble_spot(calls: list[Call]) -> list[Call] | None:
    """Of a history too long to settle as a whole: a short beginning of it
    that is known not to be linearizable, shrunk to what it takes to see.
    None when no beginning of it can be settled either way."""
    calls = sorted(calls, key=lambda call: call.start)

    def verdict(part: list[Call]) -> bool | None:
        try:
            return not linearizable(part, steps_allowed=100_000)
        except Undecided:
            return None

    # The first beginning, roughly, that does not simply pass.
    low, high = 0, len(calls)
    while low < high:
        middle = (low + high) // 2
        if verdict(calls[:middle]) is False:
            low = middle + 1
        else:
            high = middle
    beginning = calls[:low]
    if verdict(beginning) is not True:
        return None
    return witness(beginning)


def check(calls: list[Call], window: bool = False) -> tuple[dict[str, list[str]], list[str]]:
    """Everything there is to check: what went wrong by kind of trouble, and
    what was checked. With `window` the calls are the newest of a longer
    run and every check is made only where that still settles it."""
    by_key: dict[str, list[Call]] = {}
    for call in calls:
        by_key.setdefault(call.key, []).append(call)
    problems: dict[str, list[str]] = {
        "stale reads": [],
        "counters": [],
        "not linearizable": [],
        "could not decide": [],
    }
    summary: list[str] = [
        f"{len(calls)} calls on {len(by_key)} keys, "
        f"{sum(1 for call in calls if not call.ok)} without an answer"
    ]
    for key in sorted(by_key):
        if key == "shared-counter":
            problems["counters"] += counter_trouble(by_key[key], one_client=False, window=window)
        elif key.startswith("counter-"):
            problems["counters"] += counter_trouble(by_key[key], one_client=True, window=window)
        elif key.startswith("own-"):
            problems["stale reads"] += stale_reads(by_key[key], window=window)
        else:
            history = by_key[key]
            if window:
                # A write everyone may write: let the history begin at the
                # first write acknowledged in the window. Reads from before
                # it are left out, writes are not: one without an answer may
                # still land.
                first = min(
                    (call.start for call in history if call.kind in ("set", "del") and call.ok),
                    default=None,
                )
                if first is None:
                    summary.append(f"{key}: {len(history)} calls, no acknowledged write in the window")
                    continue
                # A read that overlaps that write may still show what was
                # there before the window, so it is left out too.
                settled = max(call.end or call.start for call in history if call.start == first)
                history = [call for call in history if not (call.kind == "get" and call.start < settled)]
            try:
                verdict = linearizable(history)
            except Undecided:
                # Too many orders to run out of. A part of it may still be
                # settled: if a short part already cannot have happened, the
                # whole cannot either.
                summary.append(f"{key}: {len(history)} calls, could not decide")
                try:
                    core = trouble_spot(history)
                except Undecided:
                    core = None
                if core:
                    problems["not linearizable"].append(f"{key}: this much is enough to see it:")
                    problems["not linearizable"] += [f"    {call.line()}" for call in core]
                else:
                    # Say so and go on: the other keys and the invariants
                    # still have their say.
                    problems["could not decide"].append(f"{key}: {len(history)} calls")
                continue
            summary.append(f"{key}: {len(history)} calls, linearizable: {verdict}")
            if not verdict:
                problems["not linearizable"].append(f"{key}: this much is enough to see it:")
                try:
                    problems["not linearizable"] += [
                        f"    {call.line()}" for call in witness(history)
                    ]
                except Undecided:
                    pass
    return problems, summary


def report(problems: dict[str, list[str]], summary: list[str], shown: int = 15) -> None:
    print("\n".join(summary))
    if not any(problems.values()):
        print("\nlinearizable")
        return
    count = sum(len(lines) for lines in problems.values())
    print(f"\nNOT LINEARIZABLE:")
    for kind, lines in problems.items():
        if not lines:
            continue
        print(f"{kind} ({len(lines)} lines):")
        print("\n".join(f"  {line}" for line in lines[:shown]))
        if len(lines) > shown:
            print(f"  ... {len(lines) - shown} more")


def check_history(lines: list[str]) -> int:
    calls = [
        Call(key, kind, value, start, end, ok)
        for key, kind, value, start, end, ok in map(json.loads, lines)
    ]
    problems, summary = check(calls)
    report(problems, summary)
    return 0 if not any(problems.values()) else 1


# --- the checker's own tests ------------------------------------------------


def every_order(calls: list[Call]) -> bool:
    """The same question answered the slow way: every order of the calls,
    kept if real time allows it, checked as the run of a plain register. A
    call without an answer is left out, and a write without an answer is
    also tried as done."""
    finish = [math.inf if call.end is None else call.end for call in calls]
    unanswered = [index for index, call in enumerate(calls) if not call.ok]
    for order in itertools.permutations(range(len(calls))):
        for done in itertools.product((False, True), repeat=len(unanswered)):
            state = None
            for place, index in enumerate(order):
                call = calls[index]
                # A call placed after this one cannot have ended before it began.
                if any(finish[later] < call.start for later in order[place + 1 :]):
                    break
                if not call.ok and (call.kind == "get" or not done[unanswered.index(index)]):
                    continue
                if call.kind == "get":
                    if call.value != state:
                        break
                else:
                    state = call.value
            else:
                return True
    return False


def random_history(rng: random.Random, size: int) -> list[Call]:
    calls = []
    start = 0.0
    for _ in range(size):
        start += rng.uniform(0, 2)
        lost = rng.random() < 0.1
        calls.append(
            Call(
                "k",
                rng.choice(("set", "get")),
                rng.choice((None, "a", "b")),
                start,
                None if lost else start + rng.uniform(0, 3),
                not lost,
            )
        )
    return calls


def selftest() -> int:
    rng = random.Random(20261219)
    failing = 0
    checked = 0
    for _ in range(12_000):
        calls = random_history(rng, rng.randint(1, 7))
        fast = linearizable(calls)
        slow = every_order(calls)
        if fast != slow:
            print("the checker and trying every order disagree on:")
            print("\n".join(call.line() for call in calls))
            print(f"checker: {fast}, every order: {slow}")
            return 1
        checked += 1
        failing += not fast
    if failing in (0, checked):
        print(f"the random histories have one answer only ({failing} of {checked} fail)")
        return 1
    print(
        f"checker agrees with trying every order on {checked} random histories "
        f"({failing} not linearizable)"
    )

    def call(kind: str, value: object, start: float, end: float | None, ok: bool = True) -> Call:
        return Call("k", kind, value, start, end, ok)

    cases = [
        ("a read before any write sees nothing", [call("get", None, 0, 1)], True),
        (
            "a read overlapping a write may see the old value",
            [call("set", "a", 0, 10), call("get", None, 1, 2)],
            True,
        ),
        (
            "a read after a write was acknowledged sees it",
            [call("set", "a", 0, 1), call("get", "a", 2, 3)],
            True,
        ),
        (
            "a read that starts after a newer write ended does not see the old value",
            [call("set", "a", 0, 1), call("set", "b", 2, 3), call("get", "a", 4, 5)],
            False,
        ),
        (
            "a write that ended before a read began is before it, even under a longer write",
            [call("set", "a", 0, 10), call("set", "b", 1, 2), call("get", None, 3, 4)],
            False,
        ),
        (
            "the longer write may come after the shorter one",
            [call("set", "a", 0, 10), call("set", "b", 1, 2), call("get", "a", 3, 4)],
            True,
        ),
        ("two reads in real time do not go backwards", [call("get", "b", 0, 1), call("get", "a", 2, 3)], False),
        (
            "a lost write is placed or skipped, whichever works",
            [call("set", "a", 0, 1), call("set", "b", 1, None, ok=False), call("get", "a", 2, 3)],
            True,
        ),
        (
            "reads after two overlapping writes agree on which came last",
            [
                call("set", "a", 0, 1),
                call("set", "b", 0, 1),
                call("get", "a", 2, 3),
                call("get", "b", 4, 5),
            ],
            False,
        ),
    ]
    # A client that kept retrying one SET while there was no leader.
    retried = [call("set", "a", 0, 1)]
    retried += [call("set", "b", 2 + step * 0.01, None, ok=False) for step in range(60)]
    cases += [
        ("sixty lost writes of one value, none done", retried + [call("get", "a", 9, 10)], True),
        ("sixty lost writes of one value, one done", retried + [call("get", "b", 9, 10)], True),
        (
            "sixty lost writes of one value do not hide a stale read",
            retried + [call("set", "c", 7, 8), call("get", "a", 9, 10)],
            False,
        ),
        # The first attempt sat in a stopped node for seconds and was done
        # when it woke; the retry was done before that.
        (
            "two attempts of one SET, each done at its own time",
            [
                call("set", "x", 0, 1),
                call("set", "b", 1, None, ok=False),
                call("set", "y", 2, 3),
                call("get", "b", 4, 5),
                call("set", "z", 6, 7),
                call("set", "b", 0.5, None, ok=False),
                call("get", "b", 8, 9),
            ],
            True,
        ),
        (
            "a value read twice needs two writes of it",
            [
                call("set", "x", 0, 1),
                call("set", "b", 1, None, ok=False),
                call("set", "y", 2, 3),
                call("get", "b", 4, 5),
                call("set", "z", 6, 7),
                call("get", "b", 8, 9),
            ],
            False,
        ),
    ]
    for name, calls, expected in cases:
        if linearizable(calls) is not expected:
            print(f"wrong answer on: {name}")
            return 1
    print(f"checker right on {len(cases)} cases with a known answer")

    own = [
        Call("own-1", "set", "x1", 0, 1, True),
        Call("own-1", "get", "x1", 2, 3, True),
        Call("own-1", "set", "x2", 4, 5, True),
        Call("own-1", "get", "x1", 6, 7, True),
    ]
    if len(stale_reads(own)) != 1:
        print("a read older than the acknowledged write was not caught")
        return 1
    if stale_reads([own[0], Call("own-1", "set", "x2", 2, None, False), own[3]]):
        print("after a write without an answer both values are possible")
        return 1
    skipped = [Call("c", "incr", 1, 0, 1, True), Call("c", "incr", 3, 2, 3, True)]
    if len(counter_trouble(skipped, one_client=True)) != 1:
        print("a skipped number on a counter one client owns was not caught")
        return 1
    # The same numbers with a call in between that got no answer and was
    # done late: fine.
    late = skipped[:1] + [Call("c", "incr", None, 1, None, False)] + skipped[1:]
    if counter_trouble(late, one_client=True):
        print("a number skipped by a call that got no answer is fine")
        return 1
    behind = late + [Call("c", "incr", 4, 4, 5, True)]
    if counter_trouble(behind, one_client=True):
        print("an answered INCR right after a late one is fine")
        return 1
    ahead = late + [Call("c", "get", 3, 4, 5, True)]
    if counter_trouble(ahead, one_client=True):
        print("the counter may hold a number an unanswered call added")
        return 1
    short = skipped[:1] + [Call("c", "get", 0, 4, 5, True)]
    if len(counter_trouble(short, one_client=True)) != 1:
        print("a counter below its answered calls was not caught")
        return 1
    shared = [Call("s", "incr", 1, 0, 1, True), Call("s", "incr", 1, 1, 2, True)]
    if len(counter_trouble(shared, one_client=False)) != 1:
        print("a number handed out twice was not caught")
        return 1
    late_read = [
        Call("own-1", "set", "x1", 0, 1, True),
        Call("own-1", "set", "x2", 2, None, False),
        Call("own-1", "set", "x3", 4, 5, True),
        Call("own-1", "get", "x3", 6, 7, True),
        Call("own-1", "get", "x2", 8, 9, True),
    ]
    if stale_reads(late_read):
        print("a write that got no answer may land after later ones")
        return 1
    print("the invariants catch a stale read, a skipped number and a repeated one")

    # The newest calls of a longer run: what came before them is not known,
    # so a read from before the first acknowledged write is not judged, a
    # counter is counted from its first answered INCR, and a read that is
    # stale all the same is still caught.
    cut = [
        Call("own-1", "get", "x0", 0, 1, True),
        Call("own-1", "set", "x1", 2, 3, True),
        Call("own-1", "get", "x1", 4, 5, True),
    ]
    if len(stale_reads(cut)) != 1 or stale_reads(cut, window=True):
        print("the start of a window was judged as if the key began empty")
        return 1
    late_cut = cut + [Call("own-1", "set", "x2", 6, 7, True), Call("own-1", "get", "x1", 8, 9, True)]
    if len(stale_reads(late_cut, window=True)) != 1:
        print("a stale read inside a window was not caught")
        return 1
    from_middle = [
        Call("c", "incr", 41, 0, 1, True),
        Call("c", "incr", None, 2, None, False),
        Call("c", "incr", 43, 4, 5, True),
        Call("c", "incr", 44, 6, 7, True),
    ]
    if not counter_trouble(from_middle, one_client=True) or counter_trouble(
        from_middle, one_client=True, window=True
    ):
        print("a counter inside a window is counted from its first answered INCR")
        return 1
    if not counter_trouble(from_middle[:3] + [Call("c", "incr", 45, 6, 7, True)], one_client=True, window=True):
        print("a skipped number inside a window was not caught")
        return 1
    everyone = [
        Call("shared-1", "get", "old", 0, 1, True),
        Call("shared-1", "set", "new", 2, 3, True),
        Call("shared-1", "get", "new", 4, 5, True),
    ]
    whole, _ = check(everyone)
    newest, _ = check(everyone, window=True)
    if not whole["not linearizable"] or newest["not linearizable"]:
        print("a key everyone writes: the window is judged from its first acknowledged write")
        return 1
    newest, _ = check(everyone[:2] + [Call("shared-1", "get", None, 4, 5, True)], window=True)
    if not newest["not linearizable"]:
        print("a lost acknowledged write inside a window was not caught")
        return 1
    # Someone else's read began after the write and was answered before it:
    # it may show what was there before.
    overlap = [
        Call("shared-1", "set", "new", 2, 3, True),
        Call("shared-1", "get", "old", 2.5, 2.75, True),
        Call("shared-1", "get", "new", 4, 5, True),
    ]
    newest, _ = check(overlap, window=True)
    if newest["not linearizable"]:
        print("a read overlapping the first write of a window was judged")
        return 1
    print("the newest calls of a longer run are judged only where that settles it")

    # The whole thing, clients and faults and all, against the store that
    # loses acknowledged writes. Left alone it passes; with a failover it
    # has to be caught.
    import contextlib
    import io

    def against_lossy(faults: str) -> tuple[int, str]:
        workdir = Path(tempfile.mkdtemp(prefix="alias-cache-lincheck-selftest-"))
        settings = argparse.Namespace(
            clients=4,
            pace_us=0.0,
            seconds=3.0,
            fault_every=1.5,
            freeze_seconds=0.2,
            faults=faults,
            history=None,
            read_node=None,
        )
        said = io.StringIO()
        try:
            with contextlib.redirect_stdout(said):
                code = run(LossyServer(workdir), settings, workdir)
        finally:
            shutil.rmtree(workdir, ignore_errors=True)
        return code, said.getvalue()

    code, said = against_lossy("")
    if code != 0:
        print("the clients and the check found fault with a server that loses nothing:")
        print(said[-3000:])
        return 1
    code, said = against_lossy("kill")
    if code != 1 or "stale reads (" not in said or "not linearizable (" not in said:
        print("lost writes were not caught:")
        print(said[-3000:])
        return 1
    print("a server that loses acknowledged writes on failover is caught; left alone it passes")
    return 0


# --- running it against a real server ---------------------------------------


def faults(cluster: AliasCluster | RedisPair | LossyServer, args: argparse.Namespace, began: float) -> list[str]:
    """Disturb the cluster every so often, and say what happened and when."""
    done = []
    kinds = args.faults.split(",") if args.faults else []
    round_ = 0
    while True:
        moment = round_ * args.fault_every + 1.0
        if moment >= args.seconds:
            break
        time.sleep(max(0.0, began + moment - time.time()))
        kind = kinds[round_ % len(kinds)] if kinds else "none"
        round_ += 1
        leader = cluster.leader()
        if leader is None:
            done.append(f"{time.time() - began:5.1f}s  no leader to disturb")
            continue
        if kind == "kill":
            started = time.time()
            cluster.kill(leader)
            cluster.promote(leader)

            # Asked of the others only: a stopped node would cost a whole
            # read timeout before the one that knows answered.
            def taken_over(over: int = leader) -> int | None:
                other = cluster.leader(skip={over})
                return other if other and other != over else None

            successor = wait_for("another node to take over", taken_over)
            took = (time.time() - started) * 1000
            done.append(
                f"{time.time() - began:5.1f}s  killed node {leader}, node {successor} took over in {took:.0f} ms"
            )
            time.sleep(1.0)
            cluster.resurrect(leader)
        elif kind == "freeze":
            cluster.freeze(leader, args.freeze_seconds)
            done.append(
                f"{time.time() - began - args.freeze_seconds:5.1f}s  froze node {leader} for {args.freeze_seconds:.0f}s"
            )
        elif kind == "restart":
            others = [node for node in cluster.processes if node != leader and cluster.alive(node)]
            if not others:
                done.append(f"{time.time() - began:5.1f}s  nobody but the leader to restart")
                continue
            victim = others[round_ % len(others)]
            cluster.stop_node(victim)
            cluster.resurrect(victim)
            done.append(f"{time.time() - began:5.1f}s  restarted node {victim}")
        else:
            done.append(f"{time.time() - began:5.1f}s  nothing done")
    return done


def run(cluster: AliasCluster | RedisPair | LossyServer, args: argparse.Namespace, workdir: Path) -> int:
    cluster.start()
    print(f"{cluster.name} up on {', '.join(cluster.addresses)}")
    stop = threading.Event()
    records: list[list[Call]] = [[] for _ in range(args.clients)]
    clients: list[Client] = []
    threads: list[threading.Thread] = []
    began = time.time()
    try:
        writers = [0] if isinstance(cluster, RedisPair) else list(range(len(cluster.addresses)))
        for index in range(args.clients):
            client = Client(cluster.addresses, writers)
            if args.read_node is not None:
                client.reads_from = args.read_node
            clients.append(client)
            thread = threading.Thread(
                target=workload,
                args=(client, index, records[index], stop, args.pace_us / 1_000_000),
                daemon=True,
            )
            thread.start()
            threads.append(thread)
        try:
            timeline = faults(cluster, args, began)
        finally:
            # Let the clients read what is left once everything is back.
            cluster.wait_whole()
            stop.set()
            for thread in threads:
                thread.join(30)
            # The counter every client writes, read once no INCR of theirs
            # can still be on its way.
            late = Client(cluster.addresses, writers)
            reply, attempts = late.call("GET", "shared-counter")
            late.close()
            if attempts and attempts[-1][1] is not None:
                start, end = attempts[-1]
                text = reply.decode() if isinstance(reply, bytes) else reply
                value = int(text) if text is not None and text.isdigit() else text
                records[0].append(Call("shared-counter", "get", value, start, end, True))
    finally:
        for client in clients:
            client.close()
        cluster.stop()

    everything = sorted((call for thread_records in records for call in thread_records), key=lambda call: call.start)
    # Kept before the check, so that a run that ends badly can be looked at again.
    saved = workdir / "history.jsonl"
    with open(saved, "w") as history:
        history.writelines(call.line() + "\n" for call in everything)
    if args.history:
        shutil.copy(saved, args.history)
    problems, summary = check(everything)
    trouble: dict[str, int] = {}
    for client in clients:
        for shape, count in client.trouble.items():
            trouble[shape] = trouble.get(shape, 0) + count
    print("faults:")
    print("\n".join(timeline))
    print("failed attempts, by what the client saw:")
    for shape, count in sorted(trouble.items(), key=lambda item: -item[1])[:8]:
        print(f"  {count:7d}  {shape[:150]}")
    report(problems, summary)
    print(f"took {time.time() - began:.0f}s, history {saved}")
    return 1 if any(problems.values()) else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("selftest", help="check the checker, no server needed")
    check_parser = commands.add_parser("check", help="check a saved history")
    check_parser.add_argument("history", type=Path)
    run_parser = commands.add_parser("run", help="clients under failovers, against a real server")
    run_parser.add_argument("--target", choices=("alias-cache", "redis"), default="alias-cache")
    run_parser.add_argument("--binary", type=Path, default=Path("target/release/alias-cache-cli"))
    run_parser.add_argument("--redis-server", type=Path, default=Path("/usr/local/bin/redis-server"))
    run_parser.add_argument("--seconds", type=float, default=20.0, help="how long the clients run")
    run_parser.add_argument("--clients", type=int, default=6)
    run_parser.add_argument("--pace-us", type=float, default=1000.0, help="a client's pause between rounds")
    run_parser.add_argument("--fault-every", type=float, default=4.0, help="seconds between faults")
    run_parser.add_argument("--freeze-seconds", type=float, default=3.0, help="how long SIGSTOP lasts")
    run_parser.add_argument("--faults", default="kill,freeze,restart", help="any of kill,freeze,restart, cycled")
    run_parser.add_argument("--history", type=Path, help="where to save every call, as JSON lines")
    run_parser.add_argument("--read-node", type=int, help="reads go to this node, writes to whichever takes them")
    run_parser.add_argument("--keep", action="store_true", help="leave the servers' logs and data behind")
    args = parser.parse_args()

    if args.command == "selftest":
        return selftest()
    if args.command == "check":
        return check_history(args.history.read_text().splitlines())

    repository = Path(__file__).resolve().parents[1]
    binary = args.binary if args.binary.is_absolute() else repository / args.binary
    if args.target == "alias-cache" and not binary.exists():
        subprocess.run(
            ["cargo", "build", "--release", "--locked", "-p", "alias-cache-cli"],
            cwd=repository,
            check=True,
        )
    if args.target == "redis" and not os.access(args.redis_server, os.X_OK):
        print(f"no redis-server to run: {args.redis_server}")
        return 2
    workdir = Path(tempfile.mkdtemp(prefix="alias-cache-lincheck-"))
    cluster: AliasCluster | RedisPair
    if args.target == "alias-cache":
        cluster = AliasCluster(binary, workdir)
    else:
        cluster = RedisPair(args.redis_server, workdir)
    code = 1
    try:
        code = run(cluster, args, workdir)
    finally:
        if code == 0 and not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
