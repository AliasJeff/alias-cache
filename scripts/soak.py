#!/usr/bin/env python3
"""Keep a cluster busy for hours and see that it holds up.

    python3 scripts/soak.py --minutes 30
    python3 scripts/soak.py --hours 72 --restart-every 600

Clients write and read as in lincheck.py, and keep renewing keys that have
a time to live, which is the work a session cache does. Meanwhile one node
is stopped and started again every so often, killed hard every other time.
What is looked at:

  - reads and writes hold together, checked the way lincheck.py checks
    them, every so often on the latest calls and again at the end; only
    the newest two million calls are kept, so each is judged only where a
    history cut off at its start still settles it;
  - a key whose time to live was renewed is still there, one left alone is
    gone when its time is up and not before;
  - the memory of each node: first, last and most, and whether it climbs
    over the second half of the run;
  - how long a call took: p50, p99 and the worst.

A finding comes with the calls around it: the node that answered each, how
many times it took to send, and what the clients ran into just then.

Exit status 0 when nothing was found, 1 otherwise. Everything the nodes
print goes to the work directory, which stays behind.
"""

from __future__ import annotations

import argparse
import bisect
import collections
import json
import random
import re
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lincheck  # noqa: E402

KEPT_CALLS = 2_000_000
CHECKED_CALLS = 400_000
SAMPLED_LATENCIES = 1_000_000
RENEWED_KEYS = 16
RENEW_FOR = 30
LIVES_FOR = 2
GONE_AFTER = 4


def memory_kb(pid: int) -> int:
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    sizes = out.stdout.split()
    return int(sizes[0]) if sizes else 0


def percentile(sorted_values: list[float], share: float) -> float:
    if not sorted_values:
        return 0.0
    return sorted_values[min(len(sorted_values) - 1, int(share * len(sorted_values)))]


class Latencies:
    """A sample of how long answered calls took: every one at first, then
    a fair pick of the rest."""

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.seen = 0
        self.worst = 0.0
        self.lock = threading.Lock()
        self.sample: list[float] = []

    def add(self, seconds: float) -> None:
        with self.lock:
            self.seen += 1
            self.worst = max(self.worst, seconds)
            if len(self.sample) < self.capacity:
                self.sample.append(seconds)
            elif random.randrange(self.seen) < self.capacity:
                self.sample[random.randrange(self.capacity)] = seconds

    def summary(self) -> list[str]:
        with self.lock:
            values = sorted(self.sample)
            return [
                f"calls answered: {self.seen}, {len(values)} of them timed",
                f"latency p50 {percentile(values, 0.50) * 1_000:.3f} ms, "
                f"p99 {percentile(values, 0.99) * 1_000:.3f} ms, "
                f"p99.9 {percentile(values, 0.999) * 1_000:.3f} ms, "
                f"worst {self.worst * 1_000:.0f} ms",
            ]


class Kept(collections.deque):
    """The calls of one client, the newest kept; each one timed on its way in.
    A client appends while the main thread reads, so both hold the lock."""

    def __init__(self, capacity: int, latencies: Latencies):
        super().__init__()
        self.capacity = capacity
        self.latencies = latencies
        self.lock = threading.Lock()

    def append(self, call: lincheck.Call) -> None:
        with self.lock:
            if call.ok and call.end is not None:
                self.latencies.add(call.end - call.start)
            super().append(call)
            while len(self) > self.capacity:
                self.popleft()

    def newest(self) -> list[lincheck.Call]:
        with self.lock:
            return list(self)


def back_in(port: int) -> bool:
    """Whether the node on `port` answers again and has caught up with the log."""
    try:
        report = lincheck.ask(port, "INFO")
    except OSError:
        return False
    if not isinstance(report, bytes):
        return False
    report = report.decode(errors="replace")
    lag = [line for line in report.splitlines() if line.startswith("raft_apply_lag:")]
    return bool(lag) and lag[0] == "raft_apply_lag:0"


def answered(client: lincheck.Client, *arguments: str) -> tuple[bool, object, float | None]:
    """One call: whether an answer came, what it was, and when (never if not)."""
    reply, attempts = client.call(*arguments)
    came = bool(attempts) and attempts[-1][1] is not None
    return came, reply, attempts[-1][1] if attempts else None


def renewing(client: lincheck.Client, index: int, stop: threading.Event, trouble: dict[str, int]) -> None:
    """Keys with a time to live that every pass renews, and keys left to
    go, looked at once their time is well past."""

    def count(what: str) -> None:
        trouble[what] = trouble.get(what, 0) + 1

    renewed = [f"sess-{index}-{n}" for n in range(RENEWED_KEYS)]
    left: list[tuple[str, float, bool]] = []
    round_ = 0
    while not stop.is_set():
        round_ += 1
        for key in renewed:
            value = f"{index}:{round_}"
            came, _, _ = answered(client, "SET", key, value, "EX", str(RENEW_FOR))
            if not came:
                continue
            came, reply, _ = answered(client, "GET", key)
            if came and reply != value.encode():
                count("a key just renewed did not read back")
        key = f"gone-{index}-{round_}"
        if answered(client, "SET", key, "x", "EX", str(LIVES_FOR))[0]:
            left.append((key, time.monotonic(), False))
        still = []
        for key, set_at, looked in left:
            age = time.monotonic() - set_at
            if age < GONE_AFTER:
                if not looked and age >= 1.0:
                    came, reply, when = answered(client, "GET", key)
                    looked = True
                    # A look answered this close to the time being up says
                    # nothing: a call held up by a restart outlives the key.
                    if came and reply is None and when - set_at < LIVES_FOR - 0.5:
                        count(f"a key with {LIVES_FOR} seconds to live was gone after {when - set_at:.2f}")
                still.append((key, set_at, looked))
            else:
                came, reply, _ = answered(client, "GET", key)
                if came and reply is not None:
                    count("a key outlived its time to live")
        left = still
        time.sleep(0.05)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", type=Path, default=Path("target/release/alias-cache-cli"))
    parser.add_argument("--minutes", type=float, default=0.0)
    parser.add_argument("--hours", type=float, default=0.0)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--pace-us", type=float, default=5_000.0, help="a client's pause between rounds")
    parser.add_argument("--restart-every", type=float, default=300.0, help="seconds between node restarts")
    parser.add_argument("--no-restarts", action="store_true")
    parser.add_argument("--check-every", type=float, default=10.0, help="minutes between checks of the kept calls")
    parser.add_argument("--report-every", type=float, default=5.0, help="minutes between progress lines")
    args = parser.parse_args()
    seconds = args.minutes * 60 + args.hours * 3_600
    if seconds <= 0:
        parser.error("say how long: --minutes or --hours")

    repository = Path(__file__).resolve().parents[1]
    binary = args.binary if args.binary.is_absolute() else repository / args.binary
    if not binary.exists():
        subprocess.run(["cargo", "build", "--release", "--locked", "-p", "alias-cache-cli"], cwd=repository, check=True)
    workdir = Path(tempfile.mkdtemp(prefix="alias-cache-soak-"))
    cluster = lincheck.AliasCluster(binary, workdir)
    cluster.start()
    print(f"up on {', '.join(cluster.addresses)}, for {seconds / 60:.0f} minutes; logs in {workdir}", flush=True)

    stop = threading.Event()
    trouble: dict[str, int] = {}
    found: list[str] = []
    lock = threading.Lock()
    latencies = Latencies(SAMPLED_LATENCIES)
    kept = [Kept(KEPT_CALLS // args.clients, latencies) for _ in range(args.clients)]
    began = time.time()

    def note(what: str) -> None:
        with lock:
            found.append(f"{(time.time() - began) / 60:.1f} min  {what[:4000]}")

    def around(calls: list[lincheck.Call], line: str) -> str:
        """The calls on the key just before and after the one a finding
        names, with the node that answered each and how many times it took
        to send, and what its clients ran into just then."""
        found = re.match(r"(\S+): (?:GET|INCR|read) at (\d+\.\d+)", line)
        if found:
            key, when = found.group(1), float(found.group(2))
        else:
            try:
                shown = json.loads(line.strip())
            except ValueError:
                return ""
            if not isinstance(shown, list) or len(shown) < 5:
                return ""
            key, when = shown[0], float(shown[3])
        history = sorted((call for call in calls if call.key == key), key=lambda call: call.start)
        at = bisect.bisect_left([call.start for call in history], when)
        lines = []
        for call in history[max(0, at - 8) : at + 6]:
            said = call.line() if call.attempts == 1 else f"{call.line()} sent {call.attempts} times"
            lines.append((call.start, f"{said} by node {call.node + 1}"))
        lines += [
            (moment, f"{moment:.6f} client: {text}")
            for client in clients
            for moment, text in client.recent
            if abs(moment - when) < 2.0
        ]
        return "    " + "\n    ".join(text for _, text in sorted(lines))

    def look(recent: int) -> None:
        """What the kept calls say, the newest `recent` of them. They are the
        end of a longer run, so each is judged only where that still settles
        it."""
        calls = sorted((call for calls in kept for call in calls.newest()), key=lambda call: call.start)
        if len(calls) > recent:
            calls = calls[-recent:]
        # Each client keeps a number of calls, not a stretch of time, so the
        # clients' oldest kept calls are not from one moment. Begin them all
        # at the latest of those, or a read may show a write its own client
        # has let go of already.
        oldest = max((calls.newest()[0].start for calls in kept if len(calls)), default=None)
        calls = [call for call in calls if call.start >= oldest]
        problems, _ = lincheck.check(calls, window=True)
        for kind, lines in problems.items():
            index = shown = 0
            while index < len(lines) and shown < 12:
                line = lines[index]
                note(f"{kind}: {line}")
                shown += 1
                index += 1
                if "this much is enough" in line:
                    # The witness follows, one call a line; the context of its first.
                    while index < len(lines) and shown < 12:
                        note(f"{kind}: {lines[index]}")
                        shown += 1
                        index += 1
                    line = lines[index - 1]
                context = around(calls, line)
                if context:
                    note(context)

    memory: dict[int, list[tuple[float, int]]] = {node: [] for node in (1, 2, 3)}
    failovers = [0]

    def watcher() -> None:
        leader_before = None
        while not stop.wait(5.0):
            for node, process in cluster.processes.items():
                if process.poll() is None:
                    memory[node].append((time.time() - began, memory_kb(process.pid)))
            try:
                leader = cluster.leader()
            except Exception:  # noqa: BLE001
                continue
            if leader is not None:
                if leader_before is not None and leader != leader_before:
                    failovers[0] += 1
                    print(
                        f"{(time.time() - began) / 60:6.1f} min  leader {leader_before} -> {leader}",
                        flush=True,
                    )
                leader_before = leader

    def churn() -> None:
        turn = 0
        while not stop.wait(args.restart_every):
            node = turn % 3 + 1
            hard = turn % 2 == 1
            turn += 1
            started = time.time()
            try:
                if hard:
                    cluster.kill(node)
                    time.sleep(1.0)
                else:
                    cluster.stop_node(node)
                cluster.resurrect(node)
                port = cluster.client_ports[node - 1]
                lincheck.wait_for(
                    f"node {node} to answer again, caught up, and the cluster to be whole",
                    lambda: back_in(port)
                    and all(cluster.alive(n) for n in (1, 2, 3))
                    and cluster.leader(),
                    seconds=60.0,
                )
            except Exception as error:  # noqa: BLE001
                note(f"restart of node {node} went wrong: {error!r}")
                return
            print(
                f"{(time.time() - began) / 60:6.1f} min  node {node} {'killed' if hard else 'stopped'}"
                f" and back in {time.time() - started:.1f} s",
                flush=True,
            )

    clients: list[lincheck.Client] = []
    threads: list[threading.Thread] = []
    writers = list(range(3))
    try:
        for index in range(args.clients):
            client = lincheck.Client(cluster.addresses, writers)
            clients.append(client)
            threads.append(
                threading.Thread(
                    target=lincheck.workload,
                    args=(client, index, kept[index], stop, args.pace_us / 1_000_000),
                    daemon=True,
                )
            )
            client = lincheck.Client(cluster.addresses, writers)
            clients.append(client)
            threads.append(threading.Thread(target=renewing, args=(client, index, stop, trouble), daemon=True))
        helpers = [watcher] if args.no_restarts else [watcher, churn]
        for thread in threads:
            thread.start()
        for helper in helpers:
            threading.Thread(target=helper, daemon=True).start()

        next_report = args.report_every * 60
        next_check = args.check_every * 60
        while True:
            elapsed = time.time() - began
            if elapsed >= seconds:
                break
            if elapsed >= next_report:
                next_report += args.report_every * 60
                sizes = ", ".join(
                    f"node {node} {memory_kb(process.pid) // 1024} MiB"
                    for node, process in cluster.processes.items()
                    if process.poll() is None
                )
                print(
                    f"{elapsed / 60:6.1f} min  {latencies.seen} calls answered, {failovers[0]} failovers; {sizes}",
                    flush=True,
                )
            if elapsed >= next_check:
                next_check += args.check_every * 60
                with lock:
                    before = len(found)
                look(CHECKED_CALLS)
                with lock:
                    quiet = len(found) == before
                if quiet:
                    print(f"{elapsed / 60:6.1f} min  the last {CHECKED_CALLS} calls hold together", flush=True)
            time.sleep(1.0)
    finally:
        stop.set()
        for thread in threads:
            thread.join(30)
        try:
            cluster.wait_whole()
        except Exception:  # noqa: BLE001
            pass
        cluster.stop()

    look(KEPT_CALLS)
    for what, count in sorted(trouble.items(), key=lambda item: -item[1]):
        found.append(f"{count} times: {what}")
    print(f"soak of {(time.time() - began) / 60:.0f} minutes, {failovers[0]} failovers")
    print("\n".join(latencies.summary()))
    for node, samples in memory.items():
        if len(samples) < 4:
            continue
        second_half = [kb for at, kb in samples if at >= samples[-1][0] / 2]
        climb = (second_half[-1] - second_half[0]) / max(second_half[0], 1)
        print(
            f"node {node} memory: first {samples[0][1] // 1024} MiB, last {samples[-1][1] // 1024} MiB, "
            f"most {max(kb for _, kb in samples) // 1024} MiB; over the second half "
            f"{'+' if climb >= 0 else ''}{climb:.0%}"
        )
    if found:
        print("\nFOUND:")
        print("\n".join(found[:20]))
    else:
        print("nothing found")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
