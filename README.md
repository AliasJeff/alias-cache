# alias-cache

A Redis-compatible key-value store where your data doesn't disappear. Every write goes through Raft majority replication before it's acknowledged — kill the leader mid-write, fail over, restart nodes, and nothing you got an `OK` for is ever lost. Linearizable reads run at more than a million ops per second. The WAL is the same storage engine TiKV uses for its own.

https://aliasjeff.github.io/alias-cache/

## Why

Redis is fast, but its replication is asynchronous. When a failover happens, writes that were acknowledged to clients can vanish. alias-cache doesn't have that problem: every write is committed by a Raft quorum before the client sees an `OK`. You get Redis-protocol compatibility, linearizable reads and automatic leader failover, with durability that async replication cannot offer.

And it's fast. Not just "fast for a consistent database":

| Workload | Throughput |
| --- | ---: |
| 95% reads / 5% writes | ~745,000 ops/s |
| 50% reads / 50% writes | ~272,000 ops/s |
| 5% reads / 95% writes | ~249,000 ops/s |
| Pure writes | ~289,000 ops/s |
| Pure reads (linearizable GET) | ~1,380,000 ops/s |

3-node cluster, 512 connections pipelined 16 deep, 400k keys, every number zero-error under full Raft majority replication. Each write is durable on a quorum before it's acknowledged — a guarantee an async-replica Redis setup cannot make at any throughput.

The numbers above say nothing about latency, which holds up too. One connection sending one command at a time and waiting for each answer gets a linearizable GET back in 0.017 ms and an acknowledged SET back in 0.16 ms, p50. Group commit has no timer in it: a batch commits with whatever is queued the moment it is formed, so a lone write doesn't wait for one. Under load, latency is concurrency divided by throughput, the same as anywhere else: 32 connections each waiting for their answer get a GET back in 0.16 ms at p50 and 128 connections in 0.59 ms, next to 0.14 ms and 0.60 ms from redis-server on the same machine.

Expiry at scale is not a problem here either: 100,000 keys expiring in the same second are reclaimed through a hierarchical timing wheel that finds due keys in O(1) amortized time, one Raft log entry per thousand timers — no keyspace scanning, no latency spikes, and no entry per key.

## Quick start

```bash
cargo build --release
./target/release/alias-cache-cli --node-id 1
```

Another terminal:

```bash
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
```

Any Redis client works — alias-cache speaks RESP2 and RESP3.

Three-node cluster with automatic failover:

```bash
for i in 1 2 3; do
  peers=""
  for j in 1 2 3; do
    peers="$peers --peer $j=127.0.0.1:1637$j/127.0.0.1:637$j"
  done
  extra=""
  [ "$i" = "1" ] && extra="--bootstrap"
  ./target/release/alias-cache-cli --node-id $i \
    --client-addr 127.0.0.1:637$i --raft-addr 127.0.0.1:1637$i \
    --data-dir data/node-$i --snapshot-policy 65536 $peers $extra &
done
```

Writes to any node are forwarded to the leader and committed by majority. Reads from any node are linearizable. Kill the leader — the survivors elect a new one in under a second and keep serving. `SENTINEL GET-MASTER-ADDR-BY-NAME` discovers the current leader, so Sentinel-based clients work out of the box.

Or with Docker:

```bash
docker compose up --build --detach
```

## What you get

- **Durability that survives failover** — every acknowledged write is on a Raft quorum. Leader death, network partitions, node restarts: nothing acknowledged is lost.
- **Linearizable reads at scale** — lease-based reads come straight from the leader's state machine at ~1,380,000 GETs/s, falling back to ReadIndex with fail-closed semantics under partitions.
- **Full RESP2/RESP3 protocol** — pipelines, inline commands, `HELLO` negotiation. Standard Redis clients connect without modification.
- **Rich data types** — Strings with the full SET option matrix, Hash, List, Set, Sorted Set, Bitmap (including BITOP), Streams, and Bloom filters with deterministic cross-replica hashing. Sets and hashes are insertion-ordered arrays with an O(1) side index: SPOP/SRANDMEMBER/HRANDFIELD sample at O(1), and the sampling seed rides in the Raft entry, so every replica pops the same members without replicating the choice.
- **Transactions without races** — MULTI/EXEC with WATCH optimistic locking; the CAS check and the writes commit in the same log entry, so there is no check-then-write window on any replica.
- **Lua scripting** — EVAL/EVALSHA/SCRIPT, inside MULTI too. A script runs on the leader against a private view of the state, so it reads what it wrote. What its commands did goes into the log as one transaction of concrete operations, so a random pop replays the same on every replica. A script asked of a follower is run by the leader, with its source attached. Sandboxed interpreter, memory cap, instruction budget, SCRIPT KILL.
- **TTL done right** — a hierarchical timing wheel tracks every TTL'd key with O(1) amortized discovery; a mass expiration is reclaimed a thousand keys at a time, in back-to-back log entries, and WAL fsync stays flat at ~0.3ms even as the log grows to gigabytes.
- **Fast crash recovery** — incremental snapshots (base + delta segments) bring a restarted node back in seconds, not minutes.
- **Security & operations** — password auth, client TLS, a cluster secret peers prove to each other before any raft traffic (the password unless `--cluster-secret` is set), mTLS to encrypt it as well, max-memory and max-connection limits, five-section `INFO`, Sentinel-style discovery.
- **No write done twice behind your back** — a write that a node forwards or resends carries a request ID the state machine deduplicates. When a leader change leaves the outcome unknown the client is told exactly that, never `MOVED`: whether to send it again is the caller's to decide.
- **Pub/Sub across the cluster** — channels, patterns and shard channels. A message reaches a subscriber once whichever node it was published on: each node keeps an ordered queue per peer and hands a whole burst over in a single round trip. None of it goes through the log, so a publish is answered at once.

## How it stays fast

- **TiKV raft-engine as the WAL** — segmented log with group-commit fsync; write throughput doesn't decay as the log grows, and once the log passes 256 MB the files behind a snapshot are deleted, so a node's disk use doesn't grow with its age.
- **Pipelined replication** — each replication stream is one persistent connection with bounded in-flight AppendEntries and in-order streaming responses, instead of the default send-one-wait-one round trips. The other RPCs between nodes go over kept connections as well, each with its length prefix and its payload in a single write.
- **Group commit without a timer** — the leader merges every connection's pipeline into batched commits, and a batch goes the moment it is formed, with whatever is queued: a lone SET isn't held for a timer, and a burst isn't held for company.
- **Reads where the data is** — a read takes the state lock on its own connection's task, sixty-four reads to a taking of it, instead of queueing on the state machine's worker behind every apply. A read that has to wait for a committed entry to be applied stands in a queue keyed by log index and is woken by that entry alone.
- **Timing wheel expiry** — see above. Mass TTL churn costs one consensus entry per thousand keys, not one per key.
- **Snapshots off the hot path** — a build is one small delta append beside a durable base, and the blob is put together only when a node really needs it, which is rare. When the deltas outgrow their bounds the base is rebuilt from the files alone: no lock on the live state, and nothing for a read or a write to wait for.

## Verify it yourself

```bash
cargo test --workspace --locked      # 353 tests, including OpenRaft's full storage contract suite
cargo build --release
python3 scripts/smoke_cluster.py     # real 3-node failover: kill the leader, watch recovery
python3 scripts/lincheck.py run --fault-every 2   # clients under kills, freezes and restarts, every call checked
python3 scripts/soak.py --minutes 30              # reads, writes and TTL renewals, one node restarted every 5 minutes
# Four load generators, 128 connections each, streamed without waiting for replies.
# The table above is their throughput summed: one generator on its own runs out of
# steam before the cluster does.
for i in 1 2 3 4; do
  ./target/release/alias-cache-benchmark \
    --address 127.0.0.1:9401 --mode pwrite \
    --clients 128 --pipeline 16 --key-space 400000 \
    --value-size 16 --time 30 --write-percent 50 &
done
wait
```

Every number in this README comes from that benchmark tool, on the cluster sizes and conditions stated, with the three nodes and the four generators sharing one 10-core Apple M4. Run it on your own hardware.

## Design notes

[docs/design-highlights.md](docs/design-highlights.md) goes through the hard parts (in Chinese), [docs/known-issues.md](docs/known-issues.md) through what is wrong or missing.

## Building

Rust 1.88 (edition 2024). `cargo build --release --locked` for a reproducible build. Linux, macOS, and Windows CI matrices; Docker images via `Dockerfile` and `docker-compose.yml`.

## License

Apache-2.0
