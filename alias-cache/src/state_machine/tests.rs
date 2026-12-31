//! Tests of the state machine: every command, and what it does to every other.

use super::bloom::*;
use super::scan::*;
use super::*;

fn command(parts: &[&[u8]]) -> Request {
    Request::Command(
        parts
            .iter()
            .map(|part| Bytes::copy_from_slice(part))
            .collect(),
    )
}

/// States the probe walks: every key type at `k`, so each command
/// also hits its wrong-type, empty and overflow branches.
fn probe_seed(seed: usize) -> StateMachine {
    let mut state = StateMachine::default();
    let k: &[u8] = b"k";
    let k2: &[u8] = b"k2";
    match seed {
        1 => {
            let _ = state.execute_request(command(&[b"SET", k, b"1"]));
            let _ = state.execute_request(command(&[b"SET", k2, b"abc"]));
        }
        2 => {
            let _ = state.execute_request(command(&[b"RPUSH", k, b"a", b"b", b"c"]));
            let _ = state.execute_request(command(&[b"RPUSH", k2, b"a"]));
        }
        3 => {
            let _ = state.execute_request(command(&[b"SADD", k, b"a", b"b", b"c", b"d"]));
            let _ = state.execute_request(command(&[b"SADD", k2, b"a"]));
        }
        4 => {
            let _ = state.execute_request(command(&[b"HSET", k, b"a", b"1", b"b", b"2"]));
            let _ = state.execute_request(command(&[b"HSET", k2, b"a", b"1"]));
        }
        5 => {
            let _ = state.execute_request(command(&[b"ZADD", k, b"1", b"a", b"2", b"b"]));
            let _ = state.execute_request(command(&[b"ZADD", k2, b"1", b"a"]));
        }
        6 => {
            let _ = state.execute_request(command(&[b"XADD", k, b"1-0", b"f", b"v"]));
            let _ = state.execute_request(command(&[b"XADD", k2, b"1-0", b"f", b"v"]));
        }
        7 => {
            let _ = state.execute_request(command(&[b"BF.ADD", k, b"a"]));
            let _ = state.execute_request(command(&[b"BF.ADD", k2, b"a"]));
        }
        8 => {
            let _ = state.execute_request(command(&[b"SET", k, b"\xff\x0f\x00"]));
            let _ = state.execute_request(command(&[b"SET", k2, b"\x80"]));
        }
        9 => {
            let _ = state.execute_request(command(&[b"SET", k, b"9223372036854775807"]));
            let _ = state.execute_request(command(&[b"SET", k2, b"-9223372036854775808"]));
        }
        // A lex set: every score equal, so BYLEX takes the tree range.
        10 => {
            let _ =
                state.execute_request(command(&[b"ZADD", k, b"0", b"a", b"0", b"b", b"0", b"c"]));
            let _ = state.execute_request(command(&[b"ZADD", k2, b"0", b"a"]));
        }
        _ => {}
    }
    state
}

/// Invocations the generic probes do not reach; each must prepare into
/// an operation.
const WRITE_PROBES: &[&[&[u8]]] = &[
    &[b"BF.RESERVE", b"probe-bloom", b"0.01", b"100"],
    &[b"BF.MADD", b"probe-bloom", b"x"],
    &[b"BF.INSERT", b"probe-bloom", b"ITEMS", b"x"],
    &[b"BF.LOADCHUNK", b"probe-bloom", b"1", b"x"],
    &[b"ZPOPMIN", b"probe-zset"],
    &[b"SUNIONSTORE", b"probe-out", b"probe-set"],
    &[b"BITOP", b"AND", b"probe-dest", b"probe-a", b"probe-b"],
    &[b"LREM", b"probe-list", b"1", b"a"],
    &[b"XTRIM", b"probe-stream", b"MAXLEN", b"1"],
    &[b"PERSIST", b"probe-ttl"],
];

#[test]
fn no_client_input_can_panic_the_state_machine() {
    const TOKENS: &[&[u8]] = &[
        b"k",
        b"0",
        b"1",
        b"-1",
        b"2",
        b"9223372036854775807",
        b"-9223372036854775808",
        b"18446744073709551615",
        b"1.5",
        b"a",
        b"*",
        b"-",
        b"+",
        b"EX",
        b"PX",
        b"GET",
        b"COUNT",
        b"WITHSCORES",
        b"MATCH",
        b"LIMIT",
        b"NX",
        b"0-0",
        b"k2",
        b"1-1",
        b"MAXLEN",
        b"BYSCORE",
        b"[b",
        b"[a",
        b"BYLEX",
        b"(a",
        b"REV",
    ];
    // The hook is the whole process's and the tests run side by side:
    // only a panic caught on this thread is kept quiet, never another
    // test's, whose failure would then be reported with nothing said.
    let here = std::thread::current().id();
    let previous_hook = std::sync::Arc::new(std::panic::take_hook());
    let others = std::sync::Arc::clone(&previous_hook);
    std::panic::set_hook(Box::new(move |info| {
        if std::thread::current().id() != here {
            others(info);
        }
    }));
    let mut panics = Vec::new();
    let mut produced_writes = std::collections::BTreeSet::new();
    for seed in 0..11 {
        for (name, ..) in COMMANDS {
            for argc in 0..=8_usize {
                for offset in 0..TOKENS.len() {
                    let mut state = probe_seed(seed);
                    let mut arguments = vec![Bytes::from_static(name)];
                    if argc >= 2 {
                        // The typed seed key always lands in the key slot.
                        arguments.push(Bytes::from_static(b"k"));
                    }
                    for index in 2..argc {
                        arguments.push(Bytes::from_static(TOKENS[(offset + index) % TOKENS.len()]));
                    }
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        match state.prepare_request_inner(Request::Command(arguments)) {
                            Ok((Some(operation), _)) => {
                                produced_writes.insert(String::from_utf8_lossy(name).into_owned());
                                state.apply(operation)
                            }
                            Ok((None, frame)) => ApplyResult::Response(frame),
                            Err(_) => ApplyResult::NoResponse,
                        }
                    }));
                    if outcome.is_err() {
                        panics.push(format!(
                            "{} seed={seed} argc={argc} offset={offset}",
                            String::from_utf8_lossy(name)
                        ));
                    }
                }
            }
        }
    }
    std::panic::set_hook(Box::new(move |info| previous_hook(info)));
    assert!(panics.is_empty(), "client input that panics: {panics:#?}");

    // Routing follows the table's write flag, so the flag must match
    // what the dispatcher really does: anything that prepares into an
    // operation is a write, and every write must be reachable.
    for probe in WRITE_PROBES {
        let mut state = probe_seed(0);
        let _ = state.execute_request(command(&[b"SET", b"probe-a", b"\xff"]));
        let _ = state.execute_request(command(&[b"SET", b"probe-b", b"\x0f"]));
        let _ = state.execute_request(command(&[b"RPUSH", b"probe-list", b"a", b"b"]));
        let _ = state.execute_request(command(&[b"XADD", b"probe-stream", b"1-0", b"f", b"v"]));
        let _ = state.execute_request(command(&[b"SET", b"probe-ttl", b"v", b"EX", b"100"]));
        let _ = state.execute_request(command(&[b"ZADD", b"probe-zset", b"1", b"a"]));
        let _ = state.execute_request(command(&[b"SADD", b"probe-set", b"a"]));
        let (operation, _) = state
            .prepare_request_inner(command(probe))
            .unwrap_or_else(|error| {
                panic!(
                    "{} must prepare: {error}",
                    String::from_utf8_lossy(probe[0])
                )
            });
        assert!(
            operation.is_some(),
            "{} must produce an operation",
            String::from_utf8_lossy(probe[0])
        );
        produced_writes.insert(String::from_utf8_lossy(probe[0]).into_owned());
    }
    let table_writes: std::collections::BTreeSet<String> = COMMANDS
        .iter()
        .filter(|(_, _, _, write)| *write)
        .map(|(name, ..)| String::from_utf8_lossy(name).into_owned())
        .collect();
    assert_eq!(
        produced_writes
            .difference(&table_writes)
            .collect::<Vec<_>>(),
        Vec::<&String>::new(),
        "commands that write but are not flagged as writes"
    );
    assert_eq!(
        table_writes
            .difference(&produced_writes)
            .collect::<Vec<_>>(),
        Vec::<&String>::new(),
        "flagged writes that never produced an operation"
    );

    let mut names: Vec<String> = COMMANDS
        .iter()
        .map(|(name, ..)| String::from_utf8_lossy(name).into_owned())
        .collect();
    names.sort();
    names.dedup();
    assert_eq!(names.len(), COMMANDS.len(), "duplicate command rows");
    assert!(
        COMMANDS.iter().all(|(name, min, max, _)| {
            name.iter()
                .all(|byte| byte.is_ascii_uppercase() || *byte == b'.')
                && min <= max
                && *min >= 1
        }),
        "command rows must be uppercase with a sane arity range"
    );
}

#[test]
fn set_and_get_are_replayable() {
    let mut first = StateMachine::default();
    let (operation, response) = first
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    assert_eq!(response, Frame::simple_string("OK"));
    let operation = operation.unwrap();

    let mut second = StateMachine::default();
    assert_eq!(
        second.apply(operation.clone()),
        ApplyResult::Response(Frame::simple_string("OK"))
    );
    assert_eq!(
        first.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        second
            .execute_request(command(&[b"GET", b"key"]))
            .unwrap()
            .1
    );
}

#[test]
fn mget_preserves_input_order_and_missing_values() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"a", b"one"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"MGET", b"missing", b"a"]))
            .unwrap()
            .1,
        Frame::Array(vec![Frame::Null, Frame::bulk_string("one")])
    );
}

#[test]
fn exists_counts_duplicates_and_del_removes_each_key_once() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"a", b"one"]))
        .unwrap();
    // Redis reports one per argument, duplicates included.
    assert_eq!(
        state
            .execute_request(command(&[b"EXISTS", b"a", b"a", b"missing"]))
            .unwrap()
            .1,
        Frame::Integer(2)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"DEL", b"a", b"a"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
}

#[test]
fn classification_matches_actual_mutation_for_every_command() {
    // Every documented command must be classified, and the classification
    // must agree with what executing it does: classified writes mutate,
    // classified reads do not. This guards the pipeline read-after-write
    // barrier against dispatch drift.
    let commands: Vec<Vec<Vec<u8>>> = vec![
        vec![b"GET".to_vec(), b"key".to_vec()],
        vec![b"SET".to_vec(), b"key".to_vec(), b"value".to_vec()],
        vec![b"DEL".to_vec(), b"key".to_vec()],
        vec![b"EXISTS".to_vec(), b"key".to_vec()],
        vec![b"MGET".to_vec(), b"key".to_vec()],
        vec![b"MSET".to_vec(), b"key".to_vec(), b"value".to_vec()],
        vec![b"INCRBY".to_vec(), b"num".to_vec(), b"1".to_vec()],
        vec![
            b"HINCRBY".to_vec(),
            b"h".to_vec(),
            b"counter".to_vec(),
            b"3".to_vec(),
        ],
        vec![
            b"HSET".to_vec(),
            b"h".to_vec(),
            b"f".to_vec(),
            b"v".to_vec(),
        ],
        vec![
            b"HMSET".to_vec(),
            b"h".to_vec(),
            b"f".to_vec(),
            b"v".to_vec(),
        ],
        vec![
            b"HSETNX".to_vec(),
            b"h".to_vec(),
            b"fresh".to_vec(),
            b"v".to_vec(),
        ],
        vec![b"HDEL".to_vec(), b"h".to_vec(), b"f".to_vec()],
        vec![b"HGET".to_vec(), b"h".to_vec(), b"f".to_vec()],
        vec![b"HMGET".to_vec(), b"h".to_vec(), b"f".to_vec()],
        vec![b"HGETALL".to_vec(), b"h".to_vec()],
        vec![b"HKEYS".to_vec(), b"h".to_vec()],
        vec![b"HVALS".to_vec(), b"h".to_vec()],
        vec![b"HLEN".to_vec(), b"h".to_vec()],
        vec![b"HEXISTS".to_vec(), b"h".to_vec(), b"f".to_vec()],
        vec![b"LPUSH".to_vec(), b"l".to_vec(), b"v".to_vec()],
        vec![b"RPUSH".to_vec(), b"l".to_vec(), b"v".to_vec()],
        vec![b"LPOP".to_vec(), b"l".to_vec()],
        vec![b"RPOP".to_vec(), b"l".to_vec()],
        vec![b"LINDEX".to_vec(), b"l".to_vec(), b"0".to_vec()],
        vec![
            b"LRANGE".to_vec(),
            b"l".to_vec(),
            b"0".to_vec(),
            b"0".to_vec(),
        ],
        vec![b"LLEN".to_vec(), b"l".to_vec()],
        vec![
            b"LREM".to_vec(),
            b"l".to_vec(),
            b"1".to_vec(),
            b"v".to_vec(),
        ],
        vec![
            b"LSET".to_vec(),
            b"l".to_vec(),
            b"0".to_vec(),
            b"v".to_vec(),
        ],
        vec![
            b"LTRIM".to_vec(),
            b"l".to_vec(),
            b"0".to_vec(),
            b"0".to_vec(),
        ],
        vec![b"SADD".to_vec(), b"s".to_vec(), b"m".to_vec()],
        vec![b"SREM".to_vec(), b"s".to_vec(), b"v".to_vec()],
        vec![b"SMEMBERS".to_vec(), b"s".to_vec()],
        vec![b"SISMEMBER".to_vec(), b"s".to_vec(), b"m".to_vec()],
        vec![b"SCARD".to_vec(), b"s".to_vec()],
        vec![b"SDIFF".to_vec(), b"a".to_vec(), b"b".to_vec()],
        vec![b"SINTER".to_vec(), b"a".to_vec(), b"b".to_vec()],
        vec![b"SUNION".to_vec(), b"a".to_vec(), b"b".to_vec()],
        vec![
            b"ZADD".to_vec(),
            b"z".to_vec(),
            b"1".to_vec(),
            b"m".to_vec(),
        ],
        vec![b"ZREM".to_vec(), b"z".to_vec(), b"v".to_vec()],
        vec![
            b"ZINCRBY".to_vec(),
            b"z".to_vec(),
            b"5".to_vec(),
            b"m".to_vec(),
        ],
        vec![b"ZSCORE".to_vec(), b"z".to_vec(), b"m".to_vec()],
        vec![b"ZCARD".to_vec(), b"z".to_vec()],
        vec![
            b"ZRANGE".to_vec(),
            b"z".to_vec(),
            b"0".to_vec(),
            b"0".to_vec(),
        ],
        vec![
            b"ZREVRANGE".to_vec(),
            b"z".to_vec(),
            b"0".to_vec(),
            b"0".to_vec(),
        ],
        vec![b"ZRANK".to_vec(), b"z".to_vec(), b"m".to_vec()],
        vec![b"ZREVRANK".to_vec(), b"z".to_vec(), b"m".to_vec()],
        vec![b"TYPE".to_vec(), b"key".to_vec()],
        vec![b"DBSIZE".to_vec()],
        vec![b"EXPIRE".to_vec(), b"key".to_vec(), b"10".to_vec()],
        vec![b"PEXPIRE".to_vec(), b"key".to_vec(), b"10".to_vec()],
        vec![b"TTL".to_vec(), b"key".to_vec()],
        vec![b"PTTL".to_vec(), b"key".to_vec()],
        vec![b"PERSIST".to_vec(), b"key".to_vec()],
    ];

    for arguments in commands {
        let command = arguments[0].clone();
        // Seed one key of every shape so conditional writes such as DEL
        // and EXPIRE always have a target and produce an operation.
        let mut state = StateMachine::default();
        let seeds: [&[&[u8]]; 6] = [
            &[
                &b"SET"[..],
                &b"key"[..],
                &b"v"[..],
                &b"PX"[..],
                &b"5000"[..],
            ],
            &[&b"SET"[..], &b"num"[..], &b"0"[..]],
            &[&b"HSET"[..], &b"h"[..], &b"f"[..], &b"v"[..]],
            &[&b"LPUSH"[..], &b"l"[..], &b"v"[..]],
            &[&b"SADD"[..], &b"s"[..], &b"v"[..]],
            &[&b"ZADD"[..], &b"z"[..], &b"1"[..], &b"v"[..]],
        ];
        for seed in seeds {
            state
                .execute_request(Request::Command(
                    seed.iter().map(|&part| Bytes::from_static(part)).collect(),
                ))
                .expect("seed command must apply");
        }
        let classified_write = is_replicated_write(&command);
        let mut mutated = false;
        if let Ok((operation, _)) = state.execute_request(Request::Command(
            arguments
                .iter()
                .map(|part| Bytes::copy_from_slice(part))
                .collect(),
        )) {
            mutated = operation.is_some();
        }
        assert_eq!(
            classified_write, mutated,
            "command {command:?} classification disagrees with execution"
        );
    }
}

#[test]
fn mset_rejects_odd_pairs_without_mutation() {
    let mut state = StateMachine::default();
    assert!(
        state
            .execute_request(command(&[b"MSET", b"a", b"one", b"b"]))
            .is_err()
    );
    assert_eq!(state.snapshot().len(), 0);
}

#[test]
fn incrby_creates_counts_from_zero_and_keeps_ttl() {
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .execute_request(command(&[b"INCRBY", b"hits", b"5"]))
            .unwrap()
            .1,
        Frame::Integer(5)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"INCRBY", b"hits", b"-2"]))
            .unwrap()
            .1,
        Frame::Integer(3)
    );
    // A prepared operation replays to the same result on a fresh replica.
    let (operation, response) = state
        .prepare_request(command(&[b"INCRBY", b"hits", b"1"]))
        .unwrap();
    let mut replay = StateMachine::default();
    replay.apply(Operation::Set {
        key: Bytes::from_static(b"hits"),
        value: Bytes::from_static(b"3"),
    });
    assert_eq!(
        replay.apply(operation.expect("INCRBY must replicate")),
        ApplyResult::Response(response.clone())
    );
    assert_eq!(response, Frame::Integer(4));

    // INCRBY must not reset an existing TTL.
    state
        .execute_request(command(&[b"SET", b"counter", b"10", b"PX", b"5000"]))
        .unwrap();
    state
        .execute_request(command(&[b"INCRBY", b"counter", b"5"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"counter"]))
            .unwrap()
            .1,
        Frame::Integer(5000)
    );
}

#[test]
fn counters_read_integers_the_way_redis_does() {
    let mut state = StateMachine::default();
    let int = Frame::Integer;
    let bulk = Frame::bulk_string;
    let not_integer = "ERR value is not an integer or out of range";
    let overflow = "ERR increment or decrement would overflow";
    assert_eq!(committed(&mut state, &[b"INCR", b"k"]), int(1));
    assert_eq!(committed(&mut state, &[b"INCRBY", b"k", b"41"]), int(42));
    assert_eq!(committed(&mut state, &[b"DECR", b"k"]), int(41));
    assert_eq!(committed(&mut state, &[b"DECRBY", b"k", b"40"]), int(1));
    assert_eq!(committed(&mut state, &[b"GET", b"k"]), bulk("1"));

    // A value is a number only in the one spelling Redis writes them.
    let spellings: &[&[u8]] = &[
        b"01",
        b"+5",
        b"-0",
        b" 5",
        b"5 ",
        b"",
        b"9223372036854775808",
        b"0x10",
        b"1.0",
    ];
    let counters: &[&[&[u8]]] = &[
        &[b"INCR", b"s"],
        &[b"DECR", b"s"],
        &[b"INCRBY", b"s", b"1"],
        &[b"DECRBY", b"s", b"1"],
    ];
    for stored in spellings {
        committed(&mut state, &[b"SET", b"s", stored]);
        for parts in counters {
            assert_eq!(
                committed_error(&mut state, parts),
                not_integer,
                "{stored:?}"
            );
        }
        assert_eq!(
            committed(&mut state, &[b"GET", b"s"]),
            Frame::BulkString(Bytes::copy_from_slice(stored))
        );
    }
    // The step is read just as strictly, on every side.
    let steps: &[&[u8]] = &[
        b"+1",
        b"01",
        b"-0",
        b"1.5",
        b"",
        b"9223372036854775808",
        b"-9223372036854775809",
    ];
    for step in steps {
        let commands: &[&[&[u8]]] = &[&[b"INCRBY", b"k", step], &[b"DECRBY", b"k", step]];
        for parts in commands {
            assert_eq!(committed_error(&mut state, parts), not_integer, "{step:?}");
        }
    }
    assert_eq!(committed(&mut state, &[b"GET", b"k"]), bulk("1"));

    // The ends of the range are an error of their own, and the smallest
    // number cannot be subtracted.
    committed(&mut state, &[b"SET", b"max", b"9223372036854775807"]);
    committed(&mut state, &[b"SET", b"min", b"-9223372036854775808"]);
    let too_far: &[&[&[u8]]] = &[
        &[b"INCR", b"max"],
        &[b"DECR", b"min"],
        &[b"INCRBY", b"min", b"-1"],
        &[b"DECRBY", b"max", b"-1"],
        &[b"DECRBY", b"k", b"-9223372036854775808"],
        &[b"INCRBY", b"min", b"-9223372036854775808"],
    ];
    for parts in too_far {
        assert_eq!(committed_error(&mut state, parts), overflow, "{parts:?}");
    }
    // Nothing moved on a failed step, and the wide steps that fit do go.
    assert_eq!(
        committed(&mut state, &[b"GET", b"max"]),
        bulk("9223372036854775807")
    );
    assert_eq!(
        committed(&mut state, &[b"GET", b"min"]),
        bulk("-9223372036854775808")
    );
    assert_eq!(
        committed(&mut state, &[b"DECRBY", b"min", b"-9223372036854775807"]),
        int(-1)
    );
    // A counter keeps its TTL.
    committed(&mut state, &[b"SET", b"ttl", b"1", b"EX", b"100"]);
    assert_eq!(committed(&mut state, &[b"INCR", b"ttl"]), int(2));
    assert_eq!(committed(&mut state, &[b"TTL", b"ttl"]), int(100));
    // Only string keys count.
    committed(&mut state, &[b"HSET", b"hash", b"f", b"v"]);
    let not_counters: &[&[&[u8]]] = &[&[b"INCRBY", b"hash", b"1"], &[b"DECR", b"hash"]];
    for parts in not_counters {
        assert_eq!(committed_error(&mut state, parts), WRONG_TYPE, "{parts:?}");
    }
    let invalid: &[(&[&[u8]], &str)] = &[
        (
            &[b"INCR", b"k", b"1"],
            "ERR wrong number of arguments for 'incr' command",
        ),
        (
            &[b"INCRBY", b"k"],
            "ERR wrong number of arguments for 'incrby' command",
        ),
        (
            &[b"DECRBY", b"k"],
            "ERR wrong number of arguments for 'decrby' command",
        ),
        (
            &[b"DECR"],
            "ERR wrong number of arguments for 'decr' command",
        ),
    ];
    for (parts, expected) in invalid {
        assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
    }
    // A replica applying the same step answers the same.
    let (operation, _) = state
        .prepare_request(command(&[b"INCRBY", b"k", b"7"]))
        .unwrap();
    let mut replica = state.clone();
    assert_eq!(
        replica.apply(operation.expect("INCRBY replicates")),
        ApplyResult::Response(int(8))
    );
}

#[test]
fn hincrby_reads_both_numbers_the_way_redis_does() {
    let mut state = StateMachine::default();
    let int = Frame::Integer;
    let not_integer = "ERR value is not an integer or out of range";
    let hash_value = "ERR hash value is not an integer";
    let overflow = "ERR increment or decrement would overflow";
    assert_eq!(
        committed(&mut state, &[b"HINCRBY", b"h", b"f", b"5"]),
        int(5)
    );
    assert_eq!(
        committed(
            &mut state,
            &[b"HINCRBY", b"h", b"f", b"-9223372036854775808"]
        ),
        int(-9223372036854775803)
    );
    assert_eq!(
        committed(&mut state, &[b"HGET", b"h", b"f"]),
        Frame::bulk_string("-9223372036854775803")
    );
    // The step is any integer argument.
    let steps: &[&[u8]] = &[b"+1", b"01", b"x", b"9223372036854775808"];
    for step in steps {
        assert_eq!(
            committed_error(&mut state, &[b"HINCRBY", b"h", b"new", step]),
            not_integer,
            "{step:?}"
        );
    }
    assert_eq!(committed(&mut state, &[b"HLEN", b"h"]), int(1));
    // The field must hold a number in the one spelling Redis writes.
    let stored_values: &[&[u8]] = &[b"01", b"+5", b"-0", b"abc"];
    for stored in stored_values {
        committed(&mut state, &[b"HSET", b"h", b"t", stored]);
        assert_eq!(
            committed_error(&mut state, &[b"HINCRBY", b"h", b"t", b"1"]),
            hash_value,
            "{stored:?}"
        );
    }
    committed(&mut state, &[b"HSET", b"h", b"n", b"9223372036854775807"]);
    assert_eq!(
        committed_error(&mut state, &[b"HINCRBY", b"h", b"n", b"1"]),
        overflow
    );
    assert_eq!(
        committed(&mut state, &[b"HGET", b"h", b"n"]),
        Frame::bulk_string("9223372036854775807")
    );
    committed(&mut state, &[b"SET", b"s", b"v"]);
    assert_eq!(
        committed_error(&mut state, &[b"HINCRBY", b"s", b"f", b"1"]),
        WRONG_TYPE
    );
    assert_eq!(
        committed_error(&mut state, &[b"HINCRBY", b"h", b"f"]),
        "ERR wrong number of arguments for 'hincrby' command"
    );

    // The same checks hold at apply, on the field as it is by then.
    committed(&mut state, &[b"HSET", b"h", b"t", b"1"]);
    committed(&mut state, &[b"HSET", b"h", b"n", b"9223372036854775806"]);
    let (later_text, _) = state
        .prepare_request(command(&[b"HINCRBY", b"h", b"t", b"1"]))
        .unwrap();
    let (later_full, _) = state
        .prepare_request(command(&[b"HINCRBY", b"h", b"n", b"1"]))
        .unwrap();
    committed(&mut state, &[b"HSET", b"h", b"t", b"text"]);
    committed(&mut state, &[b"HSET", b"h", b"n", b"9223372036854775807"]);
    assert_eq!(
        state.apply(later_text.expect("it replicated")),
        ApplyResult::Response(Frame::error(hash_value))
    );
    assert_eq!(
        state.apply(later_full.expect("it replicated")),
        ApplyResult::Response(Frame::error(overflow))
    );
    assert_eq!(
        committed(&mut state, &[b"HGET", b"h", b"t"]),
        Frame::bulk_string("text")
    );
}

#[test]
fn hincrby_counts_from_zero_replays_and_rejects_bad_values() {
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .execute_request(command(&[b"HINCRBY", b"h", b"hits", b"5"]))
            .unwrap()
            .1,
        Frame::Integer(5)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HINCRBY", b"h", b"hits", b"-2"]))
            .unwrap()
            .1,
        Frame::Integer(3)
    );
    // HINCRBY must not reset the key TTL.
    state
        .execute_request(command(&[b"HSET", b"ttl", b"f", b"10"]))
        .unwrap();
    state
        .execute_request(command(&[b"PEXPIRE", b"ttl", b"4000"]))
        .unwrap();
    state
        .execute_request(command(&[b"HINCRBY", b"ttl", b"f", b"1"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"ttl"]))
            .unwrap()
            .1,
        Frame::Integer(4000)
    );

    // A prepared operation replays to the same result on a fresh replica.
    let (operation, response) = state
        .prepare_request(command(&[b"HINCRBY", b"h", b"hits", b"1"]))
        .unwrap();
    let mut replay = StateMachine::default();
    replay
        .execute_request(command(&[b"HSET", b"h", b"hits", b"3"]))
        .unwrap();
    assert_eq!(
        replay.apply(operation.expect("HINCRBY must replicate")),
        ApplyResult::Response(response.clone())
    );
    assert_eq!(response, Frame::Integer(4));

    state
        .execute_request(command(&[b"HSET", b"h", b"text", b"abc"]))
        .unwrap();
    let not_integer = state
        .execute_request(command(&[b"HINCRBY", b"h", b"text", b"1"]))
        .unwrap_err()
        .to_string();
    assert!(not_integer.contains("not an integer"));
    state
        .execute_request(command(&[b"HINCRBY", b"h", b"big", b"9223372036854775807"]))
        .unwrap();
    let overflow = state
        .execute_request(command(&[b"HINCRBY", b"h", b"big", b"1"]))
        .unwrap_err()
        .to_string();
    assert!(overflow.contains("overflow"));
    state
        .execute_request(command(&[b"SET", b"str", b"x"]))
        .unwrap();
    let wrong_type = state
        .execute_request(command(&[b"HINCRBY", b"str", b"f", b"1"]))
        .unwrap_err()
        .to_string();
    assert!(wrong_type.contains("WRONGTYPE"));
}

#[test]
fn watch_expectations_abort_stale_transactions_in_apply() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"account", b"100"]))
        .unwrap();
    let watched = state.key_versions(&[Bytes::from_static(b"account")]);
    assert_eq!(watched, vec![(Bytes::from_static(b"account"), Some(1))]);

    // Build a transaction carrying the observed versions.
    let (operation, _) = state
        .prepare_transaction_with_id(
            &[
                command(&[b"SET", b"account", b"90"]),
                command(&[b"SET", b"audit", b"debit"]),
            ],
            1_000,
            None,
            watched,
        )
        .unwrap();

    // No concurrent write: the transaction commits.
    let result = state.apply(operation.clone());
    assert_eq!(
        result,
        ApplyResult::Response(Frame::Array(vec![
            Frame::simple_string("OK"),
            Frame::simple_string("OK"),
        ]))
    );

    // Another connection still holds the original watch (version 1);
    // the committed transaction bumped the live version to 2.
    let stale_watched = vec![(Bytes::from_static(b"account"), Some(1))];
    state
        .execute_request(command(&[b"SET", b"other", b"noise"]))
        .unwrap();
    let (stale, _) = state
        .prepare_transaction_with_id(
            &[command(&[b"SET", b"account", b"0"])],
            2_000,
            None,
            stale_watched,
        )
        .unwrap();
    assert_eq!(
        state.apply(stale),
        ApplyResult::Response(Frame::NullArray),
        "a stale watch must abort the transaction"
    );
    // The aborted transaction must not have touched the key.
    assert_eq!(
        state
            .execute_request(command(&[b"GET", b"account"]))
            .unwrap()
            .1,
        Frame::bulk_string("90")
    );

    // Watching a key that does not exist: version None aborts once the
    // key appears.
    let watched_missing = state.key_versions(&[Bytes::from_static(b"fresh")]);
    assert_eq!(watched_missing, vec![(Bytes::from_static(b"fresh"), None)]);
    let (pending, _) = state
        .prepare_transaction_with_id(
            &[command(&[b"SET", b"fresh", b"v"])],
            3_000,
            None,
            watched_missing,
        )
        .unwrap();
    state
        .execute_request(command(&[b"SET", b"fresh", b"interloper"]))
        .unwrap();
    assert_eq!(
        state.apply(pending),
        ApplyResult::Response(Frame::NullArray),
        "creation of a watched-missing key must abort"
    );
}

#[test]
fn max_memory_rejects_overshoot_and_recovers_after_delete() {
    let mut state = StateMachine::default();
    // "key"/"value" costs 3+5 = 8 bytes; the limit admits it but not a
    // large second write.
    state.set_max_memory(Some(16));
    state
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    assert_eq!(state.memory_usage(), 8);

    let oom = state
        .execute_request(command(&[b"SET", b"big", b"0123456789"]))
        .unwrap_err()
        .to_string();
    assert!(oom.contains("OOM"), "got: {oom}");
    assert_eq!(
        state.execute_request(command(&[b"GET", b"big"])).unwrap().1,
        Frame::Null,
        "rejected write must not have landed"
    );

    // In-place changes that shrink pass, and so does a rewrite that
    // stays under the cap: the gate looks at growth.
    state
        .execute_request(command(&[b"SET", b"key", b"v"]))
        .unwrap();
    assert_eq!(state.memory_usage(), 4);
    state
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    state
        .execute_request(command(&[b"SET", b"key", b"0123456789"]))
        .unwrap();
    assert_eq!(state.memory_usage(), 13);
    let oom = state
        .execute_request(command(&[b"SET", b"key", b"0123456789012345"]))
        .unwrap_err()
        .to_string();
    assert!(oom.contains("OOM"), "got: {oom}");

    // Deleting frees room again.
    state.execute_request(command(&[b"DEL", b"key"])).unwrap();
    assert_eq!(state.memory_usage(), 0);
    state
        .execute_request(command(&[b"SET", b"fresh", b"0123456789"]))
        .unwrap();
    assert_eq!(state.memory_usage(), 15);

    // Disabling the limit restores unrestricted writes.
    state.set_max_memory(None);
    state
        .execute_request(command(&[b"SET", b"key", b"0123456789"]))
        .unwrap();

    // The counter survives snapshot round-trips after recompute.
    let mut restored = state.clone();
    restored.recompute_memory();
    assert_eq!(restored.memory_usage(), state.memory_usage());
}

#[test]
fn memory_gate_charges_what_a_write_adds() {
    let mut state = StateMachine::default();
    let int = Frame::Integer;
    let oom = "OOM command not allowed when used memory > 'maxmemory'";
    state.set_max_memory(Some(30));
    committed(&mut state, &[b"SET", b"s", b"01234567890123456789"]);
    committed(&mut state, &[b"HSET", b"h", b"a", b"1", b"b", b"22"]);
    assert_eq!(state.memory_usage(), 27);
    // A new sorted set of one member is ten bytes: a key, a member, a
    // score.
    assert_eq!(
        committed_error(&mut state, &[b"ZADD", b"z", b"1", b"q"]),
        oom
    );
    // Removing nothing is free. It used to be charged like a write.
    assert_eq!(
        committed(&mut state, &[b"HDEL", b"h", b"bbbbbbbbbb"]),
        int(0)
    );
    committed(&mut state, &[b"SADD", b"t", b"m"]);
    assert_eq!(state.memory_usage(), 29);
    assert_eq!(
        committed(&mut state, &[b"SREM", b"t", b"zzzzzzzzzz"]),
        int(0)
    );
    // Rewrites are charged by what they add, not by their whole size.
    committed(&mut state, &[b"SET", b"s", b"01234567890123"]);
    assert_eq!(state.memory_usage(), 23);
    committed(&mut state, &[b"HSET", b"h", b"a", b"123456"]);
    assert_eq!(state.memory_usage(), 28);
    committed(&mut state, &[b"SET", b"c", b"5"]);
    assert_eq!(state.memory_usage(), 30);
    assert_eq!(committed(&mut state, &[b"INCR", b"c"]), int(6));
    // One more digit is one byte too many.
    assert_eq!(committed_error(&mut state, &[b"INCRBY", b"c", b"5"]), oom);
    // A key of another type is replaced, not added to.
    committed(&mut state, &[b"SET", b"h", b"x"]);
    assert_eq!(state.memory_usage(), 21);
    let mut recount = state.clone();
    recount.recompute_memory();
    assert_eq!(recount.memory_usage(), state.memory_usage());
}

/// Run a command the way the raft path does: prepare, then apply. The
/// reply is whatever apply said, for writes whose outcome only apply
/// knows, such as whether a filter already had an item.
fn commit(state: &mut StateMachine, parts: &[&[u8]]) -> std::result::Result<Frame, Frame> {
    let (operation, preview) = match state.prepare_request(command(parts)) {
        Ok(prepared) => prepared,
        Err(error) => return Err(crate::protocol::error_frame(error)),
    };
    match operation {
        None => Ok(preview),
        Some(operation) => match state.apply(operation) {
            ApplyResult::Response(response) => Ok(response),
            other => panic!("a client command must answer, got {other:?}"),
        },
    }
}

fn committed(state: &mut StateMachine, parts: &[&[u8]]) -> Frame {
    match commit(state, parts) {
        Ok(response) => response,
        Err(error) => error,
    }
}

/// The error a command answers with, whichever stage produced it.
fn committed_error(state: &mut StateMachine, parts: &[&[u8]]) -> String {
    let response = match commit(state, parts) {
        Ok(response) => response,
        Err(error) => error,
    };
    match response {
        Frame::Error(message) => String::from_utf8(message.to_vec()).unwrap(),
        other => panic!("expected an error, got {other:?}"),
    }
}

/// One BF.SCANDUMP step: the next iterator and the chunk.
fn scan_bloom(state: &mut StateMachine, key: &[u8], iterator: i64) -> (i64, Vec<u8>) {
    match committed(
        state,
        &[b"BF.SCANDUMP", key, iterator.to_string().as_bytes()],
    ) {
        Frame::Array(parts) => match &parts[..] {
            [Frame::Integer(next), Frame::BulkString(data)] => (*next, data.to_vec()),
            other => panic!("unexpected SCANDUMP reply {other:?}"),
        },
        other => panic!("unexpected SCANDUMP reply {other:?}"),
    }
}

/// `BF.INFO key FIELD`: the value alone for a RESP2 client, a map with
/// the one entry for a RESP3 one.
fn one(field: Frame, value: Frame) -> Frame {
    Frame::MapWithResp2 {
        pairs: vec![(field, value)],
        resp2: Resp2MapEncoding::Values,
    }
}

#[test]
fn bloom_filters_scale_and_answer_like_redisbloom() {
    let mut state = StateMachine::default();
    let int = Frame::Integer;
    let text = Frame::simple_string;
    let own_bytes =
        (std::mem::size_of::<ScalableBloom>() + std::mem::size_of::<BloomLayer>()) as i64;
    // The default filter holds 100 items. Its first layer is sized for
    // half the requested error rate, the rest paying for the layers to
    // come: 144 bytes and 8 hashes, RedisBloom's own layout.
    assert_eq!(committed(&mut state, &[b"BF.ADD", b"bf", b"alpha"]), int(1));
    assert_eq!(committed(&mut state, &[b"BF.ADD", b"bf", b"alpha"]), int(0));
    assert_eq!(
        committed(&mut state, &[b"BF.EXISTS", b"bf", b"alpha"]),
        int(1)
    );
    assert_eq!(
        committed(&mut state, &[b"BF.EXISTS", b"bf", b"omega"]),
        int(0)
    );
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"bf"]),
        Frame::Map(vec![
            (text("Capacity"), int(100)),
            (text("Size"), int(own_bytes + 144)),
            (text("Number of filters"), int(1)),
            (text("Number of items inserted"), int(1)),
            (text("Expansion rate"), int(2)),
        ])
    );
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"bf", b"CAPACITY"]),
        one(text("Capacity"), int(100))
    );
    assert_eq!(committed(&mut state, &[b"BF.CARD", b"bf"]), int(1));

    // A full layer stays behind and a larger one opens: at 100 items
    // the second layer opens, at 300 the third. A new item sometimes
    // hashes to bits that are all set, and the filter then takes it for
    // one it already has, as any bloom filter does. Whatever was added
    // is always found back.
    let layers_at = |items: u64| 1 + u64::from(items > 100) + u64::from(items > 300);
    let mut items = 1;
    for index in 0..300_u64 {
        let item = Bytes::from(format!("item-{index}"));
        if committed(&mut state, &[b"BF.ADD", b"bf", &item]) == int(1) {
            items += 1;
        }
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"bf", b"ITEMS"]),
            one(text("Number of items inserted"), int(items as i64)),
            "item {index}"
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"bf", b"FILTERS"]),
            one(text("Number of filters"), int(layers_at(items) as i64)),
            "item {index}"
        );
    }
    assert!(items >= 290, "only {items} of 301 items were added");
    for index in 0..300_u64 {
        let item = Bytes::from(format!("item-{index}"));
        assert_eq!(committed(&mut state, &[b"BF.EXISTS", b"bf", &item]), int(1));
    }
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"bf", b"CAPACITY"]),
        one(
            text("Capacity"),
            int([100, 300, 700][(layers_at(items) - 1) as usize])
        )
    );
    assert_eq!(
        committed(&mut state, &[b"BF.CARD", b"bf"]),
        int(items as i64)
    );
    // Past 300 items the third layer opens, wide enough for all three.
    for index in 0.. {
        let filters = one(text("Number of filters"), int(3));
        if committed(&mut state, &[b"BF.INFO", b"bf", b"FILTERS"]) == filters {
            break;
        }
        assert_ne!(index, 100, "the third layer never opened");
        let item = Bytes::from(format!("fill-{index}"));
        committed(&mut state, &[b"BF.ADD", b"bf", &item]);
    }
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"bf", b"CAPACITY"]),
        one(text("Capacity"), int(700))
    );
    // The counter followed every layer.
    let mut recount = state.clone();
    recount.recompute_memory();
    assert_eq!(recount.memory_usage(), state.memory_usage());
    // Layers at their design load misfire on unseen items well under
    // two percent of the time.
    let false_positives = (0..2_000_u64)
        .filter(|index| {
            let item = Bytes::from(format!("absent-{index}"));
            committed(&mut state, &[b"BF.EXISTS", b"bf", &item]) == int(1)
        })
        .count();
    assert!(
        false_positives < 40,
        "false-positive rate too high: {false_positives}/2000"
    );

    // Many items at once.
    assert_eq!(
        committed(&mut state, &[b"BF.MADD", b"m", b"a", b"b", b"a"]),
        Frame::Array(vec![int(1), int(1), int(0)])
    );
    assert_eq!(
        committed(&mut state, &[b"BF.MEXISTS", b"m", b"a", b"b", b"c"]),
        Frame::Array(vec![int(1), int(1), int(0)])
    );
    // A missing key is an empty filter to lookups.
    assert_eq!(
        committed(&mut state, &[b"BF.MEXISTS", b"missing", b"a", b"b"]),
        Frame::Array(vec![int(0), int(0)])
    );
    assert_eq!(
        committed(&mut state, &[b"BF.EXISTS", b"missing", b"a"]),
        int(0)
    );
    assert_eq!(committed(&mut state, &[b"BF.CARD", b"missing"]), int(0));
    assert_eq!(committed(&mut state, &[b"EXISTS", b"missing"]), int(0));

    // BF.INSERT shapes the filter it creates, or leaves a missing key
    // alone under NOCREATE.
    assert_eq!(
        committed(
            &mut state,
            &[
                b"BF.INSERT",
                b"ins",
                b"CAPACITY",
                b"1000",
                b"ERROR",
                b"0.001",
                b"ITEMS",
                b"a",
                b"b",
            ]
        ),
        Frame::Array(vec![int(1), int(1)])
    );
    assert_eq!(
        committed(
            &mut state,
            &[b"BF.INSERT", b"ins", b"NOCREATE", b"ITEMS", b"b", b"c"]
        ),
        Frame::Array(vec![int(0), int(1)])
    );
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"ins", b"CAPACITY"]),
        one(text("Capacity"), int(1000))
    );
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"ins", b"EXPANSION"]),
        one(text("Expansion rate"), int(2))
    );
    assert_eq!(
        committed_error(
            &mut state,
            &[b"BF.INSERT", b"missing", b"NOCREATE", b"ITEMS", b"x"]
        ),
        "ERR not found"
    );

    // A filter that cannot grow answers "full" for a new item, but
    // still recognizes one it already has.
    assert_eq!(
        committed(
            &mut state,
            &[b"BF.RESERVE", b"ns", b"0.01", b"10", b"NONSCALING"]
        ),
        text("OK")
    );
    for index in 0..10_u64 {
        let item = Bytes::from(format!("n{index}"));
        assert_eq!(committed(&mut state, &[b"BF.ADD", b"ns", &item]), int(1));
    }
    assert_eq!(committed(&mut state, &[b"BF.ADD", b"ns", b"n0"]), int(0));
    assert_eq!(
        committed_error(&mut state, &[b"BF.ADD", b"ns", b"extra"]),
        "ERR non scaling filter is full"
    );
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"ns", b"EXPANSION"]),
        one(text("Expansion rate"), Frame::Null)
    );
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"ns", b"SIZE"]),
        one(text("Size"), int(own_bytes + 16))
    );
    // EXPANSION 0 says the same thing.
    assert_eq!(
        committed(
            &mut state,
            &[b"BF.RESERVE", b"zero", b"0.01", b"10", b"EXPANSION", b"0"]
        ),
        text("OK")
    );
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"zero", b"EXPANSION"]),
        one(text("Expansion rate"), Frame::Null)
    );
    // A rate above the ceiling is sized as the ceiling.
    for (key, rate) in [(b"capped".as_slice(), "0.9"), (b"ceiling", "0.25")] {
        assert_eq!(
            committed(
                &mut state,
                &[b"BF.RESERVE", key, rate.as_bytes(), b"1000", b"NONSCALING"]
            ),
            text("OK")
        );
    }
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"capped", b"SIZE"]),
        committed(&mut state, &[b"BF.INFO", b"ceiling", b"SIZE"])
    );

    // Rejections, each with the text RedisBloom answers with.
    let out_of_range = "ERR error rate must be in the range (0.000000, 1.000000)";
    let not_enough = "ERR wrong number of arguments for 'bf.insert' command";
    let invalid: &[(&[&[u8]], &str)] = &[
        (
            &[b"BF.RESERVE", b"bad", b"abc", b"100"],
            "ERR bad error rate",
        ),
        (&[b"BF.RESERVE", b"bad", b"0", b"100"], out_of_range),
        (&[b"BF.RESERVE", b"bad", b"1", b"100"], out_of_range),
        (&[b"BF.RESERVE", b"bad", b"-0.01", b"100"], out_of_range),
        (
            &[b"BF.RESERVE", b"bad", b"nan", b"100"],
            "ERR bad error rate",
        ),
        (
            &[b"BF.RESERVE", b"bad", b"0.01", b"abc"],
            "ERR bad capacity",
        ),
        (
            &[b"BF.RESERVE", b"bad", b"0.01", b"0"],
            "ERR capacity must be in the range [1, 1073741824]",
        ),
        (
            &[b"BF.RESERVE", b"bad", b"0.01", b"1073741825"],
            "ERR capacity must be in the range [1, 1073741824]",
        ),
        (&[b"BF.RESERVE", b"bad", b"0.01", b"-1"], "ERR bad capacity"),
        (
            &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"EXPANSION", b"x"],
            "ERR bad expansion",
        ),
        (
            &[
                b"BF.RESERVE",
                b"bad",
                b"0.01",
                b"10",
                b"EXPANSION",
                b"40000",
            ],
            "ERR expansion must be in the range [0, 32768]",
        ),
        (
            &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"EXPANSION", b"-1"],
            "ERR bad expansion",
        ),
        (
            &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"EXPANSION"],
            "ERR no expansion",
        ),
        (
            &[
                b"BF.RESERVE",
                b"bad",
                b"0.01",
                b"10",
                b"EXPANSION",
                b"2",
                b"NONSCALING",
            ],
            "ERR Nonscaling filters cannot expand",
        ),
        (
            &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"FOO"],
            "ERR syntax error",
        ),
        (
            &[
                b"BF.RESERVE",
                b"bad",
                b"0.01",
                b"10",
                b"NONSCALING",
                b"NONSCALING",
            ],
            "ERR syntax error",
        ),
        (
            &[
                b"BF.RESERVE",
                b"bad",
                b"0.01",
                b"10",
                b"EXPANSION",
                b"2",
                b"EXPANSION",
                b"2",
            ],
            "ERR wrong number of arguments for 'bf.reserve' command",
        ),
        (&[b"BF.RESERVE", b"bf", b"0.01", b"10"], "ERR item exists"),
        (
            &[b"BF.RESERVE", b"bad", b"0.01"],
            "ERR wrong number of arguments for 'bf.reserve' command",
        ),
        (&[b"BF.INSERT", b"ins", b"ITEMS"], not_enough),
        (&[b"BF.INSERT", b"ins", b"CAPACITY", b"1000"], not_enough),
        (&[b"BF.INSERT", b"ins"], not_enough),
        (
            &[b"BF.INSERT", b"ins", b"FOO", b"ITEMS", b"x"],
            "ERR Unknown argument received",
        ),
        (
            &[b"BF.INSERT", b"ins", b"ERROR", b"5", b"ITEMS", b"x"],
            "ERR Bad error rate",
        ),
        (
            &[b"BF.INSERT", b"ins", b"CAPACITY", b"x", b"ITEMS", b"x"],
            "ERR Bad capacity",
        ),
        (
            &[
                b"BF.INSERT",
                b"ins",
                b"CAPACITY",
                b"1073741825",
                b"ITEMS",
                b"x",
            ],
            "ERR Bad capacity",
        ),
        (
            &[b"BF.INSERT", b"ins", b"EXPANSION", b"x", b"ITEMS", b"x"],
            "ERR Bad expansion",
        ),
        (
            &[b"BF.INSERT", b"ins", b"EXPANSION", b"40000", b"ITEMS", b"x"],
            "ERR Bad expansion",
        ),
        (
            &[b"BF.INSERT", b"ins", b"CAPACITY", b"0", b"ITEMS", b"x"],
            "ERR Bad capacity",
        ),
        (
            &[b"BF.INFO", b"bf", b"FOO"],
            "ERR Invalid information value",
        ),
        (
            &[b"BF.SCANDUMP", b"bf", b"x"],
            "ERR Second argument must be numeric",
        ),
        (&[b"BF.LOADCHUNK", b"missing", b"2", b"x"], "ERR not found"),
        (&[b"BF.INFO", b"missing"], "ERR not found"),
        (&[b"BF.SCANDUMP", b"missing", b"0"], "ERR not found"),
    ];
    for (parts, expected) in invalid {
        let response = match commit(&mut state, parts) {
            Ok(response) => response,
            Err(error) => error,
        };
        assert_eq!(response, Frame::error(*expected), "{parts:?}");
    }
    assert_eq!(committed(&mut state, &[b"EXISTS", b"bad"]), int(0));
    assert_eq!(committed(&mut state, &[b"EXISTS", b"missing"]), int(0));

    // Only bloom keys answer bloom commands.
    committed(&mut state, &[b"SET", b"text", b"v"]);
    let not_a_filter: &[&[&[u8]]] = &[
        &[b"BF.ADD", b"text", b"x"],
        &[b"BF.MADD", b"text", b"x"],
        &[b"BF.INSERT", b"text", b"ITEMS", b"x"],
        &[b"BF.RESERVE", b"text", b"0.01", b"10"],
        &[b"BF.EXISTS", b"text", b"x"],
        &[b"BF.MEXISTS", b"text", b"x"],
        &[b"BF.INFO", b"text"],
        &[b"BF.CARD", b"text"],
        &[b"BF.SCANDUMP", b"text", b"0"],
        &[b"BF.LOADCHUNK", b"text", b"2", b"x"],
    ];
    for parts in not_a_filter {
        assert_eq!(committed_error(&mut state, parts), WRONG_TYPE, "{parts:?}");
    }
    assert_eq!(
        committed(&mut state, &[b"GET", b"text"]),
        Frame::bulk_string("v")
    );
    assert_eq!(committed(&mut state, &[b"TYPE", b"bf"]), text("MBbloom--"));

    // A dump reloads into the same filter: the header first, then
    // every chunk with the iterator it came with.
    let (next, header) = scan_bloom(&mut state, b"bf", 0);
    assert_eq!((next, header.len()), (1, 20 + 53 * 3));
    assert_eq!(
        committed(
            &mut state,
            &[b"BF.LOADCHUNK", b"copy", b"1", header.as_slice()]
        ),
        text("OK")
    );
    let mut chunks = Vec::new();
    let mut iterator = 1;
    loop {
        let (next, data) = scan_bloom(&mut state, b"bf", iterator);
        if next == 0 {
            assert!(data.is_empty());
            break;
        }
        iterator = next;
        chunks.push((iterator, data));
    }
    let sizes: Vec<usize> = chunks.iter().map(|(_, data)| data.len()).collect();
    assert_eq!(sizes, vec![144, 312, 696]);
    for (iterator, data) in chunks {
        let iterator = iterator.to_string();
        assert_eq!(
            committed(
                &mut state,
                &[
                    b"BF.LOADCHUNK",
                    b"copy",
                    iterator.as_bytes(),
                    data.as_slice()
                ]
            ),
            text("OK"),
            "chunk {iterator}"
        );
    }
    assert_eq!(
        committed(&mut state, &[b"BF.INFO", b"copy"]),
        committed(&mut state, &[b"BF.INFO", b"bf"])
    );
    for index in (0..3_u64).chain(280..302) {
        let item = Bytes::from(format!("item-{index}"));
        assert_eq!(
            committed(&mut state, &[b"BF.EXISTS", b"copy", &item]),
            committed(&mut state, &[b"BF.EXISTS", b"bf", &item]),
            "item {index}"
        );
    }
    assert_eq!(
        committed(&mut state, &[b"BF.ADD", b"copy", b"item-5"]),
        int(0)
    );
    // A header asks for no more work or memory than BF.RESERVE hands out,
    // and is turned down before any of it is allocated.
    let forged = |at: usize, value: &[u8]| {
        let mut header = header.to_vec();
        header[20 + at..20 + at + value.len()].copy_from_slice(value);
        header
    };
    for header in [
        forged(40, &u32::MAX.to_ne_bytes()),
        forged(8, &(1_u64 << 50).to_ne_bytes()),
        forged(44, &u64::MAX.to_ne_bytes()),
    ] {
        assert_eq!(
            committed_error(&mut state, &[b"BF.LOADCHUNK", b"forged", b"1", &header]),
            "ERR received bad data"
        );
    }
    let full = state.memory_usage();
    state.set_max_memory(Some(full + 8));
    assert!(
        committed_error(&mut state, &[b"BF.LOADCHUNK", b"forged", b"1", &header])
            .starts_with("OOM")
    );
    state.set_max_memory(None);
    // What LOADCHUNK refuses.
    let junk = [0_u8; 21];
    assert_eq!(
        committed_error(
            &mut state,
            &[b"BF.LOADCHUNK", b"fresh", b"1", junk.as_slice()]
        ),
        "ERR received bad data"
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"fresh"]), int(0));
    assert_eq!(
        committed_error(
            &mut state,
            &[b"BF.LOADCHUNK", b"copy", b"5000", junk.as_slice()]
        ),
        "ERR invalid offset - no link found"
    );
    let long = [7_u8; 100];
    assert_eq!(
        committed_error(
            &mut state,
            &[b"BF.LOADCHUNK", b"copy", b"200", long.as_slice()]
        ),
        "ERR invalid chunk - Too big for current filter"
    );
    assert_eq!(
        committed_error(
            &mut state,
            &[b"BF.LOADCHUNK", b"copy", b"20", long.as_slice()]
        ),
        "ERR received bad data"
    );

    // The memory gate sees a filter's whole first layer before it is
    // allocated.
    let mut capped = StateMachine::default();
    capped.set_max_memory(Some(100));
    assert_eq!(
        committed_error(&mut capped, &[b"BF.RESERVE", b"big", b"0.01", b"1000"]),
        "OOM command not allowed when used memory > 'maxmemory'"
    );
    assert_eq!(committed(&mut capped, &[b"EXISTS", b"big"]), int(0));
    assert_eq!(
        committed(&mut capped, &[b"BF.RESERVE", b"small", b"0.01", b"2"]),
        text("OK")
    );
}

#[test]
fn filters_written_in_the_old_layout_keep_their_items() {
    let int = Frame::Integer;
    let text = Frame::simple_string;
    // One item in the layout from before the scalable filter: an FNV
    // hash into a 16-byte bitmap, most significant bit first.
    let (a, _) = legacy_bloom_pair(b"kept", 128);
    let mut bitmap = vec![0_u8; 16];
    bitmap[(a / 8) as usize] |= 0x80 >> (a % 8);
    let mut old = StateMachine::default();
    old.values.insert(
        Bytes::from_static(b"old"),
        Entry {
            value: Value::BloomFilter {
                bits: Bytes::from(bitmap),
                hash_count: 1,
                inserted: 1,
            },
            expire_at: None,
            version: 1,
        },
    );
    old.recompute_memory();

    // Reads answer with the hash the bits were set with.
    assert_eq!(
        committed(&mut old, &[b"BF.EXISTS", b"old", b"kept"]),
        int(1)
    );
    assert_eq!(
        committed(&mut old, &[b"BF.EXISTS", b"old", b"gone"]),
        int(0)
    );
    assert_eq!(committed(&mut old, &[b"BF.CARD", b"old"]), int(1));
    assert_eq!(committed(&mut old, &[b"TYPE", b"old"]), text("MBbloom--"));
    // A write carries the filter over: the item is still found, and
    // the next new one opens a layer sized the new way.
    assert_eq!(committed(&mut old, &[b"BF.ADD", b"old", b"kept"]), int(0));
    assert_eq!(committed(&mut old, &[b"BF.ADD", b"old", b"fresh"]), int(1));
    assert_eq!(
        committed(&mut old, &[b"BF.EXISTS", b"old", b"kept"]),
        int(1)
    );
    assert_eq!(
        committed(&mut old, &[b"BF.EXISTS", b"old", b"fresh"]),
        int(1)
    );
    assert_eq!(
        committed(&mut old, &[b"BF.INFO", b"old", b"FILTERS"]),
        one(text("Number of filters"), int(2))
    );
    assert_eq!(
        committed(&mut old, &[b"BF.INFO", b"old", b"CAPACITY"]),
        one(text("Capacity"), int(100))
    );
    assert_eq!(committed(&mut old, &[b"BF.CARD", b"old"]), int(2));
    let mut recount = old.clone();
    recount.recompute_memory();
    assert_eq!(recount.memory_usage(), old.memory_usage());
    // Its bits cannot be read the RedisBloom way, so no dump of it
    // is handed out.
    assert_eq!(
        committed_error(&mut old, &[b"BF.SCANDUMP", b"old", b"1"]),
        "ERR received bad data"
    );
    // And it survives a snapshot like any other value.
    let mut restored: StateMachine =
        bincode::deserialize(&bincode::serialize(&old).unwrap()).unwrap();
    assert_eq!(restored, old);
    assert_eq!(
        committed(&mut restored, &[b"BF.EXISTS", b"old", b"kept"]),
        int(1)
    );
}

#[test]
fn stream_ids_are_deterministic_and_ranges_are_stable() {
    let mut state = StateMachine::default();
    // Auto IDs derive from the staged logical clock: two adds at the
    // same staged time must produce strictly increasing IDs on every
    // replica replaying the same log.
    state.advance_logical_time(1_000);
    let (add1, id1) = state
        .execute_request(command(&[b"XADD", b"s", b"*", b"sensor", b"one"]))
        .unwrap();
    // XADD is a replicated write: prepare yields a StreamAdd with no
    // explicit ID (apply derives it from the staged logical clock), and
    // the reply carries the concrete auto ID.
    assert!(matches!(
        add1,
        Some(Operation::StreamAppend {
            id: None,
            trim: None,
            no_create: false,
            ..
        })
    ));
    assert!(matches!(id1, Frame::BulkString(_)));
    let (_add2, id2) = state
        .execute_request(command(&[b"XADD", b"s", b"*", b"sensor", b"two"]))
        .unwrap();
    assert_ne!(id1, id2, "auto IDs must strictly increase");

    // Replay determinism: same operations on a fresh replica yield the
    // same IDs. The auto-ID inside apply uses the staged logical time,
    // so the replies must match exactly.
    let mut replay = StateMachine::default();
    for operation in [
        Operation::StreamAdd {
            key: Bytes::from_static(b"s"),
            id: None,
            fields: vec![(Bytes::from_static(b"sensor"), Bytes::from_static(b"one"))],
        },
        Operation::StreamAdd {
            key: Bytes::from_static(b"s"),
            id: None,
            fields: vec![(Bytes::from_static(b"sensor"), Bytes::from_static(b"two"))],
        },
    ] {
        replay.advance_logical_time(1_000);
        replay.apply(operation);
    }
    assert_eq!(
        replay.execute_request(command(&[b"XLEN", b"s"])).unwrap().1,
        Frame::Integer(2)
    );

    // Explicit IDs must exceed the last ID.
    assert!(
        state
            .execute_request(command(&[b"XADD", b"s", b"1-1", b"sensor", b"old"]))
            .is_err()
    );
    let (_, explicit_reply) = state
        .execute_request(command(&[b"XADD", b"s", b"2000-5", b"sensor", b"three"]))
        .unwrap();
    assert_eq!(explicit_reply, Frame::bulk_string("2000-5"));

    // XRANGE returns entries in ID order; each entry is
    // [id, field, value, ...] flattened, so two field pairs make 6
    // elements across two entries.
    let (_, range_frame) = state
        .execute_request(command(&[b"XRANGE", b"s", b"-", b"+"]))
        .unwrap();
    let Frame::Array(range) = range_frame else {
        panic!("XRANGE must return an array");
    };
    // Two entries: [id, [f, v]] each, so the top-level array holds two
    // entry arrays; the flattened element count is 2 ids + 4 fields = 6.
    assert_eq!(range.len(), 3);
    assert!(matches!(&range[0], Frame::Array(_)));

    // XDEL on an ID that is not in the stream reports 0.
    let (_, deleted) = state
        .execute_request(command(&[b"XDEL", b"s", b"999999-999999"]))
        .unwrap();
    assert_eq!(deleted, Frame::Integer(0));

    // XTRIM keeps the newest MAXLEN entries.
    state
        .execute_request(command(&[b"XADD", b"s", b"3000-0", b"sensor", b"four"]))
        .unwrap();
    state
        .execute_request(command(&[b"XTRIM", b"s", b"MAXLEN", b"1"]))
        .unwrap();
    assert_eq!(
        state.execute_request(command(&[b"XLEN", b"s"])).unwrap().1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"XRANGE", b"s", b"-", b"+"]))
            .unwrap()
            .1,
        Frame::Array(vec![Frame::Array(vec![
            Frame::bulk_string("3000-0"),
            Frame::Array(vec![
                Frame::bulk_string("sensor"),
                Frame::bulk_string("four")
            ]),
        ])])
    );

    // TYPE and wrong-type boundaries.
    assert_eq!(
        state.execute_request(command(&[b"TYPE", b"s"])).unwrap().1,
        Frame::simple_string("stream")
    );
    state
        .execute_request(command(&[b"SET", b"text", b"plain"]))
        .unwrap();
    let wrong_type = state
        .execute_request(command(&[b"XADD", b"text", b"*", b"a", b"b"]))
        .unwrap_err()
        .to_string();
    assert!(wrong_type.contains("WRONGTYPE"));
    let cases: &[&[&[u8]]] = &[
        &[b"XLEN", b"text"],
        &[b"XRANGE", b"text", b"-", b"+"],
        &[b"XREAD", b"STREAMS", b"text", b"0"],
        &[b"XDEL", b"text", b"1-1"],
        &[b"XTRIM", b"text", b"MAXLEN", b"1"],
    ];
    for parts in cases {
        let error = state
            .execute_request(command(parts))
            .expect_err("a stream command on a string must fail")
            .to_string();
        assert!(error.contains("WRONGTYPE"), "{parts:?}: {error}");
    }
}

/// The IDs of each entry in an XRANGE-style reply.
fn stream_ids(frame: &Frame) -> Vec<String> {
    let Frame::Array(entries) = frame else {
        panic!("expected an array of entries, got {frame:?}");
    };
    entries
        .iter()
        .map(|entry| {
            let Frame::Array(pair) = entry else {
                panic!("expected [id, fields], got {entry:?}");
            };
            let Frame::BulkString(id) = &pair[0] else {
                panic!("expected a bulk string ID, got {pair:?}");
            };
            String::from_utf8(id.to_vec()).unwrap()
        })
        .collect()
}

fn reply(state: &mut StateMachine, parts: &[&[u8]]) -> Frame {
    state.execute_request(command(parts)).unwrap().1
}

fn error_text(state: &mut StateMachine, parts: &[&[u8]]) -> String {
    state
        .execute_request(command(parts))
        .expect_err("command must fail")
        .to_string()
}

#[test]
fn stream_entries_keep_duplicate_fields_and_emptied_streams_keep_their_last_id() {
    let mut state = StateMachine::default();
    state.advance_logical_time(1_000);
    // Duplicate field names survive, in the order XADD gave them.
    assert_eq!(
        reply(
            &mut state,
            &[b"XADD", b"s", b"*", b"b", b"1", b"a", b"2", b"a", b"3"]
        ),
        Frame::bulk_string("1000-0")
    );
    assert_eq!(
        reply(&mut state, &[b"XRANGE", b"s", b"-", b"+"]),
        Frame::Array(vec![Frame::Array(vec![
            Frame::bulk_string("1000-0"),
            Frame::Array(vec![
                Frame::bulk_string("b"),
                Frame::bulk_string("1"),
                Frame::bulk_string("a"),
                Frame::bulk_string("2"),
                Frame::bulk_string("a"),
                Frame::bulk_string("3"),
            ]),
        ])])
    );

    // Draining a stream leaves an empty stream key behind, exactly like
    // Redis: its last ID has to outlive its entries.
    assert_eq!(
        reply(&mut state, &[b"XDEL", b"s", b"1000-0"]),
        Frame::Integer(1)
    );
    let cases: &[(&[&[u8]], Frame)] = &[
        (&[b"TYPE", b"s"], Frame::simple_string("stream")),
        (&[b"EXISTS", b"s"], Frame::Integer(1)),
        (&[b"XLEN", b"s"], Frame::Integer(0)),
        (&[b"XRANGE", b"s", b"-", b"+"], Frame::Array(Vec::new())),
        (&[b"XREAD", b"STREAMS", b"s", b"0"], Frame::NullArray),
    ];
    for (parts, expected) in cases {
        assert_eq!(reply(&mut state, parts), *expected, "{parts:?}");
    }
    // The next auto ID continues past the deleted one instead of
    // handing 1000-0 out a second time, and a drained stream still
    // refuses an ID at or below its top.
    assert_eq!(
        reply(&mut state, &[b"XADD", b"s", b"*", b"c", b"4"]),
        Frame::bulk_string("1000-1")
    );
    assert_eq!(
        reply(&mut state, &[b"XTRIM", b"s", b"MAXLEN", b"0"]),
        Frame::Integer(1)
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"s"]), Frame::Integer(1));
    assert_eq!(
        error_text(&mut state, &[b"XADD", b"s", b"1000-1", b"x", b"y"]),
        "ERR The ID specified in XADD is equal or smaller than the target stream top item"
    );

    // XDEL and XTRIM answers count what apply will remove, so a
    // transaction gets the same numbers.
    assert_eq!(
        reply(&mut state, &[b"XDEL", b"s", b"1000-1", b"9-9", b"1000-1"]),
        Frame::Integer(0)
    );
    reply(&mut state, &[b"XADD", b"s", b"2000-0", b"f", b"v"]);
    reply(&mut state, &[b"XADD", b"s", b"3000-0", b"f", b"v"]);
    assert_eq!(
        reply(&mut state, &[b"XTRIM", b"s", b"MINID", b"2000-1"]),
        Frame::Integer(1)
    );
    assert_eq!(
        stream_ids(&reply(&mut state, &[b"XRANGE", b"s", b"-", b"+"])),
        ["3000-0"]
    );
}

#[test]
fn xadd_options_match_redis() {
    let mut state = StateMachine::default();
    state.advance_logical_time(1_000);

    // NOMKSTREAM answers nil and creates nothing...
    assert_eq!(
        reply(
            &mut state,
            &[b"XADD", b"n", b"NOMKSTREAM", b"*", b"a", b"b"]
        ),
        Frame::Null
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"n"]), Frame::Integer(0));
    // ...but appends to a stream that is already there.
    reply(&mut state, &[b"XADD", b"n", b"1-0", b"a", b"b"]);
    assert_eq!(
        reply(
            &mut state,
            &[
                b"XADD",
                b"n",
                b"nomkstream",
                b"maxlen",
                b"=",
                b"2",
                b"*",
                b"c",
                b"d"
            ]
        ),
        Frame::bulk_string("1000-0")
    );
    assert_eq!(reply(&mut state, &[b"XLEN", b"n"]), Frame::Integer(2));

    // MAXLEN keeps the newest entries.
    for id in ["1-0", "2-0", "3-0"] {
        reply(
            &mut state,
            &[b"XADD", b"m", b"MAXLEN", b"2", id.as_bytes(), b"a", b"b"],
        );
    }
    assert_eq!(
        stream_ids(&reply(&mut state, &[b"XRANGE", b"m", b"-", b"+"])),
        ["2-0", "3-0"]
    );
    // MAXLEN 0 empties the stream and keeps the key.
    reply(
        &mut state,
        &[b"XADD", b"m", b"MAXLEN", b"0", b"4-0", b"a", b"b"],
    );
    assert_eq!(reply(&mut state, &[b"XLEN", b"m"]), Frame::Integer(0));
    assert_eq!(reply(&mut state, &[b"EXISTS", b"m"]), Frame::Integer(1));
    // The top of the stream is still 4-0.
    assert_eq!(
        error_text(&mut state, &[b"XADD", b"m", b"4-0", b"a", b"b"]),
        "ERR The ID specified in XADD is equal or smaller than the target stream top item"
    );

    // MINID drops everything older than the ID.
    reply(&mut state, &[b"XADD", b"m", b"10-0", b"a", b"b"]);
    reply(
        &mut state,
        &[b"XADD", b"m", b"MINID", b"11-1", b"12-0", b"a", b"b"],
    );
    assert_eq!(
        stream_ids(&reply(&mut state, &[b"XRANGE", b"m", b"-", b"+"])),
        ["12-0"]
    );

    // `~` only looks at LIMIT entries from the oldest end; LIMIT 0
    // looks at all of them.
    for id in ["20-0", "21-0", "22-0"] {
        reply(&mut state, &[b"XADD", b"t", id.as_bytes(), b"a", b"b"]);
    }
    reply(
        &mut state,
        &[
            b"XADD", b"t", b"MAXLEN", b"~", b"1", b"LIMIT", b"1", b"23-0", b"a", b"b",
        ],
    );
    assert_eq!(
        stream_ids(&reply(&mut state, &[b"XRANGE", b"t", b"-", b"+"])),
        ["21-0", "22-0", "23-0"]
    );
    reply(
        &mut state,
        &[
            b"XADD", b"t", b"LIMIT", b"0", b"MAXLEN", b"~", b"1", b"24-0", b"a", b"b",
        ],
    );
    assert_eq!(
        stream_ids(&reply(&mut state, &[b"XRANGE", b"t", b"-", b"+"])),
        ["24-0"]
    );

    // XTRIM takes the same two strategies.
    for id in ["30-0", "31-0", "32-0"] {
        reply(&mut state, &[b"XADD", b"x", id.as_bytes(), b"a", b"b"]);
    }
    assert_eq!(
        reply(&mut state, &[b"XTRIM", b"x", b"MAXLEN", b"1"]),
        Frame::Integer(2)
    );
    for id in ["40-0", "41-0", "42-0"] {
        reply(&mut state, &[b"XADD", b"x", id.as_bytes(), b"a", b"b"]);
    }
    assert_eq!(
        reply(&mut state, &[b"XTRIM", b"x", b"MINID", b"41-0"]),
        Frame::Integer(2)
    );
    assert_eq!(
        reply(
            &mut state,
            &[b"XTRIM", b"x", b"MAXLEN", b"~", b"1", b"LIMIT", b"1"]
        ),
        Frame::Integer(1)
    );
    assert_eq!(
        stream_ids(&reply(&mut state, &[b"XRANGE", b"x", b"-", b"+"])),
        ["42-0"]
    );
    assert_eq!(
        reply(&mut state, &[b"XTRIM", b"x", b"MAXLEN", b"0"]),
        Frame::Integer(1)
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"x"]), Frame::Integer(1));
    assert_eq!(
        reply(&mut state, &[b"XTRIM", b"x", b"MAXLEN", b"0"]),
        Frame::Integer(0)
    );

    // `ms-*` takes the next free sequence of that millisecond, and a
    // bare millisecond is `ms-0`.
    assert_eq!(
        reply(&mut state, &[b"XADD", b"q", b"100-*", b"a", b"b"]),
        Frame::bulk_string("100-0")
    );
    assert_eq!(
        reply(&mut state, &[b"XADD", b"q", b"100-*", b"a", b"b"]),
        Frame::bulk_string("100-1")
    );
    assert_eq!(
        reply(&mut state, &[b"XADD", b"q", b"200-*", b"a", b"b"]),
        Frame::bulk_string("200-0")
    );
    assert_eq!(
        error_text(&mut state, &[b"XADD", b"q", b"50-*", b"a", b"b"]),
        "ERR The ID specified in XADD is equal or smaller than the target stream top item"
    );
    assert_eq!(
        reply(&mut state, &[b"XADD", b"q", b"300", b"a", b"b"]),
        Frame::bulk_string("300-0")
    );

    // Rejections, each with the text Redis answers with.
    let limit_without_tilde = "ERR syntax error, LIMIT cannot be used without the special ~ option";
    let wrong_number = "ERR wrong number of arguments for 'xadd' command";
    let cases: &[(&[&[u8]], &str)] = &[
        (
            &[
                b"XADD", b"m", b"MAXLEN", b"1", b"LIMIT", b"2", b"*", b"a", b"b",
            ],
            limit_without_tilde,
        ),
        (
            &[
                b"XADD", b"m", b"MINID", b"1-1", b"LIMIT", b"2", b"*", b"a", b"b",
            ],
            limit_without_tilde,
        ),
        (
            &[b"XADD", b"m", b"LIMIT", b"2", b"*", b"a", b"b"],
            limit_without_tilde,
        ),
        (
            &[b"XTRIM", b"m", b"MAXLEN", b"1", b"LIMIT", b"5"],
            limit_without_tilde,
        ),
        (
            &[b"XADD", b"m", b"MAXLEN", b"-1", b"*", b"a", b"b"],
            "ERR The MAXLEN argument must be >= 0.",
        ),
        (
            &[b"XADD", b"m", b"MAXLEN", b"x", b"*", b"a", b"b"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[
                b"XADD", b"m", b"MAXLEN", b"~", b"1", b"LIMIT", b"x", b"*", b"a", b"b",
            ],
            "ERR value is not an integer or out of range",
        ),
        (
            &[
                b"XADD", b"m", b"MAXLEN", b"~", b"1", b"LIMIT", b"-1", b"*", b"a", b"b",
            ],
            "ERR The LIMIT argument must be >= 0.",
        ),
        (
            &[b"XADD", b"m", b"MINID", b"x", b"*", b"a", b"b"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XTRIM", b"m", b"MINID", b"x"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XDEL", b"m", b"*"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[
                b"XADD", b"m", b"MAXLEN", b"1", b"MINID", b"1-1", b"*", b"a", b"b",
            ],
            "ERR syntax error, MAXLEN and MINID cannot be specified at the same time",
        ),
        (&[b"XADD", b"m", b"MAXLEN", b"1", b"*"], wrong_number),
        (&[b"XADD", b"m", b"MAXLEN", b"1", b"*", b"a"], wrong_number),
        (
            &[b"XADD", b"m", b"*", b"a", b"b", b"NOMKSTREAM"],
            wrong_number,
        ),
        (
            &[b"XADD", b"m", b"MAXLEN", b"1"],
            "ERR wrong number of arguments for 'xadd' command",
        ),
        (
            &[b"XADD", b"m", b"0-0", b"a", b"b"],
            "ERR The ID specified in XADD must be greater than 0-0",
        ),
        (
            &[b"XADD", b"m", b"+1-0", b"a", b"b"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XADD", b"m", b"5-", b"a", b"b"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XADD", b"m", b"-", b"a", b"b"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XADD", b"m", b"1.5-0", b"a", b"b"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XADD", b"m", b"18446744073709551616-0", b"a", b"b"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (&[b"XTRIM", b"m", b"FOO", b"1"], "ERR syntax error"),
        (&[b"XTRIM", b"m", b"MAXLEN", b"1", b"2"], "ERR syntax error"),
    ];
    for (parts, expected) in cases {
        assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
    }
    // None of the rejected commands touched a stream.
    assert_eq!(reply(&mut state, &[b"XLEN", b"m"]), Frame::Integer(1));
    assert_eq!(reply(&mut state, &[b"XLEN", b"q"]), Frame::Integer(4));
}

#[test]
fn stream_ranges_take_exclusive_bounds_counts_and_reverse_order() {
    let mut state = StateMachine::default();
    for (id, value) in [("1-0", "a"), ("5-10", "b"), ("5-11", "c"), ("10-0", "d")] {
        reply(
            &mut state,
            &[b"XADD", b"r", id.as_bytes(), value.as_bytes(), b"v"],
        );
    }
    reply(&mut state, &[b"SET", b"str", b"v"]);
    let cases: &[(&[&[u8]], Vec<&str>)] = &[
        (
            &[b"XRANGE", b"r", b"-", b"+"],
            vec!["1-0", "5-10", "5-11", "10-0"],
        ),
        (
            &[b"XRANGE", b"r", b"(1-0", b"+"],
            vec!["5-10", "5-11", "10-0"],
        ),
        (&[b"XRANGE", b"r", b"-", b"(5-10"], vec!["1-0"]),
        (&[b"XRANGE", b"r", b"5", b"+"], vec!["5-10", "5-11", "10-0"]),
        (&[b"XRANGE", b"r", b"-", b"5"], vec!["1-0", "5-10", "5-11"]),
        (&[b"XRANGE", b"r", b"5", b"5"], vec!["5-10", "5-11"]),
        (&[b"XRANGE", b"r", b"+", b"-"], vec![]),
        (
            &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"2"],
            vec!["1-0", "5-10"],
        ),
        (
            &[b"XREVRANGE", b"r", b"+", b"-"],
            vec!["10-0", "5-11", "5-10", "1-0"],
        ),
        (
            &[b"XREVRANGE", b"r", b"5", b"-"],
            vec!["5-11", "5-10", "1-0"],
        ),
        (
            &[b"XREVRANGE", b"r", b"+", b"-", b"COUNT", b"2"],
            vec!["10-0", "5-11"],
        ),
        (&[b"XREVRANGE", b"r", b"-", b"+"], vec![]),
        (&[b"XRANGE", b"missing", b"-", b"+"], vec![]),
    ];
    for (parts, expected) in cases {
        assert_eq!(
            stream_ids(&reply(&mut state, parts)),
            expected.as_slice(),
            "{parts:?}"
        );
    }
    let cases: &[&[&[u8]]] = &[
        &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"0"],
        &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"-1"],
    ];
    for parts in cases {
        assert_eq!(reply(&mut state, parts), Frame::NullArray, "{parts:?}");
    }
    let cases: &[(&[&[u8]], &str)] = &[
        (
            &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"x"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"2", b"extra"],
            "ERR syntax error",
        ),
        (
            &[b"XRANGE", b"r", b"-", b"+", b"LIMIT", b"2"],
            "ERR syntax error",
        ),
        (
            &[b"XRANGE", b"r", b"bad", b"+"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XRANGE", b"r", b"18446744073709551616-0", b"+"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XRANGE", b"str", b"-", b"+"],
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &[b"XLEN", b"str"],
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &[b"XRANGE", b"r", b"-"],
            "ERR wrong number of arguments for 'xrange' command",
        ),
        (
            &[b"XREVRANGE", b"r"],
            "ERR wrong number of arguments for 'xrevrange' command",
        ),
        (
            &[b"XLEN"],
            "ERR wrong number of arguments for 'xlen' command",
        ),
    ];
    for (parts, expected) in cases {
        assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
    }
}

#[test]
fn xread_returns_what_is_past_each_cursor() {
    let mut state = StateMachine::default();
    for (id, value) in [("1-0", "a"), ("5-10", "b")] {
        reply(
            &mut state,
            &[b"XADD", b"r", id.as_bytes(), b"f", value.as_bytes()],
        );
    }
    reply(&mut state, &[b"XADD", b"s", b"2-0", b"f", b"c"]);
    reply(&mut state, &[b"SET", b"str", b"v"]);
    fn entry(id: &'static str, value: &'static str) -> Frame {
        Frame::Array(vec![
            Frame::bulk_string(id),
            Frame::Array(vec![Frame::bulk_string("f"), Frame::bulk_string(value)]),
        ])
    }
    fn streams(streams: Vec<(&'static str, Vec<Frame>)>) -> Frame {
        Frame::MapWithResp2 {
            pairs: streams
                .into_iter()
                .map(|(key, entries)| (Frame::bulk_string(key), Frame::Array(entries)))
                .collect(),
            resp2: Resp2MapEncoding::Pairs,
        }
    }
    fn both(streams_in_r: Vec<Frame>, streams_in_s: Vec<Frame>) -> Frame {
        streams(vec![("r", streams_in_r), ("s", streams_in_s)])
    }
    let cases: &[(&[&[u8]], Frame)] = &[
        (
            &[b"XREAD", b"STREAMS", b"r", b"0"],
            streams(vec![("r", vec![entry("1-0", "a"), entry("5-10", "b")])]),
        ),
        (
            &[b"XREAD", b"STREAMS", b"r", b"s", b"0", b"0"],
            both(
                vec![entry("1-0", "a"), entry("5-10", "b")],
                vec![entry("2-0", "c")],
            ),
        ),
        (
            &[b"XREAD", b"COUNT", b"1", b"STREAMS", b"r", b"s", b"0", b"0"],
            both(vec![entry("1-0", "a")], vec![entry("2-0", "c")]),
        ),
        (
            &[b"XREAD", b"STREAMS", b"r", b"s", b"$", b"0"],
            streams(vec![("s", vec![entry("2-0", "c")])]),
        ),
        (
            &[b"XREAD", b"STREAMS", b"r", b"1-0"],
            streams(vec![("r", vec![entry("5-10", "b")])]),
        ),
        (
            &[b"XREAD", b"STREAMS", b"r", b"1"],
            streams(vec![("r", vec![entry("5-10", "b")])]),
        ),
        (
            &[b"XREAD", b"STREAMS", b"r", b"+"],
            streams(vec![("r", vec![entry("5-10", "b")])]),
        ),
    ];
    for (parts, expected) in cases {
        assert_eq!(reply(&mut state, parts), *expected, "{parts:?}");
    }
    let cases: &[&[&[u8]]] = &[
        &[b"XREAD", b"STREAMS", b"r", b"$"],
        &[b"XREAD", b"STREAMS", b"r", b"s", b"$", b"$"],
        &[b"XREAD", b"STREAMS", b"missing", b"0"],
        &[b"XREAD", b"BLOCK", b"10", b"STREAMS", b"r", b"5-10"],
    ];
    for parts in cases {
        assert_eq!(reply(&mut state, parts), Frame::NullArray, "{parts:?}");
    }
    let cases: &[(&[&[u8]], &str)] = &[
        (
            &[b"XREAD", b"STREAMS", b"str", b"0"],
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &[b"XREAD", b"STREAMS", b"missing", b"str", b"0", b"0"],
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &[b"XREAD", b"COUNT", b"1", b"STREAMS", b"r", b"0", b"s"],
            "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.",
        ),
        (
            &[b"XREAD", b"STREAMS", b"r"],
            "ERR wrong number of arguments for 'xread' command",
        ),
        (
            &[b"XREAD", b"FOO", b"1", b"STREAMS", b"r", b"0"],
            "ERR syntax error",
        ),
        (
            &[b"XREAD", b"STREAMS", b"r", b"*"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XREAD", b"STREAMS", b"r", b"(1-0"],
            "ERR Invalid stream ID specified as stream command argument",
        ),
        (
            &[b"XREAD", b"BLOCK", b"x", b"STREAMS", b"r", b"0"],
            "ERR timeout is not an integer or out of range",
        ),
        (
            &[b"XREAD", b"BLOCK", b"-1", b"STREAMS", b"r", b"0"],
            "ERR timeout is negative",
        ),
        (
            &[b"XREAD", b"COUNT", b"x", b"STREAMS", b"r", b"0"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"XREAD", b"COUNT", b"1"],
            "ERR wrong number of arguments for 'xread' command",
        ),
    ];
    for (parts, expected) in cases {
        assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
    }

    // The connection layer waits on exactly the streams and timeout a
    // blocking XREAD names.
    assert_eq!(
        StateMachine::xread_block(&command(&[
            b"XREAD", b"BLOCK", b"250", b"STREAMS", b"r", b"s", b"$", b"$"
        ])),
        Some((
            250,
            vec![Bytes::from_static(b"r"), Bytes::from_static(b"s")]
        ))
    );
    assert_eq!(
        StateMachine::xread_block(&command(&[b"XREAD", b"STREAMS", b"r", b"0"])),
        None
    );
}

#[test]
fn transactions_run_stream_commands_at_commit_time() {
    let mut state = StateMachine::default();
    let requests = vec![
        command(&[b"XADD", b"t", b"1-0", b"a", b"1"]),
        command(&[b"XLEN", b"t"]),
        command(&[b"XREAD", b"STREAMS", b"t", b"0"]),
        command(&[b"XDEL", b"t", b"1-0"]),
        command(&[b"XLEN", b"t"]),
        command(&[b"XDEL", b"t", b"1-0"]),
        command(&[b"XADD", b"t", b"1-0", b"a", b"1"]),
    ];
    let (operation, _) = state.prepare_transaction(&requests, 1_000).unwrap();
    assert_eq!(
        state.apply(operation),
        ApplyResult::Response(Frame::Array(vec![
            Frame::bulk_string("1-0"),
            Frame::Integer(1),
            Frame::MapWithResp2 {
                pairs: vec![(
                    Frame::bulk_string("t"),
                    Frame::Array(vec![Frame::Array(vec![
                        Frame::bulk_string("1-0"),
                        Frame::Array(vec![Frame::bulk_string("a"), Frame::bulk_string("1"),]),
                    ])]),
                )],
                resp2: Resp2MapEncoding::Pairs,
            },
            Frame::Integer(1),
            Frame::Integer(0),
            Frame::Integer(0),
            Frame::error(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
            ),
        ]))
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"t"]), Frame::Integer(1));
}

#[test]
fn getrange_and_lpos_answer_like_redis() {
    let mut state = StateMachine::default();
    let bulk = |text: &'static str| Frame::bulk_string(text);
    let seeds: &[&[&[u8]]] = &[
        &[b"SET", b"s", b"Hello, World!"],
        &[b"RPUSH", b"l", b"a", b"b", b"c", b"a", b"d", b"a"],
        &[b"INCR", b"n"],
    ];
    for request in seeds {
        reply(&mut state, request);
    }
    reply(&mut state, &[b"SET", b"empty", b""]);
    let cases: &[(&[&[u8]], Frame)] = &[
        (&[b"GETRANGE", b"s", b"0", b"4"], bulk("Hello")),
        (&[b"GETRANGE", b"s", b"-6", b"-1"], bulk("World!")),
        (&[b"GETRANGE", b"s", b"7", b"100"], bulk("World!")),
        (&[b"GETRANGE", b"s", b"-100", b"-90"], bulk("H")),
        (&[b"GETRANGE", b"s", b"5", b"2"], bulk("")),
        (&[b"GETRANGE", b"nope", b"0", b"1"], bulk("")),
        (&[b"getrange", b"s", b"-1", b"-1"], bulk("!")),
        (&[b"SUBSTR", b"s", b"0", b"4"], bulk("Hello")),
        (&[b"GETRANGE", b"n", b"0", b"0"], bulk("1")),
        (&[b"LPOS", b"l", b"a"], Frame::Integer(0)),
        (&[b"LPOS", b"l", b"x"], Frame::Null),
        (&[b"LPOS", b"nope", b"a"], Frame::Null),
        (&[b"LPOS", b"l", b"a", b"RANK", b"2"], Frame::Integer(3)),
        (&[b"LPOS", b"l", b"a", b"RANK", b"-1"], Frame::Integer(5)),
        (&[b"LPOS", b"l", b"a", b"RANK", b"-2"], Frame::Integer(3)),
        (&[b"LPOS", b"l", b"z", b"RANK", b"-1"], Frame::Null),
        (
            &[b"LPOS", b"l", b"a", b"COUNT", b"2"],
            Frame::Array(vec![Frame::Integer(0), Frame::Integer(3)]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"COUNT", b"0"],
            Frame::Array(vec![
                Frame::Integer(0),
                Frame::Integer(3),
                Frame::Integer(5),
            ]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"COUNT", b"10"],
            Frame::Array(vec![
                Frame::Integer(0),
                Frame::Integer(3),
                Frame::Integer(5),
            ]),
        ),
        (
            &[b"LPOS", b"l", b"x", b"COUNT", b"2"],
            Frame::Array(Vec::new()),
        ),
        (&[b"LPOS", b"l", b"a", b"MAXLEN", b"2"], Frame::Integer(0)),
        (
            &[b"LPOS", b"l", b"a", b"RANK", b"2", b"COUNT", b"2"],
            Frame::Array(vec![Frame::Integer(3), Frame::Integer(5)]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"COUNT", b"2", b"RANK", b"2"],
            Frame::Array(vec![Frame::Integer(3), Frame::Integer(5)]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"RANK", b"2", b"COUNT", b"0"],
            Frame::Array(vec![Frame::Integer(3), Frame::Integer(5)]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"MAXLEN", b"1", b"COUNT", b"2"],
            Frame::Array(vec![Frame::Integer(0)]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"RANK", b"-2", b"COUNT", b"2"],
            Frame::Array(vec![Frame::Integer(3), Frame::Integer(0)]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"RANK", b"-1", b"COUNT", b"0"],
            Frame::Array(vec![
                Frame::Integer(5),
                Frame::Integer(3),
                Frame::Integer(0),
            ]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"MAXLEN", b"0", b"COUNT", b"2"],
            Frame::Array(vec![Frame::Integer(0), Frame::Integer(3)]),
        ),
        (
            &[
                b"LPOS", b"l", b"a", b"RANK", b"2", b"COUNT", b"2", b"MAXLEN", b"4",
            ],
            Frame::Array(vec![Frame::Integer(3)]),
        ),
        (
            &[b"LPOS", b"l", b"a", b"MAXLEN", b"2", b"RANK", b"2"],
            Frame::Null,
        ),
        (&[b"GETRANGE", b"s", b"-5", b"-2"], bulk("orld")),
        (&[b"GETRANGE", b"s", b"-2", b"-5"], bulk("")),
        (
            &[b"GETRANGE", b"s", b"0", b"9223372036854775807"],
            bulk("Hello, World!"),
        ),
        (
            &[
                b"GETRANGE",
                b"s",
                b"-9223372036854775808",
                b"-9223372036854775808",
            ],
            bulk("H"),
        ),
        (&[b"GETRANGE", b"empty", b"-1", b"-1"], bulk("")),
        (
            &[
                b"GETRANGE",
                b"s",
                b"9223372036854775807",
                b"9223372036854775807",
            ],
            bulk(""),
        ),
        (&[b"GETRANGE", b"empty", b"0", b"3"], bulk("")),
        (
            &[b"LPOS", b"l", b"a", b"RANK", b"2", b"RANK", b"3"],
            Frame::Integer(5),
        ),
    ];
    for (request, expected) in cases {
        assert_eq!(reply(&mut state, request), *expected, "{request:?}");
    }
    let errors: &[(&[&[u8]], &str)] = &[
        (
            &[b"GETRANGE", b"s", b"x", b"2"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"GETRANGE", b"s", b"0"],
            "ERR wrong number of arguments for 'getrange' command",
        ),
        (
            &[b"GETRANGE", b"s", b"0", b"1", b"2"],
            "ERR wrong number of arguments for 'getrange' command",
        ),
        (
            &[b"SUBSTR", b"s"],
            "ERR wrong number of arguments for 'substr' command",
        ),
        (
            &[b"GETRANGE", b"s", b"9223372036854775808", b"2"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"GETRANGE", b"s", b"-9223372036854775809", b"2"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"GETRANGE", b"s", b"1.5", b"2"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"GETRANGE", b"l", b"0", b"1"],
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &[b"LPOS", b"l"],
            "ERR wrong number of arguments for 'lpos' command",
        ),
        (&[b"LPOS", b"l", b"a", b"BOGUS", b"1"], "ERR syntax error"),
        (&[b"LPOS", b"l", b"a", b"RANK"], "ERR syntax error"),
        (&[b"LPOS", b"l", b"a", b"COUNT"], "ERR syntax error"),
        (
            &[b"LPOS", b"l", b"a", b"RANK", b"0"],
            "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second, ...",
        ),
        (
            &[b"LPOS", b"l", b"a", b"RANK", b"x"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"LPOS", b"l", b"a", b"COUNT", b"-1"],
            "ERR COUNT can't be negative",
        ),
        (
            &[b"LPOS", b"l", b"a", b"COUNT", b"x"],
            "ERR COUNT can't be negative",
        ),
        (
            &[b"LPOS", b"l", b"a", b"MAXLEN", b"-1"],
            "ERR MAXLEN can't be negative",
        ),
        (
            &[b"LPOS", b"s", b"a"],
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
    ];
    for (request, expected) in errors {
        assert_eq!(
            state
                .execute_request(command(request))
                .unwrap_err()
                .to_string(),
            *expected,
            "{request:?}"
        );
    }
}

#[test]
fn bitmap_commands_are_deterministic_across_replay_and_ranges() {
    let mut state = StateMachine::default();
    // SETBIT returns the previous bit; offsets extend the string with
    // zero bytes, MSB-first within each byte.
    assert_eq!(
        state
            .execute_request(command(&[b"SETBIT", b"bm", b"0", b"1"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SETBIT", b"bm", b"15", b"1"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    assert_eq!(
        state.execute_request(command(&[b"GET", b"bm"])).unwrap().1,
        Frame::bulk_string(Bytes::from_static(b"\x80\x01")),
        "bit 0 is the MSB of byte 0, bit 15 the LSB of byte 1"
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SETBIT", b"bm", b"0", b"0"]))
            .unwrap()
            .1,
        Frame::Integer(1),
        "clearing a set bit reports 1"
    );
    assert_eq!(
        state
            .execute_request(command(&[b"GETBIT", b"bm", b"0"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"GETBIT", b"bm", b"15"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"GETBIT", b"bm", b"999"]))
            .unwrap()
            .1,
        Frame::Integer(0),
        "out-of-range reads return 0"
    );

    // BITCOUNT with and without a byte range (negative indexes count
    // from the end). Only bit 15 is set at this point.
    assert_eq!(
        state
            .execute_request(command(&[b"BITCOUNT", b"bm"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"BITCOUNT", b"bm", b"0", b"0"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"BITCOUNT", b"bm", b"-1", b"-1"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );

    // BITPOS finds the first set bit; searching 0 in an all-ones byte
    // reports the first out-of-range position like Redis.
    assert_eq!(
        state
            .execute_request(command(&[b"BITPOS", b"bm", b"1"]))
            .unwrap()
            .1,
        Frame::Integer(15)
    );
    state
        .execute_request(command(&[b"SETBIT", b"allones", b"0", b"1"]))
        .unwrap();
    for bit in 1..8_u64 {
        state
            .execute_request(command(&[
                b"SETBIT",
                b"allones",
                bit.to_string().as_bytes(),
                b"1",
            ]))
            .unwrap();
    }
    assert_eq!(
        state
            .execute_request(command(&[b"BITPOS", b"allones", b"0"]))
            .unwrap()
            .1,
        Frame::Integer(8),
        "first clear bit after a full first byte"
    );

    // Replay: prepared operations produce identical state on a fresh
    // replica.
    let (operation, _) = state
        .prepare_request(command(&[b"SETBIT", b"bm", b"3", b"1"]))
        .unwrap();
    let mut replay = StateMachine::default();
    replay
        .execute_request(command(&[b"SETBIT", b"bm", b"0", b"1"]))
        .unwrap();
    replay
        .execute_request(command(&[b"SETBIT", b"bm", b"15", b"1"]))
        .unwrap();
    replay.apply(operation.expect("SETBIT must replicate"));
    assert_eq!(
        replay
            .execute_request(command(&[b"GETBIT", b"bm", b"3"]))
            .unwrap()
            .1,
        Frame::Integer(1),
        "replayed SETBIT sets the same bit as the leader's prepare"
    );

    // Boundaries: non-integer offset and non-0/1 bit are protocol
    // errors; a wrong-type key is WRONGTYPE.
    assert!(
        state
            .execute_request(command(&[b"SETBIT", b"bm", b"abc", b"1"]))
            .is_err()
    );
    assert!(
        state
            .execute_request(command(&[b"SETBIT", b"bm", b"0", b"2"]))
            .is_err()
    );
    state
        .execute_request(command(&[b"SET", b"text", b"plain"]))
        .unwrap();
    // Strings are bit-addressable in Redis: 'p' = 0x70, whose bit 0 is 0.
    assert_eq!(
        state
            .execute_request(command(&[b"GETBIT", b"text", b"0"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    // List/Hash/Set/Sorted Set keys are WRONGTYPE for every bitmap
    // command.
    state
        .execute_request(command(&[b"HSET", b"hashed", b"field", b"value"]))
        .unwrap();
    let wrong_type = state
        .execute_request(command(&[b"GETBIT", b"hashed", b"0"]))
        .unwrap_err()
        .to_string();
    assert!(wrong_type.contains("WRONGTYPE"));
}

#[test]
fn bitop_follows_redis_on_sources_zero_results_and_shared_keys() {
    let mut state = StateMachine::default();
    // a has bits {0, 1}, b has bits {0, 2}.
    for (key, bits) in [(b"a".as_slice(), [0_u64, 1]), (b"b", [0, 2])] {
        for bit in bits {
            reply(
                &mut state,
                &[b"SETBIT", key, bit.to_string().as_bytes(), b"1"],
            );
        }
    }
    // AND={0}, OR={0,1,2}, XOR={1,2}.
    for (op, expected_bits) in [
        ("AND", vec![0_u64]),
        ("OR", vec![0, 1, 2]),
        ("XOR", vec![1, 2]),
    ] {
        assert_eq!(
            reply(&mut state, &[b"BITOP", op.as_bytes(), b"dest", b"a", b"b"]),
            Frame::Integer(1),
            "{op}"
        );
        for bit in 0..8_u64 {
            let expected = i64::from(expected_bits.contains(&bit));
            assert_eq!(
                reply(
                    &mut state,
                    &[b"GETBIT", b"dest", bit.to_string().as_bytes()]
                ),
                Frame::Integer(expected),
                "{op} bit {bit}"
            );
        }
    }

    // One source is enough, the name is case-insensitive, and the
    // destination may be one of the sources.
    assert_eq!(
        reply(&mut state, &[b"BITOP", b"and", b"copy", b"a"]),
        Frame::Integer(1)
    );
    // a = a XOR b = {1, 2}, then a = NOT a = {0, 3, 4, 5, 6, 7}.
    assert_eq!(
        reply(&mut state, &[b"BITOP", b"Xor", b"a", b"a", b"b"]),
        Frame::Integer(1)
    );
    assert_eq!(
        reply(&mut state, &[b"GETBIT", b"a", b"0"]),
        Frame::Integer(0)
    );
    assert_eq!(
        reply(&mut state, &[b"GETBIT", b"a", b"1"]),
        Frame::Integer(1)
    );
    assert_eq!(
        reply(&mut state, &[b"BITOP", b"NOT", b"a", b"a"]),
        Frame::Integer(1)
    );
    assert_eq!(
        reply(&mut state, &[b"GETBIT", b"a", b"1"]),
        Frame::Integer(0)
    );
    assert_eq!(
        reply(&mut state, &[b"GETBIT", b"a", b"0"]),
        Frame::Integer(1)
    );

    // An all-zero result is still a result: the key stays.
    assert_eq!(
        reply(&mut state, &[b"BITOP", b"AND", b"zero", b"b", b"missing"]),
        Frame::Integer(1)
    );
    assert_eq!(reply(&mut state, &[b"STRLEN", b"zero"]), Frame::Integer(1));
    assert_eq!(
        reply(&mut state, &[b"BITCOUNT", b"zero"]),
        Frame::Integer(0)
    );
    // Only when every source is missing is the destination dropped.
    reply(&mut state, &[b"SET", b"gone", b"value"]);
    assert_eq!(
        reply(&mut state, &[b"BITOP", b"OR", b"gone", b"missing"]),
        Frame::Integer(0)
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"gone"]), Frame::Integer(0));
    assert_eq!(
        reply(&mut state, &[b"BITOP", b"NOT", b"gone", b"missing"]),
        Frame::Integer(0)
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"gone"]), Frame::Integer(0));

    // The set-style operations of Redis 8: the first source against
    // the union of the rest.
    let reseeds: &[(&[u8], &[u64])] = &[(b"a", &[0, 1]), (b"c", &[2])];
    for (key, bits) in reseeds {
        reply(&mut state, &[b"DEL", key]);
        for bit in *bits {
            reply(
                &mut state,
                &[b"SETBIT", key, bit.to_string().as_bytes(), b"1"],
            );
        }
    }
    for (op, sources, expected_bits) in [
        ("DIFF", vec![b"a".as_slice(), b"b", b"c"], vec![1_u64]),
        ("DIFF1", vec![b"a", b"b", b"c"], vec![2]),
        ("ANDOR", vec![b"a", b"b"], vec![0]),
        ("ONE", vec![b"a", b"b", b"c"], vec![1]),
        ("DIFF", vec![b"a"], vec![0, 1]),
        ("DIFF1", vec![b"a"], vec![]),
        ("ANDOR", vec![b"a"], vec![]),
        ("ONE", vec![b"a", b"copy"], vec![]),
    ] {
        let mut parts = vec![b"BITOP".as_slice(), op.as_bytes(), b"out"];
        parts.extend(sources);
        assert_eq!(reply(&mut state, &parts), Frame::Integer(1), "{op}");
        for bit in 0..8_u64 {
            let expected = i64::from(expected_bits.contains(&bit));
            assert_eq!(
                reply(&mut state, &[b"GETBIT", b"out", bit.to_string().as_bytes()]),
                Frame::Integer(expected),
                "{op} bit {bit}"
            );
        }
    }

    // A source or destination of another type fails the whole
    // operation and leaves everything as it was.
    reply(&mut state, &[b"HSET", b"hash", b"f", b"v"]);
    let mixed_types: &[&[&[u8]]] = &[
        &[b"BITOP", b"AND", b"d", b"hash"],
        &[b"BITOP", b"NOT", b"d", b"hash"],
        &[b"BITOP", b"AND", b"hash", b"a"],
        &[b"BITOP", b"NOT", b"hash", b"a"],
    ];
    for parts in mixed_types {
        assert_eq!(error_text(&mut state, parts), WRONG_TYPE, "{parts:?}");
    }
    assert_eq!(
        reply(&mut state, &[b"HGET", b"hash", b"f"]),
        Frame::bulk_string("v")
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"d"]), Frame::Integer(0));

    // Rejections, with Redis's own text.
    let invalid: &[(&[&[u8]], &str)] = &[
        (&[b"BITOP", b"NAND", b"d", b"a"], "ERR syntax error"),
        (
            &[b"BITOP", b"NOT", b"d", b"a", b"b"],
            "ERR BITOP NOT must be called with a single source key.",
        ),
        (
            &[b"BITOP", b"NOT", b"d"],
            "ERR wrong number of arguments for 'bitop' command",
        ),
    ];
    for (parts, expected) in invalid {
        assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
    }

    // Replay determinism.
    let (operation, _) = state
        .prepare_request(command(&[b"BITOP", b"AND", b"replay", b"a", b"b"]))
        .unwrap();
    let mut replay = StateMachine::default();
    for (key, bits) in [(b"a".as_slice(), [0_u64, 1]), (b"b", [0, 2])] {
        for bit in bits {
            reply(
                &mut replay,
                &[b"SETBIT", key, bit.to_string().as_bytes(), b"1"],
            );
        }
    }
    replay.apply(operation.expect("BITOP must replicate"));
    assert_eq!(
        reply(&mut replay, &[b"GETBIT", b"replay", b"0"]),
        Frame::Integer(1)
    );
    assert_eq!(
        reply(&mut replay, &[b"GETBIT", b"replay", b"1"]),
        Frame::Integer(0)
    );
}

#[test]
fn bitcount_and_bitpos_follow_redis_range_rules() {
    let mut state = StateMachine::default();
    // b = 1111 0001 1010 0100: bits {0, 1, 2, 3, 7, 8, 10, 13}; ones
    // is all ones.
    for bit in [0_u64, 1, 2, 3, 7, 8, 10, 13] {
        reply(
            &mut state,
            &[b"SETBIT", b"b", bit.to_string().as_bytes(), b"1"],
        );
    }
    for bit in 0..16_u64 {
        reply(
            &mut state,
            &[b"SETBIT", b"ones", bit.to_string().as_bytes(), b"1"],
        );
    }
    let int = Frame::Integer;
    let cases: &[(&[&[u8]], Frame)] = &[
        (&[b"BITCOUNT", b"b"], int(8)),
        (&[b"BITCOUNT", b"b", b"0", b"-1"], int(8)),
        (&[b"BITCOUNT", b"b", b"0", b"0"], int(5)),
        (&[b"BITCOUNT", b"b", b"1", b"1"], int(3)),
        (&[b"BITCOUNT", b"b", b"2", b"1"], int(0)),
        (&[b"BITCOUNT", b"b", b"5", b"10"], int(0)),
        (&[b"BITCOUNT", b"b", b"-2", b"-2"], int(5)),
        (&[b"BITCOUNT", b"b", b"-1", b"-2"], int(0)),
        (&[b"BITCOUNT", b"missing", b"0", b"-1"], int(0)),
        (&[b"BITCOUNT", b"b", b"0", b"-1", b"BYTE"], int(8)),
        (&[b"BITCOUNT", b"b", b"0", b"7", b"BIT"], int(5)),
        (&[b"BITCOUNT", b"b", b"0", b"8", b"BIT"], int(6)),
        (&[b"BITCOUNT", b"b", b"-8", b"-1", b"BIT"], int(3)),
        (&[b"BITPOS", b"b", b"1"], int(0)),
        (&[b"BITPOS", b"b", b"0"], int(4)),
        (&[b"BITPOS", b"b", b"1", b"1"], int(8)),
        (&[b"BITPOS", b"b", b"0", b"1"], int(9)),
        (&[b"BITPOS", b"b", b"0", b"1", b"1"], int(9)),
        (&[b"BITPOS", b"b", b"1", b"1", b"1"], int(8)),
        (&[b"BITPOS", b"b", b"1", b"100", b"200"], int(-1)),
        (&[b"BITPOS", b"b", b"1", b"1", b"0"], int(-1)),
        (&[b"BITPOS", b"b", b"1", b"5"], int(-1)),
        (&[b"BITPOS", b"b", b"1", b"-100", b"-50"], int(0)),
        (&[b"BITPOS", b"b", b"1", b"0", b"8", b"BIT"], int(0)),
        (&[b"BITPOS", b"b", b"1", b"1", b"7", b"BIT"], int(1)),
        (&[b"BITPOS", b"b", b"0", b"1", b"3", b"BIT"], int(-1)),
        (&[b"BITPOS", b"b", b"1", b"4", b"13", b"BIT"], int(7)),
        (&[b"BITPOS", b"ones", b"0"], int(16)),
        (&[b"BITPOS", b"ones", b"0", b"1"], int(16)),
        (&[b"BITPOS", b"ones", b"0", b"0", b"-1"], int(-1)),
        (&[b"BITPOS", b"ones", b"0", b"0", b"1"], int(-1)),
        (&[b"BITPOS", b"ones", b"0", b"0", b"0"], int(-1)),
        (&[b"BITPOS", b"ones", b"0", b"16"], int(-1)),
        (&[b"BITPOS", b"ones", b"1", b"1", b"1"], int(8)),
        (&[b"BITPOS", b"ones", b"1", b"8", b"15", b"BIT"], int(8)),
        (&[b"BITPOS", b"missing", b"0"], int(0)),
        (&[b"BITPOS", b"missing", b"1"], int(-1)),
        (&[b"BITPOS", b"missing", b"0", b"5", b"10"], int(0)),
    ];
    for (parts, expected) in cases {
        match state.execute_request(command(parts)) {
            Ok((_, actual)) => assert_eq!(actual, *expected, "{parts:?}"),
            Err(error) => panic!("{parts:?}: {error}"),
        }
    }
    let invalid: &[(&[&[u8]], &str)] = &[
        (&[b"BITCOUNT", b"b", b"0"], "ERR syntax error"),
        (&[b"BITCOUNT", b"b", b"0", b"0", b"0"], "ERR syntax error"),
        (
            &[b"BITCOUNT", b"b", b"0", b"0", b"BYTES"],
            "ERR syntax error",
        ),
        (
            &[b"BITCOUNT", b"b", b"x", b"0"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"BITCOUNT", b"b", b"0", b"x"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"BITCOUNT"],
            "ERR wrong number of arguments for 'bitcount' command",
        ),
        (
            &[b"BITPOS", b"b", b"2"],
            "ERR The bit argument must be 1 or 0.",
        ),
        (
            &[b"BITPOS", b"b", b"x"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"BITPOS", b"b", b"1", b"0", b"0", b"BITS"],
            "ERR syntax error",
        ),
        (
            &[b"BITPOS", b"b"],
            "ERR wrong number of arguments for 'bitpos' command",
        ),
        (
            &[b"GETBIT", b"b", b"+1"],
            "ERR bit offset is not an integer or out of range",
        ),
        (
            &[b"GETBIT", b"b", b"4294967296"],
            "ERR bit offset is not an integer or out of range",
        ),
        (
            &[b"SETBIT", b"b", b"0", b"2"],
            "ERR bit is not an integer or out of range",
        ),
    ];
    for (parts, expected) in invalid {
        assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
    }

    // Bitmap commands read and write plain strings, and nothing else.
    reply(&mut state, &[b"HSET", b"hash", b"f", b"v"]);
    let not_strings: &[&[&[u8]]] = &[
        &[b"BITCOUNT", b"hash"],
        &[b"BITPOS", b"hash", b"0"],
        &[b"GETBIT", b"hash", b"0"],
        &[b"SETBIT", b"hash", b"0", b"1"],
    ];
    for parts in not_strings {
        assert_eq!(error_text(&mut state, parts), WRONG_TYPE, "{parts:?}");
    }
    // ...while a plain string is a perfectly good bitmap.
    reply(&mut state, &[b"SET", b"plain", b"1"]);
    assert_eq!(
        reply(&mut state, &[b"BITCOUNT", b"plain"]),
        Frame::Integer(3)
    );

    // A bitmap that turns all zero stays a key, as in Redis.
    reply(&mut state, &[b"SETBIT", b"k", b"0", b"1"]);
    assert_eq!(
        reply(&mut state, &[b"SETBIT", b"k", b"0", b"0"]),
        Frame::Integer(1)
    );
    assert_eq!(reply(&mut state, &[b"EXISTS", b"k"]), Frame::Integer(1));
    assert_eq!(reply(&mut state, &[b"STRLEN", b"k"]), Frame::Integer(1));
}

/// Compatibility matrix for every SET option combination and the
/// EXPIRE/PEXPIRE protocol boundary, driven by an explicit table so the
/// supported surface is readable in one place.

#[test]
fn set_option_matrix_and_expire_boundaries() {
    // (arguments, the whole error) — every rejected combination must
    // fail before any state changes, with the text Redis answers with.
    let syntax = "ERR syntax error";
    let invalid_expire = "ERR invalid expire time in 'set' command";
    let not_integer = "ERR value is not an integer or out of range";
    let invalid: &[(&[&[u8]], &str)] = &[
        (&[b"NX", b"XX"], syntax),
        (&[b"XX", b"NX"], syntax),
        (&[b"NX", b"NX"], syntax),
        (&[b"PX", b"100", b"EX", b"100"], syntax),
        (&[b"EX", b"100", b"PX", b"100"], syntax),
        (&[b"EX", b"100", b"EXAT", b"200"], syntax),
        (&[b"PXAT", b"200", b"KEEPTTL"], syntax),
        (&[b"EX", b"100", b"PXAT", b"200"], syntax),
        (&[b"KEEPTTL", b"KEEPTTL"], syntax),
        (&[b"EX"], syntax),
        (&[b"PX"], syntax),
        (&[b"FOO"], syntax),
        (&[b"EX", b"0"], invalid_expire),
        (&[b"PX", b"-5"], invalid_expire),
        (&[b"PXAT", b"-1"], invalid_expire),
        (&[b"EXAT", b"0"], invalid_expire),
        (&[b"EXAT", b"9999999999999999"], invalid_expire),
        (&[b"EX", b"9223372036854775807"], invalid_expire),
        (&[b"PX", b"99999999999999999999"], not_integer),
        (&[b"EX", b"abc"], not_integer),
        (&[b"EXAT", b"abc"], not_integer),
        (&[b"EX", b"+5"], not_integer),
        (&[b"PX", b"05"], not_integer),
    ];
    for (options, fragment) in invalid {
        let mut state = StateMachine::default();
        let mut arguments = vec![b"SET".to_vec(), b"key".to_vec(), b"value".to_vec()];
        for option in *options {
            arguments.push((*option).to_vec());
        }
        let error = state
            .execute_request(Request::Command(
                arguments
                    .iter()
                    .map(|part| Bytes::copy_from_slice(part))
                    .collect(),
            ))
            .unwrap_err()
            .to_string();
        assert_eq!(
            error, *fragment,
            "SET {options:?} must fail with {fragment:?}"
        );
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::Null,
            "failed SET must leave no trace for {options:?}"
        );
    }

    // Legal combinations: (arguments, preexisting_key, expect_reply,
    // expect_pttl_after — None means no TTL, Some means PTTL returns a
    // value in that range).
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"present", b"old"]))
        .unwrap();

    struct Case {
        name: &'static str,
        arguments: Vec<Vec<u8>>,
        key: &'static [u8],
        reply: Frame,
        get_after: Option<Vec<u8>>,
    }
    let ok = |name, arguments, key, reply, get_after| Case {
        name,
        arguments,
        key,
        reply,
        get_after,
    };
    let cases = vec![
        ok(
            "plain",
            vec![b"SET".to_vec(), b"plain".to_vec(), b"v".to_vec()],
            b"plain",
            Frame::simple_string("OK"),
            Some(b"v".to_vec()),
        ),
        ok(
            "nx-new",
            vec![
                b"SET".to_vec(),
                b"nx-new".to_vec(),
                b"v".to_vec(),
                b"NX".to_vec(),
            ],
            b"nx-new",
            Frame::simple_string("OK"),
            Some(b"v".to_vec()),
        ),
        ok(
            "nx-existing-null",
            vec![
                b"SET".to_vec(),
                b"present".to_vec(),
                b"v".to_vec(),
                b"NX".to_vec(),
            ],
            b"present",
            Frame::Null,
            Some(b"old".to_vec()),
        ),
        ok(
            "xx-existing",
            vec![
                b"SET".to_vec(),
                b"present".to_vec(),
                b"new".to_vec(),
                b"XX".to_vec(),
            ],
            b"present",
            Frame::simple_string("OK"),
            Some(b"new".to_vec()),
        ),
        ok(
            "xx-missing-null",
            vec![
                b"SET".to_vec(),
                b"xx-missing".to_vec(),
                b"v".to_vec(),
                b"XX".to_vec(),
            ],
            b"xx-missing",
            Frame::Null,
            None,
        ),
        ok(
            "ex",
            vec![
                b"SET".to_vec(),
                b"ex".to_vec(),
                b"v".to_vec(),
                b"EX".to_vec(),
                b"10".to_vec(),
            ],
            b"ex",
            Frame::simple_string("OK"),
            Some(b"v".to_vec()),
        ),
        ok(
            "px",
            vec![
                b"SET".to_vec(),
                b"px".to_vec(),
                b"v".to_vec(),
                b"PX".to_vec(),
                b"10000".to_vec(),
            ],
            b"px",
            Frame::simple_string("OK"),
            Some(b"v".to_vec()),
        ),
        ok(
            "exat",
            vec![
                b"SET".to_vec(),
                b"exat".to_vec(),
                b"v".to_vec(),
                b"EXAT".to_vec(),
                b"11000".to_vec(),
            ],
            b"exat",
            Frame::simple_string("OK"),
            Some(b"v".to_vec()),
        ),
        ok(
            "pxat",
            vec![
                b"SET".to_vec(),
                b"pxat".to_vec(),
                b"v".to_vec(),
                b"PXAT".to_vec(),
                b"11000000".to_vec(),
            ],
            b"pxat",
            Frame::simple_string("OK"),
            Some(b"v".to_vec()),
        ),
        ok(
            "nx-px",
            vec![
                b"SET".to_vec(),
                b"nx-px".to_vec(),
                b"v".to_vec(),
                b"NX".to_vec(),
                b"PX".to_vec(),
                b"5000".to_vec(),
            ],
            b"nx-px",
            Frame::simple_string("OK"),
            Some(b"v".to_vec()),
        ),
        ok(
            "xx-keppttl",
            vec![
                b"SET".to_vec(),
                b"present".to_vec(),
                b"kept".to_vec(),
                b"XX".to_vec(),
                b"KEEPTTL".to_vec(),
            ],
            b"present",
            Frame::simple_string("OK"),
            Some(b"kept".to_vec()),
        ),
        ok(
            "get-overwrite",
            vec![
                b"SET".to_vec(),
                b"present".to_vec(),
                b"newer".to_vec(),
                b"GET".to_vec(),
            ],
            b"present",
            // "present" holds "kept" at this point in the shared state.
            Frame::bulk_string("kept"),
            Some(b"newer".to_vec()),
        ),
        ok(
            "get-missing-null",
            vec![
                b"SET".to_vec(),
                b"get-missing".to_vec(),
                b"v".to_vec(),
                b"GET".to_vec(),
            ],
            b"get-missing",
            Frame::Null,
            Some(b"v".to_vec()),
        ),
        ok(
            "nx-px-get",
            vec![
                b"SET".to_vec(),
                b"nx-px-get".to_vec(),
                b"v".to_vec(),
                b"NX".to_vec(),
                b"PX".to_vec(),
                b"5000".to_vec(),
                b"GET".to_vec(),
            ],
            b"nx-px-get",
            Frame::Null,
            Some(b"v".to_vec()),
        ),
    ];
    for case in &cases {
        let reply = state
            .execute_request(Request::Command(
                case.arguments
                    .iter()
                    .map(|part| Bytes::copy_from_slice(part))
                    .collect(),
            ))
            .unwrap()
            .1;
        assert_eq!(reply, case.reply, "case {}", case.name);
        let get = state
            .execute_request(command(&[b"GET", case.key]))
            .unwrap()
            .1;
        match &case.get_after {
            Some(value) => {
                assert_eq!(get, Frame::bulk_string(value.clone()), "case {}", case.name)
            }
            None => assert_eq!(get, Frame::Null, "case {}", case.name),
        }
    }

    // KEEPTTL inherits a live TTL; a plain overwrite clears it.
    state
        .execute_request(command(&[b"SET", b"ttl", b"v", b"PX", b"8000"]))
        .unwrap();
    state
        .execute_request(command(&[b"SET", b"ttl", b"kept", b"KEEPTTL"]))
        .unwrap();
    let pttl = state
        .execute_request(command(&[b"PTTL", b"ttl"]))
        .unwrap()
        .1;
    assert!(
        matches!(pttl, Frame::Integer(ms) if ms > 0 && ms <= 8000),
        "KEEPTTL must preserve the TTL, got {pttl:?}"
    );
    state
        .execute_request(command(&[b"SET", b"ttl", b"cleared"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"ttl"]))
            .unwrap()
            .1,
        Frame::Integer(-1),
        "a plain overwrite clears the TTL"
    );

    // EXPIRE/PEXPIRE boundary: missing key, already-expired key, zero,
    // negative, non-integer, and second-level rounding of PTTL.
    assert_eq!(
        state
            .execute_request(command(&[b"EXPIRE", b"missing", b"10"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    state
        .execute_request(command(&[b"SET", b"gone", b"v", b"PX", b"1"]))
        .unwrap();
    state.advance_logical_time(1_000);
    assert_eq!(
        state
            .execute_request(command(&[b"EXPIRE", b"gone", b"10"]))
            .unwrap()
            .1,
        Frame::Integer(0),
        "an already-expired key reports 0"
    );
    state
        .execute_request(command(&[b"SET", b"e", b"v"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"EXPIRE", b"e", b"0"]))
            .unwrap()
            .1,
        Frame::Integer(1),
        "non-positive expiry is accepted and expires immediately"
    );
    assert_eq!(
        state.execute_request(command(&[b"GET", b"e"])).unwrap().1,
        Frame::Null
    );
    state
        .execute_request(command(&[b"SET", b"e2", b"v"]))
        .unwrap();
    assert!(
        state
            .execute_request(command(&[b"PEXPIRE", b"e2", b"abc"]))
            .is_err(),
        "non-integer TTL must be a protocol error"
    );
    state
        .execute_request(command(&[b"SET", b"e3", b"v"]))
        .unwrap();
    state
        .execute_request(command(&[b"EXPIRE", b"e3", b"1"]))
        .unwrap();
    assert_eq!(
        state.execute_request(command(&[b"PTTL", b"e3"])).unwrap().1,
        Frame::Integer(1000),
        "EXPIRE converts seconds to milliseconds exactly"
    );
}

#[test]
fn scan_holds_its_place_while_keys_come_and_go() {
    // What one page said, as names.
    fn page(state: &mut StateMachine, request: &[&[u8]]) -> (usize, Vec<Vec<u8>>) {
        let (next, elements) = scan_parts(state.execute_request(command(request)).unwrap().1);
        let names = elements
            .into_iter()
            .map(|frame| match frame {
                Frame::BulkString(name) => name.to_vec(),
                other => panic!("scan answers bulk strings, got {other:?}"),
            })
            .collect();
        (next, names)
    }
    // A walk from cursor 0 to cursor 0 with COUNT and the options in
    // `tail`, `after` running between pages on what the page returned
    // and its number.
    fn walk(
        state: &mut StateMachine,
        head: &[&[u8]],
        tail: &[&[u8]],
        mut after: impl FnMut(&mut StateMachine, &[Vec<u8>], usize),
    ) -> (Vec<Vec<u8>>, usize) {
        let (mut cursor, mut pages, mut all) = (0_usize, 0_usize, Vec::new());
        loop {
            let cursor_text = cursor.to_string();
            let mut request: Vec<&[u8]> = head.to_vec();
            request.extend_from_slice(&[cursor_text.as_bytes()]);
            request.extend_from_slice(tail);
            let (next, names) = page(state, &request);
            pages += 1;
            assert!(pages < 10_000, "the cursor goes round in circles");
            assert!(
                next <= i64::MAX as usize,
                "a cursor is an integer a client can hold"
            );
            all.extend(names.iter().cloned());
            after(state, &names, pages);
            if next == 0 {
                return (all, pages);
            }
            assert_ne!(
                next, cursor,
                "a page that is not the last one moves the cursor"
            );
            cursor = next;
        }
    }
    let names = |raw: &[Vec<u8>]| -> Vec<String> {
        let mut names = raw
            .iter()
            .map(|name| String::from_utf8_lossy(name).into_owned())
            .collect::<Vec<_>>();
        names.sort();
        names
    };

    // The oldest pattern there is: scan, delete what came back, go on.
    // Nothing may slip past, and nothing may come back twice.
    let mut state = StateMachine::default();
    for step in 0..200 {
        let name = format!("key:{step:04}");
        state
            .execute_request(command(&[b"SET", name.as_bytes(), b"v"]))
            .unwrap();
    }
    let (returned, pages) = walk(
        &mut state,
        &[b"SCAN"],
        &[b"COUNT", b"10"],
        |state, names, _| {
            for name in names {
                assert_eq!(
                    state.execute_request(command(&[b"DEL", name])).unwrap().1,
                    Frame::Integer(1),
                    "{} was gone already",
                    String::from_utf8_lossy(name)
                );
            }
        },
    );
    assert_eq!(
        returned.len(),
        200,
        "every key came back before it was deleted"
    );
    assert_eq!(names(&returned).len(), 200, "none came back twice");
    assert!(pages >= 20, "{pages} pages");
    assert_eq!(
        state.execute_request(command(&[b"DBSIZE"])).unwrap().1,
        Frame::Integer(0)
    );

    // Between pages, keys that were not reached yet leave and others
    // arrive: every key that stayed is still reached, and a walk over
    // an unchanging keyspace sees exactly what is there.
    let mut state = StateMachine::default();
    let mut live = std::collections::BTreeSet::new();
    for step in 0..300 {
        let name = format!("key:{step:04}");
        state
            .execute_request(command(&[b"SET", name.as_bytes(), b"v"]))
            .unwrap();
        assert!(live.insert(name));
    }
    let mut reached = std::collections::BTreeSet::new();
    let (first, _) = walk(
        &mut state,
        &[b"SCAN"],
        &[b"COUNT", b"7"],
        |state, names, number| {
            for name in names {
                assert!(
                    reached.insert(String::from_utf8_lossy(name).into_owned()),
                    "a key came back twice"
                );
            }
            let leaving = live
                .difference(&reached)
                .take(number % 4)
                .cloned()
                .collect::<Vec<_>>();
            for name in &leaving {
                state
                    .execute_request(command(&[b"DEL", name.as_bytes()]))
                    .unwrap();
                assert!(live.remove(name));
            }
            for step in 0..number % 3 {
                let name = format!("new:{number}:{step}");
                state
                    .execute_request(command(&[b"SET", name.as_bytes(), b"v"]))
                    .unwrap();
                assert!(live.insert(name));
            }
        },
    );
    let missed: Vec<String> = live
        .iter()
        .filter(|name| name.starts_with("key:") && !reached.contains(*name))
        .cloned()
        .collect();
    assert!(
        missed.is_empty(),
        "keys that stayed and were never reached: {missed:?}"
    );
    assert_eq!(first.len(), reached.len());
    let (again, _) = walk(&mut state, &[b"SCAN"], &[b"COUNT", b"5"], |_, _, _| {});
    assert_eq!(names(&again), live.into_iter().collect::<Vec<_>>());

    // MATCH and TYPE keep what fits out of what a page examined, so
    // the cursor moves on and a page may be empty before the end.
    let mut state = StateMachine::default();
    let seeds: &[&[&[u8]]] = &[
        &[b"SET", b"beta", b"1"],
        &[b"SET", b"alpha", b"1"],
        &[b"RPUSH", b"alist", b"a"],
        &[b"SADD", b"aset", b"a"],
        &[b"ZADD", b"azset", b"1", b"a"],
        &[b"HSET", b"ahash", b"f", b"v"],
        &[b"XADD", b"astream", b"1-0", b"f", b"v"],
    ];
    for seed in seeds {
        state.execute_request(command(seed)).unwrap();
    }
    let (matched, _) = walk(
        &mut state,
        &[b"SCAN"],
        &[b"MATCH", b"a*", b"COUNT", b"1"],
        |_, _, _| {},
    );
    assert_eq!(
        names(&matched),
        ["ahash", "alist", "alpha", "aset", "astream", "azset"]
    );
    let (lists, _) = walk(
        &mut state,
        &[b"SCAN"],
        &[b"TYPE", b"list", b"COUNT", b"1"],
        |_, _, _| {},
    );
    assert_eq!(names(&lists), ["alist"]);
    let (everything, _) = walk(
        &mut state,
        &[b"SCAN"],
        &[b"TYPE", b"nosuchtype", b"COUNT", b"2"],
        |_, _, _| {},
    );
    assert_eq!(
        everything.len(),
        7,
        "a name that is no type filters nothing"
    );

    // Expired keys never appear.
    state
        .execute_request(command(&[b"SET", b"ephemeral", b"v", b"PX", b"1"]))
        .unwrap();
    state.advance_logical_time(1_000);
    let (visible, _) = walk(&mut state, &[b"SCAN"], &[], |_, _, _| {});
    assert!(!visible.iter().any(|name| name == b"ephemeral"));

    // HSCAN answers field and value, and deleting what a page returned
    // loses nothing there either.
    for step in 0..60 {
        let (field, value, member) = (
            format!("f{step:03}"),
            format!("v{step}"),
            format!("m{step:03}"),
        );
        state
            .execute_request(command(&[
                b"HSET",
                b"h",
                field.as_bytes(),
                value.as_bytes(),
            ]))
            .unwrap();
        state
            .execute_request(command(&[b"SADD", b"s", member.as_bytes()]))
            .unwrap();
        let (score, sorted_member) = (step.to_string(), format!("zm{step:03}"));
        state
            .execute_request(command(&[
                b"ZADD",
                b"z",
                score.as_bytes(),
                sorted_member.as_bytes(),
            ]))
            .unwrap();
    }
    let (pairs, _) = walk(
        &mut state,
        &[b"HSCAN", b"h"],
        &[b"COUNT", b"9"],
        |state, names, _| {
            for pair in names.chunks(2) {
                assert_eq!(pair.len(), 2, "a field always brings its value");
                assert_eq!(
                    state
                        .execute_request(command(&[b"HDEL", b"h", &pair[0]]))
                        .unwrap()
                        .1,
                    Frame::Integer(1)
                );
            }
        },
    );
    let mut fields = Vec::new();
    for pair in pairs.chunks(2) {
        assert_eq!(pair.len(), 2, "a field always brings its value");
        let field = String::from_utf8_lossy(&pair[0]).into_owned();
        let number: usize = field[1..].parse().unwrap();
        assert_eq!(pair[1].as_slice(), format!("v{number}").as_bytes());
        fields.push(field);
    }
    fields.sort();
    assert_eq!(
        fields,
        (0..60)
            .map(|step| format!("f{step:03}"))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        state
            .execute_request(command(&[b"EXISTS", b"h"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    let (members, _) = walk(
        &mut state,
        &[b"SSCAN", b"s"],
        &[b"COUNT", b"7"],
        |_, _, _| {},
    );
    assert_eq!(
        names(&members),
        (0..60)
            .map(|step| format!("m{step:03}"))
            .collect::<Vec<_>>()
    );
    let (pairs, _) = walk(
        &mut state,
        &[b"ZSCAN", b"z"],
        &[b"COUNT", b"7"],
        |_, _, _| {},
    );
    let mut scored: Vec<(String, String)> = pairs
        .chunks(2)
        .map(|pair| {
            (
                String::from_utf8_lossy(&pair[0]).into_owned(),
                String::from_utf8_lossy(&pair[1]).into_owned(),
            )
        })
        .collect();
    scored.sort();
    assert_eq!(
        scored,
        (0..60)
            .map(|step| (format!("zm{step:03}"), step.to_string()))
            .collect::<Vec<_>>()
    );

    // The answers Redis gives to what it will not take.
    let invalid: &[(&[&[u8]], &str)] = &[
        (
            &[b"SCAN"],
            "ERR wrong number of arguments for 'scan' command",
        ),
        (&[b"SCAN", b"x"], "ERR invalid cursor"),
        (&[b"SCAN", b"-1"], "ERR invalid cursor"),
        (&[b"SCAN", b""], "ERR invalid cursor"),
        (&[b"SCAN", b"1 "], "ERR invalid cursor"),
        (&[b"SCAN", b"0", b"1"], "ERR syntax error"),
        (&[b"SCAN", b"0", b"FOO"], "ERR syntax error"),
        (&[b"SCAN", b"0", b"NOVALUES"], "ERR syntax error"),
        (&[b"SCAN", b"0", b"COUNT"], "ERR syntax error"),
        (
            &[b"SCAN", b"0", b"COUNT", b"x"],
            "ERR value is not an integer or out of range",
        ),
        (&[b"SCAN", b"0", b"COUNT", b"0"], "ERR syntax error"),
        (&[b"SCAN", b"0", b"COUNT", b"-1"], "ERR syntax error"),
        (&[b"SCAN", b"0", b"MATCH"], "ERR syntax error"),
        (&[b"SCAN", b"0", b"TYPE"], "ERR syntax error"),
        (
            &[b"HSCAN", b"h"],
            "ERR wrong number of arguments for 'hscan' command",
        ),
        (&[b"HSCAN", b"h", b"x"], "ERR invalid cursor"),
        (&[b"HSCAN", b"h", b"0", b"FOO"], "ERR syntax error"),
        (
            &[b"HSCAN", b"h", b"0", b"COUNT", b"x"],
            "ERR value is not an integer or out of range",
        ),
        (&[b"HSCAN", b"h", b"0", b"NOVALUES"], "ERR syntax error"),
        (
            &[b"HSCAN", b"h", b"0", b"TYPE", b"hash"],
            "ERR syntax error",
        ),
        (&[b"SSCAN", b"s", b"x"], "ERR invalid cursor"),
        (&[b"ZSCAN", b"z", b"x"], "ERR invalid cursor"),
    ];
    for (request, expected) in invalid {
        assert_eq!(
            state
                .execute_request(command(request))
                .unwrap_err()
                .to_string(),
            *expected,
            "{request:?}"
        );
    }
    // A scan of the wrong shape is a WRONGTYPE, and of a missing key
    // an empty page.
    let wrong_shape: &[&[&[u8]]] = &[
        &[b"HSCAN", b"s", b"0"],
        &[b"SSCAN", b"z", b"0"],
        &[b"ZSCAN", b"s", b"0"],
        &[b"HSCAN", b"alpha", b"0"],
    ];
    for request in wrong_shape {
        assert!(
            state
                .execute_request(command(request))
                .unwrap_err()
                .to_string()
                .starts_with("WRONGTYPE"),
            "{request:?}"
        );
    }
    assert_eq!(
        state
            .execute_request(command(&[b"HSCAN", b"missing", b"0", b"COUNT", b"3"]))
            .unwrap()
            .1,
        Frame::Array(vec![Frame::bulk_string("0"), Frame::Array(Vec::new())])
    );
}

#[test]
fn keys_rename_unlink_and_flush_answer_like_redis() {
    let mut state = StateMachine::default();
    let int = Frame::Integer;
    let ok = Frame::simple_string("OK");
    let bulk = Frame::bulk_string;
    let no_such_key = "ERR no such key";
    let arity = |name: &str| format!("ERR wrong number of arguments for '{name}' command");
    committed(
        &mut state,
        &[
            b"MSET", b"a", b"1", b"ab", b"2", b"abc", b"3", b"b", b"4", b"h:llo", b"5", b"a?c",
            b"6", b"a[c", b"7", b"a-b", b"8",
        ],
    );
    committed(&mut state, &[b"RPUSH", b"list", b"x"]);
    // Every live key, in byte order.
    assert_eq!(
        committed(&mut state, &[b"KEYS", b"*"]),
        Frame::Array(vec![
            bulk("a"),
            bulk("a-b"),
            bulk("a?c"),
            bulk("a[c"),
            bulk("ab"),
            bulk("abc"),
            bulk("b"),
            bulk("h:llo"),
            bulk("list"),
        ])
    );
    // The pattern rules, with what Redis answers for each.
    let cases: &[(&[&[u8]], Vec<Frame>)] = &[
        (
            &[b"KEYS", b"a*"],
            vec![
                bulk("a"),
                bulk("a-b"),
                bulk("a?c"),
                bulk("a[c"),
                bulk("ab"),
                bulk("abc"),
            ],
        ),
        (
            &[b"KEYS", b"a?c"],
            vec![bulk("a?c"), bulk("a[c"), bulk("abc")],
        ),
        (&[b"KEYS", b"a[bc]"], vec![bulk("ab")]),
        (&[b"KEYS", b"a[^b]"], vec![]),
        (&[b"KEYS", b"a[a-c]"], vec![bulk("ab")]),
        (&[b"KEYS", b"a[a-c-e]"], vec![bulk("ab")]),
        (&[b"KEYS", b"a[b-a]"], vec![bulk("ab")]),
        (&[b"KEYS", b"a[]"], vec![]),
        (&[b"KEYS", b"a[]c"], vec![]),
        (&[b"KEYS", b"a["], vec![]),
        (&[b"KEYS", b"*[*"], vec![]),
        (&[b"KEYS", b"h?:llo"], vec![]),
        (&[b"KEYS", b"h\\:llo"], vec![bulk("h:llo")]),
        (&[b"KEYS", b"a\\?c"], vec![bulk("a?c")]),
        (&[b"KEYS", b"a\\x"], vec![]),
        (&[b"KEYS", b"[a-"], vec![bulk("a")]),
        (&[b"KEYS", b"[bc"], vec![bulk("b")]),
        (&[b"KEYS", b"ab["], vec![]),
        (&[b"KEYS", b"ab[c"], vec![bulk("abc")]),
        (&[b"KEYS", b"a-b"], vec![bulk("a-b")]),
        (&[b"KEYS", b"a[b"], vec![bulk("ab")]),
        (
            &[b"KEYS", b"a??"],
            vec![bulk("a-b"), bulk("a?c"), bulk("a[c"), bulk("abc")],
        ),
        (&[b"KEYS", b"*-b"], vec![bulk("a-b")]),
        (&[b"KEYS", b"a[^]"], vec![bulk("ab")]),
        (&[b"KEYS", b""], vec![]),
        (&[b"KEYS", b"a"], vec![bulk("a")]),
        (
            &[b"KEYS", b"**"],
            vec![
                bulk("a"),
                bulk("a-b"),
                bulk("a?c"),
                bulk("a[c"),
                bulk("ab"),
                bulk("abc"),
                bulk("b"),
                bulk("h:llo"),
                bulk("list"),
            ],
        ),
    ];
    for (parts, expected) in cases {
        assert_eq!(
            committed(&mut state, parts),
            Frame::Array(expected.clone()),
            "{parts:?}"
        );
    }
    assert_eq!(committed_error(&mut state, &[b"KEYS"]), arity("keys"));
    assert_eq!(
        committed_error(&mut state, &[b"KEYS", b"*", b"*"]),
        arity("keys")
    );
    // An expired key is not listed, though it is still in the store.
    committed(&mut state, &[b"SET", b"gone", b"v", b"PXAT", b"1"]);
    state.advance_logical_time(2);
    assert_eq!(
        committed(&mut state, &[b"KEYS", b"g*"]),
        Frame::Array(vec![])
    );

    // RENAME moves the value with its TTL, and the reply says so.
    committed(&mut state, &[b"SET", b"t", b"1", b"EX", b"100"]);
    assert_eq!(committed(&mut state, &[b"RENAME", b"t", b"u"]), ok);
    assert_eq!(committed(&mut state, &[b"GET", b"u"]), bulk("1"));
    assert_eq!(committed(&mut state, &[b"TTL", b"u"]), int(100));
    assert_eq!(committed(&mut state, &[b"EXISTS", b"t"]), int(0));
    assert_eq!(committed(&mut state, &[b"RENAME", b"list", b"u"]), ok);
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"u"]),
        Frame::simple_string("list")
    );
    // Renaming a key to itself changes nothing.
    assert_eq!(committed(&mut state, &[b"RENAME", b"u", b"u"]), ok);
    assert_eq!(committed(&mut state, &[b"RENAMENX", b"u", b"u"]), int(0));
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"u"]),
        Frame::simple_string("list")
    );
    // RENAMENX only moves into a free name.
    assert_eq!(committed(&mut state, &[b"RENAMENX", b"u", b"z"]), int(1));
    assert_eq!(committed(&mut state, &[b"EXISTS", b"u"]), int(0));
    assert_eq!(committed(&mut state, &[b"RENAMENX", b"z", b"a"]), int(0));
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"z"]),
        Frame::simple_string("list")
    );
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"a"]),
        Frame::simple_string("string")
    );
    // A missing source is the error, whatever the destination.
    let missing_source: &[&[&[u8]]] = &[
        &[b"RENAME", b"nope", b"y"],
        &[b"RENAMENX", b"nope", b"y"],
        &[b"RENAMENX", b"nope", b"a"],
    ];
    for parts in missing_source {
        assert_eq!(committed_error(&mut state, parts), no_such_key, "{parts:?}");
    }
    assert_eq!(
        committed_error(&mut state, &[b"RENAME", b"a"]),
        arity("rename")
    );
    assert_eq!(
        committed_error(&mut state, &[b"RENAMENX", b"a"]),
        arity("renamenx")
    );
    // A WATCH on either name sees a rename.
    let watched = state.key_versions(&[Bytes::from_static(b"a"), Bytes::from_static(b"free")]);
    committed(&mut state, &[b"RENAME", b"a", b"free"]);
    assert_ne!(
        state.key_versions(&[Bytes::from_static(b"a"), Bytes::from_static(b"free")]),
        watched
    );

    // UNLINK counts the keys it removed, each once.
    committed(&mut state, &[b"SET", b"x", b"1"]);
    assert_eq!(
        committed(&mut state, &[b"UNLINK", b"x", b"ab", b"x"]),
        int(2)
    );
    assert_eq!(committed(&mut state, &[b"UNLINK", b"nope"]), int(0));
    assert_eq!(committed_error(&mut state, &[b"UNLINK"]), arity("unlink"));
    assert_eq!(committed(&mut state, &[b"EXISTS", b"ab"]), int(0));

    // FLUSHALL and FLUSHDB drop everything, with its TTLs and its size.
    assert!(state.memory_usage() > 0);
    let flushes: &[&[&[u8]]] = &[
        &[b"FLUSHALL"],
        &[b"FLUSHALL", b"ASYNC"],
        &[b"FLUSHALL", b"SYNC"],
        &[b"FLUSHDB"],
        &[b"FLUSHDB", b"async"],
    ];
    for parts in flushes {
        committed(&mut state, &[b"SET", b"k", b"v", b"EX", b"10"]);
        assert_eq!(committed(&mut state, parts), ok, "{parts:?}");
        assert_eq!(committed(&mut state, &[b"DBSIZE"]), int(0));
        assert_eq!(state.memory_usage(), 0);
        assert!(!state.expiration_due());
    }
    assert_eq!(
        committed_error(&mut state, &[b"FLUSHALL", b"FOO"]),
        "ERR syntax error"
    );
    assert_eq!(
        committed_error(&mut state, &[b"FLUSHDB", b"FOO"]),
        "ERR syntax error"
    );
    // Naming both modes is a syntax error; naming one twice is not.
    assert_eq!(
        committed_error(&mut state, &[b"FLUSHALL", b"ASYNC", b"SYNC"]),
        "ERR syntax error"
    );
    assert_eq!(committed(&mut state, &[b"FLUSHDB", b"SYNC", b"sync"]), ok);
    // The store works on after a flush, and the counter still matches a recount.
    committed(&mut state, &[b"SET", b"after", b"v", b"PX", b"60000"]);
    assert_eq!(committed(&mut state, &[b"DBSIZE"]), int(1));
    let mut recount = state.clone();
    recount.recompute_memory();
    assert_eq!(recount.memory_usage(), state.memory_usage());
}

#[test]
fn sorted_sets_answer_like_redis() {
    let mut state = StateMachine::default();
    let int = Frame::Integer;
    let bulk = Frame::bulk_string;
    fn members(names: &[&str]) -> Frame {
        Frame::Array(
            names
                .iter()
                .map(|name| Frame::bulk_string((*name).to_string()))
                .collect(),
        )
    }
    fn scored(pairs: &[(&str, &str)]) -> Frame {
        Frame::Array(
            pairs
                .iter()
                .flat_map(|(member, score)| {
                    [
                        Frame::bulk_string((*member).to_string()),
                        Frame::bulk_string((*score).to_string()),
                    ]
                })
                .collect(),
        )
    }
    let empty = Frame::Array(Vec::new());
    let not_a_float = "ERR value is not a valid float";
    let not_an_integer = "ERR value is not an integer or out of range";

    // The flags: NX leaves a member it has alone, XX leaves out one it
    // does not have, GT and LT only move a score one way (and still add
    // what is missing), and CH counts the moves.
    assert_eq!(
        committed(
            &mut state,
            &[b"ZADD", b"z", b"1", b"a", b"2", b"b", b"3", b"c"]
        ),
        int(3)
    );
    assert_eq!(
        committed(&mut state, &[b"ZADD", b"z", b"NX", b"9", b"a", b"7", b"d"]),
        int(1)
    );
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"a"]), bulk("1"));
    assert_eq!(
        committed(&mut state, &[b"ZADD", b"z", b"XX", b"9", b"a", b"7", b"e"]),
        int(0)
    );
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"a"]), bulk("9"));
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"e"]), Frame::Null);
    assert_eq!(
        committed(
            &mut state,
            &[
                b"ZADD", b"z", b"CH", b"GT", b"8", b"a", b"1", b"b", b"2", b"c"
            ]
        ),
        int(0)
    );
    assert_eq!(
        committed(
            &mut state,
            &[
                b"ZADD", b"z", b"CH", b"LT", b"1", b"b", b"5", b"c", b"5", b"new"
            ]
        ),
        int(2)
    );
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"b"]), bulk("1"));
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"c"]), bulk("3"));
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"new"]), bulk("5"));
    // A member named twice is judged in order, and XX never brings a
    // key into being.
    assert_eq!(
        committed(&mut state, &[b"ZADD", b"z", b"CH", b"3", b"a", b"4", b"a"]),
        int(2)
    );
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"a"]), bulk("4"));
    assert_eq!(
        committed(&mut state, &[b"ZADD", b"z", b"XX", b"GT", b"1", b"x"]),
        int(0)
    );
    assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"x"]), Frame::Null);
    assert_eq!(
        committed(&mut state, &[b"ZADD", b"fresh", b"XX", b"1", b"x"]),
        int(0)
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"fresh"]), int(0));
    let incompatible = "ERR GT, LT, and/or NX options at the same time are not compatible";
    let invalid: &[(&[&[u8]], &str)] = &[
        (
            &[b"ZADD", b"z", b"NX", b"XX", b"1", b"x"],
            "ERR XX and NX options at the same time are not compatible",
        ),
        (&[b"ZADD", b"z", b"NX", b"GT", b"1", b"x"], incompatible),
        (&[b"ZADD", b"z", b"NX", b"LT", b"1", b"x"], incompatible),
        (&[b"ZADD", b"z", b"GT", b"LT", b"1", b"x"], incompatible),
        (
            &[b"ZADD", b"z", b"NX"],
            "ERR wrong number of arguments for 'zadd' command",
        ),
        (
            &[b"ZADD", b"z", b"1"],
            "ERR wrong number of arguments for 'zadd' command",
        ),
        (&[b"ZADD", b"z", b"1", b"a", b"2"], "ERR syntax error"),
        (&[b"ZADD", b"z", b"abc", b"m"], not_a_float),
        (&[b"ZADD", b"z", b"nan", b"m"], not_a_float),
        (&[b"ZINCRBY", b"z", b"nan", b"m"], not_a_float),
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"LIMIT", b"0", b"5"],
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ),
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"BYLEX"],
            "ERR syntax error",
        ),
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"BYLEX", b"WITHSCORES"],
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        ),
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"REV", b"REV"],
            "ERR syntax error",
        ),
        (&[b"ZRANGE", b"z", b"0", b"1", b"FOO"], "ERR syntax error"),
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"1"],
            "ERR syntax error",
        ),
        (
            &[
                b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"x", b"1",
            ],
            not_an_integer,
        ),
        (
            &[b"ZRANGE", b"z"],
            "ERR wrong number of arguments for 'zrange' command",
        ),
        (
            &[b"ZRANGE", b"z", b"x", b"1", b"BYSCORE"],
            "ERR min or max is not a float",
        ),
        (
            &[
                b"ZRANGE",
                b"z",
                b"1",
                b"2",
                b"BYSCORE",
                b"WITHSCORES",
                b"LIMIT",
                b"1",
            ],
            "ERR syntax error",
        ),
        (
            &[b"ZRANGE", b"z", b"1", b"2", b"BYLEX"],
            "ERR min or max is not a valid string range item",
        ),
        (
            &[b"ZRANGE", b"z", b"-", b"", b"BYLEX"],
            "ERR min or max is not a valid string range item",
        ),
        (
            &[b"ZRANGE", b"z", b"[a", b"+", b"BYLEX", b"LIMIT", b"x"],
            "ERR syntax error",
        ),
        (
            &[b"ZREVRANGE", b"z", b"0", b"1", b"FOO"],
            "ERR syntax error",
        ),
        (
            &[b"ZRANGEBYSCORE", b"z", b"1"],
            "ERR wrong number of arguments for 'zrangebyscore' command",
        ),
        (
            &[b"ZRANGEBYSCORE", b"z", b"1", b"2", b"FOO"],
            "ERR syntax error",
        ),
        (
            &[b"ZRANGEBYSCORE", b"z", b"1", b"2", b"LIMIT", b"0"],
            "ERR syntax error",
        ),
        (
            &[b"ZCOUNT", b"z", b"x", b"3"],
            "ERR min or max is not a float",
        ),
        (
            &[b"ZCOUNT", b"z", b"1"],
            "ERR wrong number of arguments for 'zcount' command",
        ),
        (&[b"ZPOPMIN", b"z", b"x"], not_an_integer),
        (&[b"ZPOPMIN", b"z", b"-1"], not_an_integer),
        (
            &[b"ZPOPMIN"],
            "ERR wrong number of arguments for 'zpopmin' command",
        ),
    ];
    for (parts, expected) in invalid {
        assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
    }

    // Scores: the infinities are values, and the two zeros are one
    // score, so they sort by name.
    for (text, printed, added) in [
        ("inf", "inf", 1),
        ("-inf", "-inf", 0),
        ("+inf", "inf", 0),
        ("Infinity", "inf", 0),
    ] {
        assert_eq!(
            committed(&mut state, &[b"ZADD", b"z", text.as_bytes(), b"s"]),
            int(added)
        );
        assert_eq!(
            committed(&mut state, &[b"ZSCORE", b"z", b"s"]),
            bulk(printed)
        );
    }
    committed(&mut state, &[b"ZADD", b"z", b"100", b"s"]);
    for (member, score) in [("n", "-inf"), ("i", "inf"), ("z1", "-0"), ("z0", "0")] {
        committed(
            &mut state,
            &[b"ZADD", b"z", score.as_bytes(), member.as_bytes()],
        );
    }
    let ranges: &[(&[&[u8]], Frame)] = &[
        (
            &[b"ZRANGE", b"z", b"0", b"-1"],
            members(&["n", "z0", "z1", "b", "c", "a", "new", "d", "s", "i"]),
        ),
        (
            &[b"ZREVRANGE", b"z", b"0", b"-1"],
            members(&["i", "s", "d", "new", "a", "c", "b", "z1", "z0", "n"]),
        ),
        (
            &[b"ZRANGE", b"z", b"0", b"3", b"WITHSCORES"],
            scored(&[("n", "-inf"), ("z0", "0"), ("z1", "-0"), ("b", "1")]),
        ),
        (
            &[b"ZRANGE", b"z", b"0", b"3", b"REV"],
            members(&["i", "s", "d", "new"]),
        ),
        (
            &[b"ZRANGE", b"z", b"7", b"9", b"REV"],
            members(&["z1", "z0", "n"]),
        ),
        (&[b"ZRANGE", b"z", b"3", b"0", b"REV"], empty.clone()),
        (&[b"ZRANGE", b"z", b"0", b"1", b"REV"], members(&["i", "s"])),
        (&[b"ZRANGE", b"z", b"0", b"-1", b"BYSCORE"], empty.clone()),
        (
            &[
                b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"0", b"3",
            ],
            members(&["n", "z0", "z1"]),
        ),
        (
            &[
                b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"2", b"3",
            ],
            members(&["z1", "b", "c"]),
        ),
        (
            &[
                b"ZRANGE", b"z", b"+inf", b"-inf", b"BYSCORE", b"REV", b"LIMIT", b"0", b"3",
            ],
            members(&["i", "s", "d"]),
        ),
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"REV"],
            empty.clone(),
        ),
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"LIMIT", b"0", b"-1"],
            members(&["n", "z0"]),
        ),
        // LIMIT with a count of -1 is taken in rank mode and does nothing.
        (
            &[b"ZRANGE", b"z", b"0", b"1", b"LIMIT", b"-1", b"-1"],
            members(&["n", "z0"]),
        ),
        (
            &[
                b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"0", b"-2",
            ],
            members(&["z0", "z1", "b"]),
        ),
        (
            &[
                b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"1", b"-2",
            ],
            members(&["z0", "z1", "b", "c", "a", "new", "d", "s", "i"]),
        ),
        (
            &[
                b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"-2", b"1",
            ],
            empty.clone(),
        ),
        (
            &[
                b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"-1", b"2",
            ],
            empty.clone(),
        ),
        (&[b"ZRANGE", b"z", b"(1", b"3", b"BYSCORE"], members(&["c"])),
        (&[b"ZRANGE", b"z", b"(1", b"(3", b"BYSCORE"], empty.clone()),
        // REV reads the high bound first, so a low one before a high
        // one is an empty range.
        (
            &[
                b"ZRANGE",
                b"z",
                b"1",
                b"+inf",
                b"BYSCORE",
                b"REV",
                b"WITHSCORES",
                b"LIMIT",
                b"1",
                b"2",
            ],
            empty.clone(),
        ),
        (
            &[
                b"ZRANGE",
                b"z",
                b"+inf",
                b"1",
                b"BYSCORE",
                b"REV",
                b"WITHSCORES",
                b"LIMIT",
                b"1",
                b"2",
            ],
            scored(&[("s", "100"), ("d", "7")]),
        ),
        (
            &[
                b"ZRANGEBYSCORE",
                b"z",
                b"-inf",
                b"+inf",
                b"LIMIT",
                b"0",
                b"3",
                b"WITHSCORES",
            ],
            scored(&[("n", "-inf"), ("z0", "0"), ("z1", "-0")]),
        ),
        (&[b"ZRANGEBYSCORE", b"z", b"1", b"3"], members(&["b", "c"])),
        (&[b"ZRANGEBYSCORE", b"z", b"(1", b"3"], members(&["c"])),
        (&[b"ZRANGEBYSCORE", b"z", b"3", b"1"], empty.clone()),
        (
            &[b"ZREVRANGEBYSCORE", b"z", b"3", b"1"],
            members(&["c", "b"]),
        ),
        (
            &[
                b"ZREVRANGEBYSCORE",
                b"z",
                b"+inf",
                b"(1",
                b"WITHSCORES",
                b"LIMIT",
                b"0",
                b"2",
            ],
            scored(&[("i", "inf"), ("s", "100")]),
        ),
        (&[b"ZREVRANGEBYSCORE", b"z", b"1", b"3"], empty.clone()),
        (&[b"ZCOUNT", b"z", b"-inf", b"+inf"], int(10)),
        (&[b"ZCOUNT", b"z", b"1", b"3"], int(2)),
        (&[b"ZCOUNT", b"z", b"(1", b"3"], int(1)),
        (&[b"ZCOUNT", b"z", b"+inf", b"-inf"], int(0)),
        (&[b"ZCOUNT", b"missing", b"0", b"1"], int(0)),
        (&[b"ZRANGEBYSCORE", b"missing", b"0", b"1"], empty.clone()),
        (&[b"ZRANGE", b"missing", b"0", b"-1"], empty.clone()),
    ];
    for (parts, expected) in ranges {
        assert_eq!(committed(&mut state, parts), expected.clone(), "{parts:?}");
    }
    committed(&mut state, &[b"SET", b"str", b"1"]);
    let not_a_set: &[&[&[u8]]] = &[
        &[b"ZRANGE", b"str", b"0", b"-1"],
        &[b"ZRANGEBYSCORE", b"str", b"0", b"1"],
        &[b"ZCOUNT", b"str", b"0", b"1"],
        &[b"ZPOPMAX", b"str"],
        &[b"ZADD", b"str", b"1", b"m"],
        &[b"ZINCRBY", b"str", b"1", b"m"],
    ];
    for parts in not_a_set {
        assert_eq!(committed_error(&mut state, parts), WRONG_TYPE, "{parts:?}");
    }

    // BYLEX walks by name over members that share a score. The bounds
    // cross over on REV, and a range that crosses over is empty rather
    // than a panic.
    committed(
        &mut state,
        &[
            b"ZADD", b"lex", b"0", b"a", b"0", b"b", b"0", b"c", b"0", b"d",
        ],
    );
    committed(
        &mut state,
        &[
            b"ZADD", b"mix", b"1", b"b", b"0", b"a", b"1", b"d", b"0", b"c",
        ],
    );
    let by_lex: &[(&[&[u8]], Frame)] = &[
        (
            &[b"ZRANGE", b"lex", b"-", b"+", b"BYLEX"],
            members(&["a", "b", "c", "d"]),
        ),
        (
            &[b"ZRANGE", b"lex", b"[b", b"+", b"BYLEX"],
            members(&["b", "c", "d"]),
        ),
        (
            &[b"ZRANGE", b"lex", b"(b", b"+", b"BYLEX"],
            members(&["c", "d"]),
        ),
        (
            &[b"ZRANGE", b"lex", b"-", b"(c", b"BYLEX"],
            members(&["a", "b"]),
        ),
        (
            &[b"ZRANGE", b"lex", b"+", b"-", b"BYLEX", b"REV"],
            members(&["d", "c", "b", "a"]),
        ),
        (
            &[b"ZRANGE", b"lex", b"(c", b"-", b"BYLEX", b"REV"],
            members(&["b", "a"]),
        ),
        (
            &[b"ZRANGE", b"lex", b"[c", b"[a", b"BYLEX", b"REV"],
            members(&["c", "b", "a"]),
        ),
        (
            &[
                b"ZRANGE", b"lex", b"-", b"+", b"BYLEX", b"LIMIT", b"1", b"2",
            ],
            members(&["b", "c"]),
        ),
        (
            &[
                b"ZRANGE", b"lex", b"+", b"-", b"BYLEX", b"REV", b"LIMIT", b"1", b"2",
            ],
            members(&["c", "b"]),
        ),
        (&[b"ZRANGE", b"lex", b"[a", b"(a", b"BYLEX"], empty.clone()),
        (&[b"ZRANGE", b"lex", b"[b", b"[a", b"BYLEX"], empty.clone()),
        (&[b"ZRANGE", b"lex", b"(c", b"(a", b"BYLEX"], empty.clone()),
        (&[b"ZRANGE", b"lex", b"(b", b"(b", b"BYLEX"], empty.clone()),
        (&[b"ZRANGE", b"lex", b"[b", b"(b", b"BYLEX"], empty.clone()),
        (&[b"ZRANGE", b"lex", b"+", b"-", b"BYLEX"], empty.clone()),
        (
            &[b"ZRANGE", b"lex", b"-", b"+", b"BYLEX", b"REV"],
            empty.clone(),
        ),
        (
            &[
                b"ZRANGE", b"lex", b"-", b"+", b"BYLEX", b"REV", b"LIMIT", b"1", b"2",
            ],
            empty.clone(),
        ),
        (
            &[b"ZRANGE", b"lex", b"[a", b"+", b"BYLEX", b"REV"],
            empty.clone(),
        ),
        (
            &[b"ZRANGE", b"lex", b"+", b"(a", b"BYLEX", b"REV"],
            members(&["d", "c", "b"]),
        ),
        (&[b"ZRANGE", b"lex", b"(d", b"[a", b"BYLEX"], empty.clone()),
        // Over scores that differ the walk is in score order, as in Redis.
        (
            &[b"ZRANGE", b"mix", b"-", b"+", b"BYLEX"],
            members(&["a", "c", "b", "d"]),
        ),
        (
            &[b"ZRANGE", b"mix", b"(a", b"+", b"BYLEX"],
            members(&["c", "b", "d"]),
        ),
        (
            &[b"ZRANGE", b"mix", b"[b", b"+", b"BYLEX"],
            members(&["c", "b", "d"]),
        ),
        (&[b"ZRANGE", b"mix", b"-", b"[b", b"BYLEX"], members(&["a"])),
        (
            &[b"ZRANGE", b"mix", b"+", b"-", b"BYLEX", b"REV"],
            members(&["d", "b", "c", "a"]),
        ),
        (
            &[b"ZRANGE", b"mix", b"[b", b"-", b"BYLEX", b"REV"],
            members(&["b", "c", "a"]),
        ),
        (
            &[b"ZRANGE", b"mix", b"(b", b"+", b"BYLEX", b"REV"],
            empty.clone(),
        ),
        (
            &[b"ZRANGE", b"mix", b"-", b"+", b"BYLEX", b"REV"],
            empty.clone(),
        ),
        (&[b"ZRANGE", b"mix", b"(d", b"-", b"BYLEX"], empty.clone()),
        (
            &[b"ZRANGE", b"mix", b"[c", b"(c", b"BYLEX", b"REV"],
            empty.clone(),
        ),
    ];
    for (parts, expected) in by_lex {
        assert_eq!(committed(&mut state, parts), expected.clone(), "{parts:?}");
    }
    assert_eq!(
        committed_error(&mut state, &[b"ZRANGE", b"lex", b"-", b"+", b"BYSCORE"]),
        "ERR min or max is not a float"
    );

    // ZPOPMIN and ZPOPMAX hand back member and score, as many as asked.
    assert_eq!(
        committed(&mut state, &[b"ZPOPMIN", b"missing"]),
        empty.clone()
    );
    assert_eq!(
        committed(&mut state, &[b"ZPOPMIN", b"missing", b"2"]),
        empty.clone()
    );
    assert_eq!(
        committed(&mut state, &[b"ZPOPMIN", b"z"]),
        scored(&[("n", "-inf")])
    );
    assert_eq!(
        committed(&mut state, &[b"ZPOPMIN", b"z", b"2"]),
        scored(&[("z0", "0"), ("z1", "-0")])
    );
    assert_eq!(
        committed(&mut state, &[b"ZPOPMAX", b"z"]),
        scored(&[("i", "inf")])
    );
    assert_eq!(
        committed(&mut state, &[b"ZPOPMAX", b"z", b"0"]),
        empty.clone()
    );
    assert_eq!(committed(&mut state, &[b"ZCARD", b"z"]), int(6));
    // Taking everything drops the key.
    assert_eq!(
        committed(&mut state, &[b"ZPOPMIN", b"z", b"99"]),
        scored(&[
            ("b", "1"),
            ("c", "3"),
            ("a", "4"),
            ("new", "5"),
            ("d", "7"),
            ("s", "100")
        ])
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"z"]), int(0));

    // ZINCRBY prints the way Redis does, reaches the infinities, and
    // stops only where they meet.
    let before = state.memory_usage();
    assert_eq!(
        committed(&mut state, &[b"ZINCRBY", b"k", b"1", b"a"]),
        bulk("1")
    );
    assert_eq!(
        committed(&mut state, &[b"ZINCRBY", b"k", b"0.1", b"a"]),
        bulk("1.1000000000000001")
    );
    assert_eq!(
        committed(&mut state, &[b"ZINCRBY", b"k", b"1e308", b"a"]),
        bulk("1e+308")
    );
    assert_eq!(
        committed(&mut state, &[b"ZINCRBY", b"k", b"1e308", b"a"]),
        bulk("inf")
    );
    assert_eq!(
        committed_error(&mut state, &[b"ZINCRBY", b"k", b"-inf", b"a"]),
        "ERR resulting score is not a number (NaN)"
    );
    // A member added by ZINCRBY is paid for; a score never is.
    assert_eq!(state.memory_usage(), before + 10);
    assert_eq!(
        committed(&mut state, &[b"ZINCRBY", b"k", b"1", b"bb"]),
        bulk("1")
    );
    assert_eq!(state.memory_usage(), before + 20);
    committed(&mut state, &[b"ZPOPMIN", b"k"]);
    assert_eq!(state.memory_usage(), before + 10);
    let mut recount = state.clone();
    recount.recompute_memory();
    assert_eq!(recount.memory_usage(), state.memory_usage());
    // A replica applying the same pop answers the same.
    let (operation, reply) = state.prepare_request(command(&[b"ZPOPMIN", b"k"])).unwrap();
    let mut replica = state.clone();
    assert_eq!(
        replica.apply(operation.expect("ZPOPMIN replicates")),
        ApplyResult::Response(reply)
    );

    // The set stores read every source first, so a destination can be
    // its own source and an empty result drops the key.
    let sources: &[&[&[u8]]] = &[
        &[b"SADD", b"s1", b"a", b"b", b"c"],
        &[b"SADD", b"s2", b"b", b"c", b"d"],
        &[b"SADD", b"s3", b"c", b"d", b"e"],
    ];
    for parts in sources {
        assert_eq!(committed(&mut state, parts), int(3), "{parts:?}");
    }
    assert_eq!(
        committed(&mut state, &[b"SINTERSTORE", b"d1", b"s1", b"s2"]),
        int(2)
    );
    assert_eq!(committed(&mut state, &[b"SCARD", b"d1"]), int(2));
    assert_eq!(committed(&mut state, &[b"SISMEMBER", b"d1", b"b"]), int(1));
    assert_eq!(committed(&mut state, &[b"SISMEMBER", b"d1", b"a"]), int(0));
    assert_eq!(
        committed(&mut state, &[b"SUNIONSTORE", b"d2", b"s1", b"s2", b"s3"]),
        int(5)
    );
    assert_eq!(
        committed(&mut state, &[b"SDIFFSTORE", b"d3", b"s1", b"s2", b"s3"]),
        int(1)
    );
    assert_eq!(committed(&mut state, &[b"SISMEMBER", b"d3", b"a"]), int(1));
    assert_eq!(
        committed(&mut state, &[b"SINTERSTORE", b"d4", b"s1", b"missing"]),
        int(0)
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"d4"]), int(0));
    assert_eq!(
        committed(&mut state, &[b"SDIFFSTORE", b"d5", b"missing", b"s1"]),
        int(0)
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"d5"]), int(0));
    assert_eq!(
        committed(
            &mut state,
            &[b"SUNIONSTORE", b"d6", b"missing", b"missing2"]
        ),
        int(0)
    );
    assert_eq!(
        committed(&mut state, &[b"SUNIONSTORE", b"s1", b"s1", b"s3"]),
        int(5)
    );
    assert_eq!(
        committed(&mut state, &[b"SINTERSTORE", b"s1", b"s1", b"s2", b"s3"]),
        int(2)
    );
    assert_eq!(committed(&mut state, &[b"SCARD", b"s1"]), int(2));
    assert_eq!(
        committed_error(&mut state, &[b"SINTERSTORE", b"d7", b"s1", b"str"]),
        WRONG_TYPE
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"d7"]), int(0));
    assert_eq!(
        committed_error(&mut state, &[b"SUNIONSTORE", b"d8", b"str"]),
        WRONG_TYPE
    );
    assert_eq!(
        committed_error(&mut state, &[b"SDIFFSTORE", b"d9", b"str", b"s1"]),
        WRONG_TYPE
    );
    assert_eq!(
        committed_error(&mut state, &[b"SUNIONSTORE"]),
        "ERR wrong number of arguments for 'sunionstore' command"
    );
    assert_eq!(committed(&mut state, &[b"SDIFFSTORE", b"a", b"b"]), int(0));
    // The result replaces whatever was there, TTL included.
    committed(&mut state, &[b"SET", b"t", b"1", b"EX", b"100"]);
    assert_eq!(
        committed(&mut state, &[b"SUNIONSTORE", b"t", b"s1"]),
        int(2)
    );
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"t"]),
        Frame::simple_string("set")
    );
    assert_eq!(committed(&mut state, &[b"TTL", b"t"]), int(-1));
    committed(&mut state, &[b"RPUSH", b"l", b"1"]);
    assert_eq!(
        committed(&mut state, &[b"SUNIONSTORE", b"l", b"missing"]),
        int(0)
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"l"]), int(0));
    let mut recount = state.clone();
    recount.recompute_memory();
    assert_eq!(recount.memory_usage(), state.memory_usage());
    let (operation, reply) = state
        .prepare_request(command(&[b"SDIFFSTORE", b"out", b"d2", b"s1"]))
        .unwrap();
    let mut replica = state.clone();
    assert_eq!(
        replica.apply(operation.expect("SDIFFSTORE replicates")),
        ApplyResult::Response(reply)
    );
}

#[test]
fn too_much_is_a_syntax_error_and_one_key_is_a_set_operation() {
    let mut state = StateMachine::default();
    // A dangling half pair is an arity error, whatever came before it.
    let dangling: &[&[&[u8]]] = &[
        &[b"MSET", b"k"],
        &[b"MSET", b"k", b"v", b"k2"],
        &[b"HSET", b"h", b"f"],
        &[b"HSET", b"h", b"f", b"v", b"g"],
        &[b"HMSET", b"h", b"f"],
    ];
    for parts in dangling {
        let error = committed_error(&mut state, parts);
        assert!(
            error.starts_with("ERR wrong number of arguments for '")
                && error.ends_with("' command"),
            "{parts:?}: {error}"
        );
    }
    assert_eq!(state.memory_usage(), 0);

    // What Redis lists as variadic turns anything past what it takes
    // into a syntax error.
    committed(&mut state, &[b"SADD", b"s", b"a"]);
    committed(&mut state, &[b"ZADD", b"z", b"1", b"a"]);
    committed(&mut state, &[b"HSET", b"h", b"f", b"v"]);
    let too_much: &[&[&[u8]]] = &[
        &[b"SPOP", b"s", b"1", b"2"],
        &[b"SRANDMEMBER", b"s", b"1", b"2"],
        &[b"HRANDFIELD", b"h", b"1", b"WITHVALUES", b"x"],
        &[b"HRANDFIELD", b"h", b"1", b"x"],
        &[b"ZPOPMIN", b"z", b"1", b"2"],
        &[b"ZPOPMIN", b"z", b"COUNT", b"1"],
        &[b"ZPOPMAX", b"z", b"1", b"x"],
        &[b"ZREVRANGE", b"z", b"0", b"-1", b"WITHSCORES", b"x"],
        &[b"ZREVRANGE", b"z", b"0", b"-1", b"x"],
    ];
    for parts in too_much {
        assert_eq!(
            committed_error(&mut state, parts),
            "ERR syntax error",
            "{parts:?}"
        );
    }
    // None of that moved anything.
    assert_eq!(committed(&mut state, &[b"SCARD", b"s"]), Frame::Integer(1));
    assert_eq!(committed(&mut state, &[b"ZCARD", b"z"]), Frame::Integer(1));
    assert_eq!(committed(&mut state, &[b"HLEN", b"h"]), Frame::Integer(1));

    // The range commands read their options before their bounds, so an
    // unknown one is a syntax error even over bad bounds, and a good one
    // leaves the bound error to show.
    let option_first: &[&[&[u8]]] = &[
        &[b"ZRANGEBYSCORE", b"z", b"x", b"2", b"FOO"],
        &[b"ZRANGEBYSCORE", b"z", b"x", b"2", b"REV"],
        &[b"ZREVRANGEBYSCORE", b"z", b"x", b"2", b"REV"],
    ];
    for parts in option_first {
        assert_eq!(
            committed_error(&mut state, parts),
            "ERR syntax error",
            "{parts:?}"
        );
    }
    assert_eq!(
        committed_error(
            &mut state,
            &[b"ZRANGEBYSCORE", b"z", b"x", b"2", b"WITHSCORES"]
        ),
        "ERR min or max is not a float"
    );

    // One key is a whole set operation: the set itself, or nothing.
    committed(&mut state, &[b"SADD", b"s", b"b", b"c"]);
    let names = |frame: &Frame| {
        let (Frame::Set(items) | Frame::Array(items)) = frame else {
            panic!("{frame:?}")
        };
        let mut names = items
            .iter()
            .map(|item| match item {
                Frame::BulkString(value) => String::from_utf8_lossy(value).into_owned(),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    let alone: &[&[&[u8]]] = &[&[b"SDIFF", b"s"], &[b"SINTER", b"s"], &[b"SUNION", b"s"]];
    for parts in alone {
        assert_eq!(
            names(&committed(&mut state, parts)),
            ["a", "b", "c"],
            "{parts:?}"
        );
    }
    let missing: &[&[&[u8]]] = &[
        &[b"SDIFF", b"missing"],
        &[b"SINTER", b"missing"],
        &[b"SUNION", b"missing"],
    ];
    for parts in missing {
        assert_eq!(
            committed(&mut state, parts),
            Frame::Set(Vec::new()),
            "{parts:?}"
        );
    }
    assert_eq!(committed_error(&mut state, &[b"SUNION", b"h"]), WRONG_TYPE);
    assert_eq!(
        committed_error(&mut state, &[b"SINTER", b"s", b"h"]),
        WRONG_TYPE
    );
    assert_eq!(
        committed_error(&mut state, &[b"SINTER"]),
        "ERR wrong number of arguments for 'sinter' command"
    );
    assert_eq!(
        committed_error(&mut state, &[b"SUNIONSTORE", b"dest"]),
        "ERR wrong number of arguments for 'sunionstore' command"
    );
}

#[test]
fn glob_matcher_supports_star_question_and_classes() {
    assert!(glob_match(b"*", b"anything"));
    assert!(glob_match(b"ben*", b"benchmark-key-1"));
    assert!(!glob_match(b"ben*", b"other"));
    assert!(glob_match(b"key-?", b"key-1"));
    assert!(!glob_match(b"key-?", b"key-12"));
    assert!(glob_match(b"[abc]at", b"bat"));
    assert!(!glob_match(b"[abc]at", b"dat"));
    assert!(glob_match(b"[a-c]at", b"cat"));
    assert!(glob_match(b"[^a-c]at", b"dat"));
    assert!(!glob_match(b"[^a-c]at", b"bat"));
    assert!(glob_match(b"\\*", b"*"));
    assert!(!glob_match(b"\\*", b"x"));
    // Every rule above holds for a pattern after a star too.
    assert!(glob_match(b"*[a-c]?", b"xxb1"));
    assert!(!glob_match(b"*[a-c]?", b"xxd1"));
    // A trailing backslash is a backslash, as in Redis.
    assert!(glob_match(b"a\\\\", b"a\\"));
    assert!(glob_match(b"a\\", b"a\\"));
    assert!(!glob_match(b"a\\", b"a"));
    // Many stars against text that does not match stay quick.
    let needles = b"*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b";
    assert!(!glob_match(needles, &[b'a'; 64]));
    let mut ending = vec![b'a'; 15];
    ending.push(b'b');
    assert!(glob_match(needles, &ending));
    assert!(!glob_match(needles, b""));
    assert!(glob_match(b"****************", b"anything at all"));
}

#[test]
fn integer_arguments_are_read_the_way_redis_reads_them() {
    let mut state = StateMachine::default();
    let not_integer = "ERR value is not an integer or out of range";
    let out_of_range = "ERR value is out of range, must be positive";
    let invalid: &[(&[&[u8]], &str)] = &[
        (&[b"EXPIRE", b"k", b"+5"], not_integer),
        (&[b"EXPIRE", b"k", b"05"], not_integer),
        (&[b"PEXPIRE", b"k", b"-0"], not_integer),
        (&[b"EXPIREAT", b"k", b"1.5"], not_integer),
        (&[b"LINDEX", b"k", b"+1"], not_integer),
        (&[b"LINDEX", b"k", b"01"], not_integer),
        (&[b"LRANGE", b"k", b"0", b"+2"], not_integer),
        (&[b"LREM", b"k", b"+1", b"a"], not_integer),
        (&[b"LSET", b"k", b"-0", b"a"], not_integer),
        (&[b"LTRIM", b"k", b"01", b"-1"], not_integer),
        (&[b"LPOP", b"k", b"-1"], out_of_range),
        (&[b"LPOP", b"k", b"+1"], out_of_range),
        (&[b"LPOP", b"k", b"01"], out_of_range),
        (&[b"LPOP", b"k", b"x"], out_of_range),
        (&[b"RPOP", b"k", b"-5"], out_of_range),
        (&[b"SPOP", b"k", b"-1"], out_of_range),
        (&[b"SPOP", b"k", b"x"], out_of_range),
    ];
    for (parts, expected) in invalid {
        assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
    }
    // Zero is a count: an empty reply, not an error.
    committed(&mut state, &[b"RPUSH", b"k", b"a"]);
    committed(&mut state, &[b"SADD", b"s", b"a"]);
    assert_eq!(
        committed(&mut state, &[b"LPOP", b"k", b"0"]),
        Frame::Array(vec![])
    );
    assert_eq!(
        committed(&mut state, &[b"SPOP", b"s", b"0"]),
        Frame::Array(vec![])
    );
    // And an expiration in the past deletes the key, as EXPIRE goes.
    assert_eq!(
        committed(&mut state, &[b"EXPIRE", b"k", b"-1"]),
        Frame::Integer(1)
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"k"]), Frame::Integer(0));
}

#[test]
fn incr_family_counts_and_type_checks() {
    let mut state = StateMachine::default();
    assert_eq!(
        state.execute_request(command(&[b"INCR", b"c"])).unwrap().1,
        Frame::Integer(1)
    );
    assert_eq!(
        state.execute_request(command(&[b"INCR", b"c"])).unwrap().1,
        Frame::Integer(2)
    );
    assert_eq!(
        state.execute_request(command(&[b"DECR", b"c"])).unwrap().1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"DECRBY", b"c", b"4"]))
            .unwrap()
            .1,
        Frame::Integer(-3)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"INCRBY", b"c", b"10"]))
            .unwrap()
            .1,
        Frame::Integer(7)
    );
    state
        .execute_request(command(&[b"SET", b"s", b"text"]))
        .unwrap();
    let wrong_type = state
        .execute_request(command(&[b"INCR", b"s"]))
        .unwrap_err()
        .to_string();
    assert!(wrong_type.contains("not an integer"));
    // INCR on an expired key restarts from zero.
    state
        .execute_request(command(&[b"SET", b"e", b"5", b"EX", b"1"]))
        .unwrap();
    // The logical clock starts at 0: expire_at 0 means already expired.
    state
        .values
        .entry(Bytes::from_static(b"e"))
        .and_modify(|entry| entry.expire_at = Some(0));
    assert_eq!(
        state.execute_request(command(&[b"INCR", b"e"])).unwrap().1,
        Frame::Integer(1)
    );
}

#[test]
fn setnx_setex_psetex_and_getset_answer_like_redis() {
    let mut state = StateMachine::default();
    let int = Frame::Integer;
    let ok = Frame::simple_string("OK");
    let bulk = Frame::bulk_string;
    // SETNX answers 1 or 0. It used to answer OK or nil, like SET NX.
    assert_eq!(committed(&mut state, &[b"SETNX", b"a", b"1"]), int(1));
    assert_eq!(committed(&mut state, &[b"SETNX", b"a", b"2"]), int(0));
    assert_eq!(committed(&mut state, &[b"GET", b"a"]), bulk("1"));
    committed(&mut state, &[b"RPUSH", b"l", b"1"]);
    assert_eq!(committed(&mut state, &[b"SETNX", b"l", b"2"]), int(0));
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"l"]),
        Frame::simple_string("list")
    );

    // SET GET hands back the old value, or nil, and reads it before
    // anything else: a key of another type fails there, NX or not.
    assert_eq!(
        committed(&mut state, &[b"SET", b"a", b"3", b"GET"]),
        bulk("1")
    );
    assert_eq!(
        committed(&mut state, &[b"SET", b"fresh", b"3", b"GET"]),
        Frame::Null
    );
    assert_eq!(
        committed_error(&mut state, &[b"SET", b"l", b"9", b"GET"]),
        WRONG_TYPE
    );
    assert_eq!(
        committed_error(&mut state, &[b"SET", b"l", b"9", b"GET", b"NX"]),
        WRONG_TYPE
    );
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"l"]),
        Frame::simple_string("list")
    );
    assert_eq!(
        committed(&mut state, &[b"SET", b"a", b"9", b"GET", b"NX"]),
        bulk("3")
    );
    assert_eq!(committed(&mut state, &[b"GET", b"a"]), bulk("3"));
    // Without GET another type is simply replaced.
    assert_eq!(committed(&mut state, &[b"SET", b"l", b"9", b"XX"]), ok);
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"l"]),
        Frame::simple_string("string")
    );
    assert_eq!(
        committed(&mut state, &[b"SET", b"a", b"4", b"GET", b"GET"]),
        bulk("3")
    );

    // A deadline in the past sets the key, and it is gone at once.
    assert_eq!(
        committed(&mut state, &[b"SET", b"gone", b"v", b"PXAT", b"1"]),
        ok
    );
    state.advance_logical_time(2);
    assert_eq!(committed(&mut state, &[b"EXISTS", b"gone"]), int(0));
    assert_eq!(
        committed(&mut state, &[b"SET", b"gone", b"v", b"EXAT", b"1"]),
        ok
    );
    state.advance_logical_time(1_001);
    assert_eq!(committed(&mut state, &[b"EXISTS", b"gone"]), int(0));
    assert_eq!(
        committed(
            &mut state,
            &[b"SET", b"kept", b"v", b"PXAT", b"9223372036854775807"]
        ),
        ok
    );
    assert_eq!(committed(&mut state, &[b"EXISTS", b"kept"]), int(1));

    // SETEX and PSETEX name themselves in the expire error.
    assert_eq!(committed(&mut state, &[b"SETEX", b"s", b"10", b"v"]), ok);
    assert_eq!(committed(&mut state, &[b"TTL", b"s"]), int(10));
    assert_eq!(committed(&mut state, &[b"PSETEX", b"p", b"5000", b"v"]), ok);
    assert_eq!(committed(&mut state, &[b"PTTL", b"p"]), int(5000));
    let invalid: &[(&[&[u8]], &str)] = &[
        (
            &[b"SETEX", b"s", b"0", b"v"],
            "ERR invalid expire time in 'setex' command",
        ),
        (
            &[b"SETEX", b"s", b"-1", b"v"],
            "ERR invalid expire time in 'setex' command",
        ),
        (
            &[b"SETEX", b"s", b"x", b"v"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"SETEX", b"s", b"+5", b"v"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"SETEX", b"s", b"9223372036854775807", b"v"],
            "ERR invalid expire time in 'setex' command",
        ),
        (
            &[b"SETEX", b"s", b"1"],
            "ERR wrong number of arguments for 'setex' command",
        ),
        (
            &[b"PSETEX", b"p", b"0", b"v"],
            "ERR invalid expire time in 'psetex' command",
        ),
        (
            &[b"PSETEX", b"p", b"x", b"v"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"PSETEX", b"p", b"v"],
            "ERR wrong number of arguments for 'psetex' command",
        ),
        (
            &[b"SETNX", b"a"],
            "ERR wrong number of arguments for 'setnx' command",
        ),
        (
            &[b"SETNX", b"a", b"b", b"c"],
            "ERR wrong number of arguments for 'setnx' command",
        ),
        (
            &[b"GETSET", b"a"],
            "ERR wrong number of arguments for 'getset' command",
        ),
    ];
    for (parts, expected) in invalid {
        assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
    }
    assert_eq!(committed(&mut state, &[b"TTL", b"s"]), int(10));
    // SETEX replaces a key of another type, like SET does.
    committed(&mut state, &[b"RPUSH", b"l2", b"1"]);
    assert_eq!(committed(&mut state, &[b"SETEX", b"l2", b"10", b"v"]), ok);
    assert_eq!(
        committed(&mut state, &[b"TYPE", b"l2"]),
        Frame::simple_string("string")
    );

    // GETSET hands back the old value and drops the TTL.
    assert_eq!(
        committed(&mut state, &[b"GETSET", b"g", b"hello"]),
        Frame::Null
    );
    assert_eq!(committed(&mut state, &[b"APPEND", b"g", b"world"]), int(10));
    assert_eq!(
        committed(&mut state, &[b"GETSET", b"g", b"bye"]),
        bulk("helloworld")
    );
    assert_eq!(committed(&mut state, &[b"GET", b"g"]), bulk("bye"));
    committed(&mut state, &[b"SET", b"g", b"1", b"EX", b"100"]);
    assert_eq!(committed(&mut state, &[b"GETSET", b"g", b"2"]), bulk("1"));
    assert_eq!(committed(&mut state, &[b"TTL", b"g"]), int(-1));
    assert_eq!(committed(&mut state, &[b"GET", b"l2"]), bulk("v"));
    committed(&mut state, &[b"RPUSH", b"m", b"1"]);
    assert_eq!(
        committed_error(&mut state, &[b"GETSET", b"m", b"3"]),
        WRONG_TYPE
    );

    // MGET reads a key of another type as missing.
    assert_eq!(
        committed(&mut state, &[b"MGET", b"g", b"m", b"missing"]),
        Frame::Array(vec![bulk("2"), Frame::Null, Frame::Null])
    );

    // A replica applying the same operations answers the same.
    let (operation, _) = state
        .prepare_request(command(&[b"GETSET", b"g", b"3"]))
        .unwrap();
    let mut replica = state.clone();
    assert_eq!(
        replica.apply(operation.expect("GETSET replicates")),
        ApplyResult::Response(bulk("2"))
    );
    let (operation, _) = state
        .prepare_request(command(&[b"SETNX", b"g", b"x"]))
        .unwrap();
    assert!(
        operation.is_none(),
        "a key that is there leaves nothing to replicate"
    );
    let (operation, _) = state
        .prepare_request(command(&[b"SETNX", b"new", b"x"]))
        .unwrap();
    assert_eq!(
        replica.apply(operation.expect("SETNX replicates")),
        ApplyResult::Response(int(1))
    );
}

#[test]
fn append_grows_strings_and_strlen_reports_length() {
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .execute_request(command(&[b"APPEND", b"k", b"hello"]))
            .unwrap()
            .1,
        Frame::Integer(5)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"APPEND", b"k", b" world"]))
            .unwrap()
            .1,
        Frame::Integer(11)
    );
    assert_eq!(
        state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
        Frame::bulk_string("hello world")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"STRLEN", b"k"]))
            .unwrap()
            .1,
        Frame::Integer(11)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"STRLEN", b"missing"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    state
        .execute_request(command(&[b"RPUSH", b"l", b"x"]))
        .unwrap();
    let wrong_type = state
        .execute_request(command(&[b"APPEND", b"l", b"x"]))
        .unwrap_err()
        .to_string();
    assert!(wrong_type.contains("WRONGTYPE"));
}

/// Split a scan reply into (cursor, elements).
fn scan_parts(reply: Frame) -> (usize, Vec<Frame>) {
    let Frame::Array(elements) = reply else {
        panic!("scan reply must be an array");
    };
    let Frame::BulkString(cursor) = &elements[0] else {
        panic!("scan cursor must be a bulk string");
    };
    let cursor: usize = std::str::from_utf8(cursor).unwrap().parse().unwrap();
    let Frame::Array(items) = elements[1].clone() else {
        panic!("scan elements must be an array");
    };
    (cursor, items)
}

#[test]
fn zincrby_creates_members_replays_and_stops_at_nan() {
    let mut state = StateMachine::default();
    // ZINCRBY replies with the new score as a bulk string, like Redis.
    assert_eq!(
        state
            .execute_request(command(&[b"ZINCRBY", b"z", b"5", b"a"]))
            .unwrap()
            .1,
        Frame::bulk_string("5")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"ZINCRBY", b"z", b"2", b"a"]))
            .unwrap()
            .1,
        Frame::bulk_string("7")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"ZINCRBY", b"z", b"1", b"b"]))
            .unwrap()
            .1,
        Frame::bulk_string("1")
    );
    // Rank follows the updated scores.
    assert_eq!(
        state
            .execute_request(command(&[b"ZRANGE", b"z", b"0", b"-1"]))
            .unwrap()
            .1,
        Frame::Array(vec![Frame::bulk_string("b"), Frame::bulk_string("a"),])
    );

    let (operation, response) = state
        .prepare_request(command(&[b"ZINCRBY", b"z", b"1", b"a"]))
        .unwrap();
    let mut replay = StateMachine::default();
    replay
        .execute_request(command(&[b"ZADD", b"z", b"7", b"a"]))
        .unwrap();
    replay
        .execute_request(command(&[b"ZADD", b"z", b"1", b"b"]))
        .unwrap();
    assert_eq!(
        replay.apply(operation.expect("ZINCRBY must replicate")),
        ApplyResult::Response(response.clone())
    );
    assert_eq!(response, Frame::bulk_string("8"));

    // Scores are floats: they do not overflow, they turn into infinity.
    state
        .execute_request(command(&[b"ZINCRBY", b"z", b"1e308", b"c"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"ZINCRBY", b"z", b"1e308", b"c"]))
            .unwrap()
            .1,
        Frame::bulk_string("inf")
    );
    // The two infinities do not add up to a score.
    let not_a_number = state
        .execute_request(command(&[b"ZINCRBY", b"z", b"-inf", b"c"]))
        .unwrap_err()
        .to_string();
    assert_eq!(not_a_number, "ERR resulting score is not a number (NaN)");
    state
        .execute_request(command(&[b"SET", b"str", b"x"]))
        .unwrap();
    let wrong_type = state
        .execute_request(command(&[b"ZINCRBY", b"str", b"1", b"a"]))
        .unwrap_err()
        .to_string();
    assert!(wrong_type.contains("WRONGTYPE"));
}

#[test]
fn hash_commands_are_deterministic_and_preserve_field_order() {
    let mut state = StateMachine::default();
    // HSET returns the number of newly created fields; the repeated "b"
    // pair only updates an existing field and must not be counted.
    assert_eq!(
        state
            .execute_request(command(&[
                b"HSET", b"h", b"b", b"two", b"a", b"one", b"b", b"updated"
            ]))
            .unwrap()
            .1,
        Frame::Integer(2)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HGET", b"h", b"b"]))
            .unwrap()
            .1,
        Frame::bulk_string("updated")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HMGET", b"h", b"a", b"missing", b"b"]))
            .unwrap()
            .1,
        Frame::Array(vec![
            Frame::bulk_string("one"),
            Frame::Null,
            Frame::bulk_string("updated")
        ])
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HGETALL", b"h"]))
            .unwrap()
            .1,
        Frame::Map(vec![
            (Frame::bulk_string("b"), Frame::bulk_string("updated")),
            (Frame::bulk_string("a"), Frame::bulk_string("one"))
        ])
    );
    assert_eq!(
        state.execute_request(command(&[b"HKEYS", b"h"])).unwrap().1,
        Frame::Array(vec![Frame::bulk_string("b"), Frame::bulk_string("a")])
    );
    assert_eq!(
        state.execute_request(command(&[b"HVALS", b"h"])).unwrap().1,
        Frame::Array(vec![
            Frame::bulk_string("updated"),
            Frame::bulk_string("one")
        ])
    );
    assert_eq!(
        state.execute_request(command(&[b"HLEN", b"h"])).unwrap().1,
        Frame::Integer(2)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HEXISTS", b"h", b"a"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state.execute_request(command(&[b"TYPE", b"h"])).unwrap().1,
        Frame::simple_string("hash")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HMSET", b"h", b"c", b"three"]))
            .unwrap()
            .1,
        Frame::simple_string("OK")
    );
}

#[test]
fn hash_mutations_replay_and_keep_ttl() {
    let mut first = StateMachine::default();
    first.advance_logical_time(1_000);
    first
        .execute_request(command(&[b"HSET", b"h", b"field", b"value"]))
        .unwrap();
    first
        .execute_request(command(&[b"PEXPIRE", b"h", b"500"]))
        .unwrap();
    let (operation, response) = first
        .prepare_request(command(&[b"HSET", b"h", b"next", b"value2"]))
        .unwrap();
    assert_eq!(response, Frame::Integer(1));
    let operation = operation.unwrap();
    let encoded = bincode::serialize(&operation).unwrap();
    let decoded: Operation = bincode::deserialize(&encoded).unwrap();
    let mut second = first.clone();
    assert_eq!(
        second.apply(decoded),
        ApplyResult::Response(Frame::Integer(1))
    );
    assert_eq!(
        first.execute_request(command(&[b"PTTL", b"h"])).unwrap().1,
        Frame::Integer(500)
    );
    assert_eq!(
        second.execute_request(command(&[b"PTTL", b"h"])).unwrap().1,
        Frame::Integer(500)
    );
    assert_eq!(
        second
            .execute_request(command(&[b"HDEL", b"h", b"field", b"field"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        second.execute_request(command(&[b"HLEN", b"h"])).unwrap().1,
        Frame::Integer(1)
    );
}

#[test]
fn hash_commands_enforce_wrong_type_and_hsetnx_semantics() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    assert!(
        state
            .execute_request(command(&[b"HGET", b"key", b"field"]))
            .unwrap_err()
            .to_string()
            .contains("WRONGTYPE")
    );

    assert_eq!(
        state
            .execute_request(command(&[b"HSETNX", b"h", b"field", b"first"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HSETNX", b"h", b"field", b"second"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HGET", b"h", b"field"]))
            .unwrap()
            .1,
        Frame::bulk_string("first")
    );
}

#[test]
fn list_commands_preserve_order_and_support_negative_indexes() {
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .execute_request(command(&[b"LPUSH", b"list", b"a", b"b", b"c"]))
            .unwrap()
            .1,
        Frame::Integer(3)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"LRANGE", b"list", b"0", b"-1"]))
            .unwrap()
            .1,
        Frame::Array(vec![
            Frame::bulk_string("c"),
            Frame::bulk_string("b"),
            Frame::bulk_string("a"),
        ])
    );
    assert_eq!(
        state
            .execute_request(command(&[b"RPUSH", b"list", b"d", b"e"]))
            .unwrap()
            .1,
        Frame::Integer(5)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"LINDEX", b"list", b"-1"]))
            .unwrap()
            .1,
        Frame::bulk_string("e")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"LLEN", b"list"]))
            .unwrap()
            .1,
        Frame::Integer(5)
    );
}

#[test]
fn list_mutations_replay_keep_ttl_and_remove_empty_keys() {
    let mut first = StateMachine::default();
    first.advance_logical_time(1_000);
    first
        .execute_request(command(&[b"RPUSH", b"list", b"a", b"b", b"c"]))
        .unwrap();
    first
        .execute_request(command(&[b"PEXPIRE", b"list", b"500"]))
        .unwrap();

    let (operation, response) = first
        .prepare_request(command(&[b"LPOP", b"list", b"2"]))
        .unwrap();
    assert_eq!(
        response,
        Frame::Array(vec![Frame::bulk_string("a"), Frame::bulk_string("b")])
    );
    let encoded = bincode::serialize(&operation.clone().unwrap()).unwrap();
    let decoded: Operation = bincode::deserialize(&encoded).unwrap();
    let mut second = first.clone();
    assert_eq!(
        second.apply(decoded),
        ApplyResult::Response(Frame::Array(vec![
            Frame::bulk_string("a"),
            Frame::bulk_string("b")
        ]))
    );
    assert_eq!(
        second
            .execute_request(command(&[b"PTTL", b"list"]))
            .unwrap()
            .1,
        Frame::Integer(500)
    );

    assert_eq!(
        second
            .execute_request(command(&[b"RPOP", b"list"]))
            .unwrap()
            .1,
        Frame::bulk_string("c")
    );
    assert_eq!(
        second
            .execute_request(command(&[b"EXISTS", b"list"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
}

#[test]
fn list_remove_set_trim_and_wrong_type_are_deterministic() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"RPUSH", b"list", b"a", b"b", b"a", b"c", b"a"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"LREM", b"list", b"2", b"a"]))
            .unwrap()
            .1,
        Frame::Integer(2)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"LSET", b"list", b"-1", b"z"]))
            .unwrap()
            .1,
        Frame::simple_string("OK")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"LTRIM", b"list", b"0", b"0"]))
            .unwrap()
            .1,
        Frame::simple_string("OK")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"LRANGE", b"list", b"0", b"-1"]))
            .unwrap()
            .1,
        Frame::Array(vec![Frame::bulk_string("b")])
    );

    state
        .execute_request(command(&[b"SET", b"string", b"value"]))
        .unwrap();
    assert!(
        state
            .execute_request(command(&[b"LLEN", b"string"]))
            .unwrap_err()
            .to_string()
            .contains("WRONGTYPE")
    );
}

#[test]
fn set_commands_are_deduplicated_and_keep_insertion_order() {
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .execute_request(command(&[b"SADD", b"one", b"b", b"a", b"b"]))
            .unwrap()
            .1,
        Frame::Integer(2)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SMEMBERS", b"one"]))
            .unwrap()
            .1,
        Frame::Set(vec![Frame::bulk_string("b"), Frame::bulk_string("a")])
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SISMEMBER", b"one", b"a"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SCARD", b"one"]))
            .unwrap()
            .1,
        Frame::Integer(2)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SREM", b"one", b"b", b"b"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SCARD", b"one"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
}

#[test]
fn spop_is_deterministic_across_replicas_and_matches_the_seed() {
    use crate::collections::{ArraySet, DeterministicRng};

    let build = || {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SADD", b"s", b"a", b"b", b"c", b"d", b"e"]))
            .unwrap();
        state
    };
    let mut first = build();
    let mut second = build();

    // Both replicas resolve identical pops from the identical member
    // array plus the replicated (key, write_time) seed.
    for command_parts in [
        &[b"SPOP".as_slice(), b"s".as_slice()][..],
        &[b"SPOP".as_slice(), b"s".as_slice(), b"2".as_slice()][..],
    ] {
        let (left_operation, left) = first.execute_request(command(command_parts)).unwrap();
        let (right_operation, right) = second.execute_request(command(command_parts)).unwrap();
        assert_eq!(left, right);
        assert_eq!(left_operation, right_operation);
    }
    assert_eq!(
        first.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
        Frame::Integer(2)
    );

    // The choice is the documented seed applied to the live array. Each
    // SPOP reseeds from (key, write_time); nothing advanced the logical
    // clock here, so both commands draw with time 0.
    let mut replay = ArraySet::new();
    for member in [b"a", b"b", b"c", b"d", b"e"] {
        replay.insert(Bytes::copy_from_slice(member));
    }
    let mut rng = DeterministicRng::new(b"s", 0);
    let one = replay.swap_remove_at(rng.next_index(replay.len()));
    let mut rng = DeterministicRng::new(b"s", 0);
    let pop_two: Vec<Bytes> = (0..2)
        .map(|_| replay.swap_remove_at(rng.next_index(replay.len())))
        .collect();
    let mut third = build();
    assert_eq!(
        third.execute_request(command(&[b"SPOP", b"s"])).unwrap().1,
        Frame::BulkString(one)
    );
    assert_eq!(
        third
            .execute_request(command(&[b"SPOP", b"s", b"2"]))
            .unwrap()
            .1,
        Frame::Array(pop_two.clone().into_iter().map(Frame::BulkString).collect())
    );
    // In-place bookkeeping must stay exact: the incremental memory
    // delta has to equal a full recount.
    let mut recomputed = third.clone();
    recomputed.recompute_memory();
    assert_eq!(third.memory_usage(), recomputed.memory_usage());
    let remaining = replay.into_entries();
    assert_eq!(remaining.len(), 2);

    // SPOP beyond the set size drains it and deletes the key.
    assert_eq!(
        third
            .execute_request(command(&[b"SPOP", b"s", b"99"]))
            .unwrap()
            .1,
        Frame::Array(remaining.into_iter().map(Frame::BulkString).collect())
    );
    assert_eq!(
        third
            .execute_request(command(&[b"EXISTS", b"s"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
}

#[test]
fn spop_handles_missing_keys_zero_counts_and_wrong_types() {
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .execute_request(command(&[b"SPOP", b"missing"]))
            .unwrap()
            .1,
        Frame::Null
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SPOP", b"missing", b"3"]))
            .unwrap()
            .1,
        Frame::Array(Vec::new())
    );
    state
        .execute_request(command(&[b"SADD", b"s", b"only"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"SPOP", b"s", b"0"]))
            .unwrap()
            .1,
        Frame::Array(Vec::new())
    );
    assert_eq!(
        state.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
        Frame::Integer(1)
    );
    state
        .execute_request(command(&[b"SET", b"str", b"v"]))
        .unwrap();
    let error = state
        .execute_request(command(&[b"SPOP", b"str"]))
        .unwrap_err();
    assert!(error.to_string().contains("WRONGTYPE"));
}

/// Every set/hash write now books memory incrementally in place; after
/// each command the running counter must equal a full recount. Covers
/// adds, overwrites, no-ops, removals, drains, INCRBY growth/shrink and
/// TTL'd keys.
#[test]
fn set_and_hash_in_place_bookkeeping_matches_recounts() {
    let mut state = StateMachine::default();
    let check = |state: &mut StateMachine| {
        let mut recomputed = state.clone();
        recomputed.recompute_memory();
        assert_eq!(
            state.memory_usage(),
            recomputed.memory_usage(),
            "incremental memory drifted"
        );
    };
    let commands: [&[&[u8]]; 16] = [
        &[b"SADD", b"s", b"alpha", b"beta", b"gamma"],
        &[b"SADD", b"s", b"alpha", b"delta"],
        &[b"SADD", b"s", b"alpha"],
        &[b"SPOP", b"s"],
        &[b"SPOP", b"s", b"2"],
        &[b"SADD", b"s", b"epsilon", b"zeta"],
        &[b"SREM", b"s", b"missing", b"epsilon"],
        &[b"SADD", b"ttlset", b"x", b"y"],
        &[b"EXPIRE", b"ttlset", b"1000"],
        &[b"SADD", b"ttlset", b"z"],
        &[b"HSET", b"h", b"f1", b"one", b"f2", b"two"],
        &[b"HSET", b"h", b"f1", b"a-much-longer-value"],
        &[b"HSET", b"h", b"f1", b"x"],
        &[b"HSETNX", b"h", b"f1", b"ignored"],
        &[b"HINCRBY", b"h", b"counter", b"1000000"],
        &[b"HDEL", b"h", b"f1", b"counter"],
    ];
    for parts in commands {
        state.execute_request(command(parts)).unwrap();
        check(&mut state);
    }
    // Draining removes the entry entirely; memory must land back on the
    // remaining keys only.
    state
        .execute_request(command(&[b"SREM", b"s", b"beta", b"delta", b"zeta"]))
        .unwrap();
    check(&mut state);
    state
        .execute_request(command(&[b"HDEL", b"h", b"f2"]))
        .unwrap();
    check(&mut state);
    assert_eq!(
        state
            .execute_request(command(&[b"EXISTS", b"h"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
}

/// The in-place bookkeeping invariant for the remaining types: list,
/// stream, sorted-set, bitmap and bloom writes must keep the
/// incremental counter equal to a full recount.
#[test]
fn other_types_in_place_bookkeeping_matches_recounts() {
    let mut state = StateMachine::default();
    let check = |state: &mut StateMachine| {
        let mut recomputed = state.clone();
        recomputed.recompute_memory();
        assert_eq!(
            state.memory_usage(),
            recomputed.memory_usage(),
            "incremental memory drifted"
        );
    };
    let commands: [&[&[u8]]; 24] = [
        &[b"LPUSH", b"l", b"one", b"two", b"three"],
        &[b"RPUSH", b"l", b"four"],
        &[b"LPUSH", b"l", b"zero"],
        &[b"LPOP", b"l"],
        &[b"RPOP", b"l", b"2"],
        &[b"LREM", b"l", b"1", b"two"],
        &[b"LSET", b"l", b"0", b"a-much-longer-element"],
        &[b"LTRIM", b"l", b"0", b"0"],
        &[b"RPUSH", b"l", b"tail"],
        &[b"LTRIM", b"l", b"5", b"10"],
        &[b"XADD", b"s", b"*", b"f", b"v"],
        &[b"XADD", b"s", b"*", b"f", b"longer-value"],
        &[b"XDEL", b"s", b"1-1"],
        &[b"XTRIM", b"s", b"MAXLEN", b"0"],
        &[
            b"ZADD", b"z", b"1.5", b"alpha", b"-2", b"beta", b"1.5", b"gamma",
        ],
        &[b"ZINCRBY", b"z", b"10", b"beta"],
        &[b"ZADD", b"z", b"99", b"delta"],
        &[b"ZREM", b"z", b"alpha", b"missing"],
        &[b"SETBIT", b"bm", b"100", b"1"],
        &[b"SETBIT", b"bm", b"7", b"1"],
        &[b"SETBIT", b"bm", b"100", b"0"],
        &[b"SETBIT", b"bm", b"7", b"0"],
        &[b"BF.RESERVE", b"bf", b"0.01", b"1000"],
        &[b"BF.ADD", b"bf", b"item-one"],
    ];
    for parts in commands {
        state.execute_request(command(parts)).unwrap();
        check(&mut state);
    }
    // SETBIT cleared every bit: the key is still there, 13 zero
    // bytes long, and only its growth was ever charged.
    assert_eq!(
        state
            .execute_request(command(&[b"EXISTS", b"bm"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"STRLEN", b"bm"]))
            .unwrap()
            .1,
        Frame::Integer(13)
    );
    check(&mut state);
    state.execute_request(command(&[b"DEL", b"bm"])).unwrap();
    check(&mut state);
    // ZREM everything: zset drained
    state
        .execute_request(command(&[b"ZREM", b"z", b"beta", b"gamma", b"delta"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"EXISTS", b"z"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    check(&mut state);
}

/// The failure mode that motivated the array-backed layout: a node that
/// recovers from a snapshot must make the same deterministic sampling
/// decisions as a node that replayed the whole log. If the serialized
/// form forgot the member order (or the restore reordered it), the two
/// replicas' arrays would diverge and SPOP would pop different members.
#[test]
fn snapshot_recovery_preserves_deterministic_sampling() {
    let mut live = StateMachine::default();
    live.advance_logical_time(10_000);
    for id in 0..40 {
        live.execute_request(command(&[b"SADD", b"s", format!("m{id}").as_bytes()]))
            .unwrap();
    }
    live.execute_request(command(&[b"SPOP", b"s", b"3"]))
        .unwrap();
    live.execute_request(command(&[b"SADD", b"s", b"forty-one"]))
        .unwrap();

    // Restore through the same serde path a snapshot recovery takes.
    let encoded = bincode::serialize(&live).unwrap();
    let mut restored: StateMachine = bincode::deserialize(&encoded).unwrap();
    restored.recompute_memory();
    restored.rebuild_expiry_wheel();
    let mut twin = live.clone();
    assert_eq!(restored, twin);

    let continuation = |state: &mut StateMachine| -> Vec<Frame> {
        let mut frames = Vec::new();
        let script: [&[&[u8]]; 5] = [
            &[b"SPOP", b"s", b"7"],
            &[b"SADD", b"s", b"forty-two"],
            &[b"SPOP", b"s"],
            &[b"SMEMBERS", b"s"],
            &[b"SPOP", b"s", b"99"],
        ];
        for parts in script {
            let parts: Vec<Bytes> = parts
                .iter()
                .map(|part| Bytes::copy_from_slice(part))
                .collect();
            frames.push(state.execute_request(Request::Command(parts)).unwrap().1);
        }
        frames
    };
    let from_restored = continuation(&mut restored);
    let from_replayed = continuation(&mut twin);
    assert_eq!(
        from_restored, from_replayed,
        "snapshot recovery must not change any sampling decision"
    );
    assert_eq!(restored, twin);
    // The set is drained by the final SPOP 99; both agree the key is gone.
    assert_eq!(
        restored
            .execute_request(command(&[b"EXISTS", b"s"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
}

#[test]
fn srandmember_samples_without_mutating() {
    let mut state = StateMachine::default();
    for member in ["a", "b", "c", "d"] {
        state
            .execute_request(command(&[b"SADD", b"s", member.as_bytes()]))
            .unwrap();
    }
    let Frame::BulkString(member) = state
        .execute_request(command(&[b"SRANDMEMBER", b"s"]))
        .unwrap()
        .1
    else {
        panic!("SRANDMEMBER without count must return one member");
    };
    assert!(matches!(member.as_ref(), b"a" | b"b" | b"c" | b"d"));
    assert_eq!(
        state.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
        Frame::Integer(4),
        "SRANDMEMBER must not mutate"
    );

    let (_, distinct) = state
        .execute_request(command(&[b"SRANDMEMBER", b"s", b"3"]))
        .unwrap();
    let Frame::Array(distinct) = distinct else {
        panic!("count form must reply with an array");
    };
    assert_eq!(distinct.len(), 3);
    let mut seen = std::collections::HashSet::new();
    for frame in distinct {
        let Frame::BulkString(member) = frame else {
            panic!("members must be bulk strings");
        };
        assert!(matches!(member.as_ref(), b"a" | b"b" | b"c" | b"d"));
        assert!(seen.insert(member), "positive count must be distinct");
    }

    let Frame::Array(with_repeats) = state
        .execute_request(command(&[b"SRANDMEMBER", b"s", b"-7"]))
        .unwrap()
        .1
    else {
        panic!("negative count must reply with an array");
    };
    assert_eq!(with_repeats.len(), 7);

    assert_eq!(
        state
            .execute_request(command(&[b"SRANDMEMBER", b"s", b"0"]))
            .unwrap()
            .1,
        Frame::Array(Vec::new())
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SRANDMEMBER", b"missing"]))
            .unwrap()
            .1,
        Frame::Null
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SRANDMEMBER", b"missing", b"3"]))
            .unwrap()
            .1,
        Frame::Array(Vec::new())
    );
    assert_eq!(
        state.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
        Frame::Integer(4)
    );
}

#[test]
fn hrandfield_covers_count_forms_and_withvalues() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[
            b"HSET", b"h", b"f1", b"v1", b"f2", b"v2", b"f3", b"v3",
        ]))
        .unwrap();
    let Frame::BulkString(field) = state
        .execute_request(command(&[b"HRANDFIELD", b"h"]))
        .unwrap()
        .1
    else {
        panic!("HRANDFIELD without count must return one field");
    };
    assert!(matches!(field.as_ref(), b"f1" | b"f2" | b"f3"));

    let Frame::Array(distinct) = state
        .execute_request(command(&[b"HRANDFIELD", b"h", b"2"]))
        .unwrap()
        .1
    else {
        panic!("count form must reply with an array");
    };
    assert_eq!(distinct.len(), 2);

    let Frame::Array(with_values) = state
        .execute_request(command(&[b"HRANDFIELD", b"h", b"-5", b"WITHVALUES"]))
        .unwrap()
        .1
    else {
        panic!("WITHVALUES must reply with an array");
    };
    assert_eq!(with_values.len(), 10, "flat field/value pairs");
    for pair in with_values.chunks_exact(2) {
        let (Frame::BulkString(field), Frame::BulkString(value)) = (&pair[0], &pair[1]) else {
            panic!("WITHVALUES pairs must be bulk strings");
        };
        let expected = match field.as_ref() {
            b"f1" => b"v1",
            b"f2" => b"v2",
            b"f3" => b"v3",
            _ => panic!("unknown field {field:?}"),
        };
        assert_eq!(value.as_ref(), expected);
    }

    assert_eq!(
        state
            .execute_request(command(&[b"HRANDFIELD", b"h", b"0"]))
            .unwrap()
            .1,
        Frame::Array(Vec::new())
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HRANDFIELD", b"missing"]))
            .unwrap()
            .1,
        Frame::Null
    );
    assert_eq!(
        state
            .execute_request(command(&[b"HRANDFIELD", b"missing", b"3"]))
            .unwrap()
            .1,
        Frame::Array(Vec::new())
    );
    assert!(
        state
            .execute_request(command(&[b"HRANDFIELD", b"h", b"WITHVALUES"]))
            .is_err(),
        "WITHVALUES without a count is a syntax error"
    );
    assert_eq!(
        state.execute_request(command(&[b"HLEN", b"h"])).unwrap().1,
        Frame::Integer(3),
        "HRANDFIELD must not mutate"
    );
}

#[test]
fn set_operations_replay_keep_ttl_and_compute_cross_key_results() {
    let mut first = StateMachine::default();
    first.advance_logical_time(1_000);
    first
        .execute_request(command(&[b"SADD", b"left", b"a", b"b", b"c"]))
        .unwrap();
    first
        .execute_request(command(&[b"SADD", b"right", b"b", b"c", b"d"]))
        .unwrap();
    first
        .execute_request(command(&[b"PEXPIRE", b"left", b"500"]))
        .unwrap();

    assert_eq!(
        first
            .execute_request(command(&[b"SDIFF", b"left", b"right"]))
            .unwrap()
            .1,
        Frame::Set(vec![Frame::bulk_string("a")])
    );
    assert_eq!(
        first
            .execute_request(command(&[b"SINTER", b"left", b"right"]))
            .unwrap()
            .1,
        Frame::Set(vec![Frame::bulk_string("b"), Frame::bulk_string("c")])
    );
    assert_eq!(
        first
            .execute_request(command(&[b"SUNION", b"left", b"right"]))
            .unwrap()
            .1,
        Frame::Set(vec![
            Frame::bulk_string("a"),
            Frame::bulk_string("b"),
            Frame::bulk_string("c"),
            Frame::bulk_string("d")
        ])
    );

    let (operation, response) = first
        .prepare_request(command(&[b"SADD", b"left", b"d"]))
        .unwrap();
    assert_eq!(response, Frame::Integer(1));
    let encoded = bincode::serialize(&operation.clone().unwrap()).unwrap();
    let decoded: Operation = bincode::deserialize(&encoded).unwrap();
    let mut second = first.clone();
    assert_eq!(
        second.apply(decoded),
        ApplyResult::Response(Frame::Integer(1))
    );
    assert_eq!(
        second
            .execute_request(command(&[b"PTTL", b"left"]))
            .unwrap()
            .1,
        Frame::Integer(500)
    );
}

#[test]
fn set_commands_enforce_wrong_type_and_remove_empty_keys() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"string", b"value"]))
        .unwrap();
    assert!(
        state
            .execute_request(command(&[b"SADD", b"string", b"member"]))
            .unwrap_err()
            .to_string()
            .contains("WRONGTYPE")
    );

    state
        .execute_request(command(&[b"SADD", b"set", b"member"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"SREM", b"set", b"member"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"TYPE", b"set"]))
            .unwrap()
            .1,
        Frame::simple_string("none")
    );
}

#[test]
fn sorted_set_commands_sort_by_score_then_member() {
    let mut state = StateMachine::default();
    // All three score/member pairs introduce new members, so ZADD must
    // report three additions even though alpha and updated share a score.
    assert_eq!(
        state
            .execute_request(command(&[
                b"ZADD", b"ranking", b"2", b"beta", b"1", b"alpha", b"1", b"updated"
            ]))
            .unwrap()
            .1,
        Frame::Integer(3)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"ZRANGE", b"ranking", b"0", b"-1"]))
            .unwrap()
            .1,
        Frame::Array(vec![
            Frame::bulk_string("alpha"),
            Frame::bulk_string("updated"),
            Frame::bulk_string("beta"),
        ])
    );
    assert_eq!(
        state
            .execute_request(command(&[
                b"ZRANGE",
                b"ranking",
                b"0",
                b"-1",
                b"WITHSCORES"
            ]))
            .unwrap()
            .1,
        Frame::Array(vec![
            Frame::bulk_string("alpha"),
            Frame::bulk_string("1"),
            Frame::bulk_string("updated"),
            Frame::bulk_string("1"),
            Frame::bulk_string("beta"),
            Frame::bulk_string("2"),
        ])
    );
    assert_eq!(
        state
            .execute_request(command(&[b"ZREVRANGE", b"ranking", b"0", b"1"]))
            .unwrap()
            .1,
        Frame::Array(vec![
            Frame::bulk_string("beta"),
            Frame::bulk_string("updated"),
        ])
    );
    assert_eq!(
        state
            .execute_request(command(&[b"ZRANK", b"ranking", b"updated"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"ZREVRANK", b"ranking", b"updated"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"ZSCORE", b"ranking", b"beta"]))
            .unwrap()
            .1,
        Frame::bulk_string("2")
    );
}

#[test]
fn sorted_set_mutations_replay_keep_ttl_and_remove_empty_keys() {
    let mut first = StateMachine::default();
    first.advance_logical_time(1_000);
    first
        .execute_request(command(&[b"ZADD", b"ranking", b"1.5", b"member"]))
        .unwrap();
    first
        .execute_request(command(&[b"PEXPIRE", b"ranking", b"500"]))
        .unwrap();
    let (operation, response) = first
        .prepare_request(command(&[b"ZADD", b"ranking", b"3", b"other"]))
        .unwrap();
    assert_eq!(response, Frame::Integer(1));
    let encoded = bincode::serialize(&operation.clone().unwrap()).unwrap();
    let decoded: Operation = bincode::deserialize(&encoded).unwrap();
    let mut second = first.clone();
    assert_eq!(
        second.apply(decoded),
        ApplyResult::Response(Frame::Integer(1))
    );
    assert_eq!(
        second
            .execute_request(command(&[b"PTTL", b"ranking"]))
            .unwrap()
            .1,
        Frame::Integer(500)
    );
    assert_eq!(
        second
            .execute_request(command(&[b"ZREM", b"ranking", b"member", b"other"]))
            .unwrap()
            .1,
        Frame::Integer(2)
    );
    assert_eq!(
        second
            .execute_request(command(&[b"TYPE", b"ranking"]))
            .unwrap()
            .1,
        Frame::simple_string("none")
    );
}

#[test]
fn sorted_set_commands_reject_invalid_scores_and_wrong_types() {
    let mut state = StateMachine::default();
    assert!(
        state
            .execute_request(command(&[b"ZADD", b"ranking", b"NaN", b"member"]))
            .is_err()
    );
    state
        .execute_request(command(&[b"SET", b"string", b"value"]))
        .unwrap();
    assert!(
        state
            .execute_request(command(&[b"ZCARD", b"string"]))
            .unwrap_err()
            .to_string()
            .contains("WRONGTYPE")
    );
}

#[test]
fn prepare_request_does_not_mutate_state() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"a", b"one"]))
        .unwrap();
    let before = state.clone();

    let (operation, response) = state
        .prepare_request(command(&[b"DEL", b"a", b"a"]))
        .unwrap();

    assert_eq!(
        operation,
        Some(Operation::Delete {
            keys: vec![Bytes::from_static(b"a")],
        })
    );
    assert_eq!(response, Frame::Integer(1));
    assert_eq!(state, before);
}

#[test]
fn client_request_id_replays_response_without_reapplying_operation() {
    let mut state = StateMachine::default();
    let first_request = command(&[b"SET", b"key", b"first"]);
    let (operation, response) = state
        .prepare_request_at_with_id_mut(first_request, 1_000, Some(7))
        .unwrap();
    assert_eq!(response, Frame::simple_string("OK"));
    state.apply(operation.expect("first request should produce an operation"));

    let (duplicate_operation, duplicate_response) = state
        .prepare_request_at_with_id_mut(command(&[b"SET", b"key", b"second"]), 2_000, Some(7))
        .unwrap();
    assert_eq!(duplicate_operation, None);
    assert_eq!(duplicate_response, Frame::simple_string("OK"));
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::bulk_string("first")
    );
}

#[test]
fn client_request_results_survive_state_serialization() {
    let mut state = StateMachine::default();
    let (operation, _) = state
        .prepare_request_at_with_id_mut(command(&[b"SET", b"key", b"value"]), 1_000, Some(11))
        .unwrap();
    state.apply(operation.expect("request should produce an operation"));

    let encoded = bincode::serialize(&state).unwrap();
    let restored: StateMachine = bincode::deserialize(&encoded).unwrap();
    let mut restored = restored;
    let (operation, response) = restored
        .prepare_request_at_with_id_mut(command(&[b"SET", b"key", b"changed"]), 2_000, Some(11))
        .unwrap();
    assert_eq!(operation, None);
    assert_eq!(response, Frame::simple_string("OK"));
}

#[test]
fn client_batch_preserves_order_errors_and_retry_responses() {
    let state = StateMachine::default();
    let ids = [1, 2, 3, 4, 5];
    let requests = [
        command(&[b"SET", b"counter", b"10"]),
        command(&[b"INCRBY", b"counter", b"2"]),
        command(&[b"INCRBY", b"counter", b"invalid"]),
        command(&[b"INCRBY", b"counter", b"3"]),
        command(&[b"SET", b"counter", b"ignored", b"NX"]),
    ];
    // Prepare is pure validation + wrapping: the live state stays
    // untouched, and the real responses come from apply.
    let live_before = state.clone();
    let operations = state
        .prepare_client_batch_with_ids(&ids, &requests, 1_000)
        .unwrap();
    assert_eq!(state, live_before);

    let mut replayed = StateMachine::default();
    let responses: Vec<_> = operations
        .iter()
        .cloned()
        .map(|operation| match replayed.apply(operation) {
            ApplyResult::Response(response) => response,
            ApplyResult::NoResponse => panic!("client batch item must have a response"),
        })
        .collect();
    assert_eq!(
        responses,
        vec![
            Frame::simple_string("OK"),
            Frame::Integer(12),
            Frame::error("ERR value is not an integer or out of range"),
            Frame::Integer(15),
            Frame::Null,
        ]
    );
    assert_eq!(
        replayed
            .prepare_request(command(&[b"GET", b"counter"]))
            .unwrap()
            .1,
        Frame::bulk_string("15")
    );

    // Idempotent retry with the same request IDs: the per-item response
    // cache must replay the original responses without re-executing.
    let retry_operations = replayed
        .prepare_client_batch_with_ids(&ids, &requests, 2_000)
        .unwrap();
    let retried: Vec<_> = retry_operations
        .into_iter()
        .map(|operation| match replayed.apply(operation) {
            ApplyResult::Response(response) => response,
            ApplyResult::NoResponse => panic!("client batch retry must have a response"),
        })
        .collect();
    assert_eq!(retried, responses, "cached responses replay identically");
    assert_eq!(
        replayed
            .prepare_request(command(&[b"GET", b"counter"]))
            .unwrap()
            .1,
        Frame::bulk_string("15"),
        "the retried batch must not re-execute"
    );
}

#[test]
fn client_batch_preserves_set_get_previous_value() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"key", b"before"]))
        .unwrap();
    let operations = state
        .prepare_client_batch_with_ids(
            &[71],
            &[command(&[b"SET", b"key", b"after", b"GET"])],
            2_000,
        )
        .unwrap();
    let actual: Vec<_> = operations
        .into_iter()
        .map(|operation| match state.apply(operation) {
            ApplyResult::Response(response) => response,
            ApplyResult::NoResponse => panic!("SET GET batch item must respond"),
        })
        .collect();
    assert_eq!(actual, vec![Frame::bulk_string("before")]);
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::bulk_string("after")
    );
}

#[test]
fn client_batch_evaluates_commands_at_their_actual_log_position() {
    let mut state = StateMachine::default();
    let (external_operation, _) = state
        .prepare_request_at_with_id_mut(command(&[b"SET", b"counter", b"5"]), 500, None)
        .unwrap();
    let external_operation = external_operation.expect("external SET must be logged");
    state.apply(external_operation.clone());

    // The batch's INCRBY responses are produced when the operations are
    // applied at their log position -- after the external write -- so
    // NX fails and INCRBY builds on the external value.
    let operations = state
        .prepare_client_batch_with_ids(
            &[21, 22],
            &[
                command(&[b"SET", b"counter", b"one", b"NX"]),
                command(&[b"INCRBY", b"counter", b"1"]),
            ],
            1_000,
        )
        .unwrap();

    let mut replayed = StateMachine::default();
    replayed.apply(external_operation);
    let responses: Vec<_> = operations
        .iter()
        .cloned()
        .map(|operation| match replayed.apply(operation) {
            ApplyResult::Response(response) => response,
            ApplyResult::NoResponse => panic!("client batch item must have a response"),
        })
        .collect();
    assert_eq!(responses, vec![Frame::Null, Frame::Integer(6)]);
    assert_eq!(
        replayed
            .prepare_request(command(&[b"GET", b"counter"]))
            .unwrap()
            .1,
        Frame::bulk_string("6")
    );

    for operation in &operations {
        assert!(matches!(
            replayed.apply(operation.clone()),
            ApplyResult::Response(_)
        ));
    }
    assert_eq!(
        replayed
            .prepare_request(command(&[b"GET", b"counter"]))
            .unwrap()
            .1,
        Frame::bulk_string("6")
    );
}

#[test]
fn client_batch_oom_rejection_happens_at_apply_with_captured_limit() {
    let mut leader = StateMachine::default();
    leader.set_max_memory(Some(4));
    let operations = leader
        .prepare_client_batch_with_ids(
            &[10, 11, 12],
            &[
                command(&[b"SET", b"a", b"x"]),
                command(&[b"SET", b"b", b"y"]),
                command(&[b"SET", b"c", b"z"]),
            ],
            1_000,
        )
        .unwrap();

    // The operation carries the leader's limit, so a follower without a
    // local limit still enforces the captured admission decision.
    let mut follower = StateMachine::default();
    follower.set_max_memory(None);
    let responses: Vec<_> = operations
        .iter()
        .map(|operation| match follower.apply(operation.clone()) {
            ApplyResult::Response(response) => response,
            ApplyResult::NoResponse => panic!("batch item must produce a response"),
        })
        .collect();
    assert_eq!(
        responses,
        vec![
            Frame::simple_string("OK"),
            Frame::simple_string("OK"),
            Frame::error("OOM command not allowed when used memory > 'maxmemory'"),
        ]
    );
    assert_eq!(follower.memory_usage(), 4);
    assert_eq!(follower.snapshot().len(), 2);
}

#[test]
fn client_batch_uses_captured_admission_limits_on_each_replica() {
    let mut leader = StateMachine::default();
    leader.set_max_memory(Some(4));
    let request_parts: Vec<Vec<Vec<u8>>> = vec![
        vec![b"SET".to_vec(), b"a".to_vec(), b"x".to_vec()],
        vec![b"SET".to_vec(), b"b".to_vec(), b"y".to_vec()],
        vec![b"SET".to_vec(), b"c".to_vec(), b"z".to_vec()],
    ];
    let operations = leader
        .prepare_client_batch_with_ids(
            &[31, 32, 33],
            &request_parts
                .iter()
                .map(|parts| {
                    Request::Command(
                        parts
                            .iter()
                            .map(|part| Bytes::copy_from_slice(part))
                            .collect(),
                    )
                })
                .collect::<Vec<_>>(),
            1_000,
        )
        .unwrap();

    let mut follower = StateMachine::default();
    follower.set_max_memory(None);
    // The captured limit is enforced deterministically on every replica:
    // the third SET exceeds the leader's captured budget (2+2 bytes used,
    // 2 more would exceed 4) and is rejected with the OOM error even
    // though this replica has no local limit configured.
    let mut follower = StateMachine::default();
    follower.set_max_memory(None);
    let follower_responses: Vec<Frame> = operations
        .iter()
        .map(|operation| match follower.apply(operation.clone()) {
            ApplyResult::Response(response) => response,
            ApplyResult::NoResponse => panic!("batch item must produce a response"),
        })
        .collect();
    assert_eq!(
        follower_responses,
        vec![
            Frame::simple_string("OK"),
            Frame::simple_string("OK"),
            Frame::error("OOM command not allowed when used memory > 'maxmemory'"),
        ]
    );
    assert_eq!(follower.memory_usage(), 4);
}

#[test]
fn client_batch_rejects_oversized_command_deterministically() {
    let oversized = command(&[b"SET", b"key", &vec![b'x'; 1_025]]);
    let requests = [oversized];
    let operations = StateMachine::default()
        .prepare_client_batch_with_limits(&[41], &requests, 1_000, None, 1_024)
        .unwrap();
    let mut replayed = StateMachine::default();
    assert_eq!(
        replayed.apply(operations.into_iter().next().unwrap()),
        ApplyResult::Response(Frame::error(
            "ERR client batch command exceeds the memory admission limit"
        ))
    );
    assert_eq!(replayed.memory_usage(), 0);
}

#[test]
fn operations_round_trip_through_serialization() {
    let operations = [
        Operation::MultiSet {
            pairs: vec![
                (Bytes::from_static(b"a"), Bytes::from_static(b"one")),
                (Bytes::from_static(b"b"), Bytes::from_static(b"two")),
            ],
        },
        Operation::ClientBatch {
            request_id: 42,
            request: command(&[b"SET", b"c", b"three"]),
            write_time: 1_000,
            max_memory: Some(256),
            max_batch_memory: 1 + 1_024 * 4_096,
        },
    ];

    for operation in operations {
        let encoded = bincode::serialize(&operation).unwrap();
        let decoded: Operation = bincode::deserialize(&encoded).unwrap();
        assert_eq!(decoded, operation);

        let mut first = StateMachine::default();
        let mut second = StateMachine::default();
        first.apply(operation.clone());
        second.apply(decoded);
        assert_eq!(first, second);
    }
}

#[test]
fn pexpire_and_pttl_use_replicated_logical_time() {
    let mut state = StateMachine::default();
    state.advance_logical_time(1_000);
    state
        .execute_request(command(&[b"SET", b"key", b"value", b"PX", b"500"]))
        .unwrap();

    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(500)
    );
    state.advance_logical_time(1_500);
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::Null
    );
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(-2)
    );
}

#[test]
fn persist_and_expire_return_redis_compatible_existence_results() {
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .execute_request(command(&[b"PEXPIRE", b"missing", b"10"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    state
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"PEXPIRE", b"key", b"100"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"PERSIST", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(-1)
    );
}

#[test]
fn expired_keys_are_not_counted_or_deleted() {
    let mut state = StateMachine::default();
    state.advance_logical_time(10);
    state
        .execute_request(command(&[b"SET", b"key", b"value", b"PX", b"1"]))
        .unwrap();
    state.advance_logical_time(11);
    assert_eq!(
        state
            .execute_request(command(&[b"EXISTS", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
    assert_eq!(
        state.execute_request(command(&[b"DEL", b"key"])).unwrap().1,
        Frame::Integer(0)
    );
    assert_eq!(state.snapshot().len(), 0);
}

#[test]
fn expire_and_ttl_follow_second_rounding_rules() {
    let mut state = StateMachine::default();
    state.advance_logical_time(1_000);
    state
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"EXPIRE", b"key", b"2"]))
            .unwrap()
            .1,
        Frame::Integer(1)
    );
    state.advance_logical_time(1_501);
    assert_eq!(
        state.execute_request(command(&[b"TTL", b"key"])).unwrap().1,
        Frame::Integer(1)
    );
    state.advance_logical_time(2_501);
    assert_eq!(
        state.execute_request(command(&[b"TTL", b"key"])).unwrap().1,
        Frame::Integer(0)
    );
}

#[test]
fn non_positive_expire_ttl_expires_existing_key_immediately() {
    let mut state = StateMachine::default();
    state
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    let (operation, response) = state
        .execute_request(command(&[b"PEXPIRE", b"key", b"-1"]))
        .unwrap();
    assert_eq!(response, Frame::Integer(1));
    state.apply(operation.expect("PEXPIRE should produce an operation"));
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::Null
    );

    state
        .execute_request(command(&[b"SET", b"key", b"value"]))
        .unwrap();
    let (operation, response) = state
        .execute_request(command(&[b"EXPIRE", b"key", b"0"]))
        .unwrap();
    assert_eq!(response, Frame::Integer(1));
    state.apply(operation.expect("EXPIRE should produce an operation"));
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::Null
    );
}

#[test]
fn stale_expiration_cleanup_cannot_delete_replaced_or_persisted_value() {
    let mut state = StateMachine::default();
    state.apply(Operation::SetWithExpiration {
        key: Bytes::from_static(b"key"),
        value: Bytes::from_static(b"old"),
        expire_at: Some(10),
        write_time: 0,
        only_if_exists: false,
        only_if_missing: false,
        keep_ttl: false,
        return_previous: false,
    });
    state.advance_logical_time(10);
    state.apply(Operation::Set {
        key: Bytes::from_static(b"key"),
        value: Bytes::from_static(b"new"),
    });
    // The wheel's stale timer (expire_at 10) must not unlink the
    // replaced value: the sweep's fire-time guard compares the entry's
    // current expire_at and drops the timer instead.
    state.apply(Operation::ExpireSweep { write_time: 10 });
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::BulkString(Bytes::from_static(b"new"))
    );

    state.apply(Operation::SetWithExpiration {
        key: Bytes::from_static(b"key"),
        value: Bytes::from_static(b"persistent"),
        expire_at: Some(20),
        write_time: 10,
        only_if_exists: false,
        only_if_missing: false,
        keep_ttl: false,
        return_previous: false,
    });
    state.apply(Operation::Persist {
        key: Bytes::from_static(b"key"),
        write_time: 10,
    });
    state.advance_logical_time(20);
    state.apply(Operation::ExpireSweep { write_time: 20 });
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::BulkString(Bytes::from_static(b"persistent"))
    );
    // Both stale timers are gone from the wheel, not just ignored.
    assert_eq!(state.expiry_timers(), 0);
    assert!(!state.expiration_due());
}

#[test]
fn expiry_wheel_sweep_unlinks_due_keys_in_one_operation() {
    let mut state = StateMachine::default();
    // Ten keys sharing one TTL: a mass-expiration burst.
    for index in 0..10_u8 {
        let key = Bytes::from(format!("burst-{index}"));
        state.apply(Operation::SetWithExpiration {
            key,
            value: Bytes::from_static(b"v"),
            expire_at: Some(100),
            write_time: 0,
            only_if_exists: false,
            only_if_missing: false,
            keep_ttl: false,
            return_previous: false,
        });
    }
    state
        .execute_request(command(&[b"SET", b"survivor", b"v"]))
        .unwrap();
    assert!(!state.expiration_due(), "nothing due yet");
    state.advance_logical_time(100);
    assert!(state.expiration_due());
    // ONE replicated operation reclaims every due key.
    state.apply(Operation::ExpireSweep { write_time: 100 });
    for index in 0..10_u8 {
        let key = Bytes::from(format!("burst-{index}"));
        assert!(
            !state.values.contains_key(&key),
            "{key:?} should be unlinked"
        );
    }
    assert!(state.values.contains_key(&Bytes::from_static(b"survivor")));
    assert!(!state.expiration_due());
}

#[test]
fn a_mass_expiry_is_reclaimed_a_slice_at_a_time() {
    let mut state = StateMachine::default();
    // Two slices and a bit, all due at the same instant.
    let keys = EXPIRY_SWEEP_SLICE * 2 + 500;
    for index in 0..keys {
        state.apply(Operation::SetWithExpiration {
            key: Bytes::from(format!("burst-{index}")),
            value: Bytes::from_static(b"v"),
            expire_at: Some(10),
            write_time: 0,
            only_if_exists: false,
            only_if_missing: false,
            keep_ttl: false,
            return_previous: false,
        });
    }
    state.advance_logical_time(20);
    // An apply holds the state machine, so one sweep takes only a slice:
    // what it looked at is gone afterwards and the rest stays due.
    state.apply(Operation::ExpireSweep { write_time: 20 });
    assert_eq!(state.values.len(), keys - EXPIRY_SWEEP_SLICE);
    assert!(state.expiration_due(), "the rest is still waiting");
    state.apply(Operation::ExpireSweep { write_time: 20 });
    assert_eq!(state.values.len(), 500);
    assert!(state.expiration_due());
    // The last slice empties the wheel and lets the clock arrive.
    state.apply(Operation::ExpireSweep { write_time: 20 });
    assert_eq!(state.values.len(), 0);
    assert_eq!(state.memory_usage(), 0);
    assert!(!state.expiration_due());
}

#[test]
fn a_burst_on_the_last_tick_of_a_window_is_reclaimed_like_any_other() {
    let mut state = StateMachine::default();
    // All due on the last tick of a 256-tick window, and more than a
    // slice of them. They come down a level at the window's start,
    // which is also where the wheel's own slot is the one they land in.
    let window_start = 256_000;
    let keys = EXPIRY_SWEEP_SLICE + 500;
    for index in 0..keys {
        state.apply(Operation::SetWithExpiration {
            key: Bytes::from(format!("burst-{index}")),
            value: Bytes::from_static(b"v"),
            expire_at: Some(window_start + 255),
            write_time: window_start - 1,
            only_if_exists: false,
            only_if_missing: false,
            keep_ttl: false,
            return_previous: false,
        });
    }
    assert_eq!(state.expiry_timers(), keys);
    state.advance_logical_time(window_start + 300);
    // The worker sweeps again for as long as the wheel says something
    // is due.
    let mut sweeps = 0;
    while state.expiration_due() {
        state.apply(Operation::ExpireSweep {
            write_time: window_start + 300,
        });
        sweeps += 1;
        assert!(
            sweeps < 10,
            "{} keys left after {sweeps} sweeps",
            state.values.len()
        );
    }
    assert_eq!(state.values.len(), 0);
    assert_eq!(state.memory_usage(), 0);
    assert_eq!(state.expiry_timers(), 0);
}

#[test]
fn set_conditions_and_keep_ttl_are_deterministic() {
    let mut state = StateMachine::default();
    state.advance_logical_time(1_000);
    assert_eq!(
        state
            .execute_request(command(&[b"SET", b"key", b"one", b"NX"]))
            .unwrap()
            .1,
        Frame::simple_string("OK")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"SET", b"key", b"two", b"NX"]))
            .unwrap()
            .1,
        Frame::Null
    );
    state
        .execute_request(command(&[b"SET", b"key", b"two", b"PX", b"1000"]))
        .unwrap();
    state
        .execute_request(command(&[b"SET", b"key", b"three", b"KEEPTTL"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(1_000)
    );
}

#[test]
fn set_rejects_zero_and_conflicting_options() {
    let mut state = StateMachine::default();
    assert!(
        state
            .execute_request(command(&[b"SET", b"key", b"value", b"PX", b"0"]))
            .is_err()
    );
    assert!(
        state
            .execute_request(command(&[b"SET", b"key", b"value", b"NX", b"XX"]))
            .is_err()
    );
    assert!(
        state
            .execute_request(command(&[b"SET", b"key", b"value", b"EX", b"0"]))
            .is_err()
    );
    assert!(
        state
            .execute_request(command(&[
                b"SET", b"key", b"value", b"PX", b"100", b"EXAT", b"200"
            ]))
            .is_err()
    );
}

#[test]
fn transaction_queues_commands_and_runs_them_in_order_at_apply() {
    let state = StateMachine::default();
    let requests = vec![
        command(&[b"SET", b"key", b"value", b"PX", b"1000"]),
        command(&[b"PERSIST", b"key"]),
    ];
    let (operation, _) = state.prepare_transaction(&requests, 1_000).unwrap();
    // Preparing wraps and orders the commands; nothing has run yet.
    assert!(matches!(
        operation,
        Operation::Transaction {
            ref operations,
            write_time: 1_000,
            ..
        } if operations.len() == 2
            && matches!(&operations[0], Operation::Request { request }
                if request == &requests[0])
            && matches!(&operations[1], Operation::Request { request }
                if request == &requests[1])
    ));
    assert_eq!(state.logical_time(), 0);

    // Every replica executes the queue at the entry's log position, so
    // the second command sees the first one's effect.
    let mut replica = StateMachine::default();
    assert_eq!(
        replica.apply(operation),
        ApplyResult::Response(Frame::Array(vec![
            Frame::simple_string("OK"),
            Frame::Integer(1),
        ]))
    );
    assert_eq!(replica.logical_time(), 1_000);
    assert_eq!(
        replica
            .execute_request(command(&[b"PTTL", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(-1)
    );
}

#[test]
fn transaction_runs_reads_and_no_ops_and_collects_errors_per_element() {
    let mut state = StateMachine::default();
    let _ = state
        .execute_request(command(&[b"RPUSH", b"queue", b"job"]))
        .unwrap();
    // A read, a pop that empties the list, a failing command and two
    // more writes: the error is one element, the rest still run.
    let requests = vec![
        command(&[b"LLEN", b"queue"]),
        command(&[b"LPOP", b"queue"]),
        command(&[b"LPOP", b"queue"]),
        command(&[b"INCR", b"counter"]),
        command(&[b"HSET", b"counter", b"f", b"v"]),
        command(&[b"RPUSH", b"done", b"1"]),
        command(&[b"GET", b"counter"]),
        command(&[b"PING"]),
    ];
    let (operation, _) = state.prepare_transaction(&requests, 1_000).unwrap();
    assert_eq!(
        state.apply(operation),
        ApplyResult::Response(Frame::Array(vec![
            Frame::Integer(1),
            Frame::bulk_string("job"),
            Frame::Null,
            Frame::Integer(1),
            Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value"),
            Frame::Integer(1),
            Frame::bulk_string("1"),
            Frame::simple_string("PONG"),
        ]))
    );
    assert_eq!(
        state
            .execute_request(command(&[b"EXISTS", b"queue"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
}

#[test]
fn transaction_operation_round_trips_through_serialization() {
    let operation = Operation::Transaction {
        operations: vec![
            Operation::Set {
                key: Bytes::from_static(b"key"),
                value: Bytes::from_static(b"value"),
            },
            Operation::Persist {
                key: Bytes::from_static(b"key"),
                write_time: 1_000,
            },
        ],
        write_time: 1_000,
        watch_expectations: Vec::new(),
    };
    let encoded = bincode::serialize(&operation).unwrap();
    let decoded: Operation = bincode::deserialize(&encoded).unwrap();
    assert_eq!(decoded, operation);
}

#[test]
fn set_get_returns_previous_value_and_absolute_expiration_is_deterministic() {
    let mut state = StateMachine::default();
    state.advance_logical_time(1_000_000);
    assert_eq!(
        state
            .execute_request(command(&[b"SET", b"key", b"one", b"PXAT", b"1000500"]))
            .unwrap()
            .1,
        Frame::simple_string("OK")
    );
    let (operation, response) = state
        .execute_request(command(&[b"SET", b"key", b"two", b"GET"]))
        .unwrap();
    assert_eq!(response, Frame::BulkString(Bytes::from_static(b"one")));
    state.apply(operation.expect("SET GET should produce an operation"));
    assert_eq!(
        state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
        Frame::BulkString(Bytes::from_static(b"two"))
    );
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(-1)
    );

    state
        .execute_request(command(&[b"SET", b"key", b"three", b"EXAT", b"1002"]))
        .unwrap();
    assert_eq!(
        state
            .execute_request(command(&[b"PTTL", b"key"]))
            .unwrap()
            .1,
        Frame::Integer(2_000)
    );
}

#[tokio::test]
async fn apply_throughput_microbenchmark_400k_hot_state() {
    let mut state = StateMachine::default();
    // Hot state: 400k keys, matching the cluster benchmark working set.
    for index in 0..400_000u64 {
        let _ = state.apply(Operation::Set {
            key: Bytes::from(format!("preload-key-{index}")),
            value: Bytes::from(format!("value-{index}")),
        });
    }
    let rounds = 100_000u64;
    let started = std::time::Instant::now();
    for index in 0..rounds {
        let _ = state.apply(Operation::Set {
            key: Bytes::from(format!("benchmark-key-{}", index % 400_000)),
            value: Bytes::from_static(b"xxxxxxxxxxxxxxxx"),
        });
    }
    let elapsed = started.elapsed();
    println!(
        "APPLY-BENCH: {rounds} sets on 400k-key state in {elapsed:?} ({:.0} ops/s, {:.1}us/op)",
        rounds as f64 / elapsed.as_secs_f64(),
        elapsed.as_micros() as f64 / rounds as f64
    );
}

#[test]
fn malformed_commands_are_rejected_before_they_can_panic_apply() {
    // A short SET used to index past its arguments inside apply, on
    // every replica, because the batch path re-prepares at apply.
    let mut state = StateMachine::default();
    let short = command(&[b"SET", b"key"]);
    assert_eq!(
        state
            .prepare_request_inner(short.clone())
            .unwrap_err()
            .to_string(),
        "ERR wrong number of arguments for 'set' command"
    );
    let response = state.apply(Operation::ClientBatch {
        request_id: 7,
        request: short,
        write_time: 1,
        max_memory: None,
        max_batch_memory: u64::MAX,
    });
    assert_eq!(
        response,
        ApplyResult::Response(Frame::error(
            "ERR wrong number of arguments for 'set' command"
        ))
    );
    assert_eq!(
        state
            .prepare_request_inner(command(&[b"GET", b"a", b"b"]))
            .unwrap_err()
            .to_string(),
        "ERR wrong number of arguments for 'get' command"
    );
    assert_eq!(
        state
            .prepare_request_inner(command(&[b"NOPE"]))
            .unwrap_err()
            .to_string(),
        "ERR unknown command 'NOPE'"
    );
}

#[test]
fn allocations_sized_by_client_arguments_are_bounded() {
    let mut state = StateMachine::default();
    // One command must not be able to ask for gigabytes at apply.
    for request in [
        command(&[b"SETBIT", b"k", b"4294967296", b"1"]),
        command(&[b"GETBIT", b"k", b"18446744073709551615"]),
    ] {
        assert_eq!(
            state
                .prepare_request_inner(request)
                .unwrap_err()
                .to_string(),
            "ERR bit offset is not an integer or out of range"
        );
    }
    assert_eq!(
        state
            .prepare_request_inner(command(&[b"BF.RESERVE", b"k", b"0.01", b"1073741825"]))
            .unwrap_err()
            .to_string(),
        "ERR capacity must be in the range [1, 1073741824]"
    );
    assert!(
        state
            .prepare_request_inner(command(&[b"BF.RESERVE", b"k", b"0.01", b"1073741824"]))
            .is_ok()
    );
    for request in [
        command(&[b"SRANDMEMBER", b"k", b"-1000001"]),
        command(&[b"HRANDFIELD", b"k", b"-9223372036854775808"]),
    ] {
        state
            .execute_request(command(&[b"SET", b"k", b"v"]))
            .unwrap();
        assert_eq!(
            state
                .prepare_request_inner(request)
                .unwrap_err()
                .to_string(),
            "WRONGTYPE Operation against a key holding the wrong kind of value"
        );
    }
    state
        .execute_request(command(&[b"DEL", b"k", b"s", b"h"]))
        .unwrap();
    state
        .execute_request(command(&[b"SADD", b"s", b"a"]))
        .unwrap();
    state
        .execute_request(command(&[b"HSET", b"h", b"f", b"v"]))
        .unwrap();
    for request in [
        command(&[b"SRANDMEMBER", b"s", b"-1000001"]),
        command(&[b"HRANDFIELD", b"h", b"-9223372036854775808"]),
    ] {
        assert_eq!(
            state
                .prepare_request_inner(request)
                .unwrap_err()
                .to_string(),
            "ERR value is out of range, must be positive"
        );
    }
    // BITCOUNT with a range on a missing key is zero, not a slice panic.
    assert_eq!(
        state
            .prepare_request_inner(command(&[b"BITCOUNT", b"missing", b"0", b"1"]))
            .unwrap()
            .1,
        Frame::Integer(0)
    );
}

#[test]
fn xadd_reports_an_exhausted_sequence_instead_of_overflowing() {
    let mut state = StateMachine::default();
    state.apply(Operation::AdvanceTime { write_time: 5 });
    state
        .execute_request(command(&[
            b"XADD",
            b"s",
            b"5-18446744073709551615",
            b"f",
            b"v",
        ]))
        .unwrap();
    let exhausted = command(&[b"XADD", b"s", b"*", b"f", b"v"]);
    assert_eq!(
        state
            .prepare_request_inner(exhausted.clone())
            .unwrap_err()
            .to_string(),
        "ERR The stream has exhausted the last possible ID for the current millisecond"
    );
    assert_eq!(
        state.apply(Operation::ClientBatch {
            request_id: 9,
            request: exhausted,
            write_time: 5,
            max_memory: None,
            max_batch_memory: u64::MAX,
        }),
        ApplyResult::Response(Frame::error(
            "ERR The stream has exhausted the last possible ID for the current millisecond"
        ))
    );
    // One millisecond later the sequence starts over.
    state.apply(Operation::AdvanceTime { write_time: 6 });
    assert_eq!(
        state
            .execute_request(command(&[b"XADD", b"s", b"*", b"f", b"v"]))
            .unwrap()
            .1,
        Frame::bulk_string("6-0")
    );
}

#[test]
fn apply_sees_only_the_replicated_clock() {
    let mut leader = StateMachine::default();
    let mut follower = StateMachine::default();
    for state in [&mut leader, &mut follower] {
        state.apply(Operation::AdvanceTime { write_time: 1_000 });
        let _ = state.execute_request(command(&[b"SADD", b"s", b"a", b"b", b"c", b"d"]));
    }
    // The leader kept preparing after this entry was proposed, so its
    // own clock has moved on while the replicated clock has not.
    leader.advance_local_clock(1_500);
    let batch = |request_id, request| Operation::ClientBatch {
        request_id,
        request,
        write_time: 1_000,
        max_memory: None,
        max_batch_memory: u64::MAX,
    };
    // Every result below is derived from the clock: a relative TTL, the
    // SPOP seed, an XADD auto-ID and a relative EXPIRE.
    for (request_id, request) in [
        (1, command(&[b"SET", b"k", b"v", b"EX", b"10"])),
        (2, command(&[b"SPOP", b"s", b"2"])),
        (3, command(&[b"XADD", b"stream", b"*", b"f", b"v"])),
        (4, command(&[b"EXPIRE", b"s", b"5"])),
    ] {
        assert_eq!(
            leader.apply(batch(request_id, request.clone())),
            follower.apply(batch(request_id, request)),
            "replicas computed different results"
        );
    }
    assert_eq!(follower.logical_time, 1_000);
    // Same stored data, TTLs and versions on both.
    let mut normalized = leader.clone();
    normalized.logical_time = follower.logical_time;
    assert_eq!(normalized, follower);
    // The leader's own clock survives the apply.
    assert_eq!(leader.logical_time, 1_500);
    assert_eq!(leader.replicated_time, 1_000);
}

#[test]
fn apply_time_expiry_checks_use_the_replicated_clock() {
    let mut leader = StateMachine::default();
    let mut follower = StateMachine::default();
    for state in [&mut leader, &mut follower] {
        state.apply(Operation::AdvanceTime { write_time: 1_000 });
        let _ = state.execute_request(command(&[b"SET", b"k", b"v", b"EX", b"1"]));
    }
    // The leader alone believes the key has expired. An operation with
    // no clock of its own must not resurrect the key on one replica and
    // append to it on another.
    leader.advance_local_clock(2_500);
    let append = || Operation::Append {
        key: Bytes::from_static(b"k"),
        suffix: Bytes::from_static(b"-more"),
    };
    assert_eq!(leader.apply(append()), follower.apply(append()));
    assert_eq!(
        leader
            .prepare_request_inner(command(&[b"GET", b"k"]))
            .unwrap()
            .1,
        Frame::Null,
        "the leader's own clock still hides the expired key from reads"
    );
    let mut normalized = leader.clone();
    normalized.logical_time = follower.logical_time;
    assert_eq!(normalized, follower);
}

fn memory_of(key: &[u8]) -> u64 {
    // Size the state charges for one plain string key of this name.
    let mut probe = StateMachine::default();
    let _ = probe.execute_request(command(&[b"SET", key, b"v"]));
    probe.memory_usage()
}

#[test]
fn expire_arms_the_wheel_and_reclaims_the_key() {
    let mut state = StateMachine::default();
    for request in [
        command(&[b"SET", b"k", b"v"]),
        command(&[b"SET", b"plain", b"v"]),
        command(&[b"EXPIRE", b"k", b"1"]),
    ] {
        let _ = state.execute_request(request).unwrap();
    }
    // The deadline moved from "never" to a second out, so the wheel
    // must know about it or the key is never reclaimed.
    state.advance_logical_time(1_500);
    assert!(
        state.expiration_due(),
        "EXPIRE never armed the expiry wheel"
    );
    state.apply(Operation::ExpireSweep {
        write_time: state.logical_time,
    });
    assert!(!state.expiration_due());
    assert_eq!(state.memory_usage(), memory_of(b"plain"));
    assert_eq!(
        state
            .execute_request(command(&[b"GET", b"plain"]))
            .unwrap()
            .1,
        Frame::bulk_string("v")
    );

    // PERSIST leaves the key's timer in the wheel. The sweep that comes
    // across it drops the timer and leaves the key alone.
    let _ = state
        .execute_request(command(&[b"SET", b"later", b"v", b"EX", b"100"]))
        .unwrap();
    let _ = state
        .execute_request(command(&[b"PERSIST", b"later"]))
        .unwrap();
    assert_eq!(state.expiry_timers(), 1);
    state.advance_logical_time(1_000_000);
    assert!(
        state.expiration_due(),
        "the stale timer still asks for a sweep"
    );
    state.apply(Operation::ExpireSweep {
        write_time: state.logical_time,
    });
    assert!(!state.expiration_due());
    assert_eq!(state.expiry_timers(), 0);
    assert_eq!(
        state.memory_usage(),
        memory_of(b"plain") + memory_of(b"later")
    );
    assert_eq!(
        state
            .execute_request(command(&[b"GET", b"later"]))
            .unwrap()
            .1,
        Frame::bulk_string("v")
    );
}

#[test]
fn a_refreshed_key_keeps_one_timer_and_a_sweep_moves_it_along() {
    let mut state = StateMachine::default();
    state.apply(Operation::AdvanceTime { write_time: 1_000 });
    let set = |state: &mut StateMachine, seconds: &str| {
        let _ = state
            .execute_request(command(&[b"SET", b"k", b"v", b"EX", seconds.as_bytes()]))
            .unwrap();
    };
    set(&mut state, "10");
    set(&mut state, "3600");
    assert_eq!(state.expiry_timers(), 1);

    // The timer's time arrives. The key has longer to live by now, so a
    // sweep puts the timer back in for that.
    state.advance_logical_time(11_000);
    assert!(state.expiration_due());
    state.apply(Operation::ExpireSweep { write_time: 11_000 });
    assert_eq!(state.expiry_timers(), 1);
    assert!(!state.expiration_due());
    assert_eq!(
        state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
        Frame::bulk_string("v")
    );
    assert_eq!(
        state.execute_request(command(&[b"PTTL", b"k"])).unwrap().1,
        Frame::Integer(3_590_000)
    );

    // The deadline the key still has fires as usual.
    state.advance_logical_time(3_601_000);
    assert!(state.expiration_due());
    state.apply(Operation::ExpireSweep {
        write_time: 3_601_000,
    });
    assert_eq!(state.expiry_timers(), 0);
    assert_eq!(
        state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
        Frame::Null
    );
}

#[test]
fn expire_flags_match_redis() {
    let mut state = StateMachine::default();
    let run = |state: &mut StateMachine, parts: &[&[u8]]| {
        state
            .execute_request(command(parts))
            .map(|(_, frame)| frame)
    };
    let _ = run(&mut state, &[b"SET", b"a", b"1"]).unwrap();
    let _ = run(&mut state, &[b"SET", b"b", b"1"]).unwrap();
    let _ = run(&mut state, &[b"SET", b"c", b"1"]).unwrap();
    let _ = run(&mut state, &[b"EXPIRE", b"b", b"100"]).unwrap();
    let _ = run(&mut state, &[b"EXPIRE", b"c", b"100"]).unwrap();

    // NX only arms a key without a TTL, XX only one with a TTL.
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"a", b"50", b"NX"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"a", b"50", b"NX"]).unwrap(),
        Frame::Integer(0)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"b", b"50", b"XX"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"a", b"5", b"XX"]).unwrap(),
        Frame::Integer(1)
    );

    // GT raises a deadline, LT lowers one.
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"c", b"50", b"GT"]).unwrap(),
        Frame::Integer(0)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"c", b"500", b"GT"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"c", b"500", b"LT"]).unwrap(),
        Frame::Integer(0)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"c", b"50", b"LT"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"PTTL", b"c"]).unwrap(),
        Frame::Integer(50_000)
    );
    for (parts, message) in [
        (
            vec![
                b"EXPIRE".to_vec(),
                b"a".to_vec(),
                b"5".to_vec(),
                b"NX".to_vec(),
                b"XX".to_vec(),
            ],
            "ERR NX and XX options at the same time are not compatible",
        ),
        (
            vec![
                b"EXPIRE".to_vec(),
                b"a".to_vec(),
                b"5".to_vec(),
                b"GT".to_vec(),
                b"LT".to_vec(),
            ],
            "ERR GT and LT options at the same time are not compatible",
        ),
        (
            vec![
                b"EXPIRE".to_vec(),
                b"a".to_vec(),
                b"5".to_vec(),
                b"GT".to_vec(),
                b"NX".to_vec(),
            ],
            "ERR GT, LT, and/or NX options at the same time are not compatible",
        ),
        (
            vec![
                b"EXPIRE".to_vec(),
                b"a".to_vec(),
                b"5".to_vec(),
                b"WAT".to_vec(),
            ],
            "ERR wrong number of arguments for 'expire' command",
        ),
        (
            vec![
                b"EXPIRE".to_vec(),
                b"a".to_vec(),
                b"9223372036854775807".to_vec(),
            ],
            "ERR invalid expire time in 'expire' command",
        ),
    ] {
        let request = Request::Command(parts.iter().map(|p| Bytes::copy_from_slice(p)).collect());
        assert_eq!(
            state
                .prepare_request_inner(request)
                .unwrap_err()
                .to_string(),
            message
        );
    }

    // A non-positive timeout, or an absolute one in the past, deletes.
    let _ = run(&mut state, &[b"SET", b"gone", b"v"]).unwrap();
    assert_eq!(
        run(&mut state, &[b"EXPIRE", b"gone", b"0"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(run(&mut state, &[b"GET", b"gone"]).unwrap(), Frame::Null);
    let _ = run(&mut state, &[b"SET", b"old", b"v"]).unwrap();
    // The state's clock sits at zero here, so 0 is already the past.
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"old", b"0"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(run(&mut state, &[b"GET", b"old"]).unwrap(), Frame::Null);
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"missing", b"1"]).unwrap(),
        Frame::Integer(0)
    );
}

#[test]
fn expireat_takes_seconds_pexpireat_milliseconds() {
    // A real clock, not zero: 1,700,000 seconds after the epoch. With the
    // clock at zero a timestamp in seconds passes for a deadline in
    // milliseconds too, which is how EXPIREAT deleting every key it was
    // asked to keep got past the tests.
    let now = 1_700_000_000_000_u64;
    let mut state = StateMachine::default();
    state.apply(Operation::AdvanceTime { write_time: now });
    let run = |state: &mut StateMachine, parts: &[&[u8]]| {
        state
            .execute_request(command(parts))
            .map(|(_, frame)| frame)
    };

    // EXPIREAT: ten seconds out, written the way a client writes it.
    let _ = run(&mut state, &[b"SET", b"seconds", b"v"]).unwrap();
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"seconds", b"1700000010"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"TTL", b"seconds"]).unwrap(),
        Frame::Integer(10)
    );
    assert_eq!(
        run(&mut state, &[b"PTTL", b"seconds"]).unwrap(),
        Frame::Integer(10_000)
    );
    assert_eq!(
        run(&mut state, &[b"GET", b"seconds"]).unwrap(),
        Frame::bulk_string("v")
    );

    // PEXPIREAT: the same instant, in milliseconds.
    let _ = run(&mut state, &[b"SET", b"millis", b"v"]).unwrap();
    assert_eq!(
        run(&mut state, &[b"PEXPIREAT", b"millis", b"1700000010000"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"TTL", b"millis"]).unwrap(),
        Frame::Integer(10)
    );

    // It moves a deadline that is already there.
    let _ = run(&mut state, &[b"SET", b"moved", b"v", b"EX", b"5"]).unwrap();
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"moved", b"1700000060"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"TTL", b"moved"]).unwrap(),
        Frame::Integer(60)
    );

    // GT and LT compare the new deadline with the old one.
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"moved", b"1700000030", b"GT"]).unwrap(),
        Frame::Integer(0)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"moved", b"1700000120", b"GT"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"moved", b"1700000600", b"LT"]).unwrap(),
        Frame::Integer(0)
    );
    assert_eq!(
        run(&mut state, &[b"TTL", b"moved"]).unwrap(),
        Frame::Integer(120)
    );

    // A deadline in the past still deletes.
    let _ = run(&mut state, &[b"SET", b"gone", b"v"]).unwrap();
    assert_eq!(
        run(&mut state, &[b"EXPIREAT", b"gone", b"1699999995"]).unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(run(&mut state, &[b"GET", b"gone"]).unwrap(), Frame::Null);

    // Too far out to be a deadline at all leaves the key alone.
    let request = Request::Command(vec![
        Bytes::copy_from_slice(b"EXPIREAT"),
        Bytes::copy_from_slice(b"seconds"),
        Bytes::copy_from_slice(b"9223372036854775807"),
    ]);
    assert_eq!(
        state
            .prepare_request_inner(request)
            .unwrap_err()
            .to_string(),
        "ERR invalid expire time in 'expireat' command"
    );
    assert_eq!(
        run(&mut state, &[b"TTL", b"seconds"]).unwrap(),
        Frame::Integer(10)
    );
}

#[test]
fn watch_versions_never_repeat_and_expiry_counts_as_absent() {
    let mut state = StateMachine::default();
    let token =
        |state: &StateMachine, key: &[u8]| state.key_versions(&[Bytes::copy_from_slice(key)])[0].1;
    let _ = state
        .execute_request(command(&[b"SET", b"k", b"a"]))
        .unwrap();
    let observed = token(&state, b"k");
    // Delete and recreate: a per-key counter restarting at 1 would hand
    // back the very version the client watched.
    let _ = state.execute_request(command(&[b"DEL", b"k"])).unwrap();
    assert_eq!(token(&state, b"k"), None);
    let _ = state
        .execute_request(command(&[b"SET", b"k", b"b"]))
        .unwrap();
    assert_ne!(token(&state, b"k"), observed);
    let stale = vec![(Bytes::from_static(b"k"), observed)];
    let (transaction, _) = state
        .prepare_transaction_with_id(
            &[command(&[b"SET", b"k", b"c"])],
            state.logical_time,
            None,
            stale.clone(),
        )
        .unwrap();
    assert_eq!(
        state.apply(transaction),
        ApplyResult::Response(Frame::NullArray)
    );

    // A TTL change is a modification too.
    let live = token(&state, b"k");
    let _ = state
        .execute_request(command(&[b"EXPIRE", b"k", b"100"]))
        .unwrap();
    assert_ne!(token(&state, b"k"), live);

    // An expired-but-unswept key is absent for WATCH, on both sides of
    // the check: a stale "present" token aborts, "absent" commits.
    let expired = token(&state, b"k");
    state.advance_logical_time(1_000_000);
    assert_eq!(token(&state, b"k"), None);
    let mut commit = |expectations: Vec<(Bytes, Option<u64>)>| {
        let (transaction, _) = state
            .prepare_transaction_with_id(
                &[command(&[b"SET", b"fresh", b"v"])],
                state.logical_time,
                None,
                expectations,
            )
            .unwrap();
        state.apply(transaction)
    };
    assert_eq!(
        commit(vec![(Bytes::from_static(b"k"), expired)]),
        ApplyResult::Response(Frame::NullArray)
    );
    assert_eq!(
        commit(vec![(Bytes::from_static(b"k"), None)]),
        ApplyResult::Response(Frame::Array(vec![Frame::simple_string("OK")]))
    );
}

#[test]
fn reads_hide_expired_keys_on_the_wall_clock() {
    let mut state = StateMachine::default();
    state.apply(Operation::AdvanceTime { write_time: 1_000 });
    let _ = state
        .execute_request(command(&[b"SET", b"k", b"v", b"PX", b"100"]))
        .unwrap();
    // No replicated entry has carried a later time; the wall clock has
    // moved on anyway.
    state.observe_now(1_200);
    assert_eq!(state.logical_time, 1_000);
    assert_eq!(
        state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
        Frame::Null,
        "an expired key must vanish from reads at once"
    );
    assert_eq!(
        state
            .prepare_request_inner(command(&[b"PTTL", b"k"]))
            .unwrap()
            .1,
        Frame::Integer(-2)
    );
    // Apply still judges by the replicated clock alone: at 1000 the
    // key has a second left, so the append lands on it.
    state.apply(Operation::Append {
        key: Bytes::from_static(b"k"),
        suffix: Bytes::from_static(b"x"),
    });
    let stored = state
        .values
        .get(Bytes::from_static(b"k").as_ref())
        .map(|entry| entry.value.clone());
    assert_eq!(stored, Some(Value::String(Bytes::from_static(b"vx"))));
}
