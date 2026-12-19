//! Sorted sets.

use super::*;

use super::list::normalize_list_range;

#[derive(Clone, Copy)]
pub(super) enum RangeMode {
    Score,
    Lex,
}

/// A score as Redis reads one: any float, the infinities included, but
/// never NaN.
pub(super) fn parse_score(value: &Bytes) -> Result<i64> {
    const NOT_A_FLOAT: &str = "ERR value is not a valid float";
    let text = std::str::from_utf8(value).map_err(|_| Error::protocol(NOT_A_FLOAT))?;
    let score = text
        .parse::<f64>()
        .map_err(|_| Error::protocol(NOT_A_FLOAT))?;
    if score.is_nan() {
        return Err(Error::protocol(NOT_A_FLOAT));
    }
    Ok(score.to_bits() as i64)
}

/// One end of a BYSCORE range: `(` excludes the score, and `-inf` and
/// `+inf` are values like any other.
pub(super) fn parse_score_bound(value: &Bytes) -> Result<ScoreBound> {
    const NOT_A_FLOAT: &str = "ERR min or max is not a float";
    let (excluded, text) = match value.split_first() {
        Some((b'(', rest)) => (true, rest),
        _ => (false, &value[..]),
    };
    let score = std::str::from_utf8(text)
        .map_err(|_| Error::protocol(NOT_A_FLOAT))?
        .parse::<f64>()
        .map_err(|_| Error::protocol(NOT_A_FLOAT))?;
    if score.is_nan() {
        return Err(Error::protocol(NOT_A_FLOAT));
    }
    Ok(ScoreBound { score, excluded })
}

/// One end of a BYLEX range: `-` and `+` are the open ends, `[name`
/// includes the member and `(name` leaves it out.
pub(super) fn parse_lex_bound(value: &Bytes) -> Result<LexBound<'_>> {
    const INVALID: &str = "ERR min or max is not a valid string range item";
    Ok(match value.split_first() {
        Some((b'-', [])) => LexBound::Lowest,
        Some((b'+', [])) => LexBound::Highest,
        Some((b'[', rest)) => LexBound::Member {
            name: rest,
            excluded: false,
        },
        Some((b'(', rest)) => LexBound::Member {
            name: rest,
            excluded: true,
        },
        _ => return Err(Error::protocol(INVALID)),
    })
}

/// LIMIT offset count over a range: a negative offset gives nothing, a
/// negative count takes everything, as in Redis.
pub(super) fn apply_limit<T>(items: &mut Vec<T>, limit: Option<(i64, i64)>) {
    if let Some((offset, count)) = limit {
        if offset < 0 {
            items.clear();
        } else {
            items.drain(..(offset as usize).min(items.len()));
            items.truncate(usize::try_from(count).unwrap_or(usize::MAX));
        }
    }
}

/// A sorted-set range reply: the members, and their scores when asked.
pub(super) fn score_range_reply(members: Vec<(Bytes, i64)>, with_scores: bool) -> Frame {
    let mut reply = Vec::with_capacity(members.len() * if with_scores { 2 } else { 1 });
    for (member, score) in members {
        reply.push(Frame::BulkString(member));
        if with_scores {
            reply.push(Frame::bulk_string(format_score(score)));
        }
    }
    Frame::Array(reply)
}

/// The members a ZPOPMIN or ZPOPMAX takes from a key, lowest or highest
/// scored first.
pub(super) fn sorted_set_head(
    key: &Bytes,
    count: Option<u64>,
    greatest: bool,
    state: &StateMachine,
) -> Vec<(Bytes, i64)> {
    match state.live_entry(key).map(|entry| &entry.value) {
        Some(Value::SortedSet(sorted_set)) => sorted_set
            .score_order(greatest)
            .take(count.unwrap_or(1) as usize)
            .map(|(member, score)| (member.clone(), score))
            .collect(),
        _ => Vec::new(),
    }
}

pub(super) fn format_score(score: i64) -> Bytes {
    Bytes::from(format_double(score_as_f64(score)))
}

pub(super) fn score_frame(score: f64) -> Frame {
    Frame::bulk_string(format_double(score))
}

pub(super) fn score_as_f64(score: i64) -> f64 {
    f64::from_bits(u64::from_ne_bytes(score.to_ne_bytes()))
}

impl StateMachine {
    pub(super) fn execute_sorted_set_increment(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZINCRBY", &arguments, 4)?;
        let key = arguments[1].clone();
        let increment = parse_score(&arguments[2])?;
        let member = arguments[3].clone();
        // Scores are stored as f64 bit patterns; the increment repeats under
        // apply where the sum is re-checked for finiteness.
        let current = self
            .sorted_set_for_key(&key)?
            .and_then(|sorted_set| sorted_set.score(&member))
            .map(score_as_f64)
            .unwrap_or(0.0);
        let total = score_as_f64(current.to_bits() as i64)
            + f64::from_bits(u64::from_ne_bytes(increment.to_ne_bytes()));
        if total.is_nan() {
            return Err(Error::protocol(NOT_A_NUMBER));
        }
        Ok((
            Some(Operation::SortedSetIncrement {
                key,
                member,
                increment,
            }),
            score_frame(total),
        ))
    }

    pub(super) fn sorted_set_for_key(&self, key: &Bytes) -> Result<Option<&SortedSet>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::SortedSet(sorted_set) => Ok(Some(sorted_set)),
            _ => Err(wrong_type_error()),
        }
    }

    /// ZADD at apply: member by member against the set as it is here.
    pub(super) fn apply_sorted_set_upsert(
        &mut self,
        key: Bytes,
        entries: Vec<(Bytes, i64)>,
        mode: SortedSetMode,
        count_changes: bool,
    ) -> ApplyResult {
        match self
            .live_entry(&key)
            .map(|entry| matches!(entry.value, Value::SortedSet(_)))
        {
            Some(false) => return ApplyResult::Response(wrong_type_frame()),
            // XX never brings a key into being.
            None if !mode.add_missing => return ApplyResult::Response(Frame::Integer(0)),
            None => {
                let mut sorted_set = SortedSet::new();
                let (added, _, _) = sorted_set.upsert(entries, &mode);
                self.insert_entry(
                    key,
                    Entry {
                        value: Value::SortedSet(Box::new(sorted_set)),
                        expire_at: None,
                        version: 0,
                    },
                );
                return ApplyResult::Response(Frame::Integer(added as i64));
            }
            Some(true) => {}
        }
        let (added, moved, added_bytes) = {
            let entry = self.live_entry_mut(&key).expect("a live sorted set above");
            let Value::SortedSet(sorted_set) = &mut entry.value else {
                unreachable!("a sorted set above");
            };
            let outcome = sorted_set.upsert(entries, &mode);
            if outcome != (0, 0, 0) {
                entry.version = entry.version.wrapping_add(1);
            }
            outcome
        };
        self.memory_bytes = self.memory_bytes.saturating_add(added_bytes as u64);
        let counted = added + if count_changes { moved } else { 0 };
        ApplyResult::Response(Frame::Integer(counted as i64))
    }

    pub(super) fn execute_sorted_set_remove(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("ZREM", &arguments, 3)?;
        let key = arguments[1].clone();
        let Some(sorted_set) = self.sorted_set_for_key(&key)? else {
            return Ok((None, Frame::Integer(0)));
        };
        let mut seen = BTreeSet::new();
        let members = arguments[2..]
            .iter()
            .filter(|member| seen.insert((*member).clone()))
            .filter(|member| sorted_set.contains(member))
            .cloned()
            .collect::<Vec<_>>();
        if members.is_empty() {
            return Ok((None, Frame::Integer(0)));
        }
        let removed = members.len() as i64;
        Ok((
            Some(Operation::SortedSetRemove { key, members }),
            Frame::Integer(removed),
        ))
    }

    pub(super) fn execute_sorted_set_score(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZSCORE", &arguments, 3)?;
        let score = self
            .sorted_set_for_key(&arguments[1])?
            .and_then(|set| set.score(&arguments[2]))
            .map(|score| Frame::bulk_string(format_score(score)));
        Ok((None, score.unwrap_or(Frame::Null)))
    }

    pub(super) fn execute_sorted_set_cardinality(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZCARD", &arguments, 2)?;
        Ok((
            None,
            Frame::Integer(
                self.sorted_set_for_key(&arguments[1])?
                    .map_or(0, SortedSet::len) as i64,
            ),
        ))
    }

    /// The members at ranks `start` through `stop`, lowest first unless
    /// `reverse`.
    pub(super) fn sorted_set_rank_window(
        &self,
        key: &Bytes,
        start: i64,
        stop: i64,
        reverse: bool,
    ) -> Result<Vec<(Bytes, i64)>> {
        let Some(sorted_set) = self.sorted_set_for_key(key)? else {
            return Ok(Vec::new());
        };
        let Some((start, stop)) = normalize_list_range(start, stop, sorted_set.len()) else {
            return Ok(Vec::new());
        };
        // Walk the score index straight to the window: O(start + width),
        // no ordering work for the members outside it.
        Ok(sorted_set
            .score_order(reverse)
            .skip(start)
            .take(stop - start + 1)
            .map(|(member, score)| (member.clone(), score))
            .collect())
    }

    /// The members with scores from `min` to `max`, lowest first unless
    /// `reverse`.
    pub(super) fn sorted_set_score_window(
        &self,
        key: &Bytes,
        min: ScoreBound,
        max: ScoreBound,
        reverse: bool,
    ) -> Result<Vec<(Bytes, i64)>> {
        let Some(sorted_set) = self.sorted_set_for_key(key)? else {
            return Ok(Vec::new());
        };
        let mut members: Vec<(Bytes, i64)> = sorted_set
            .by_score(min, max)
            .map(|(member, score)| (member.clone(), score))
            .collect();
        if reverse {
            members.reverse();
        }
        Ok(members)
    }

    /// ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count]
    /// [WITHSCORES]
    pub(super) fn execute_sorted_set_range(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("ZRANGE", &arguments, 4)?;
        let mut mode = None;
        let mut reverse = false;
        let mut limit = None;
        let mut with_scores = false;
        let mut index = 4;
        while let Some(option) = arguments.get(index) {
            let is = |name: &[u8]| option.eq_ignore_ascii_case(name);
            if is(b"BYSCORE") || is(b"BYLEX") {
                if mode.is_some() {
                    return Err(syntax_error());
                }
                mode = Some(if is(b"BYSCORE") {
                    RangeMode::Score
                } else {
                    RangeMode::Lex
                });
                index += 1;
            } else if is(b"REV") {
                if reverse {
                    return Err(syntax_error());
                }
                reverse = true;
                index += 1;
            } else if is(b"WITHSCORES") {
                with_scores = true;
                index += 1;
            } else if is(b"LIMIT") {
                let (Some(offset), Some(count)) =
                    (arguments.get(index + 1), arguments.get(index + 2))
                else {
                    return Err(syntax_error());
                };
                limit = Some((
                    parse_canonical_i64(offset, NOT_AN_INTEGER)?,
                    parse_canonical_i64(count, NOT_AN_INTEGER)?,
                ));
                index += 3;
            } else {
                return Err(syntax_error());
            }
        }
        let key = &arguments[1];
        let mut members: Vec<(Bytes, i64)> = match mode {
            None => {
                if limit.is_some_and(|(_, count)| count != -1) {
                    return Err(Error::protocol(
                        "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
                    ));
                }
                // LIMIT <offset> -1 is taken here, and does nothing.
                limit = None;
                let start = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
                let stop = parse_canonical_i64(&arguments[3], NOT_AN_INTEGER)?;
                self.sorted_set_rank_window(key, start, stop, reverse)?
            }
            Some(RangeMode::Score) => {
                let first = parse_score_bound(&arguments[2])?;
                let second = parse_score_bound(&arguments[3])?;
                // REV walks down from the first argument to the second.
                let (min, max) = if reverse {
                    (second, first)
                } else {
                    (first, second)
                };
                self.sorted_set_score_window(key, min, max, reverse)?
            }
            Some(RangeMode::Lex) => {
                if with_scores {
                    return Err(Error::protocol(
                        "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
                    ));
                }
                let first = parse_lex_bound(&arguments[2])?;
                let second = parse_lex_bound(&arguments[3])?;
                let (min, max) = if reverse {
                    (second, first)
                } else {
                    (first, second)
                };
                self.sorted_set_lex_window(key, min, max, reverse)?
                    .into_iter()
                    .map(|member| (member, 0))
                    .collect()
            }
        };
        apply_limit(&mut members, limit);
        Ok((None, score_range_reply(members, with_scores)))
    }

    pub(super) fn sorted_set_lex_window(
        &self,
        key: &Bytes,
        min: LexBound<'_>,
        max: LexBound<'_>,
        reverse: bool,
    ) -> Result<Vec<Bytes>> {
        let Some(sorted_set) = self.sorted_set_for_key(key)? else {
            return Ok(Vec::new());
        };
        Ok(sorted_set
            .by_lex(min, max, reverse)
            .into_iter()
            .cloned()
            .collect())
    }

    /// ZREVRANGE key start stop [WITHSCORES]: ranks counted from the top.
    pub(super) fn execute_sorted_set_reverse_range(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("ZREVRANGE", &arguments, 4)?;
        if arguments.len() > 5 {
            return Err(syntax_error());
        }
        let with_scores = match arguments.get(4) {
            None => false,
            Some(option) if option.eq_ignore_ascii_case(b"WITHSCORES") => true,
            Some(_) => return Err(syntax_error()),
        };
        let start = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
        let stop = parse_canonical_i64(&arguments[3], NOT_AN_INTEGER)?;
        let members = self.sorted_set_rank_window(&arguments[1], start, stop, true)?;
        Ok((None, score_range_reply(members, with_scores)))
    }

    /// ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count], and
    /// ZREVRANGEBYSCORE key max min with the same options.
    pub(super) fn execute_sorted_set_range_by_score(
        &self,
        arguments: Vec<Bytes>,
        reverse: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity(
            if reverse {
                "ZREVRANGEBYSCORE"
            } else {
                "ZRANGEBYSCORE"
            },
            &arguments,
            4,
        )?;
        let mut with_scores = false;
        let mut limit = None;
        let mut index = 4;
        while let Some(option) = arguments.get(index) {
            if option.eq_ignore_ascii_case(b"WITHSCORES") {
                with_scores = true;
                index += 1;
            } else if option.eq_ignore_ascii_case(b"LIMIT") {
                let (Some(offset), Some(count)) =
                    (arguments.get(index + 1), arguments.get(index + 2))
                else {
                    return Err(syntax_error());
                };
                limit = Some((
                    parse_canonical_i64(offset, NOT_AN_INTEGER)?,
                    parse_canonical_i64(count, NOT_AN_INTEGER)?,
                ));
                index += 3;
            } else {
                return Err(syntax_error());
            }
        }
        let first = parse_score_bound(&arguments[2])?;
        let second = parse_score_bound(&arguments[3])?;
        let (min, max) = if reverse {
            (second, first)
        } else {
            (first, second)
        };
        let mut members = self.sorted_set_score_window(&arguments[1], min, max, reverse)?;
        apply_limit(&mut members, limit);
        Ok((None, score_range_reply(members, with_scores)))
    }

    /// ZCOUNT key min max
    pub(super) fn execute_sorted_set_count(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZCOUNT", &arguments, 4)?;
        let min = parse_score_bound(&arguments[2])?;
        let max = parse_score_bound(&arguments[3])?;
        let count = self
            .sorted_set_for_key(&arguments[1])?
            .map_or(0, |sorted_set| sorted_set.by_score(min, max).count());
        Ok((None, Frame::Integer(count as i64)))
    }

    /// ZPOPMIN key [count] and ZPOPMAX key [count]
    pub(super) fn execute_sorted_set_pop(
        &self,
        arguments: Vec<Bytes>,
        greatest: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 3 {
            return Err(syntax_error());
        }
        let count = match arguments.get(2) {
            None => None,
            Some(value) => Some(
                u64::try_from(parse_canonical_i64(value, NOT_AN_INTEGER)?)
                    .map_err(|_| Error::protocol(NOT_AN_INTEGER))?,
            ),
        };
        let key = &arguments[1];
        let popped = match self.sorted_set_for_key(key)? {
            Some(_) => sorted_set_head(key, count, greatest, self),
            None => Vec::new(),
        };
        if popped.is_empty() {
            return Ok((None, Frame::Array(Vec::new())));
        }
        let reply = Frame::Array(
            popped
                .iter()
                .flat_map(|(member, score)| {
                    [
                        Frame::BulkString(member.clone()),
                        Frame::bulk_string(format_score(*score)),
                    ]
                })
                .collect(),
        );
        Ok((
            Some(Operation::SortedSetPop {
                key: key.clone(),
                count,
                greatest,
            }),
            reply,
        ))
    }

    pub(super) fn execute_sorted_set_rank(
        &self,
        arguments: Vec<Bytes>,
        reverse: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if reverse { "ZREVRANK" } else { "ZRANK" };
        expect_arity(command, &arguments, 3)?;
        let Some(set) = self.sorted_set_for_key(&arguments[1])? else {
            return Ok((None, Frame::Null));
        };
        let rank = set
            .rank(&arguments[2])
            .map(|rank| {
                let rank = if reverse { set.len() - 1 - rank } else { rank };
                Frame::Integer(rank as i64)
            })
            .unwrap_or(Frame::Null);
        Ok((None, rank))
    }
}
