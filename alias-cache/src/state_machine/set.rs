//! Sets.

use super::*;

/// Fold source sets into one, in the order given: the first is the base
/// and a missing source is an empty one.
pub(super) fn combine_sets<'a>(
    sources: impl Iterator<Item = Option<&'a ArraySet>>,
    combine: SetCombine,
) -> Vec<Bytes> {
    let mut members: Option<Vec<Bytes>> = None;
    for source in sources {
        match (members.take(), source) {
            (None, set) => {
                members = Some(set.map_or_else(Vec::new, |set| set.iter().cloned().collect()))
            }
            (Some(kept), Some(set)) => {
                members = Some(match combine {
                    SetCombine::Union => {
                        let mut kept = kept;
                        let known: HashSet<Bytes> = kept.iter().cloned().collect();
                        kept.extend(
                            set.iter()
                                .filter(|member| !known.contains(*member))
                                .cloned(),
                        );
                        kept
                    }
                    SetCombine::Intersection => kept
                        .into_iter()
                        .filter(|member| set.contains(member))
                        .collect(),
                    SetCombine::Difference => kept
                        .into_iter()
                        .filter(|member| !set.contains(member))
                        .collect(),
                });
            }
            // A missing source empties an intersection or a difference.
            (Some(kept), None) => {
                members = Some(match combine {
                    SetCombine::Union => kept,
                    _ => Vec::new(),
                });
            }
        }
    }
    members.unwrap_or_default()
}

impl StateMachine {
    pub(super) fn set_for_key(&self, key: &Bytes) -> Result<Option<&ArraySet>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::Set(set) => Ok(Some(set)),
            _ => Err(wrong_type_error()),
        }
    }

    pub(super) fn execute_set_add(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SADD", &arguments, 3)?;
        let key = arguments[1].clone();
        let existing = self.set_for_key(&key)?;
        let mut seen = BTreeSet::new();
        let added = arguments[2..]
            .iter()
            .filter(|member| seen.insert((*member).clone()))
            .filter(|member| existing.is_none_or(|set| !set.contains(member)))
            .count() as i64;
        Ok((
            Some(Operation::SetAdd {
                key,
                members: arguments[2..].to_vec(),
            }),
            Frame::Integer(added),
        ))
    }

    pub(super) fn execute_set_remove(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SREM", &arguments, 3)?;
        let key = arguments[1].clone();
        let Some(set) = self.set_for_key(&key)? else {
            return Ok((None, Frame::Integer(0)));
        };
        let mut seen = BTreeSet::new();
        let members = arguments[2..]
            .iter()
            .filter(|member| seen.insert((*member).clone()))
            .filter(|member| set.contains(member))
            .cloned()
            .collect::<Vec<_>>();
        if members.is_empty() {
            return Ok((None, Frame::Integer(0)));
        }
        let removed = members.len() as i64;
        Ok((
            Some(Operation::SetRemove { key, members }),
            Frame::Integer(removed),
        ))
    }

    pub(super) fn execute_set_members(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("SMEMBERS", &arguments, 2)?;
        let members = self
            .set_for_key(&arguments[1])?
            .map(|set| set.iter().cloned().map(Frame::BulkString).collect())
            .unwrap_or_default();
        Ok((None, Frame::Set(members)))
    }

    pub(super) fn execute_set_is_member(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("SISMEMBER", &arguments, 3)?;
        let member = self
            .set_for_key(&arguments[1])?
            .is_some_and(|set| set.contains(&arguments[2]));
        Ok((None, Frame::Integer(i64::from(member))))
    }

    pub(super) fn execute_set_cardinality(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("SCARD", &arguments, 2)?;
        Ok((
            None,
            Frame::Integer(self.set_for_key(&arguments[1])?.map_or(0, ArraySet::len) as i64),
        ))
    }

    pub(super) fn execute_set_difference(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SDIFF", &arguments, 2)?;
        let mut members: Vec<Bytes> = self
            .set_for_key(&arguments[1])?
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        for key in &arguments[2..] {
            if let Some(set) = self.set_for_key(key)? {
                members.retain(|member| !set.contains(member));
            }
        }
        Ok((None, set_frame(members)))
    }

    pub(super) fn execute_set_intersection(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SINTER", &arguments, 2)?;
        let mut members: Vec<Bytes> = self
            .set_for_key(&arguments[1])?
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        for key in &arguments[2..] {
            match self.set_for_key(key)? {
                Some(set) => members.retain(|member| set.contains(member)),
                None => members.clear(),
            }
        }
        Ok((None, set_frame(members)))
    }

    pub(super) fn execute_set_union(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SUNION", &arguments, 2)?;
        let mut result = ArraySet::new();
        for key in &arguments[1..] {
            if let Some(set) = self.set_for_key(key)? {
                result.extend(set.iter().cloned());
            }
        }
        Ok((None, set_frame(result.into_entries())))
    }

    pub(super) fn execute_set_pop(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 3 {
            return Err(syntax_error());
        }
        let key = arguments[1].clone();
        let count = match arguments.get(2) {
            None => None,
            Some(value) => Some(parse_positive_count(value)?),
        };
        let Some(set) = self.set_for_key(&key)? else {
            return Ok((None, empty_pop_reply(count)));
        };
        if count == Some(0) || set.is_empty() {
            return Ok((None, empty_pop_reply(count)));
        }
        // The seed is stamped here, on the leader, and rides inside the
        // replicated operation; apply recomputes the same pops against
        // applying state. The preview samples virtually (no clone, no
        // mutation): O(pops), so the leader pays nothing per member.
        let write_time = self.logical_time;
        let sampled = set.sample_deterministic(&key, write_time, count);
        let response = match count {
            None => sampled
                .first()
                .map_or(Frame::Null, |member| Frame::BulkString(member.clone())),
            Some(_) => Frame::Array(sampled.into_iter().map(Frame::BulkString).collect()),
        };
        Ok((
            Some(Operation::SetPop {
                key,
                count,
                write_time,
            }),
            response,
        ))
    }

    pub(super) fn execute_set_random_member(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 3 {
            return Err(syntax_error());
        }
        let key = &arguments[1];
        let set = self.set_for_key(key)?;
        let Some(count_bytes) = arguments.get(2) else {
            // No count: one member, nil on a missing key. Never mutates,
            // so this stays a pure read served off the leader's state.
            return Ok((
                None,
                match set {
                    Some(set) if !set.is_empty() => {
                        let mut rng = read_sampler(key, self.logical_time);
                        Frame::BulkString(set.at(rng.next_index(set.len())).clone())
                    }
                    _ => Frame::Null,
                },
            ));
        };
        let count = parse_repetition_count(count_bytes)?;
        let Some(set) = set else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let mut rng = read_sampler(key, self.logical_time);
        let response = if count > 0 {
            // Distinct members: partial Fisher-Yates over the member list,
            // same complexity class as Redis (O(N) for the count forms).
            let mut members: Vec<Bytes> = set.iter().cloned().collect();
            let take = (count as usize).min(members.len());
            for slot in 0..take {
                let pick = slot + rng.next_index(members.len() - slot);
                members.swap(slot, pick);
            }
            members.truncate(take);
            Frame::Array(members.into_iter().map(Frame::BulkString).collect())
        } else if count < 0 {
            // With repetition: |count| independent draws.
            Frame::Array(
                (0..(-count) as usize)
                    .map(|_| Frame::BulkString(set.at(rng.next_index(set.len())).clone()))
                    .collect(),
            )
        } else {
            Frame::Array(Vec::new())
        };
        Ok((None, response))
    }

    /// SINTERSTORE, SUNIONSTORE and SDIFFSTORE dest key [key ...]
    pub(super) fn execute_set_store(
        &self,
        arguments: Vec<Bytes>,
        combine: SetCombine,
    ) -> Result<(Option<Operation>, Frame)> {
        let name = match combine {
            SetCombine::Union => "SUNIONSTORE",
            SetCombine::Intersection => "SINTERSTORE",
            SetCombine::Difference => "SDIFFSTORE",
        };
        expect_min_arity(name, &arguments, 3)?;
        // The sources are read at apply; only their types are known here.
        let mut sets = Vec::with_capacity(arguments.len() - 2);
        for key in &arguments[2..] {
            sets.push(self.set_for_key(key)?);
        }
        let kept = combine_sets(sets.into_iter(), combine).len();
        Ok((
            Some(Operation::SetStore {
                dest: arguments[1].clone(),
                sources: arguments[2..].to_vec(),
                combine,
            }),
            Frame::Integer(kept as i64),
        ))
    }
}
