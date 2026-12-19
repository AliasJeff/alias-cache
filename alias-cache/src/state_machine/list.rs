//! Lists.

use super::*;

pub(super) fn normalize_list_index(index: i64, length: usize) -> Option<usize> {
    let length = i64::try_from(length).ok()?;
    let index = if index < 0 {
        length.checked_add(index)?
    } else {
        index
    };
    usize::try_from(index)
        .ok()
        .filter(|index| *index < length as usize)
}

pub(super) fn normalize_list_range(start: i64, stop: i64, length: usize) -> Option<(usize, usize)> {
    let length = i64::try_from(length).ok()?;
    if length == 0 {
        return None;
    }
    if start >= length || stop < -length {
        return None;
    }
    let start = if start < -length {
        0
    } else if start < 0 {
        length + start
    } else {
        start
    };
    let stop = if stop < 0 {
        length + stop
    } else {
        stop.min(length - 1)
    };
    (start <= stop).then_some((start as usize, stop as usize))
}

pub(super) fn count_list_matches(list: &VecDeque<Bytes>, count: i64, element: &Bytes) -> i64 {
    if count > 0 {
        list.iter()
            .filter(|value| *value == element)
            .take(count as usize)
            .count() as i64
    } else if count < 0 {
        list.iter()
            .rev()
            .filter(|value| *value == element)
            .take(count.unsigned_abs() as usize)
            .count() as i64
    } else {
        list.iter().filter(|value| *value == element).count() as i64
    }
}

/// Removes up to |count| occurrences (all when count == 0; from the tail
/// when negative) and reports the removed count together with the removed
/// byte total, so the caller books memory incrementally.
pub(super) fn remove_list_elements(
    list: &mut VecDeque<Bytes>,
    count: i64,
    element: &Bytes,
) -> (i64, u64) {
    let mut remaining = if count == 0 {
        usize::MAX
    } else {
        count.unsigned_abs() as usize
    };
    let mut removed = 0_i64;
    let mut removed_bytes = 0_u64;
    if count >= 0 {
        let mut kept = VecDeque::with_capacity(list.len());
        while let Some(value) = list.pop_front() {
            if value == *element && remaining > 0 {
                remaining -= 1;
                removed += 1;
                removed_bytes += value.len() as u64;
            } else {
                kept.push_back(value);
            }
        }
        *list = kept;
    } else {
        let mut kept = VecDeque::with_capacity(list.len());
        while let Some(value) = list.pop_back() {
            if value == *element && remaining > 0 {
                remaining -= 1;
                removed += 1;
                removed_bytes += value.len() as u64;
            } else {
                kept.push_front(value);
            }
        }
        *list = kept;
    }
    (removed, removed_bytes)
}

impl StateMachine {
    pub(super) fn list_for_key(&self, key: &Bytes) -> Result<Option<&VecDeque<Bytes>>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::List(list) => Ok(Some(list)),
            _ => Err(wrong_type_error()),
        }
    }

    pub(super) fn execute_list_push(
        &self,
        arguments: Vec<Bytes>,
        left: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if left { "LPUSH" } else { "RPUSH" };
        expect_min_arity(command, &arguments, 3)?;
        let key = arguments[1].clone();
        if let Some(entry) = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry))
            && !matches!(entry.value, Value::List(_))
        {
            return Err(wrong_type_error());
        }
        let elements = arguments[2..].to_vec();
        let current_length = self.list_for_key(&key)?.map_or(0, VecDeque::len);
        let length = current_length
            .checked_add(elements.len())
            .ok_or_else(|| Error::protocol("list length exceeds maximum"))?;
        Ok((
            Some(Operation::ListPush {
                key,
                elements,
                left,
            }),
            Frame::Integer(length as i64),
        ))
    }

    pub(super) fn execute_list_pop(
        &self,
        arguments: Vec<Bytes>,
        left: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if left { "LPOP" } else { "RPOP" };
        if arguments.len() < 2 || arguments.len() > 3 {
            return Err(Error::protocol(format!(
                "wrong number of arguments for '{command}'"
            )));
        }
        let key = arguments[1].clone();
        let count = match arguments.get(2) {
            None => None,
            Some(value) => Some(parse_positive_count(value)?),
        };
        let Some(list) = self.list_for_key(&key)? else {
            return Ok((
                None,
                if count.is_some() {
                    Frame::Array(Vec::new())
                } else {
                    Frame::Null
                },
            ));
        };
        if count == Some(0) {
            return Ok((None, Frame::Array(Vec::new())));
        }
        let response = match count {
            None => {
                let value = if left { list.front() } else { list.back() };
                value.map_or(Frame::Null, |value| Frame::BulkString(value.clone()))
            }
            Some(count) => {
                let count = (count as usize).min(list.len());
                Frame::Array(if left {
                    list.iter()
                        .take(count)
                        .cloned()
                        .map(Frame::BulkString)
                        .collect()
                } else {
                    list.iter()
                        .rev()
                        .take(count)
                        .cloned()
                        .map(Frame::BulkString)
                        .collect()
                })
            }
        };
        Ok((Some(Operation::ListPop { key, count, left }), response))
    }

    pub(super) fn execute_list_index(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LINDEX", &arguments, 3)?;
        let index = parse_signed_i64(&arguments[2], "LINDEX")?;
        let value = self
            .list_for_key(&arguments[1])?
            .and_then(|list| {
                normalize_list_index(index, list.len()).and_then(|index| list.get(index))
            })
            .cloned()
            .map_or(Frame::Null, Frame::BulkString);
        Ok((None, value))
    }

    /// GETRANGE key start end, by byte: a negative end counts from the
    /// back, both ends stop at the string, and an empty stretch is empty.
    pub(super) fn execute_string_range(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let name = String::from_utf8_lossy(&arguments[0]).to_ascii_lowercase();
        expect_arity(&name, &arguments, 4)?;
        let start = parse_signed_i64(&arguments[2], &name)?;
        let end = parse_signed_i64(&arguments[3], &name)?;
        let text = self.string_bytes(&arguments[1])?.unwrap_or_default();
        let length = text.len() as i64;
        let empty = Frame::BulkString(Bytes::new());
        if start < 0 && end < 0 && start > end {
            return Ok((None, empty));
        }
        // A negative end counts from the back, and nothing reaches past
        // the string: `end` names a byte, so it stops one short of it.
        let from_the_back = |index: i64| {
            if index < 0 {
                length.saturating_add(index)
            } else {
                index
            }
        };
        let (start, end) = (from_the_back(start).max(0), from_the_back(end).max(0));
        let end = if end as u64 >= text.len() as u64 {
            length - 1
        } else {
            end
        };
        if start > end || text.is_empty() {
            return Ok((None, empty));
        }
        Ok((
            None,
            Frame::BulkString(Bytes::copy_from_slice(&text[start as usize..=end as usize])),
        ))
    }

    /// LPOS key element [RANK rank] [COUNT num-matches] [MAXLEN len].
    /// The rank-th match from the head, or from the tail for a negative
    /// rank; with COUNT, that many from the rank-th match on.
    pub(super) fn execute_list_position(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        if !(3..=9).contains(&arguments.len()) {
            return Err(Error::protocol(
                "wrong number of arguments for 'lpos' command",
            ));
        }
        let (mut rank, mut count, mut max_length) = (1_i64, -1_i64, 0_i64);
        let mut index = 3;
        while index < arguments.len() {
            let option = &arguments[index];
            let value = arguments.get(index + 1).ok_or_else(syntax_error)?;
            if option.eq_ignore_ascii_case(b"RANK") {
                rank = parse_signed_i64(value, "LPOS")?;
                if rank == 0 {
                    return Err(Error::protocol(
                        "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second, ...",
                    ));
                }
            } else if option.eq_ignore_ascii_case(b"COUNT") {
                count = parse_signed_i64(value, "LPOS")
                    .ok()
                    .filter(|count| *count >= 0)
                    .ok_or_else(|| Error::protocol("ERR COUNT can't be negative"))?;
            } else if option.eq_ignore_ascii_case(b"MAXLEN") {
                max_length = parse_signed_i64(value, "LPOS")
                    .ok()
                    .filter(|max_length| *max_length >= 0)
                    .ok_or_else(|| Error::protocol("ERR MAXLEN can't be negative"))?;
            } else {
                return Err(syntax_error());
            }
            index += 2;
        }
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Ok((None, Frame::Null));
        };
        let from_the_head = rank > 0;
        let rank = rank.unsigned_abs();
        let scanned = usize::try_from(max_length)
            .ok()
            .filter(|max_length| *max_length > 0)
            .unwrap_or(list.len())
            .min(list.len());
        let (mut matches, mut found) = (0_u64, Vec::new());
        for step in 0..scanned {
            let at = if from_the_head {
                step
            } else {
                list.len() - 1 - step
            };
            if !list[at].eq(&arguments[2]) {
                continue;
            }
            matches += 1;
            if matches < rank {
                continue;
            }
            if count < 0 {
                return Ok((None, Frame::Integer(at as i64)));
            }
            found.push(Frame::Integer(at as i64));
            if count > 0 && found.len() as i64 >= count {
                break;
            }
        }
        Ok((
            None,
            if count < 0 {
                Frame::Null
            } else {
                Frame::Array(found)
            },
        ))
    }

    pub(super) fn execute_list_range(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LRANGE", &arguments, 4)?;
        let start = parse_signed_i64(&arguments[2], "LRANGE")?;
        let stop = parse_signed_i64(&arguments[3], "LRANGE")?;
        let values = self
            .list_for_key(&arguments[1])?
            .and_then(|list| {
                normalize_list_range(start, stop, list.len()).map(|(start, stop)| {
                    list.iter()
                        .skip(start)
                        .take(stop - start + 1)
                        .cloned()
                        .map(Frame::BulkString)
                        .collect()
                })
            })
            .unwrap_or_default();
        Ok((None, Frame::Array(values)))
    }

    pub(super) fn execute_list_len(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LLEN", &arguments, 2)?;
        Ok((
            None,
            Frame::Integer(self.list_for_key(&arguments[1])?.map_or(0, VecDeque::len) as i64),
        ))
    }

    pub(super) fn execute_list_remove(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LREM", &arguments, 4)?;
        let count = parse_signed_i64(&arguments[2], "LREM")?;
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Ok((None, Frame::Integer(0)));
        };
        let removed = count_list_matches(list, count, &arguments[3]);
        if removed == 0 {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::ListRemove {
                key: arguments[1].clone(),
                count,
                element: arguments[3].clone(),
            }),
            Frame::Integer(removed),
        ))
    }

    pub(super) fn execute_list_set(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LSET", &arguments, 4)?;
        let index = parse_signed_i64(&arguments[2], "LSET")?;
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Err(Error::protocol("no such key"));
        };
        if normalize_list_index(index, list.len()).is_none() {
            return Err(Error::protocol("index out of range"));
        }
        Ok((
            Some(Operation::ListSet {
                key: arguments[1].clone(),
                index,
                value: arguments[3].clone(),
            }),
            Frame::simple_string("OK"),
        ))
    }

    pub(super) fn execute_list_trim(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LTRIM", &arguments, 4)?;
        let start = parse_signed_i64(&arguments[2], "LTRIM")?;
        let stop = parse_signed_i64(&arguments[3], "LTRIM")?;
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Ok((None, Frame::simple_string("OK")));
        };
        if normalize_list_range(start, stop, list.len()).is_none() {
            return Ok((
                Some(Operation::ListTrim {
                    key: arguments[1].clone(),
                    start,
                    stop,
                }),
                Frame::simple_string("OK"),
            ));
        }
        Ok((
            Some(Operation::ListTrim {
                key: arguments[1].clone(),
                start,
                stop,
            }),
            Frame::simple_string("OK"),
        ))
    }
}
