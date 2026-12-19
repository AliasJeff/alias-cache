//! Hashes.

use super::*;

impl StateMachine {
    pub(super) fn execute_hash_increment(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        const NOT_INTEGER: &str = "ERR hash value is not an integer";
        expect_arity("HINCRBY", &arguments, 4)?;
        let key = arguments[1].clone();
        let field = arguments[2].clone();
        // The increment is any integer argument; the field is the one that
        // must hold an integer.
        let increment = parse_canonical_i64(&arguments[3], NOT_AN_INTEGER)?;
        let current = match self.hash_for_key(&key)? {
            None => 0,
            Some(hash) => match hash.get(&field) {
                None => 0,
                Some(value) => parse_canonical_i64(value, NOT_INTEGER)?,
            },
        };
        let total = current
            .checked_add(increment)
            .ok_or_else(|| Error::protocol(OVERFLOW))?;
        Ok((
            Some(Operation::HashIncrement {
                key,
                field,
                increment,
            }),
            Frame::Integer(total),
        ))
    }

    pub(super) fn execute_hash_set(
        &self,
        arguments: Vec<Bytes>,
        return_simple: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if return_simple { "hmset" } else { "hset" };
        expect_min_arity(command, &arguments, 4)?;
        if !(arguments.len() - 2).is_multiple_of(2) {
            return Err(Error::protocol(format!(
                "wrong number of arguments for '{command}' command"
            )));
        }
        let key = arguments[1].clone();
        let existing = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry));
        let hash = match existing.map(|entry| &entry.value) {
            None => None,
            Some(Value::Hash(hash)) => Some(hash),
            Some(_) => return Err(wrong_type_error()),
        };
        let mut fields = Vec::with_capacity((arguments.len() - 2) / 2);
        let mut seen = BTreeSet::new();
        let mut added = 0_i64;
        for pair in arguments[2..].chunks_exact(2) {
            if seen.insert(pair[0].clone())
                && !hash.is_some_and(|hash| hash.contains_field(&pair[0]))
            {
                added += 1;
            }
            fields.push((pair[0].clone(), pair[1].clone()));
        }
        Ok((
            Some(Operation::HashSet {
                key,
                fields,
                return_simple,
            }),
            if return_simple {
                Frame::simple_string("OK")
            } else {
                Frame::Integer(added)
            },
        ))
    }

    pub(super) fn execute_hash_set_nx(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HSETNX", &arguments, 4)?;
        let key = arguments[1].clone();
        let existing = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry));
        let Some(existing) = existing else {
            return Ok((
                Some(Operation::HashSetNx {
                    key,
                    field: arguments[2].clone(),
                    value: arguments[3].clone(),
                }),
                Frame::Integer(1),
            ));
        };
        let Value::Hash(hash) = &existing.value else {
            return Err(wrong_type_error());
        };
        if hash.contains_field(&arguments[2]) {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::HashSetNx {
                key,
                field: arguments[2].clone(),
                value: arguments[3].clone(),
            }),
            Frame::Integer(1),
        ))
    }

    pub(super) fn execute_hash_delete(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("HDEL", &arguments, 3)?;
        let key = arguments[1].clone();
        let existing = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry));
        let Some(existing) = existing else {
            return Ok((None, Frame::Integer(0)));
        };
        let Value::Hash(hash) = &existing.value else {
            return Err(wrong_type_error());
        };
        let fields = unique_keys(&arguments[2..]);
        let removed = fields
            .iter()
            .filter(|field| hash.contains_field(field))
            .count();
        if removed == 0 {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::HashDelete { key, fields }),
            Frame::Integer(removed as i64),
        ))
    }

    pub(super) fn hash_for_key(&self, key: &Bytes) -> Result<Option<&ArrayHash>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::Hash(hash) => Ok(Some(hash)),
            _ => Err(wrong_type_error()),
        }
    }

    pub(super) fn execute_hash_get(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HGET", &arguments, 3)?;
        let value = self
            .hash_for_key(&arguments[1])?
            .and_then(|hash| hash.get(&arguments[2]));
        Ok((
            None,
            value.map_or(Frame::Null, |value| Frame::BulkString(value.clone())),
        ))
    }

    pub(super) fn execute_hash_mget(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("HMGET", &arguments, 3)?;
        let hash = self.hash_for_key(&arguments[1])?;
        let values = arguments[2..]
            .iter()
            .map(|field| {
                hash.and_then(|hash| hash.get(field))
                    .map_or(Frame::Null, |value| Frame::BulkString(value.clone()))
            })
            .collect();
        Ok((None, Frame::Array(values)))
    }

    pub(super) fn execute_hash_getall(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HGETALL", &arguments, 2)?;
        let values = self
            .hash_for_key(&arguments[1])?
            .map(|hash| {
                hash.iter()
                    .map(|(field, value)| {
                        (
                            Frame::BulkString(field.clone()),
                            Frame::BulkString(value.clone()),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok((None, Frame::Map(values)))
    }

    pub(super) fn execute_hash_keys(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HKEYS", &arguments, 2)?;
        let values = self
            .hash_for_key(&arguments[1])?
            .map(|hash| {
                hash.iter()
                    .map(|(field, _)| field.clone())
                    .map(Frame::BulkString)
                    .collect()
            })
            .unwrap_or_default();
        Ok((None, Frame::Array(values)))
    }

    pub(super) fn execute_hash_values(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HVALS", &arguments, 2)?;
        let values = self
            .hash_for_key(&arguments[1])?
            .map(|hash| {
                hash.iter()
                    .map(|(_, value)| value.clone())
                    .map(Frame::BulkString)
                    .collect()
            })
            .unwrap_or_default();
        Ok((None, Frame::Array(values)))
    }

    pub(super) fn execute_hash_len(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HLEN", &arguments, 2)?;
        let length = self.hash_for_key(&arguments[1])?.map_or(0, ArrayHash::len);
        Ok((None, Frame::Integer(length as i64)))
    }

    pub(super) fn execute_hash_exists(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HEXISTS", &arguments, 3)?;
        let exists = self
            .hash_for_key(&arguments[1])?
            .is_some_and(|hash| hash.contains_field(&arguments[2]));
        Ok((None, Frame::Integer(i64::from(exists))))
    }

    pub(super) fn execute_hash_random_field(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 4 {
            return Err(syntax_error());
        }
        let key = &arguments[1];
        let with_values = match arguments.get(3) {
            None => false,
            Some(flag) if flag.eq_ignore_ascii_case(b"WITHVALUES") => true,
            Some(_) => return Err(syntax_error()),
        };
        let hash = self.hash_for_key(key)?;
        let Some(count_bytes) = arguments.get(2) else {
            return Ok((
                None,
                match hash {
                    Some(hash) if !hash.is_empty() => {
                        let mut rng = read_sampler(key, self.logical_time);
                        Frame::BulkString(hash.at(rng.next_index(hash.len())).0.clone())
                    }
                    _ => Frame::Null,
                },
            ));
        };
        let count = parse_repetition_count(count_bytes)?;
        let Some(hash) = hash else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let mut rng = read_sampler(key, self.logical_time);
        let fields: Vec<Bytes> = if count > 0 {
            let mut fields: Vec<Bytes> = hash.iter().map(|(field, _)| field.clone()).collect();
            let take = (count as usize).min(fields.len());
            for slot in 0..take {
                let pick = slot + rng.next_index(fields.len() - slot);
                fields.swap(slot, pick);
            }
            fields.truncate(take);
            fields
        } else if count < 0 {
            (0..(-count) as usize)
                .map(|_| hash.at(rng.next_index(hash.len())).0.clone())
                .collect()
        } else {
            Vec::new()
        };
        let response = if with_values {
            // Flat field/value array, like Redis.
            let mut flat = Vec::with_capacity(fields.len() * 2);
            for field in fields {
                let value = hash
                    .get(&field)
                    .cloned()
                    .map_or(Frame::Null, Frame::BulkString);
                flat.push(Frame::BulkString(field));
                flat.push(value);
            }
            Frame::Array(flat)
        } else {
            Frame::Array(fields.into_iter().map(Frame::BulkString).collect())
        };
        Ok((None, response))
    }
}
