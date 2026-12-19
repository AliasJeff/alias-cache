//! Streams: XADD, XRANGE, XREAD and the trimming of a stream.

use super::*;

/// Entries the `~` form of a trim looks at when LIMIT is absent. LIMIT 0
/// lifts the budget entirely.
pub(super) const DEFAULT_TRIM_BUDGET: u64 = 10_000;

/// The examination budget of a trim: none for an exact one, LIMIT for a
/// `~` one when it is positive, the default otherwise.
pub(super) fn trim_budget(approximate: bool, limit: Option<u64>) -> Option<u64> {
    if !approximate {
        return None;
    }
    Some(
        limit
            .filter(|limit| *limit > 0)
            .unwrap_or(DEFAULT_TRIM_BUDGET),
    )
}

/// The two numbers of a stream ID, `ms-seq`. A bare `ms` is `ms-0`.
pub(super) fn parse_stream_id(value: &[u8]) -> Result<(u64, u64)> {
    let text = std::str::from_utf8(value).map_err(|_| Error::protocol(INVALID_STREAM_ID))?;
    match text.split_once('-') {
        Some((ms, seq)) => Ok((stream_id_number(ms)?, stream_id_number(seq)?)),
        None => Ok((stream_id_number(text)?, 0)),
    }
}

/// One half of a stream ID: digits only, so `+1`, `-0` and `1.5` are not
/// IDs.
pub(super) fn stream_id_number(text: &str) -> Result<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::protocol(INVALID_STREAM_ID));
    }
    text.parse().map_err(|_| Error::protocol(INVALID_STREAM_ID))
}

/// One end of an XRANGE range: `-` is the first possible ID and `+` the
/// last one, a leading `(` makes the bound exclusive, and a bare `ms` is
/// `ms-0` at the start and `ms-<max>` at the end.
pub(super) fn parse_range_bound(value: &Bytes, end: bool) -> Result<Bound<(u64, u64)>> {
    let (exclusive, text) = match value.strip_prefix(b"(") {
        Some(text) => (true, text),
        None => (false, value.as_ref()),
    };
    let sentinel = match text {
        b"-" => Some((0, 0)),
        b"+" => Some((u64::MAX, u64::MAX)),
        _ => None,
    };
    if let Some(id) = sentinel {
        return Ok(if exclusive {
            Bound::Excluded(id)
        } else {
            Bound::Included(id)
        });
    }
    let (ms, seq) = parse_stream_id(text)?;
    let id = (
        ms,
        if end && !text.contains(&b'-') {
            u64::MAX
        } else {
            seq
        },
    );
    Ok(if exclusive {
        Bound::Excluded(id)
    } else {
        Bound::Included(id)
    })
}

/// `MAXLEN|MINID [~|=] threshold` starting at `index`: the strategy,
/// whether it was marked `~`, and the index just past it.
pub(super) fn parse_trim_strategy(
    arguments: &[Bytes],
    index: usize,
) -> Result<(TrimStrategy, bool, usize)> {
    let max_len = arguments[index].eq_ignore_ascii_case(b"MAXLEN");
    if !max_len && !arguments[index].eq_ignore_ascii_case(b"MINID") {
        return Err(syntax_error());
    }
    let mut cursor = index + 1;
    let mut approximate = false;
    if let Some(marker) = arguments.get(cursor) {
        if marker.as_ref() == b"~" {
            approximate = true;
            cursor += 1;
        } else if marker.as_ref() == b"=" {
            cursor += 1;
        }
    }
    let value = arguments.get(cursor).ok_or_else(syntax_error)?;
    let strategy = if max_len {
        let max_len = parse_canonical_i64(value, NOT_AN_INTEGER)?;
        if max_len < 0 {
            return Err(Error::protocol("ERR The MAXLEN argument must be >= 0."));
        }
        TrimStrategy::MaxLen(max_len as u64)
    } else {
        TrimStrategy::MinId(parse_stream_id(value)?)
    };
    Ok((strategy, approximate, cursor + 1))
}

pub(super) fn parse_trim_limit(value: &Bytes) -> Result<u64> {
    let limit = parse_canonical_i64(value, NOT_AN_INTEGER)?;
    if limit < 0 {
        return Err(Error::protocol("ERR The LIMIT argument must be >= 0."));
    }
    Ok(limit as u64)
}

/// The ID an append gets. An explicit ID has to be past the top of the
/// stream, `ms-*` takes the next free sequence of that millisecond and
/// `*` starts from the replicated clock.
pub(super) fn resolve_stream_id(
    id: Option<(u64, Option<u64>)>,
    last_id: (u64, u64),
    clock_ms: u64,
) -> std::result::Result<(u64, u64), &'static str> {
    const NOT_INCREASING: &str =
        "ERR The ID specified in XADD is equal or smaller than the target stream top item";
    let (ms, seq) = match id {
        Some((ms, Some(seq))) => {
            if (ms, seq) <= last_id {
                return Err(if (ms, seq) == (0, 0) {
                    "ERR The ID specified in XADD must be greater than 0-0"
                } else {
                    NOT_INCREASING
                });
            }
            (ms, seq)
        }
        // Same rule as auto: that millisecond, or the next sequence when
        // the stream is already in it.
        Some((ms, None)) if ms >= last_id.0 => auto_stream_id(ms, last_id)?,
        Some(_) => return Err(NOT_INCREASING),
        None => auto_stream_id(clock_ms, last_id)?,
    };
    if (ms, seq) == (0, 0) {
        return Err("ERR The ID specified in XADD must be greater than 0-0");
    }
    Ok((ms, seq))
}

/// Bytes one stream entry is charged for its fields; the same figure
/// `entry_size` uses, so deletes and trims keep the counter exact.
pub(super) fn stream_entry_bytes(fields: &[(Bytes, Bytes)]) -> u64 {
    16 + fields
        .iter()
        .map(|(field, value)| (field.len() + value.len()) as u64)
        .sum::<u64>()
}

/// The entries and last ID of an entry already checked to be a stream.
pub(super) fn stream_parts(entry: &Entry) -> (&StreamEntries, (u64, u64)) {
    match &entry.value {
        Value::Stream { entries, last_id } => (entries, *last_id),
        _ => unreachable!("caller checked the value is a stream"),
    }
}

pub(super) fn stream_parts_mut(entry: &mut Entry) -> (&mut StreamEntries, &mut (u64, u64)) {
    match &mut entry.value {
        Value::Stream { entries, last_id } => (entries, last_id),
        _ => unreachable!("caller checked the value is a stream"),
    }
}

/// One stream entry as XRANGE and XREAD return it: `[id, [field, value...]]`.
pub(super) fn stream_entry_frame(id: (u64, u64), fields: &[(Bytes, Bytes)]) -> Frame {
    let mut field_frames = Vec::with_capacity(fields.len() * 2);
    for (field, value) in fields {
        field_frames.push(Frame::bulk_string(field.clone()));
        field_frames.push(Frame::bulk_string(value.clone()));
    }
    Frame::Array(vec![
        Frame::bulk_string(format!("{}-{}", id.0, id.1)),
        Frame::Array(field_frames),
    ])
}

/// Whether a trim's next step removes the oldest entry: the stream is over
/// its cap or that entry is below the ID boundary, and the `~` budget is
/// not spent yet.
pub(super) fn trim_removes_oldest(
    entries: &StreamEntries,
    trim: &StreamTrim,
    examined: u64,
) -> bool {
    if trim.budget.is_some_and(|budget| examined >= budget) {
        return false;
    }
    let Some((oldest, _)) = entries.first_key_value() else {
        return false;
    };
    match &trim.strategy {
        TrimStrategy::MaxLen(max_len) => entries.len() as u64 > *max_len,
        TrimStrategy::MinId(min_id) => *oldest < *min_id,
    }
}

/// How many entries a trim removes, counted instead of popped: the oldest
/// ones until the stream fits its cap or reaches the ID boundary, and
/// never more than the `~` budget lets apply look at.
pub(super) fn preview_stream_trim(entries: &StreamEntries, trim: &StreamTrim) -> i64 {
    let wanted = match &trim.strategy {
        TrimStrategy::MaxLen(max_len) => (entries.len() as u64).saturating_sub(*max_len),
        TrimStrategy::MinId(min_id) => entries
            .range((Bound::Unbounded, Bound::Excluded(*min_id)))
            .count() as u64,
    };
    wanted.min(trim.budget.unwrap_or(u64::MAX)) as i64
}

/// The first `limit` entries of a range walk, newest first when reversed.
pub(super) fn take_stream_entries<'a>(
    found: std::collections::btree_map::Range<'a, (u64, u64), StreamFields>,
    reverse: bool,
    limit: usize,
) -> Vec<StreamEntryRef<'a>> {
    if reverse {
        found.rev().take(limit).collect()
    } else {
        found.take(limit).collect()
    }
}

/// The inclusive window of a range, or `None` when it is empty: an
/// exclusive bound moves in by one ID and the ends may be crossed.
pub(super) fn normalize_stream_range(
    start: Bound<(u64, u64)>,
    end: Bound<(u64, u64)>,
) -> Option<((u64, u64), (u64, u64))> {
    let low = match start {
        Bound::Included(id) => Some(id),
        Bound::Excluded(id) => stream_id_successor(id),
        Bound::Unbounded => Some((0, 0)),
    }?;
    let high = match end {
        Bound::Included(id) => Some(id),
        Bound::Excluded(id) => stream_id_predecessor(id),
        Bound::Unbounded => Some((u64::MAX, u64::MAX)),
    }?;
    (low <= high).then_some((low, high))
}

/// The ID right after this one, or `None` at the very last ID.
pub(super) fn stream_id_successor(id: (u64, u64)) -> Option<(u64, u64)> {
    match id.1.checked_add(1) {
        Some(seq) => Some((id.0, seq)),
        None => id.0.checked_add(1).map(|ms| (ms, 0)),
    }
}

/// The ID right before this one, or `None` at the very first ID.
pub(super) fn stream_id_predecessor(id: (u64, u64)) -> Option<(u64, u64)> {
    match id.1.checked_sub(1) {
        Some(seq) => Some((id.0, seq)),
        None => id.0.checked_sub(1).map(|ms| (ms, u64::MAX)),
    }
}

/// The next automatic stream ID: the clock millisecond (never below the
/// last ID's) and, inside the same millisecond, the last sequence + 1.
pub(super) fn auto_stream_id(
    clock_ms: u64,
    last_id: (u64, u64),
) -> std::result::Result<(u64, u64), &'static str> {
    let ms = clock_ms.max(last_id.0);
    if ms != last_id.0 {
        return Ok((ms, 0));
    }
    last_id
        .1
        .checked_add(1)
        .map(|seq| (ms, seq))
        .ok_or("ERR The stream has exhausted the last possible ID for the current millisecond")
}

impl StateMachine {
    /// Streams the operation just applied appended to; empty for every
    /// other operation.
    pub fn take_stream_appends(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.stream_appends)
    }

    /// The BLOCK timeout and stream keys of an XREAD, for the connection
    /// layer that waits on them. `None` without BLOCK. The request has
    /// already passed the XREAD parser, so this only reads it back.
    pub fn xread_block(request: &Request) -> Option<(u64, Vec<Bytes>)> {
        let Request::Command(arguments) = request;
        let mut block = None;
        let mut index = 1;
        while index + 1 < arguments.len() && !arguments[index].eq_ignore_ascii_case(b"STREAMS") {
            if arguments[index].eq_ignore_ascii_case(b"BLOCK") {
                block = std::str::from_utf8(&arguments[index + 1])
                    .ok()
                    .and_then(|text| text.parse::<u64>().ok());
            }
            index += 2;
        }
        let block = block?;
        let rest = arguments.get(index + 1..)?;
        let stream_count = rest.len() / 2;
        Some((block, rest.get(..stream_count)?.to_vec()))
    }

    /// Borrow a live stream. `Ok(None)` is a missing or expired key,
    /// `Err(reply)` a key holding another type.
    pub(super) fn stream_entry_mut(
        &mut self,
        key: &Bytes,
    ) -> std::result::Result<Option<&mut Entry>, Frame> {
        match self.live_entry_mut(key) {
            None => Ok(None),
            Some(entry) if matches!(entry.value, Value::Stream { .. }) => Ok(Some(entry)),
            Some(_) => Err(wrong_type_frame()),
        }
    }

    /// Append one entry to a stream, creating the key unless `no_create`.
    /// `Ok(reply)` is the new ID as a bulk string, or nil for a
    /// `no_create` append to a missing stream.
    pub(super) fn append_stream(
        &mut self,
        key: &Bytes,
        id: Option<(u64, Option<u64>)>,
        fields: Vec<(Bytes, Bytes)>,
        no_create: bool,
    ) -> std::result::Result<Frame, Frame> {
        let clock_ms = self.logical_time;
        let existing = self.stream_entry_mut(key)?;
        let last_id = existing
            .as_ref()
            .map_or((0, 0), |entry| stream_parts(entry).1);
        let (ms, seq) = resolve_stream_id(id, last_id, clock_ms).map_err(Frame::error)?;
        let entry_bytes = stream_entry_bytes(&fields);
        match existing {
            None if no_create => return Ok(Frame::Null),
            None => {
                self.insert_entry(
                    key.clone(),
                    Entry {
                        value: Value::Stream {
                            entries: StreamEntries::from([((ms, seq), fields)]),
                            last_id: (ms, seq),
                        },
                        expire_at: None,
                        version: 0,
                    },
                );
            }
            Some(entry) => {
                let (entries, last_id) = stream_parts_mut(entry);
                entries.insert((ms, seq), fields);
                *last_id = (ms, seq);
                entry.version = entry.version.wrapping_add(1);
                self.memory_bytes = self.memory_bytes.saturating_add(entry_bytes);
            }
        }
        // Whomever is blocked in XREAD on this stream gets woken once
        // this entry is applied.
        self.stream_appends.push(key.clone());
        Ok(Frame::bulk_string(format!("{ms}-{seq}")))
    }

    pub(super) fn apply_stream_trim(&mut self, key: &Bytes, trim: &StreamTrim) -> ApplyResult {
        let existing = match self.stream_entry_mut(key) {
            Ok(existing) => existing,
            Err(response) => return ApplyResult::Response(response),
        };
        let Some(entry) = existing else {
            return ApplyResult::Response(Frame::Integer(0));
        };
        let (entries, _) = stream_parts_mut(entry);
        let mut removed = 0_i64;
        let mut removed_bytes = 0_u64;
        while trim_removes_oldest(entries, trim, removed as u64) {
            // Checked by trim_removes_oldest a moment ago.
            let (_, fields) = entries.pop_first().expect("oldest entry exists");
            removed += 1;
            removed_bytes += stream_entry_bytes(&fields);
        }
        if removed > 0 {
            entry.version = entry.version.wrapping_add(1);
            self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
        }
        ApplyResult::Response(Frame::Integer(removed))
    }

    pub(super) fn trim_stream(&mut self, key: &Bytes, trim: &StreamTrim) {
        let _ = self.apply_stream_trim(key, trim);
    }

    /// An XADD ID: `*` for auto, `ms-*` for a given millisecond, or
    /// `ms-seq` (a bare `ms` is `ms-0`).
    pub(super) fn parse_add_id(value: &Bytes) -> Result<Option<(u64, Option<u64>)>> {
        if value.as_ref() == b"*" {
            return Ok(None);
        }
        if let Some(ms) = value.strip_suffix(b"-*") {
            let ms = std::str::from_utf8(ms).map_err(|_| Error::protocol(INVALID_STREAM_ID))?;
            return Ok(Some((stream_id_number(ms)?, None)));
        }
        let (ms, seq) = parse_stream_id(value)?;
        Ok(Some((ms, Some(seq))))
    }

    pub(super) fn execute_xadd(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        // XADD key [NOMKSTREAM] [MAXLEN|MINID [~|=] n [LIMIT count]]
        //       <*|ms-*|id> field value [field value ...]
        let mut index = 2;
        let mut no_create = false;
        let mut strategy = None;
        let mut approximate = false;
        let mut limit = None;
        while let Some(option) = arguments.get(index) {
            if option.eq_ignore_ascii_case(b"NOMKSTREAM") {
                no_create = true;
                index += 1;
            } else if option.eq_ignore_ascii_case(b"MAXLEN")
                || option.eq_ignore_ascii_case(b"MINID")
            {
                if strategy.is_some() {
                    return Err(Error::protocol(
                        "ERR syntax error, MAXLEN and MINID cannot be specified at the same time",
                    ));
                }
                let (parsed, marker, next) = parse_trim_strategy(&arguments, index)?;
                strategy = Some(parsed);
                approximate = marker;
                index = next;
            } else if option.eq_ignore_ascii_case(b"LIMIT") {
                limit = Some(parse_trim_limit(
                    arguments.get(index + 1).ok_or_else(syntax_error)?,
                )?);
                index += 2;
            } else {
                break;
            }
        }
        let rest = &arguments[index..];
        if rest.len() < 3 || rest.len().is_multiple_of(2) {
            return Err(Error::protocol(
                "ERR wrong number of arguments for 'xadd' command",
            ));
        }
        if limit.is_some() && !approximate {
            return Err(Error::protocol(
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }
        let trim = strategy.map(|strategy| StreamTrim {
            strategy,
            budget: trim_budget(approximate, limit),
        });
        let key = arguments[1].clone();
        let id = Self::parse_add_id(&arguments[index])?;
        let fields: Vec<(Bytes, Bytes)> = rest[1..]
            .chunks_exact(2)
            .map(|pair| (pair[0].clone(), pair[1].clone()))
            .collect();
        // The reply previews apply: the same ID rule, nil for NOMKSTREAM
        // on a missing key.
        let last_id = match self.stream_entry(&key)? {
            None if no_create => {
                return Ok((
                    Some(Operation::StreamAppend {
                        key,
                        id,
                        fields,
                        no_create,
                        trim,
                    }),
                    Frame::Null,
                ));
            }
            existing => existing.map_or((0, 0), |entry| stream_parts(entry).1),
        };
        let (ms, seq) =
            resolve_stream_id(id, last_id, self.logical_time).map_err(Error::protocol)?;
        Ok((
            Some(Operation::StreamAppend {
                key,
                id,
                fields,
                no_create,
                trim,
            }),
            Frame::bulk_string(format!("{ms}-{seq}")),
        ))
    }

    /// The live entry of a stream key: `None` when the key is missing or
    /// expired, `Err` for a key holding another type.
    pub(super) fn stream_entry(&self, key: &Bytes) -> Result<Option<&Entry>> {
        match self.values.get(key).filter(|entry| !self.is_expired(entry)) {
            None => Ok(None),
            Some(entry) if matches!(entry.value, Value::Stream { .. }) => Ok(Some(entry)),
            Some(_) => Err(Error::protocol(WRONG_TYPE)),
        }
    }

    pub(super) fn execute_xlen(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let count = self
            .stream_entry(&arguments[1])?
            .map_or(0, |entry| stream_parts(entry).0.len() as i64);
        Ok((None, Frame::Integer(count)))
    }

    /// XRANGE key start end [COUNT n] and XREVRANGE key end start [COUNT n].
    pub(super) fn execute_stream_range(
        &self,
        arguments: Vec<Bytes>,
        reverse: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let first = parse_range_bound(&arguments[2], reverse)?;
        let second = parse_range_bound(&arguments[3], !reverse)?;
        let (start, end) = if reverse {
            (second, first)
        } else {
            (first, second)
        };
        let count = match &arguments[4..] {
            [] => None,
            [option, value] if option.eq_ignore_ascii_case(b"COUNT") => {
                Some(parse_canonical_i64(value, NOT_AN_INTEGER)?)
            }
            _ => return Err(syntax_error()),
        };
        // COUNT 0 or less selects nothing at all.
        if count.is_some_and(|count| count <= 0) {
            return Ok((None, Frame::NullArray));
        }
        let Some((low, high)) = normalize_stream_range(start, end) else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let Some(entry) = self.stream_entry(&arguments[1])? else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let found = stream_parts(entry).0.range(low..=high);
        let limit = count.map_or(usize::MAX, |count| count as usize);
        let frames = take_stream_entries(found, reverse, limit)
            .into_iter()
            .map(|(id, fields)| stream_entry_frame(*id, fields))
            .collect();
        Ok((None, Frame::Array(frames)))
    }

    pub(super) fn execute_xdel(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let mut ids = Vec::with_capacity(arguments.len() - 2);
        for value in &arguments[2..] {
            ids.push(parse_stream_id(value)?);
        }
        // The reply previews apply's count.
        let removed = match self.stream_entry(&key)? {
            None => 0,
            Some(entry) => {
                let (entries, _) = stream_parts(entry);
                ids.iter().filter(|id| entries.contains_key(id)).count() as i64
            }
        };
        Ok((
            Some(Operation::StreamDelete { key, ids }),
            Frame::Integer(removed),
        ))
    }

    /// XTRIM key MAXLEN|MINID [~|=] threshold [LIMIT count]
    pub(super) fn execute_xtrim(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let (strategy, approximate, next) = parse_trim_strategy(&arguments, 2)?;
        let limit = match &arguments[next..] {
            [] => None,
            [option, value] if option.eq_ignore_ascii_case(b"LIMIT") => {
                Some(parse_trim_limit(value)?)
            }
            _ => return Err(syntax_error()),
        };
        if limit.is_some() && !approximate {
            return Err(Error::protocol(
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }
        let trim = StreamTrim {
            strategy,
            budget: trim_budget(approximate, limit),
        };
        // The reply previews apply's count.
        let removed = match self.stream_entry(&arguments[1])? {
            None => 0,
            Some(entry) => preview_stream_trim(stream_parts(entry).0, &trim),
        };
        Ok((
            Some(Operation::StreamTrimTo {
                key: arguments[1].clone(),
                trim,
            }),
            Frame::Integer(removed),
        ))
    }

    /// XREAD [COUNT n] [BLOCK ms] STREAMS key... id...
    ///
    /// Never blocks: the reply is a null array when nothing is past the
    /// given IDs, and the connection layer decides whether to wait on that.
    pub(super) fn execute_xread(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let mut count = None;
        let mut index = 1;
        let streams_at = loop {
            match arguments.get(index) {
                Some(option) if option.eq_ignore_ascii_case(b"STREAMS") => break index + 1,
                Some(option) => {
                    let value = arguments.get(index + 1).ok_or_else(syntax_error)?;
                    if option.eq_ignore_ascii_case(b"COUNT") {
                        count = Some(parse_canonical_i64(value, NOT_AN_INTEGER)?);
                    } else if option.eq_ignore_ascii_case(b"BLOCK") {
                        let timeout = parse_canonical_i64(
                            value,
                            "ERR timeout is not an integer or out of range",
                        )?;
                        if timeout < 0 {
                            return Err(Error::protocol("ERR timeout is negative"));
                        }
                    } else {
                        return Err(syntax_error());
                    }
                    index += 2;
                }
                None => {
                    return Err(Error::protocol(
                        "ERR wrong number of arguments for 'xread' command",
                    ));
                }
            }
        };
        let rest = &arguments[streams_at..];
        if rest.is_empty() || !rest.len().is_multiple_of(2) {
            return Err(Error::protocol(
                "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.",
            ));
        }
        let stream_count = rest.len() / 2;
        // Every ID is checked before anything is read.
        let mut cursors = Vec::with_capacity(stream_count);
        for cursor in &rest[stream_count..] {
            cursors.push(match cursor.as_ref() {
                b"$" => XReadCursor::Tail,
                b"+" => XReadCursor::Latest,
                _ => XReadCursor::After(parse_stream_id(cursor)?),
            });
        }
        // COUNT 0 or less reads everything.
        let limit = count.and_then(|count| usize::try_from(count).ok());
        let mut pairs = Vec::new();
        for (key, cursor) in rest[..stream_count].iter().zip(cursors) {
            let Some(entry) = self.stream_entry(key)? else {
                continue;
            };
            let (entries, last_id) = stream_parts(entry);
            let (start, limit, reverse) = match cursor {
                XReadCursor::Tail => (Bound::Excluded(last_id), limit, false),
                XReadCursor::Latest => (Bound::Unbounded, Some(1), true),
                XReadCursor::After(id) => (Bound::Excluded(id), limit, false),
            };
            let found = entries.range((start, Bound::Unbounded));
            let selected = take_stream_entries(found, reverse, limit.unwrap_or(usize::MAX));
            if selected.is_empty() {
                continue;
            }
            pairs.push((
                Frame::bulk_string(key.clone()),
                Frame::Array(
                    selected
                        .iter()
                        .map(|(id, fields)| stream_entry_frame(**id, fields))
                        .collect(),
                ),
            ));
        }
        let response = if pairs.is_empty() {
            Frame::NullArray
        } else {
            // One `[name, entries]` pair per stream for a RESP2 client, a
            // map from name to entries for a RESP3 one.
            Frame::MapWithResp2 {
                pairs,
                resp2: Resp2MapEncoding::Pairs,
            }
        };
        Ok((None, response))
    }
}
