//! SCAN: the cursor over the keyspace and the pattern it matches against.

use super::*;

use super::bloom::murmur_hash64a;
use super::sorted_set::format_score;

pub(super) const SCAN_HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

/// Where a name sits in scan order: 63 bits of its hash, made odd so that
/// no name sits on cursor 0. The order follows the name alone, so it is
/// the same on every node and survives any change around it.
pub(super) fn scan_position(name: &[u8]) -> u64 {
    (murmur_hash64a(name, SCAN_HASH_SEED) >> 1) | 1
}

/// The keys in scan order, for SCAN only. Ordered by scan position, a hash
/// of the name: keys removed ahead of a cursor never shift the ones behind
/// it, so a walk always reaches everything that stayed. Built by the first
/// SCAN and mended as keys come and go.
#[derive(Clone, Debug, Default)]
pub(super) struct ScanIndex {
    /// (position, name) by position; a removed key leaves a `None`.
    entries: Vec<(u64, Option<Bytes>)>,
    /// Names added since `entries` were last put in order.
    added: Vec<Bytes>,
    /// The `None`s in `entries`.
    removed: usize,
    /// Whether `entries` ever covered the whole keyspace.
    built: bool,
}

impl ScanIndex {
    pub(super) fn key_added(&mut self, key: &Bytes) {
        if self.built {
            self.added.push(key.clone());
        }
    }

    pub(super) fn key_removed(&mut self, key: &Bytes) {
        if !self.built {
            return;
        }
        let position = scan_position(key);
        if let Ok(at) = self
            .entries
            .binary_search_by_key(&position, |(there, _)| *there)
            && self.entries[at].1.take().is_some()
        {
            self.removed += 1;
        }
    }

    /// Put every key in order, mending what changed since the last time.
    pub(super) fn sort(&mut self, values: &HashMap<Bytes, Entry>) {
        if !self.built {
            self.entries = values
                .keys()
                .map(|key| (scan_position(key), Some(key.clone())))
                .collect();
            self.entries.sort_unstable_by_key(|(position, _)| *position);
            self.built = true;
            self.removed = 0;
        } else if !self.added.is_empty() {
            self.entries.extend(
                std::mem::take(&mut self.added)
                    .into_iter()
                    // A key that came and went again needs no line.
                    .filter(|key| values.contains_key(key))
                    .map(|key| (scan_position(&key), Some(key))),
            );
            // Nearly in order already, so the sort walks the old part once.
            self.entries.sort_unstable_by_key(|(position, _)| *position);
            // Named twice before a sort: one line is enough.
            self.entries.dedup();
        }
        // Holes past a quarter of the lines: squeeze them out.
        if self.removed > self.entries.len() / 4 {
            self.entries.retain(|(_, name)| name.is_some());
            self.removed = 0;
        }
    }

    /// The lines past `cursor`, in scan order.
    pub(super) fn after(&self, cursor: u64) -> &[(u64, Option<Bytes>)] {
        let start = self
            .entries
            .partition_point(|(position, _)| *position <= cursor);
        &self.entries[start..]
    }
}

/// SCAN's order over the keys, with the flag that keeps the write path
/// off it until the first SCAN builds it.
#[derive(Debug, Default)]
pub(super) struct ScanOrder {
    index: std::sync::Mutex<ScanIndex>,
    built: std::sync::atomic::AtomicBool,
}

impl Clone for ScanOrder {
    fn clone(&self) -> Self {
        Self {
            index: std::sync::Mutex::new(self.locked().clone()),
            built: std::sync::atomic::AtomicBool::new(self.is_built()),
        }
    }
}

impl ScanOrder {
    pub(super) fn is_built(&self) -> bool {
        self.built.load(Ordering::Relaxed)
    }

    pub(super) fn locked(&self) -> std::sync::MutexGuard<'_, ScanIndex> {
        self.index
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn reset(&self) {
        *self.locked() = ScanIndex::default();
        self.built.store(false, Ordering::Relaxed);
    }
}

/// Which collection shape a SCAN-family command walks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ScanTarget {
    Hash,
    Set,
    SortedSet,
}

/// Decode a scan cursor: the scan position to start after, zero for the
/// start. Anything but a whole number is refused the way Redis refuses it.
pub(super) fn parse_scan_cursor(value: &Bytes) -> Result<u64> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| Error::protocol("ERR invalid cursor"))
}

/// Decode the optional `COUNT <n>` and `MATCH <pattern>` arguments, and
/// `TYPE <type>` for the keyspace alone, in any order, with the answers
/// Redis gives: COUNT defaults to 10.
pub(super) fn parse_scan_options(
    options: &[Bytes],
    keyspace: bool,
) -> Result<(usize, Option<Bytes>, Option<&'static str>)> {
    let mut count = 10_usize;
    let mut pattern: Option<Bytes> = None;
    let mut wanted: Option<&'static str> = None;
    let mut index = 0;
    while index < options.len() {
        let keyword = &options[index];
        let value = options.get(index + 1).ok_or_else(syntax_error)?;
        if keyword.eq_ignore_ascii_case(b"COUNT") {
            let parsed = parse_canonical_i64(value, NOT_AN_INTEGER)?;
            if parsed < 1 {
                return Err(syntax_error());
            }
            count = parsed as usize;
        } else if keyword.eq_ignore_ascii_case(b"MATCH") {
            pattern = Some(value.clone());
        } else if keyspace && keyword.eq_ignore_ascii_case(b"TYPE") {
            // A name that is no type looks at every key, as in Redis.
            wanted = match value.to_ascii_lowercase().as_slice() {
                b"string" => Some("string"),
                b"list" => Some("list"),
                b"set" => Some("set"),
                b"zset" => Some("zset"),
                b"hash" => Some("hash"),
                b"stream" => Some("stream"),
                b"mbbloom--" => Some("MBbloom--"),
                _ => None,
            };
        } else {
            return Err(syntax_error());
        }
        index += 2;
    }
    Ok((count, pattern, wanted))
}

/// Redis glob matching: `*` any run of bytes, `?` any one, `[...]` a byte
/// class (a leading `^` negates it, `a-z` is a range whichever way it is
/// written, `\` escapes), `\` any one byte literally, a trailing one
/// included.
pub(crate) fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    /// Where the class opened at `from` closes, if it does.
    fn class_end(pattern: &[u8], from: usize) -> Option<usize> {
        let mut index = from;
        while index < pattern.len() {
            match pattern[index] {
                b'\\' => index += 2,
                b']' => return Some(index),
                _ => index += 1,
            }
        }
        None
    }

    fn class_matches(class: &[u8], byte: u8) -> bool {
        let (negated, class) = match class.first() {
            Some(b'^') => (true, &class[1..]),
            _ => (false, class),
        };
        let mut matched = false;
        let mut index = 0;
        while index < class.len() {
            if class[index] == b'\\' && index + 1 < class.len() {
                matched |= class[index + 1] == byte;
                index += 2;
            } else if index + 2 < class.len() && class[index + 1] == b'-' {
                // A range written backwards is the same range.
                let (low, high) = if class[index] <= class[index + 2] {
                    (class[index], class[index + 2])
                } else {
                    (class[index + 2], class[index])
                };
                matched |= low <= byte && byte <= high;
                index += 3;
            } else {
                matched |= class[index] == byte;
                index += 1;
            }
        }
        matched != negated
    }

    // Where the last star stands in the pattern and in the text, to come
    // back to when the rest of the pattern does not fit. One pass: a
    // pattern full of stars costs its length times the text's, no more.
    let mut star: Option<(usize, usize)> = None;
    let (mut next, mut at) = (0, 0);
    while at < text.len() {
        let byte = text[at];
        // How many pattern bytes the match used; `None` when it did not fit.
        let used = match pattern.get(next) {
            Some(b'*') => {
                star = Some((next, at));
                next += 1;
                continue;
            }
            Some(b'?') => Some(1),
            Some(b'\\') => {
                // A backslash quotes the next byte; a trailing one is itself.
                let quoted = pattern.get(next + 1).copied().unwrap_or(b'\\') == byte;
                quoted.then_some(usize::from(next + 1 < pattern.len()) + 1)
            }
            Some(b'[') => {
                let from = next + 1;
                let (class, width, open_ended) = match class_end(pattern, from) {
                    Some(end) => (&pattern[from..end], end - next + 1, false),
                    // A class that never closes runs to the end of the
                    // pattern and loses its last byte; nothing may follow.
                    None => (&pattern[from..], pattern.len() - next - 1, true),
                };
                if !class_matches(class, byte) {
                    None
                } else if open_ended {
                    return at + 1 == text.len();
                } else {
                    Some(width)
                }
            }
            Some(wanted) => (*wanted == byte).then_some(1),
            None => None,
        };
        match used {
            Some(width) => {
                next += width;
                at += 1;
            }
            // The star takes one more byte in; the rest is tried after
            // it, from the star's new position.
            None => match star {
                Some((star_at, text_at)) => {
                    next = star_at + 1;
                    at = text_at + 1;
                    star = Some((star_at, at));
                }
                None => return false,
            },
        }
    }
    // Only stars may be left over.
    pattern[next..].iter().all(|&byte| byte == b'*')
}

/// Shape a scan reply: the next cursor followed by the returned elements.
///
/// `returned` counts logical members, which is one frame for SCAN/HSCAN/SSCAN
/// but two frames (member and score) for ZSCAN. The cursor reaches zero once
/// the scan is over.
pub(super) fn scan_reply_page(next_cursor: u64, taken: Vec<Frame>) -> Frame {
    Frame::Array(vec![
        Frame::bulk_string(next_cursor.to_string()),
        Frame::Array(taken),
    ])
}

impl StateMachine {
    /// A key left the keyspace: SCAN keeps its place with a hole there.
    pub(super) fn note_scan_key_removed(&self, key: &Bytes) {
        if self.scan_order.is_built() {
            self.scan_order.locked().key_removed(key);
        }
    }

    /// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]: the keys in
    /// scan order, `count` of them examined a page.
    pub(super) fn execute_scan(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SCAN", &arguments, 2)?;
        let cursor = parse_scan_cursor(&arguments[1])?;
        let (count, pattern, wanted) = parse_scan_options(&arguments[2..], true)?;
        let mut index = self.scan_order.locked();
        index.sort(&self.values);
        self.scan_order.built.store(true, Ordering::Relaxed);
        let mut taken = Vec::new();
        let (mut examined, mut next) = (0_usize, 0_u64);
        for (position, name) in index.after(cursor) {
            if examined == count {
                break;
            }
            // A key that went leaves a hole that costs a page nothing.
            let Some(name) = name else {
                continue;
            };
            examined += 1;
            next = *position;
            let Some(entry) = self.live_entry(name) else {
                continue;
            };
            if pattern
                .as_ref()
                .is_some_and(|pattern| !glob_match(pattern, name))
            {
                continue;
            }
            if wanted.is_some_and(|wanted| wanted != type_name(&entry.value)) {
                continue;
            }
            taken.push(Frame::bulk_string(name.clone()));
        }
        // A page that examined less than COUNT walked to the end.
        if examined < count {
            next = 0;
        }
        drop(index);
        Ok((None, scan_reply_page(next, taken)))
    }

    /// HSCAN key cursor [MATCH pattern] [COUNT count], and the same for
    /// SSCAN and ZSCAN: the members in scan order, a page at a time.
    /// HSCAN answers field and value, ZSCAN member and score.
    pub(super) fn execute_collection_scan(
        &self,
        arguments: Vec<Bytes>,
        target: ScanTarget,
    ) -> Result<(Option<Operation>, Frame)> {
        let (name, value_type) = match target {
            ScanTarget::Hash => ("HSCAN", "hash"),
            ScanTarget::Set => ("SSCAN", "set"),
            ScanTarget::SortedSet => ("ZSCAN", "zset"),
        };
        expect_min_arity(name, &arguments, 3)?;
        let cursor = parse_scan_cursor(&arguments[2])?;
        let (count, pattern, _) = parse_scan_options(&arguments[3..], false)?;
        // (scan position, member, its value in a hash, its score in a
        // sorted set) for every member past the cursor.
        let mut past: Vec<(u64, &Bytes, Option<&Bytes>, i64)> = Vec::new();
        match self.live_entry(&arguments[1]).map(|entry| &entry.value) {
            None => {}
            Some(Value::Hash(hash)) if value_type == "hash" => {
                past.extend(
                    hash.iter()
                        .map(|(field, value)| (scan_position(field), field, Some(value), 0)),
                );
            }
            Some(Value::Set(set)) if value_type == "set" => {
                past.extend(
                    set.iter()
                        .map(|member| (scan_position(member), member, None, 0)),
                );
            }
            Some(Value::SortedSet(sorted_set)) if value_type == "zset" => {
                past.extend(
                    sorted_set
                        .iter()
                        .map(|(member, score)| (scan_position(member), member, None, *score)),
                );
            }
            Some(_) => return Err(wrong_type_error()),
        }
        past.retain(|(position, ..)| *position > cursor);
        // The page is the `count` lowest of them; the rest wait. What is
        // left after the page decides whether the walk is over.
        let complete = past.len() <= count;
        if !complete {
            past.select_nth_unstable_by_key(count, |(position, ..)| *position);
            past.truncate(count);
        }
        past.sort_unstable_by_key(|(position, ..)| *position);
        let next = if complete {
            0
        } else {
            past.last().map_or(0, |(position, ..)| *position)
        };
        let mut taken = Vec::new();
        for (_, member, value, score) in past {
            if pattern
                .as_ref()
                .is_some_and(|pattern| !glob_match(pattern, member))
            {
                continue;
            }
            taken.push(Frame::bulk_string(member.clone()));
            if let Some(value) = value {
                taken.push(Frame::bulk_string(value.clone()));
            }
            if value_type == "zset" {
                taken.push(Frame::bulk_string(format_score(score)));
            }
        }
        Ok((None, scan_reply_page(next, taken)))
    }
}
