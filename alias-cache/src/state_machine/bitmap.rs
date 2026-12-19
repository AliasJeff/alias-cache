//! Bitmaps: SETBIT and friends, BITCOUNT, BITPOS and BITOP.

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BitLogic {
    And,
    Or,
    Xor,
    Not,
    /// The first source minus the union of the rest.
    Diff,
    /// The union of the rest minus the first source.
    Diff1,
    /// The first source and the union of the rest.
    AndOr,
    /// Bits set in exactly one source.
    One,
}

impl BitLogic {
    /// The operation a BITOP argument names, whatever its case.
    pub(super) fn parse(name: &[u8]) -> Option<Self> {
        [
            (b"AND".as_slice(), Self::And),
            (b"OR", Self::Or),
            (b"XOR", Self::Xor),
            (b"NOT", Self::Not),
            (b"DIFF", Self::Diff),
            (b"DIFF1", Self::Diff1),
            (b"ANDOR", Self::AndOr),
            (b"ONE", Self::One),
        ]
        .into_iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        .map(|(_, logic)| logic)
    }
}

/// Whether a BITCOUNT/BITPOS range counts bytes or bits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BitUnit {
    Byte,
    Bit,
}

/// Largest bit offset Redis accepts: 2^32 - 1, a 512 MB bitmap.
pub(super) const MAX_BIT_OFFSET: u64 = u32::MAX as u64;

/// A bit offset: digits only, at most the largest one Redis accepts.
pub(super) fn parse_bit_offset(value: &Bytes) -> Result<u64> {
    const MESSAGE: &str = "ERR bit offset is not an integer or out of range";
    let text = std::str::from_utf8(value).map_err(|_| Error::protocol(MESSAGE))?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::protocol(MESSAGE));
    }
    let offset = text.parse::<u64>().map_err(|_| Error::protocol(MESSAGE))?;
    if offset > MAX_BIT_OFFSET {
        return Err(Error::protocol(MESSAGE));
    }
    Ok(offset)
}

/// A closed index range with GETRANGE rules: negative indexes count
/// from the end, out-of-range ends are clipped, and `None` is left when
/// nothing of `len` units falls inside.
pub(super) fn normalize_range(
    len: usize,
    start: Option<i64>,
    end: Option<i64>,
) -> Option<(usize, usize)> {
    if len == 0 {
        return None;
    }
    let len = i128::from(len as i64);
    let mut start = i128::from(start.unwrap_or(0));
    // With no end the range runs to the last unit.
    let mut end = end.map_or(len - 1, i128::from);
    if start < 0 {
        start += len;
    }
    if end < 0 {
        end += len;
    }
    if start < 0 {
        start = 0;
    }
    if end < 0 {
        end = 0;
    }
    if start >= len || start > end {
        return None;
    }
    Some((start as usize, end.min(len - 1) as usize))
}

/// The first bit equal to `wanted` in the closed bit range, most
/// significant bit first inside each byte.
pub(super) fn find_first_bit(
    bytes: &[u8],
    wanted: bool,
    start_bit: usize,
    end_bit: usize,
) -> Option<usize> {
    let mut position = start_bit;
    while position <= end_bit {
        let byte = bytes[position / 8];
        let offset = position % 8;
        if offset == 0 && end_bit - position >= 7 {
            // A whole byte is inside the range: one count leading zeros
            // lands on the match.
            let candidate = if wanted { byte } else { !byte };
            if candidate != 0 {
                return Some(position + candidate.leading_zeros() as usize);
            }
            position += 8;
        } else if (((byte >> (7 - offset)) & 1) != 0) == wanted {
            return Some(position);
        } else {
            position += 1;
        }
    }
    None
}

/// Set bits in the closed bit range; whole bytes are counted at once and
/// only the edges go bit by bit.
pub(super) fn count_bits(bytes: &[u8], start_bit: usize, end_bit: usize) -> i64 {
    let mut count = 0_u32;
    let mut position = start_bit;
    while position <= end_bit {
        let byte_index = position / 8;
        let offset = position % 8;
        if offset == 0 && end_bit - position >= 7 {
            count += bytes[byte_index].count_ones();
            position += 8;
        } else {
            count += u32::from((bytes[byte_index] >> (7 - offset)) & 1);
            position += 1;
        }
    }
    count as i64
}

/// One BITOP over sources that are zero-padded to `width`.
pub(super) fn compute_bitop(logic: BitLogic, sources: &[&[u8]], width: usize) -> Vec<u8> {
    let byte_at = |source: &[u8], index: usize| source.get(index).copied().unwrap_or(0);
    let mut result = vec![0_u8; width];
    for (index, slot) in result.iter_mut().enumerate() {
        // The remaining sources as one value.
        let union = || {
            sources
                .iter()
                .skip(1)
                .fold(0_u8, |byte, source| byte | byte_at(source, index))
        };
        *slot = match logic {
            BitLogic::Not => sources
                .first()
                .map_or(u8::MAX, |source| !byte_at(source, index)),
            BitLogic::And => sources
                .iter()
                .fold(u8::MAX, |byte, source| byte & byte_at(source, index)),
            BitLogic::Or => sources
                .iter()
                .fold(0, |byte, source| byte | byte_at(source, index)),
            BitLogic::Xor => sources
                .iter()
                .fold(0, |byte, source| byte ^ byte_at(source, index)),
            BitLogic::Diff | BitLogic::Diff1 | BitLogic::AndOr => {
                let first = sources.first().map_or(0, |source| byte_at(source, index));
                let rest = union();
                match logic {
                    BitLogic::Diff => first & !rest,
                    BitLogic::Diff1 => rest & !first,
                    _ => first & rest,
                }
            }
            BitLogic::One => {
                let mut once = 0_u8;
                let mut multiple = 0_u8;
                for source in sources {
                    let value = byte_at(source, index);
                    multiple |= once & value;
                    once ^= value;
                }
                once & !multiple
            }
        };
    }
    result
}

/// Bit `offset` of a string that may be missing: zero past its end.
pub(super) fn bit_at(bytes: Option<&[u8]>, offset: u64) -> bool {
    bytes
        .and_then(|bytes| bytes.get((offset / 8) as usize).copied())
        .is_some_and(|byte| byte & (0x80 >> (offset % 8)) != 0)
}

/// The `0` or `1` SETBIT takes.
pub(super) fn parse_bit_value(value: &Bytes) -> Result<bool> {
    match value.as_ref() {
        b"0" => Ok(false),
        b"1" => Ok(true),
        _ => Err(Error::protocol("ERR bit is not an integer or out of range")),
    }
}

/// The `start end` pair BITCOUNT takes: both or neither.
pub(super) fn parse_bit_range(arguments: &[Bytes]) -> Result<Option<(i64, i64)>> {
    match arguments {
        [] => Ok(None),
        [start, end] => Ok(Some((
            parse_canonical_i64(start, NOT_AN_INTEGER)?,
            parse_canonical_i64(end, NOT_AN_INTEGER)?,
        ))),
        _ => Err(syntax_error()),
    }
}

/// The optional trailing `BYTE`/`BIT` unit; bytes by default.
pub(super) fn parse_bit_unit(value: Option<&Bytes>) -> Result<BitUnit> {
    match value {
        None => Ok(BitUnit::Byte),
        Some(value) if value.eq_ignore_ascii_case(b"BYTE") => Ok(BitUnit::Byte),
        Some(value) if value.eq_ignore_ascii_case(b"BIT") => Ok(BitUnit::Bit),
        Some(_) => Err(syntax_error()),
    }
}

pub(super) fn syntax_error_frame() -> Frame {
    Frame::error("ERR syntax error")
}

impl StateMachine {
    pub(super) fn execute_set_bit(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let offset = parse_bit_offset(&arguments[2])?;
        let bit = parse_bit_value(&arguments[3])?;
        let previous = bit_at(self.string_bytes(&key)?, offset);
        Ok((
            Some(Operation::BitmapSet { key, offset, bit }),
            Frame::Integer(previous as i64),
        ))
    }

    pub(super) fn execute_get_bit(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let offset = parse_bit_offset(&arguments[2])?;
        let bit = bit_at(self.string_bytes(&arguments[1])?, offset);
        Ok((None, Frame::Integer(bit as i64)))
    }

    /// BITCOUNT key [start end [BYTE|BIT]]
    pub(super) fn execute_bit_count(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let unit = parse_bit_unit(arguments.get(4))?;
        let range = parse_bit_range(&arguments[2..4.min(arguments.len())])?;
        let Some(bytes) = self.string_bytes(&arguments[1])? else {
            return Ok((None, Frame::Integer(0)));
        };
        let count = match range {
            None => bytes.iter().map(|byte| byte.count_ones()).sum::<u32>() as i64,
            // A reversed negative range counts nothing, even after its
            // ends are clipped.
            Some((start, end)) if start < 0 && end < 0 && start > end => 0,
            Some((start, end)) => match unit {
                BitUnit::Byte => normalize_range(bytes.len(), Some(start), Some(end)).map_or(
                    0,
                    |(first, last)| {
                        bytes[first..=last]
                            .iter()
                            .map(|byte| byte.count_ones())
                            .sum::<u32>() as i64
                    },
                ),
                BitUnit::Bit => normalize_range(bytes.len() * 8, Some(start), Some(end))
                    .map_or(0, |(first, last)| count_bits(bytes, first, last)),
            },
        };
        Ok((None, Frame::Integer(count)))
    }

    /// BITPOS key bit [start [end [BYTE|BIT]]]
    pub(super) fn execute_bit_pos(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let unit = parse_bit_unit(arguments.get(5))?;
        let bit = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
        if bit != 0 && bit != 1 {
            return Err(Error::protocol("ERR The bit argument must be 1 or 0."));
        }
        let start = arguments
            .get(3)
            .map(|value| parse_canonical_i64(value, NOT_AN_INTEGER))
            .transpose()?;
        let end = arguments
            .get(4)
            .map(|value| parse_canonical_i64(value, NOT_AN_INTEGER))
            .transpose()?;
        let Some(bytes) = self.string_bytes(&arguments[1])? else {
            // A missing key is an endless run of zeros.
            return Ok((None, Frame::Integer(if bit == 0 { 0 } else { -1 })));
        };
        let unit_len = match unit {
            BitUnit::Byte => bytes.len(),
            BitUnit::Bit => bytes.len() * 8,
        };
        let Some((first, last)) = normalize_range(unit_len, start, end) else {
            return Ok((None, Frame::Integer(-1)));
        };
        let (first_bit, last_bit) = match unit {
            BitUnit::Byte => (first * 8, last * 8 + 7),
            BitUnit::Bit => (first, last),
        };
        let position = match find_first_bit(bytes, bit == 1, first_bit, last_bit) {
            Some(position) => position,
            // Nothing left in the range. With no end given, Redis treats
            // the right side of the string as zeros, so a 0 is "found"
            // right past it.
            None if bit == 0 && end.is_none() => bytes.len() * 8,
            None => return Ok((None, Frame::Integer(-1))),
        };
        Ok((None, Frame::Integer(position as i64)))
    }

    /// Prepare BITOP: the operation name and every key's type are checked
    /// before replication so a bad request never enters the log; apply
    /// checks again and computes the result.
    pub(super) fn prepare_bitmap_op(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let Some(logic) = BitLogic::parse(&arguments[1]) else {
            return Err(syntax_error());
        };
        if logic == BitLogic::Not && arguments.len() != 4 {
            return Err(Error::protocol(
                "ERR BITOP NOT must be called with a single source key.",
            ));
        }
        // Only the type of the destination matters here; it may also be
        // one of the sources.
        self.string_bytes(&arguments[2])?;
        let mut width = 0;
        for source in &arguments[3..] {
            if let Some(bytes) = self.string_bytes(source)? {
                width = width.max(bytes.len());
            }
        }
        Ok((
            Some(Operation::BitmapOp {
                operation: arguments[1].clone(),
                dest: arguments[2].clone(),
                sources: arguments[3..].to_vec(),
            }),
            Frame::Integer(width as i64),
        ))
    }
}
