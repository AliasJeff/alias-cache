use std::fmt;

use bytes::{Buf, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Frame {
    SimpleString(Bytes),
    Error(Bytes),
    Integer(i64),
    BulkString(Bytes),
    Null,
    Array(Vec<Frame>),
    Boolean(bool),
    Double(f64),
    Map(Vec<(Frame, Frame)>),
    Set(Vec<Frame>),
    Push(Vec<Frame>),
    BigNumber(Bytes),
    VerbatimString {
        format: Bytes,
        data: Bytes,
    },
    BulkError(Bytes),
    Attribute {
        attributes: Vec<(Frame, Frame)>,
        value: Box<Frame>,
    },
    /// A null array (`*-1` on RESP2): an aborted EXEC, where a null bulk
    /// string would be the wrong type. Kept last: frames ride in raft
    /// replies and snapshots as bincode variant indices.
    NullArray,
    /// A map for a RESP3 client that a RESP2 one reads another way: XREAD
    /// answers an array of `[name, entries]` pairs, and `BF.INFO key FIELD`
    /// the one value asked for. Last for the same reason as `NullArray`.
    MapWithResp2 {
        pairs: Vec<(Frame, Frame)>,
        resp2: Resp2MapEncoding,
    },
    /// Several replies written one after another where there is room for
    /// one: the confirmations of a pub/sub command queued in a MULTI, each
    /// its own array on the wire as Redis writes it. Never read back, and
    /// last for the same reason as the rest.
    Replies(Vec<Frame>),
}

/// What a map with another RESP2 shape than the flat key-value list comes
/// to on RESP2.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Resp2MapEncoding {
    /// An array of `[key, value]` arrays.
    Pairs,
    /// An array of the values alone.
    Values,
}

impl PartialEq for Frame {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::SimpleString(left), Self::SimpleString(right))
            | (Self::Error(left), Self::Error(right))
            | (Self::BulkString(left), Self::BulkString(right))
            | (Self::BigNumber(left), Self::BigNumber(right))
            | (Self::BulkError(left), Self::BulkError(right)) => left == right,
            (Self::Integer(left), Self::Integer(right)) => left == right,
            (Self::Null, Self::Null) | (Self::NullArray, Self::NullArray) => true,
            (Self::Boolean(left), Self::Boolean(right)) => left == right,
            (Self::Double(left), Self::Double(right)) => left.to_bits() == right.to_bits(),
            (Self::Array(left), Self::Array(right))
            | (Self::Set(left), Self::Set(right))
            | (Self::Push(left), Self::Push(right))
            | (Self::Replies(left), Self::Replies(right)) => left == right,
            (Self::Map(left), Self::Map(right)) => left == right,
            (
                Self::MapWithResp2 {
                    pairs: left,
                    resp2: left_as,
                },
                Self::MapWithResp2 {
                    pairs: right,
                    resp2: right_as,
                },
            ) => left == right && left_as == right_as,
            (
                Self::VerbatimString {
                    format: left_format,
                    data: left_data,
                },
                Self::VerbatimString {
                    format: right_format,
                    data: right_data,
                },
            ) => left_format == right_format && left_data == right_data,
            (
                Self::Attribute {
                    attributes: left_attributes,
                    value: left_value,
                },
                Self::Attribute {
                    attributes: right_attributes,
                    value: right_value,
                },
            ) => left_attributes == right_attributes && left_value == right_value,
            _ => false,
        }
    }
}

impl Eq for Frame {}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RespVersion {
    #[default]
    Resp2,
    Resp3,
}

impl Frame {
    pub fn simple_string(value: impl Into<Bytes>) -> Self {
        Self::SimpleString(value.into())
    }

    pub fn error(value: impl Into<Bytes>) -> Self {
        Self::Error(value.into())
    }

    pub fn bulk_string(value: impl Into<Bytes>) -> Self {
        Self::BulkString(value.into())
    }

    pub fn encode(&self, output: &mut BytesMut) -> Result<()> {
        self.encode_for(RespVersion::Resp2, output)
    }

    pub fn encode_for(&self, version: RespVersion, output: &mut BytesMut) -> Result<()> {
        match self {
            Self::SimpleString(value) => {
                // The SET reply is the single hottest frame in the write
                // path; one constant-slice extend replaces the three-part
                // line encode (and its CR/LF scan).
                if value.as_ref() == b"OK" {
                    output.extend_from_slice(b"+OK\r\n");
                    return Ok(());
                }
                encode_line(b'+', value, output)
            }
            Self::Error(value) => encode_line(b'-', value, output),
            Self::Integer(value) => {
                output.extend_from_slice(b":");
                output.extend_from_slice(value.to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                Ok(())
            }
            Self::BulkString(value) => {
                output.extend_from_slice(b"$");
                output.extend_from_slice(value.len().to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                output.extend_from_slice(value);
                output.extend_from_slice(b"\r\n");
                Ok(())
            }
            Self::Null => {
                if version == RespVersion::Resp3 {
                    output.extend_from_slice(b"_\r\n");
                } else {
                    output.extend_from_slice(b"$-1\r\n");
                }
                Ok(())
            }
            Self::NullArray => {
                if version == RespVersion::Resp3 {
                    output.extend_from_slice(b"_\r\n");
                } else {
                    output.extend_from_slice(b"*-1\r\n");
                }
                Ok(())
            }
            Self::Boolean(value) => {
                if version == RespVersion::Resp3 {
                    output.extend_from_slice(if *value { b"#t\r\n" } else { b"#f\r\n" });
                } else {
                    output.extend_from_slice(if *value { b":1\r\n" } else { b":0\r\n" });
                }
                Ok(())
            }
            Self::Double(value) => {
                let value = format_double(*value);
                if version == RespVersion::Resp3 {
                    encode_line(b',', value.as_bytes(), output)
                } else {
                    Frame::BulkString(Bytes::from(value)).encode_for(version, output)
                }
            }
            Self::BigNumber(value) => {
                if version == RespVersion::Resp3 {
                    encode_line(b'(', value, output)
                } else {
                    Frame::BulkString(value.clone()).encode_for(version, output)
                }
            }
            Self::VerbatimString { format, data } => {
                if version == RespVersion::Resp3 {
                    // The `txt:` prefix is part of the RESP3 verbatim
                    // encoding only; RESP2 clients get the bare text.
                    output.extend_from_slice(b"=");
                    let length = format.len() + 1 + data.len();
                    output.extend_from_slice(length.to_string().as_bytes());
                    output.extend_from_slice(b"\r\n");
                    output.extend_from_slice(format);
                    output.extend_from_slice(b":");
                    output.extend_from_slice(data);
                    output.extend_from_slice(b"\r\n");
                    Ok(())
                } else {
                    Frame::BulkString(data.clone()).encode_for(version, output)
                }
            }
            Self::BulkError(value) => {
                if version == RespVersion::Resp3 {
                    output.extend_from_slice(b"!");
                    output.extend_from_slice(value.len().to_string().as_bytes());
                    output.extend_from_slice(b"\r\n");
                    output.extend_from_slice(value);
                    output.extend_from_slice(b"\r\n");
                    Ok(())
                } else {
                    encode_line(b'-', value, output)
                }
            }
            Self::Map(values) => {
                if version == RespVersion::Resp3 {
                    output.extend_from_slice(b"%");
                    output.extend_from_slice(values.len().to_string().as_bytes());
                    output.extend_from_slice(b"\r\n");
                } else {
                    output.extend_from_slice(b"*");
                    output.extend_from_slice((values.len() * 2).to_string().as_bytes());
                    output.extend_from_slice(b"\r\n");
                }
                for (key, value) in values {
                    key.encode_for(version, output)?;
                    value.encode_for(version, output)?;
                }
                Ok(())
            }
            Self::Set(values) => {
                output.extend_from_slice(if version == RespVersion::Resp3 {
                    b"~"
                } else {
                    b"*"
                });
                output.extend_from_slice(values.len().to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                for value in values {
                    value.encode_for(version, output)?;
                }
                Ok(())
            }
            Self::MapWithResp2 {
                pairs,
                resp2: read_as,
            } => {
                if version == RespVersion::Resp3 {
                    output.extend_from_slice(b"%");
                    output.extend_from_slice(pairs.len().to_string().as_bytes());
                    output.extend_from_slice(b"\r\n");
                    for (key, value) in pairs {
                        key.encode_for(version, output)?;
                        value.encode_for(version, output)?;
                    }
                    return Ok(());
                }
                output.extend_from_slice(b"*");
                output.extend_from_slice(pairs.len().to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                for (key, value) in pairs {
                    if *read_as == Resp2MapEncoding::Pairs {
                        output.extend_from_slice(b"*2\r\n");
                        key.encode_for(version, output)?;
                    }
                    value.encode_for(version, output)?;
                }
                Ok(())
            }
            Self::Push(values) => {
                output.extend_from_slice(if version == RespVersion::Resp3 {
                    b">"
                } else {
                    b"*"
                });
                output.extend_from_slice(values.len().to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                for value in values {
                    value.encode_for(version, output)?;
                }
                Ok(())
            }
            Self::Attribute { attributes, value } => {
                if version == RespVersion::Resp3 {
                    output.extend_from_slice(b"|");
                    output.extend_from_slice(attributes.len().to_string().as_bytes());
                    output.extend_from_slice(b"\r\n");
                    for (key, value) in attributes {
                        key.encode_for(version, output)?;
                        value.encode_for(version, output)?;
                    }
                }
                value.encode_for(version, output)
            }
            Self::Array(values) => {
                output.extend_from_slice(b"*");
                output.extend_from_slice(values.len().to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                for value in values {
                    value.encode_for(version, output)?;
                }
                Ok(())
            }
            Self::Replies(replies) => {
                for reply in replies {
                    reply.encode_for(version, output)?;
                }
                Ok(())
            }
        }
    }
}

/// A double the way Redis prints one: `%.17g` with the trailing zeros
/// gone, so `0.1` reads back `0.10000000000000001`, a whole `1e16` stays
/// `10000000000000000`, and the exponent form keeps its sign and two digits.
pub fn format_double(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-inf".to_string()
        } else {
            "inf".to_string()
        };
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        };
    }
    let sign = if value.is_sign_negative() { "-" } else { "" };
    // Seventeen significant digits, as `1.0000000000000000e20`.
    let scientific = format!("{:.16e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').expect("{:e} writes an exponent");
    let digits = mantissa.replace('.', "");
    let exponent: i32 = exponent.parse().expect("{:e} writes an integer exponent");
    let text = if !(-4..17).contains(&exponent) {
        let kept = digits.trim_end_matches('0');
        let mantissa = match kept.len() {
            1 => kept.to_string(),
            _ => format!("{}.{}", &kept[..1], &kept[1..]),
        };
        format!(
            "{mantissa}e{}{:02}",
            if exponent < 0 { '-' } else { '+' },
            exponent.unsigned_abs()
        )
    } else if exponent >= 0 {
        let split = exponent as usize + 1;
        match digits[split..].trim_end_matches('0') {
            "" => digits[..split].to_string(),
            fraction => format!("{}.{}", &digits[..split], fraction),
        }
    } else {
        let zeros = exponent.unsigned_abs() as usize - 1;
        format!("0.{}{}", "0".repeat(zeros), digits.trim_end_matches('0'))
    };
    format!("{sign}{text}")
}

fn encode_line(prefix: u8, value: &[u8], output: &mut BytesMut) -> Result<()> {
    if value.contains(&b'\r') || value.contains(&b'\n') {
        return Err(Error::protocol("simple string contains CR or LF"));
    }
    output.extend_from_slice(&[prefix]);
    output.extend_from_slice(value);
    output.extend_from_slice(b"\r\n");
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtocolLimits {
    pub max_frame_size: usize,
    pub max_array_len: usize,
    pub max_nesting_depth: usize,
    pub max_pipeline_len: usize,
}

impl Default for ProtocolLimits {
    fn default() -> Self {
        Self {
            max_frame_size: 512 * 1024 * 1024,
            max_array_len: 1_024,
            max_nesting_depth: 32,
            max_pipeline_len: 1_024,
        }
    }
}

#[derive(Debug)]
pub struct Decoder {
    buffer: BytesMut,
    limits: ProtocolLimits,
}

impl Decoder {
    pub fn new(limits: ProtocolLimits) -> Self {
        Self {
            buffer: BytesMut::new(),
            limits,
        }
    }

    pub fn push(&mut self, input: &[u8]) -> Result<Vec<Frame>> {
        if self.buffer.len().saturating_add(input.len()) > self.limits.max_frame_size {
            return Err(Error::protocol("frame exceeds configured limit"));
        }
        self.buffer.extend_from_slice(input);

        // The pipeline limit bounds the commands decoded from one read, not
        // the connection lifetime total: a long-lived session can stream any
        // number of commands as long as each segment stays bounded.
        let mut segment_frames = 0;
        let mut frames = Vec::new();
        loop {
            let mut cursor = 0;
            let Some(frame) =
                parse_frame(&self.buffer, &mut cursor, 0, self.limits, self.buffer.len())?
            else {
                break;
            };
            self.buffer.advance(cursor);
            // Empty arrays only come from blank inline lines, which Redis
            // answers with silence; `*0` is equally a no-op.
            if frame == Frame::Array(vec![]) {
                continue;
            }
            segment_frames += 1;
            if segment_frames > self.limits.max_pipeline_len {
                return Err(Error::protocol("pipeline exceeds configured limit"));
            }
            frames.push(frame);
        }
        Ok(frames)
    }
}

fn parse_frame(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
    limits: ProtocolLimits,
    frame_start: usize,
) -> Result<Option<Frame>> {
    if depth > limits.max_nesting_depth {
        return Err(Error::protocol("nested array exceeds configured limit"));
    }
    let Some(&kind) = input.get(*cursor) else {
        return Ok(None);
    };
    *cursor += 1;

    match kind {
        b'+' => parse_line(input, cursor, frame_start)
            .map(|value| value.map(|value| Frame::SimpleString(Bytes::copy_from_slice(value)))),
        b'-' => parse_line(input, cursor, frame_start)
            .map(|value| value.map(|value| Frame::Error(Bytes::copy_from_slice(value)))),
        b':' => {
            let Some(line) = parse_line(input, cursor, frame_start)? else {
                return Ok(None);
            };
            let value = parse_i64(line)?;
            Ok(Some(Frame::Integer(value)))
        }
        b'$' => parse_bulk_string(input, cursor, frame_start),
        b'*' => parse_array(input, cursor, depth, limits, frame_start),
        b'_' => parse_null(input, cursor, frame_start),
        b'#' => parse_boolean(input, cursor, frame_start),
        b',' => parse_double(input, cursor, frame_start),
        b'(' => parse_line(input, cursor, frame_start)
            .map(|value| value.map(|value| Frame::BigNumber(Bytes::copy_from_slice(value)))),
        b'!' => parse_bulk_error(input, cursor, frame_start),
        b'=' => parse_verbatim(input, cursor, frame_start),
        b'%' => parse_map(input, cursor, depth, limits, frame_start),
        b'~' => parse_set(input, cursor, depth, limits, frame_start),
        b'>' => parse_push(input, cursor, depth, limits, frame_start),
        b'|' => parse_attribute(input, cursor, depth, limits, frame_start),
        _ => {
            // Inline commands ( RESP2 spec ): a bare line whose arguments are
            // split on whitespace. The first byte was already consumed, so
            // step the cursor back before parsing the whole line. A missing
            // terminator means the command is incomplete, not invalid.
            *cursor -= 1;
            let Some(arguments) = parse_inline(input, cursor)? else {
                return Ok(None);
            };
            Ok(Some(Frame::Array(
                arguments
                    .into_iter()
                    .map(|argument| Frame::BulkString(Bytes::copy_from_slice(argument)))
                    .collect(),
            )))
        }
    }
}

fn parse_line<'a>(
    input: &'a [u8],
    cursor: &mut usize,
    frame_start: usize,
) -> Result<Option<&'a [u8]>> {
    let Some(relative_end) = input[*cursor..].windows(2).position(|pair| pair == b"\r\n") else {
        *cursor = frame_start;
        return Ok(None);
    };
    let end = *cursor + relative_end;
    let value = &input[*cursor..end];
    *cursor = end + 2;
    Ok(Some(value))
}

/// Parse an inline command: one CRLF-terminated line split on whitespace.
///
/// Empty lines are skipped by returning an empty argument list, matching
/// Redis's treatment of blank inline input. Returns `None` when the line is
/// not yet terminated.
fn parse_inline<'a>(input: &'a [u8], cursor: &mut usize) -> Result<Option<Vec<&'a [u8]>>> {
    let remaining = &input[*cursor..];
    let Some(line_end) = remaining.iter().position(|byte| *byte == b'\n') else {
        return Ok(None);
    };
    let line = &remaining[..line_end];
    let line = if line.ends_with(b"\r") {
        &line[..line.len() - 1]
    } else {
        line
    };
    *cursor += line_end + 1;
    let arguments = line
        .split(|byte| *byte == b' ' || *byte == b'\t')
        .filter(|argument| !argument.is_empty())
        .collect();
    Ok(Some(arguments))
}

fn parse_bulk_string(
    input: &[u8],
    cursor: &mut usize,
    frame_start: usize,
) -> Result<Option<Frame>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    let length = parse_i64(line)?;
    if length == -1 {
        return Ok(Some(Frame::Null));
    }
    if length < -1 {
        return Err(Error::protocol("bulk string length is invalid"));
    }
    let length = usize::try_from(length)
        .map_err(|_| Error::protocol("bulk string length does not fit usize"))?;
    let end = cursor
        .checked_add(length)
        .and_then(|value| value.checked_add(2))
        .ok_or_else(|| Error::protocol("bulk string length overflows"))?;
    if input.len() < end {
        *cursor = frame_start;
        return Ok(None);
    }
    if &input[*cursor + length..end] != b"\r\n" {
        return Err(Error::protocol("bulk string is missing CRLF"));
    }
    let value = Bytes::copy_from_slice(&input[*cursor..*cursor + length]);
    *cursor = end;
    Ok(Some(Frame::BulkString(value)))
}

fn parse_null(input: &[u8], cursor: &mut usize, frame_start: usize) -> Result<Option<Frame>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    if !line.is_empty() {
        return Err(Error::protocol("RESP3 null frame must be empty"));
    }
    Ok(Some(Frame::Null))
}

fn parse_boolean(input: &[u8], cursor: &mut usize, frame_start: usize) -> Result<Option<Frame>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    match line {
        b"t" => Ok(Some(Frame::Boolean(true))),
        b"f" => Ok(Some(Frame::Boolean(false))),
        _ => Err(Error::protocol("RESP3 boolean must be t or f")),
    }
}

fn parse_double(input: &[u8], cursor: &mut usize, frame_start: usize) -> Result<Option<Frame>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    let value = std::str::from_utf8(line)
        .map_err(|_| Error::protocol("RESP3 double contains invalid UTF-8"))?
        .parse::<f64>()
        .map_err(|_| Error::protocol("RESP3 double is invalid"))?;
    Ok(Some(Frame::Double(value)))
}

fn parse_bulk_error(input: &[u8], cursor: &mut usize, frame_start: usize) -> Result<Option<Frame>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    let length = parse_i64(line)?;
    if length < 0 {
        return Err(Error::protocol("bulk error length is invalid"));
    }
    let length = usize::try_from(length)
        .map_err(|_| Error::protocol("bulk error length does not fit usize"))?;
    let end = cursor
        .checked_add(length)
        .and_then(|value| value.checked_add(2))
        .ok_or_else(|| Error::protocol("bulk error length overflows"))?;
    if input.len() < end {
        *cursor = frame_start;
        return Ok(None);
    }
    if &input[*cursor + length..end] != b"\r\n" {
        return Err(Error::protocol("bulk error is missing CRLF"));
    }
    let value = Bytes::copy_from_slice(&input[*cursor..*cursor + length]);
    *cursor = end;
    Ok(Some(Frame::BulkError(value)))
}

fn parse_verbatim(input: &[u8], cursor: &mut usize, frame_start: usize) -> Result<Option<Frame>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    let length = parse_i64(line)?;
    if length < 4 {
        return Err(Error::protocol("verbatim string is too short"));
    }
    let length = usize::try_from(length)
        .map_err(|_| Error::protocol("verbatim string length does not fit usize"))?;
    let end = cursor
        .checked_add(length)
        .and_then(|value| value.checked_add(2))
        .ok_or_else(|| Error::protocol("verbatim string length overflows"))?;
    if input.len() < end {
        *cursor = frame_start;
        return Ok(None);
    }
    if &input[*cursor + length..end] != b"\r\n" {
        return Err(Error::protocol("verbatim string is missing CRLF"));
    }
    let value = &input[*cursor..*cursor + length];
    if value.get(3) != Some(&b':') {
        return Err(Error::protocol(
            "verbatim string is missing format separator",
        ));
    }
    let frame = Frame::VerbatimString {
        format: Bytes::copy_from_slice(&value[..3]),
        data: Bytes::copy_from_slice(&value[4..]),
    };
    *cursor = end;
    Ok(Some(frame))
}

fn parse_map(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
    limits: ProtocolLimits,
    frame_start: usize,
) -> Result<Option<Frame>> {
    let length = parse_aggregate_length(input, cursor, frame_start, "map")?;
    let Some(length) = length else {
        return Ok(Some(Frame::Null));
    };
    if length > limits.max_array_len {
        return Err(Error::protocol("map exceeds configured element limit"));
    }
    let mut values = Vec::with_capacity(length);
    for _ in 0..length {
        let Some(key) = parse_frame(input, cursor, depth + 1, limits, frame_start)? else {
            *cursor = frame_start;
            return Ok(None);
        };
        let Some(value) = parse_frame(input, cursor, depth + 1, limits, frame_start)? else {
            *cursor = frame_start;
            return Ok(None);
        };
        values.push((key, value));
    }
    Ok(Some(Frame::Map(values)))
}

fn parse_set(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
    limits: ProtocolLimits,
    frame_start: usize,
) -> Result<Option<Frame>> {
    parse_sequence(input, cursor, depth, limits, frame_start, b'~', "set")
}

fn parse_push(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
    limits: ProtocolLimits,
    frame_start: usize,
) -> Result<Option<Frame>> {
    parse_sequence(input, cursor, depth, limits, frame_start, b'>', "push")
}

fn parse_sequence(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
    limits: ProtocolLimits,
    frame_start: usize,
    kind: u8,
    name: &str,
) -> Result<Option<Frame>> {
    let length = parse_aggregate_length(input, cursor, frame_start, name)?;
    let Some(length) = length else {
        return Ok(Some(Frame::Null));
    };
    if length > limits.max_array_len {
        return Err(Error::protocol(format!(
            "{name} exceeds configured element limit"
        )));
    }
    let mut values = Vec::with_capacity(length);
    for _ in 0..length {
        let Some(value) = parse_frame(input, cursor, depth + 1, limits, frame_start)? else {
            *cursor = frame_start;
            return Ok(None);
        };
        values.push(value);
    }
    Ok(Some(if kind == b'~' {
        Frame::Set(values)
    } else {
        Frame::Push(values)
    }))
}

fn parse_attribute(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
    limits: ProtocolLimits,
    frame_start: usize,
) -> Result<Option<Frame>> {
    let length = parse_aggregate_length(input, cursor, frame_start, "attribute")?;
    let Some(length) = length else {
        return Err(Error::protocol("RESP3 attribute cannot be null"));
    };
    if length > limits.max_array_len {
        return Err(Error::protocol(
            "attribute exceeds configured element limit",
        ));
    }
    let mut attributes = Vec::with_capacity(length);
    for _ in 0..length {
        let Some(key) = parse_frame(input, cursor, depth + 1, limits, frame_start)? else {
            *cursor = frame_start;
            return Ok(None);
        };
        let Some(value) = parse_frame(input, cursor, depth + 1, limits, frame_start)? else {
            *cursor = frame_start;
            return Ok(None);
        };
        attributes.push((key, value));
    }
    let Some(value) = parse_frame(input, cursor, depth + 1, limits, frame_start)? else {
        *cursor = frame_start;
        return Ok(None);
    };
    Ok(Some(Frame::Attribute {
        attributes,
        value: Box::new(value),
    }))
}

fn parse_aggregate_length(
    input: &[u8],
    cursor: &mut usize,
    frame_start: usize,
    name: &str,
) -> Result<Option<usize>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    let length = parse_i64(line)?;
    if length == -1 {
        return Ok(None);
    }
    if length < -1 {
        return Err(Error::protocol(format!("{name} length is invalid")));
    }
    usize::try_from(length)
        .map(Some)
        .map_err(|_| Error::protocol(format!("{name} length does not fit usize")))
}

fn parse_array(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
    limits: ProtocolLimits,
    frame_start: usize,
) -> Result<Option<Frame>> {
    let Some(line) = parse_line(input, cursor, frame_start)? else {
        return Ok(None);
    };
    let length = parse_i64(line)?;
    if length == -1 {
        return Ok(Some(Frame::Null));
    }
    if length < 0 {
        return Err(Error::protocol("array length is invalid"));
    }
    let length =
        usize::try_from(length).map_err(|_| Error::protocol("array length does not fit usize"))?;
    if length > limits.max_array_len {
        return Err(Error::protocol("array exceeds configured element limit"));
    }

    let mut values = Vec::with_capacity(length);
    for _ in 0..length {
        let Some(value) = parse_frame(input, cursor, depth + 1, limits, frame_start)? else {
            *cursor = frame_start;
            return Ok(None);
        };
        values.push(value);
    }
    Ok(Some(Frame::Array(values)))
}

fn parse_i64(value: &[u8]) -> Result<i64> {
    let value = std::str::from_utf8(value)
        .map_err(|_| Error::protocol("integer contains invalid UTF-8"))?;
    value
        .parse()
        .map_err(|_| Error::protocol("integer is invalid or overflows"))
}

impl fmt::Display for Frame {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SimpleString(value) => write!(formatter, "+{}", String::from_utf8_lossy(value)),
            Self::Error(value) => write!(formatter, "-{}", String::from_utf8_lossy(value)),
            Self::Integer(value) => write!(formatter, ":{value}"),
            Self::BulkString(value) => write!(formatter, "${} bytes", value.len()),
            Self::Null => formatter.write_str("$-1"),
            Self::NullArray => formatter.write_str("*-1"),
            Self::Boolean(value) => write!(formatter, "#{value}"),
            Self::Double(value) => write!(formatter, ",{value}"),
            Self::Map(values) => write!(formatter, "%{} pairs", values.len()),
            Self::MapWithResp2 { pairs, .. } => write!(formatter, "%{} pairs", pairs.len()),
            Self::Set(values) => write!(formatter, "~{} elements", values.len()),
            Self::Push(values) => write!(formatter, ">{} elements", values.len()),
            Self::Replies(replies) => write!(formatter, "{} replies in a row", replies.len()),
            Self::BigNumber(value) => write!(formatter, "({} bytes)", value.len()),
            Self::VerbatimString { format, data } => {
                write!(
                    formatter,
                    "={}:{} bytes",
                    String::from_utf8_lossy(format),
                    data.len()
                )
            }
            Self::BulkError(value) => write!(formatter, "!{} bytes", value.len()),
            Self::Attribute { attributes, value } => {
                write!(formatter, "|{} attrs {value}", attributes.len())
            }
            Self::Array(values) => write!(formatter, "*{} elements", values.len()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Request {
    Command(Vec<Bytes>),
}

impl Request {
    /// Name of the leading command byte string, or empty for a bare array.
    pub fn command_name(&self) -> &[u8] {
        match self {
            Self::Command(arguments) => arguments
                .first()
                .map(|argument| argument.as_ref())
                .unwrap_or_default(),
        }
    }
}

/// Error codes that pass through to the wire as written. Anything else
/// is an unclassed message and gets the generic `ERR` code.
const ERROR_CODES: &[&str] = &[
    "ERR",
    "WRONGTYPE",
    "NOAUTH",
    "WRONGPASS",
    "NOSCRIPT",
    "EXECABORT",
    "OOM",
    "MOVED",
    "ASK",
    "BUSYGROUP",
    "NOPERM",
    "LOADING",
    "READONLY",
    "NOGOODANNOY",
    "INDEXOUTOFRANGE",
    "NOTBUSY",
];

/// An integer the way Redis reads one: an optional minus, then digits, no
/// leading zero and nothing else. `03` and `+3` are strings.
pub fn integer(value: &[u8]) -> Option<i64> {
    let digits = value.strip_prefix(b"-").unwrap_or(value);
    if digits.is_empty()
        || !digits.iter().all(u8::is_ascii_digit)
        || (digits.len() > 1 && digits[0] == b'0')
    {
        return None;
    }
    let magnitude = std::str::from_utf8(digits).ok()?.parse::<u64>().ok()?;
    if digits.len() < value.len() {
        i64::try_from(-(magnitude as i128)).ok()
    } else {
        i64::try_from(magnitude).ok()
    }
}

/// Build a client error reply from a message, adding `ERR` unless the
/// message already carries an error code.
pub fn error_frame(message: impl std::fmt::Display) -> Frame {
    let message = message.to_string();
    let coded = message
        .split_once(' ')
        .is_some_and(|(code, _)| ERROR_CODES.contains(&code));
    if coded {
        Frame::error(message)
    } else {
        Frame::error(format!("ERR {message}"))
    }
}

pub fn command_from_frame(frame: Frame) -> Result<Request> {
    let Frame::Array(values) = frame else {
        return Err(Error::protocol("command must be a RESP array"));
    };
    if values.is_empty() {
        return Err(Error::protocol("command array must not be empty"));
    }
    let mut arguments = Vec::with_capacity(values.len());
    for value in values {
        let Frame::BulkString(value) = value else {
            return Err(Error::protocol("command arguments must be bulk strings"));
        };
        arguments.push(value);
    }
    if arguments.first().is_some_and(|name| name.contains(&0)) {
        // Reserved for peer-internal commands that travel through the same
        // request channel; a client connection can never name one.
        return Err(Error::protocol("ERR unknown command"));
    }
    // Command names are case-insensitive in Redis; normalize once here so
    // every table lookup and router downstream can compare exactly.
    if let Some(name) = arguments.first_mut()
        && name.iter().any(u8::is_ascii_lowercase)
    {
        *name = Bytes::from(name.to_ascii_uppercase());
    }
    Ok(Request::Command(arguments))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(input: &[u8]) -> Result<Vec<Frame>> {
        Decoder::new(ProtocolLimits::default()).push(input)
    }

    #[test]
    fn doubles_print_the_way_redis_prints_them() {
        // Every line is what `ZSCORE` answers for that number.
        let cases: &[(f64, &str)] = &[
            (0.0, "0"),
            (-0.0, "-0"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
            (1.0, "1"),
            (-1.0, "-1"),
            (100.0, "100"),
            (2.5, "2.5"),
            (123.456, "123.456"),
            (0.1, "0.10000000000000001"),
            (0.3, "0.29999999999999999"),
            (0.7, "0.69999999999999996"),
            (1.1, "1.1000000000000001"),
            (2.1, "2.1000000000000001"),
            (99.99, "99.989999999999995"),
            (0.000123456789, "0.000123456789"),
            (0.0001, "0.0001"),
            (0.00001, "1.0000000000000001e-05"),
            (1e-7, "9.9999999999999995e-08"),
            (123456789012345.6, "123456789012345.59"),
            (1e15, "1000000000000000"),
            (1e16, "10000000000000000"),
            (1e17, "1e+17"),
            (123456789012345678.0, "1.2345678901234568e+17"),
            (6.02e23, "6.02e+23"),
            (1e20, "1e+20"),
            (1e308, "1e+308"),
            (f64::MAX, "1.7976931348623157e+308"),
            (5e-324, "4.9406564584124654e-324"),
            (-9223372036854775808.0, "-9.2233720368547758e+18"),
        ];
        for (value, printed) in cases {
            assert_eq!(format_double(*value), *printed, "{value:e}");
            // What comes back still reads as the same number.
            assert_eq!(
                printed.parse::<f64>().unwrap().to_bits(),
                value.to_bits(),
                "{printed}"
            );
        }
        assert_eq!(format_double(f64::NAN), "nan");
    }

    #[test]
    fn error_replies_carry_exactly_one_code() {
        assert_eq!(
            error_frame("WRONGTYPE Operation against a key holding the wrong kind of value"),
            Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
        );
        assert_eq!(
            error_frame("OOM command not allowed when used memory > 'maxmemory'"),
            Frame::error("OOM command not allowed when used memory > 'maxmemory'")
        );
        // Uppercase words that are not error codes still get the generic one.
        assert_eq!(
            error_frame("SET expiration options are invalid"),
            Frame::error("ERR SET expiration options are invalid")
        );
        assert_eq!(
            error_frame("ERR wrong number of arguments for 'set' command"),
            Frame::error("ERR wrong number of arguments for 'set' command")
        );
    }

    #[test]
    fn command_names_are_normalized_to_uppercase() {
        for (spelled, expected) in [("hgetall", "HGETALL"), ("GeT", "GET"), ("SET", "SET")] {
            let input = format!("*2\r\n${}\r\n{}\r\n$1\r\nk\r\n", spelled.len(), spelled);
            let frames = decode(input.as_bytes()).unwrap();
            assert_eq!(
                command_from_frame(frames.into_iter().next().unwrap()).unwrap(),
                Request::Command(vec![
                    Bytes::copy_from_slice(expected.as_bytes()),
                    Bytes::from_static(b"k"),
                ]),
                "{spelled}"
            );
        }
    }

    #[test]
    fn verbatim_strings_lose_their_prefix_on_resp2() {
        let frame = Frame::VerbatimString {
            format: Bytes::from_static(b"txt"),
            data: Bytes::from_static(b"# Health\n"),
        };
        let mut resp2 = BytesMut::new();
        frame.encode_for(RespVersion::Resp2, &mut resp2).unwrap();
        assert_eq!(resp2, b"$9\r\n# Health\n\r\n".as_slice());
        let mut resp3 = BytesMut::new();
        frame.encode_for(RespVersion::Resp3, &mut resp3).unwrap();
        assert_eq!(resp3, b"=13\r\ntxt:# Health\n\r\n".as_slice());
    }

    #[test]
    fn decodes_command() {
        let frames = decode(b"*2\r\n$4\r\nPING\r\n$4\r\npong\r\n").unwrap();
        assert_eq!(
            command_from_frame(frames.into_iter().next().unwrap()).unwrap(),
            Request::Command(vec![
                Bytes::from_static(b"PING"),
                Bytes::from_static(b"pong")
            ])
        );
    }

    #[test]
    fn decodes_partial_and_pipelined_frames() {
        let mut decoder = Decoder::new(ProtocolLimits::default());
        assert!(decoder.push(b"+O").unwrap().is_empty());
        assert_eq!(
            decoder.push(b"K\r\n:42\r\n").unwrap(),
            vec![
                Frame::SimpleString(Bytes::from_static(b"OK")),
                Frame::Integer(42)
            ]
        );
    }

    #[test]
    fn decodes_inline_commands_with_redis_whitespace_rules() {
        let mut decoder = Decoder::new(ProtocolLimits::default());
        // redis-benchmark opens with inline PING.
        assert_eq!(
            decoder.push(b"PING\r\n").unwrap(),
            vec![Frame::Array(vec![Frame::bulk_string("PING")])]
        );
        // Multiple inline commands in one segment; blank and whitespace-only
        // lines are silently skipped, matching Redis.
        let decoded = decoder
            .push(b"SET key value\r\n\r\n   \r\nGET  key \r\n")
            .unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(
            decoded[0],
            Frame::Array(vec![
                Frame::bulk_string("SET"),
                Frame::bulk_string("key"),
                Frame::bulk_string("value")
            ])
        );
        assert_eq!(
            decoded[1],
            Frame::Array(vec![Frame::bulk_string("GET"), Frame::bulk_string("key")])
        );
        // Inline split across segments lands as one complete command.
        let mut split = Decoder::new(ProtocolLimits::default());
        assert!(split.push(b"SET k").unwrap().is_empty());
        assert_eq!(
            split.push(b" v\r\n").unwrap().len(),
            1,
            "the tail segment completes the inline command"
        );
    }

    #[test]
    fn pipeline_limit_bounds_one_segment_not_the_connection() {
        let limits = ProtocolLimits {
            max_pipeline_len: 8,
            ..Default::default()
        };
        let mut decoder = Decoder::new(limits);
        let one_ping = b"*1\r\n$4\r\nPING\r\n".as_slice();

        // A single segment above the limit is rejected outright.
        let burst = one_ping.repeat(9);
        assert!(decoder.push(&burst).is_err());

        // A long-lived connection may stream unbounded segments.
        let mut decoded = 0;
        for _ in 0..64 {
            decoded += decoder.push(one_ping).unwrap().len();
        }
        assert_eq!(decoded, 64);
    }

    #[test]
    fn decodes_binary_safe_bulk_string() {
        assert_eq!(
            decode(b"$3\r\n\x00\xff\x01\r\n").unwrap(),
            vec![Frame::BulkString(Bytes::from_static(b"\x00\xff\x01"))]
        );
    }

    #[test]
    fn decodes_null_bulk_string_and_array() {
        assert_eq!(
            decode(b"$-1\r\n*-1\r\n").unwrap(),
            vec![Frame::Null, Frame::Null]
        );
    }

    #[test]
    fn rejects_invalid_bulk_string_terminator() {
        let mut decoder = Decoder::new(ProtocolLimits::default());
        assert!(decoder.push(b"$3\r\nabc\n").unwrap().is_empty());
        assert!(decoder.push(b"X").is_err());
    }

    #[test]
    fn rejects_nested_arrays_over_limit() {
        let limits = ProtocolLimits {
            max_nesting_depth: 1,
            ..ProtocolLimits::default()
        };
        let mut decoder = Decoder::new(limits);
        assert!(decoder.push(b"*1\r\n*1\r\n:1\r\n").is_err());
    }

    #[test]
    fn encodes_frames() {
        let frame = Frame::Array(vec![
            Frame::bulk_string(Bytes::from_static(b"PING")),
            Frame::Null,
        ]);
        let mut output = BytesMut::new();
        frame.encode(&mut output).unwrap();
        assert_eq!(&output[..], b"*2\r\n$4\r\nPING\r\n$-1\r\n");
    }

    #[test]
    fn parses_and_encodes_resp3_types() {
        let input = b"%2\r\n+key\r\n#t\r\n+set\r\n~2\r\n:1\r\n,2.5\r\n";
        let frames = Decoder::new(ProtocolLimits::default()).push(input).unwrap();
        assert_eq!(
            frames,
            vec![Frame::Map(vec![
                (
                    Frame::SimpleString(Bytes::from_static(b"key")),
                    Frame::Boolean(true),
                ),
                (
                    Frame::SimpleString(Bytes::from_static(b"set")),
                    Frame::Set(vec![Frame::Integer(1), Frame::Double(2.5)]),
                ),
            ])]
        );
        let mut output = BytesMut::new();
        frames[0]
            .encode_for(RespVersion::Resp3, &mut output)
            .unwrap();
        assert_eq!(&output[..], input);
    }

    #[test]
    fn downgrades_resp3_types_to_resp2() {
        let frame = Frame::Map(vec![
            (Frame::bulk_string("ok"), Frame::Boolean(true)),
            (Frame::bulk_string("value"), Frame::Double(2.5)),
        ]);
        let mut output = BytesMut::new();
        frame.encode_for(RespVersion::Resp2, &mut output).unwrap();
        assert_eq!(
            &output[..],
            b"*4\r\n$2\r\nok\r\n:1\r\n$5\r\nvalue\r\n$3\r\n2.5\r\n"
        );
    }

    // Random input with a seed, so a failure repeats. The same properties
    // a fuzzer goes for: whatever the bytes, the decoder only ever answers
    // with frames or an error; a command reads back the same however its
    // bytes are split; and a prefix of valid bytes is never more than the
    // commands it holds whole.

    /// A command as a client sends it: an array of bulk strings, any bytes.
    fn random_command(rng: &mut fastrand::Rng, longest: usize) -> Frame {
        let arguments = (0..rng.usize(1..8))
            .map(|_| {
                let length = rng.usize(0..longest);
                let value: Vec<u8> = (0..length).map(|_| rng.u8(..)).collect();
                Frame::BulkString(value.into())
            })
            .collect();
        Frame::Array(arguments)
    }

    fn encoded(frames: &[Frame]) -> Vec<u8> {
        let mut wire = BytesMut::new();
        for frame in frames {
            frame.encode(&mut wire).unwrap();
        }
        wire.to_vec()
    }

    /// What a decoder makes of `wire` when it arrives in random pieces,
    /// none longer than seven bytes.
    fn read_in_pieces(wire: &[u8], rng: &mut fastrand::Rng) -> Vec<Frame> {
        let mut decoder = Decoder::new(ProtocolLimits::default());
        let mut frames = Vec::new();
        let mut fed = 0;
        while fed < wire.len() {
            let take = rng.usize(1..=7).min(wire.len() - fed);
            frames.extend(decoder.push(&wire[fed..fed + take]).unwrap());
            fed += take;
        }
        frames
    }

    #[test]
    fn random_commands_read_back_the_same_however_their_bytes_arrive() {
        let mut rng = fastrand::Rng::with_seed(0x5eed);
        for _ in 0..3_000 {
            let commands: Vec<Frame> = (0..rng.usize(1..=4))
                .map(|_| random_command(&mut rng, 300))
                .collect();
            assert_eq!(read_in_pieces(&encoded(&commands), &mut rng), commands);
        }
    }

    #[test]
    fn a_prefix_of_commands_holds_whole_commands_and_nothing_else() {
        let mut rng = fastrand::Rng::with_seed(0xfed);
        for _ in 0..400 {
            let commands: Vec<Frame> = (0..rng.usize(1..=3))
                .map(|_| random_command(&mut rng, 40))
                .collect();
            let wire = encoded(&commands);
            let mut ends = Vec::new();
            for command in &commands {
                ends.push(
                    ends.last().copied().unwrap_or(0)
                        + encoded(std::slice::from_ref(command)).len(),
                );
            }
            for prefix in 0..=wire.len() {
                let whole = ends.iter().filter(|end| **end <= prefix).count();
                let decoded = Decoder::new(ProtocolLimits::default())
                    .push(&wire[..prefix])
                    .unwrap_or_else(|error| panic!("a valid prefix is refused: {error}"));
                assert_eq!(decoded, commands[..whole], "the first {prefix} bytes");
            }
        }
    }

    #[test]
    fn arbitrary_bytes_only_ever_get_an_error() {
        let mut rng = fastrand::Rng::with_seed(0xbad5eed);
        let small = ProtocolLimits {
            max_frame_size: 4_096,
            max_array_len: 16,
            max_nesting_depth: 4,
            max_pipeline_len: 4,
        };
        for round in 0..30_000 {
            let limits = if round % 2 == 0 {
                ProtocolLimits::default()
            } else {
                small
            };
            let mut bytes: Vec<u8> = (0..rng.usize(0..600)).map(|_| rng.u8(..)).collect();
            if rng.bool() {
                // A real command with a few of its bytes changed, dropped or
                // added: the shape a bug in a client or on the wire makes.
                bytes = encoded(&[random_command(&mut rng, 30)]);
                for _ in 0..rng.usize(0..=3) {
                    if bytes.is_empty() {
                        break;
                    }
                    let at = rng.usize(0..bytes.len());
                    match rng.u8(0..3) {
                        0 => bytes[at] = rng.u8(..),
                        1 => {
                            bytes.remove(at);
                        }
                        _ => bytes.insert(at, rng.u8(..)),
                    }
                }
                if rng.bool() {
                    bytes.truncate(rng.usize(0..=bytes.len()));
                }
            }
            // An error is an answer. A panic, a hang or a frame past the
            // limits is not.
            if let Ok(frames) = Decoder::new(limits).push(&bytes) {
                assert!(frames.len() <= limits.max_pipeline_len);
            }
        }
    }
}
