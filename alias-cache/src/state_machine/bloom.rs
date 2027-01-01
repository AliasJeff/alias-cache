//! Scalable Bloom filters: the layers, the hashing, and the commands on them.

use super::*;

/// Largest capacity one layer is sized for. A filter is allocated in
/// full up front, so the bound keeps one command from allocating without
/// limit.
pub(super) const MAX_BLOOM_CAPACITY: u64 = 1 << 30;
pub(super) const MAX_BLOOM_EXPANSION: u32 = 32_768;

/// The filter BF.ADD creates for a missing key: 100 items at one percent,
/// doubling.
pub(super) const DEFAULT_BLOOM_CAPACITY: u64 = 100;
pub(super) const DEFAULT_BLOOM_ERROR: f64 = 0.01;
pub(super) const DEFAULT_BLOOM_EXPANSION: u32 = 2;
/// Every layer after the first is sized for half the error rate of the
/// one before, so the whole chain keeps the requested rate.
pub(super) const BLOOM_TIGHTENING: f64 = 0.5;
/// Error rates above this are accepted but sized as this.
pub(super) const BLOOM_ERROR_CAP: f64 = 0.25;
/// RedisBloom's seed for the first of an item's two hash passes.
pub(super) const BLOOM_HASH_SEED: u64 = 0xc6a4_a793_5bd1_e995;
/// Bytes one BF.SCANDUMP call hands back at most.
pub(super) const BLOOM_DUMP_CHUNK: usize = 16 * 1024 * 1024;
/// What a layer's own fields count for in the memory counter, on top
/// of its bitmap.
pub(super) const BLOOM_LAYER_BYTES: u64 = 16;

pub(super) const BLOOM_CREATE_FAILED: &str = "ERR could not create filter";
pub(super) const BLOOM_INSERT_FAILED: &str = "ERR problem inserting into filter";
pub(super) const BLOOM_FULL: &str = "ERR non scaling filter is full";
pub(super) const BLOOM_BAD_DUMP: &str = "ERR received bad data";
pub(super) const BLOOM_BAD_OFFSET: &str = "ERR invalid offset - no link found";
pub(super) const BLOOM_BIG_CHUNK: &str = "ERR invalid chunk - Too big for current filter";
pub(super) const NOT_FOUND: &str = "ERR not found";

pub(super) type BloomResult<T> = std::result::Result<T, &'static str>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct BloomLayer {
    bitmap: Vec<u8>,
    /// Items the layer is sized for.
    capacity: u64,
    /// Items added to it.
    size: u64,
    /// False positive rate the layer is sized for.
    error: f64,
    /// Bits per item it was sized with.
    bits_per_item: f64,
    hashes: u32,
    /// Bits in the bitmap, a multiple of 64.
    bits: u64,
    /// The hash family the bitmap was filled with.
    hash: BloomHash,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub(super) enum BloomHash {
    /// RedisBloom's: two MurmurHash64A passes.
    #[default]
    Murmur,
    /// The FNV pair filters written before this layout used.
    Legacy,
}

// Floats are never NaN here (every rate is checked), so they compare by bits.
impl PartialEq for BloomLayer {
    fn eq(&self, other: &Self) -> bool {
        self.bitmap == other.bitmap
            && self.capacity == other.capacity
            && self.size == other.size
            && self.error.to_bits() == other.error.to_bits()
            && self.bits_per_item.to_bits() == other.bits_per_item.to_bits()
            && self.hashes == other.hashes
            && self.bits == other.bits
            && self.hash == other.hash
    }
}
impl Eq for BloomLayer {}

impl PartialEq for ScalableBloom {
    fn eq(&self, other: &Self) -> bool {
        self.layers == other.layers
            && self.items == other.items
            && self.growth == other.growth
            && self.non_scaling == other.non_scaling
    }
}
impl Eq for ScalableBloom {}

impl ScalableBloom {
    pub(super) fn new(
        capacity: u64,
        error_rate: f64,
        expansion: u32,
        non_scaling: bool,
    ) -> BloomResult<Self> {
        // EXPANSION 0 means NONSCALING, as in Redis.
        let non_scaling = non_scaling || expansion == 0;
        // A scalable filter halves the requested rate up front; the
        // layers after the first tighten further.
        let first_error = if non_scaling {
            error_rate
        } else {
            error_rate * BLOOM_TIGHTENING
        };
        let layer = BloomLayer::new(capacity, first_error)?;
        let mut layers = Vec::new();
        layers
            .try_reserve_exact(1)
            .map_err(|_| BLOOM_CREATE_FAILED)?;
        layers.push(layer);
        Ok(Self {
            layers,
            items: 0,
            growth: expansion,
            non_scaling,
        })
    }

    /// Whether the item may have been added. It never says no to one
    /// that was.
    pub(super) fn contains(&self, item: &[u8]) -> bool {
        self.layers.iter().rev().any(|layer| layer.contains(item))
    }

    /// Add an item: `true` when it was new, `false` when the filter
    /// already had it.
    pub(super) fn add(&mut self, item: &[u8]) -> BloomResult<bool> {
        // Every layer answers first: an item of an older layer must not
        // land in the newest one a second time.
        if self.contains(item) {
            return Ok(false);
        }
        if self.is_full() {
            let Some(capacity) = self.next_capacity() else {
                return Err(BLOOM_FULL);
            };
            let current = self.layers.last().expect("a filter has a layer");
            let error = current.error * BLOOM_TIGHTENING;
            if capacity == 0 || !error.is_finite() || error <= 0.0 {
                return Err(BLOOM_INSERT_FAILED);
            }
            let next = BloomLayer::new(capacity, error)?;
            self.layers
                .try_reserve(1)
                .map_err(|_| BLOOM_INSERT_FAILED)?;
            self.layers.push(next);
        }
        let layer = self.layers.last_mut().expect("a filter has a layer");
        let added = layer.insert(item);
        if added {
            layer.size += 1;
            self.items += 1;
        }
        Ok(added)
    }

    /// Whether the next new item opens a layer.
    pub(super) fn is_full(&self) -> bool {
        self.layers.iter().all(|layer| layer.size >= layer.capacity)
    }

    /// The capacity of the layer that would open next: `None` for a filter
    /// that cannot grow. A layer carried over from the older layout has no
    /// capacity of its own, so the first new layer starts at the default.
    pub(super) fn next_capacity(&self) -> Option<u64> {
        if self.non_scaling {
            return None;
        }
        let current = self.layers.last().expect("a filter has a layer");
        Some(if current.capacity == 0 {
            DEFAULT_BLOOM_CAPACITY
        } else {
            current
                .capacity
                .saturating_mul(u64::from(self.growth))
                .min(MAX_BLOOM_CAPACITY)
        })
    }

    /// Bytes the layers' bitmaps take.
    pub(super) fn bitmap_bytes(&self) -> usize {
        self.layers.iter().map(|layer| layer.bitmap.len()).sum()
    }

    /// Items every layer is sized for, together.
    pub(super) fn capacity(&self) -> u64 {
        self.layers
            .iter()
            .map(|layer| layer.capacity)
            .fold(0, u64::saturating_add)
    }

    /// The header BF.SCANDUMP starts with: the shape of the filter and
    /// one link per layer, in RedisBloom's layout.
    pub(super) fn dump_header(&self) -> Bytes {
        let mut out = Vec::with_capacity(20 + 53 * self.layers.len());
        out.extend_from_slice(&self.items.to_ne_bytes());
        out.extend_from_slice(&(self.layers.len() as u32).to_ne_bytes());
        // RedisBloom's option bits: no rounding, 64-bit words, and no
        // scaling when the filter cannot grow.
        let options = 1 | 4 | (u32::from(self.non_scaling) * 8);
        out.extend_from_slice(&options.to_ne_bytes());
        out.extend_from_slice(&self.growth.to_ne_bytes());
        for layer in &self.layers {
            out.extend_from_slice(&(layer.bitmap.len() as u64).to_ne_bytes());
            out.extend_from_slice(&layer.bits.to_ne_bytes());
            out.extend_from_slice(&layer.size.to_ne_bytes());
            out.extend_from_slice(&layer.error.to_ne_bytes());
            out.extend_from_slice(&layer.bits_per_item.to_ne_bytes());
            out.extend_from_slice(&layer.hashes.to_ne_bytes());
            out.extend_from_slice(&layer.capacity.to_ne_bytes());
            out.push(0);
        }
        Bytes::from(out)
    }

    /// Rebuild a filter from a BF.SCANDUMP header. The chunk offsets
    /// assume bitmaps laid out as 64-bit words, so that is required;
    /// the recorded byte count is not (RedisBloom counts struct
    /// overhead into it).
    ///
    /// The header is a client's word for how large the filter is and how
    /// much work a lookup does, so it may ask for no more than BF.RESERVE
    /// hands out: at most the hashes its error rate takes, and at most twice
    /// the bits (RedisBloom can round them up to a power of two). Nothing is
    /// allocated before `admit` has agreed to the size of all of it.
    pub(super) fn from_dump_header(
        data: &[u8],
        admit: impl FnOnce(u64) -> bool,
    ) -> BloomResult<Option<Self>> {
        const LINK: usize = 53;
        if data.len() < 20 {
            return Err(BLOOM_BAD_DUMP);
        }
        let items = u64::from_ne_bytes(data[0..8].try_into().expect("eight bytes"));
        let layer_count = u32::from_ne_bytes(data[8..12].try_into().expect("four bytes"));
        let options = u32::from_ne_bytes(data[12..16].try_into().expect("four bytes"));
        let growth = u32::from_ne_bytes(data[16..20].try_into().expect("four bytes"));
        let layer_count = layer_count as usize;
        if layer_count == 0 || data.len() != 20 + LINK * layer_count || options & 4 == 0 {
            return Err(BLOOM_BAD_DUMP);
        }
        let mut layers = Vec::new();
        layers
            .try_reserve_exact(layer_count)
            .map_err(|_| BLOOM_BAD_DUMP)?;
        let mut total = 0_u64;
        for link in data[20..].chunks_exact(LINK) {
            let read_u64 =
                |at: usize| u64::from_ne_bytes(link[at..at + 8].try_into().expect("eight bytes"));
            let read_f64 =
                |at: usize| f64::from_ne_bytes(link[at..at + 8].try_into().expect("eight bytes"));
            let bits = read_u64(8);
            let size = read_u64(16);
            let error = read_f64(24);
            let bits_per_item = read_f64(32);
            let hashes = u32::from_ne_bytes(link[40..44].try_into().expect("four bytes"));
            let capacity = read_u64(44);
            if bits == 0
                || bits % 64 != 0
                || hashes == 0
                || !error.is_finite()
                || error <= 0.0
                || error >= 1.0
                || !bits_per_item.is_finite()
                || bits_per_item <= 0.0
                || capacity > MAX_BLOOM_CAPACITY
                || hashes > bloom_shape(error).1
                || bits / 8 > BloomLayer::shape_bytes(capacity, error).saturating_mul(2)
            {
                return Err(BLOOM_BAD_DUMP);
            }
            total = total.saturating_add(bits / 8);
            layers.push(BloomLayer {
                bitmap: Vec::new(),
                capacity,
                size,
                error,
                bits_per_item,
                hashes,
                bits,
                hash: BloomHash::Murmur,
            });
        }
        if !admit(total) {
            return Ok(None);
        }
        for layer in &mut layers {
            let bytes = usize::try_from(layer.bits / 8).map_err(|_| BLOOM_BAD_DUMP)?;
            layer
                .bitmap
                .try_reserve_exact(bytes)
                .map_err(|_| BLOOM_BAD_DUMP)?;
            layer.bitmap.resize(bytes, 0);
        }
        Ok(Some(Self {
            layers,
            items,
            growth,
            non_scaling: options & 8 != 0,
        }))
    }

    /// One BF.SCANDUMP step: the header for iterator 0, then up to
    /// `BLOOM_DUMP_CHUNK` bytes of the bitmaps per call. An iterator of
    /// 0 with no data means the walk is over.
    pub(super) fn scan_dump(&self, iterator: i64) -> BloomResult<(i64, Bytes)> {
        if iterator == 0 {
            return Ok((1, self.dump_header()));
        }
        let Some(position) = iterator
            .checked_sub(1)
            .and_then(|position| usize::try_from(position).ok())
        else {
            return Ok((0, Bytes::new()));
        };
        let mut seek = 0_usize;
        for layer in &self.layers {
            // A layer filled with the older hash cannot round-trip
            // through a format every reader interprets the RedisBloom way.
            if layer.hash != BloomHash::Murmur {
                return Err(BLOOM_BAD_DUMP);
            }
            let Some(end) = seek.checked_add(layer.bitmap.len()) else {
                return Ok((0, Bytes::new()));
            };
            if position < end {
                let offset = position - seek;
                let stop = offset
                    .saturating_add(BLOOM_DUMP_CHUNK)
                    .min(layer.bitmap.len());
                let next = i64::try_from(seek + stop)
                    .ok()
                    .and_then(|next| next.checked_add(1));
                return match next {
                    Some(next) => Ok((next, Bytes::copy_from_slice(&layer.bitmap[offset..stop]))),
                    None => Ok((0, Bytes::new())),
                };
            }
            seek = end;
        }
        Ok((0, Bytes::new()))
    }

    /// Write one BF.LOADCHUNK chunk. `iterator` is the position right
    /// past the chunk.
    pub(super) fn load_dump_chunk(&mut self, iterator: i64, data: &[u8]) -> BloomResult<()> {
        let data_len = i64::try_from(data.len()).map_err(|_| BLOOM_BAD_DUMP)?;
        if iterator <= 0 || iterator < data_len {
            return Err(BLOOM_BAD_DUMP);
        }
        // The iterator sits one past the chunk, as SCANDUMP hands it back.
        let mut offset = usize::try_from(iterator - 1 - data_len).map_err(|_| BLOOM_BAD_OFFSET)?;
        for layer in &mut self.layers {
            let len = layer.bitmap.len();
            if offset < len {
                let end = offset
                    .checked_add(data.len())
                    .filter(|end| *end <= len)
                    .ok_or(BLOOM_BIG_CHUNK)?;
                layer.bitmap[offset..end].copy_from_slice(data);
                return Ok(());
            }
            offset -= len;
        }
        Err(BLOOM_BAD_OFFSET)
    }
}

impl BloomLayer {
    pub(super) fn new(capacity: u64, error: f64) -> BloomResult<Self> {
        if capacity == 0 || !error.is_finite() || error <= 0.0 || error >= 1.0 {
            return Err(BLOOM_CREATE_FAILED);
        }
        let (bits_per_item, hashes) = bloom_shape(error);
        let raw_bits = (capacity as f64 * bits_per_item) as u64;
        let words = raw_bits.max(1).div_ceil(64);
        let bytes = usize::try_from(words.saturating_mul(8)).map_err(|_| BLOOM_CREATE_FAILED)?;
        let mut bitmap = Vec::new();
        bitmap
            .try_reserve_exact(bytes)
            .map_err(|_| BLOOM_CREATE_FAILED)?;
        bitmap.resize(bytes, 0);
        Ok(Self {
            bits: (bytes * 8) as u64,
            bitmap,
            capacity,
            size: 0,
            error,
            bits_per_item,
            hashes,
            hash: BloomHash::Murmur,
        })
    }

    /// The bytes a layer of this shape takes, without allocating it.
    pub(super) fn shape_bytes(capacity: u64, error: f64) -> u64 {
        let (bits_per_item, _) = bloom_shape(error);
        ((capacity as f64 * bits_per_item) as u64)
            .max(1)
            .div_ceil(64)
            .saturating_mul(8)
    }

    pub(super) fn contains(&self, item: &[u8]) -> bool {
        self.positions(item)
            .all(|position| self.bit_is_set(position))
    }

    /// Set every bit of the item; `true` when any of them was still clear.
    pub(super) fn insert(&mut self, item: &[u8]) -> bool {
        let (a, b) = self.hash_pair(item);
        let mut changed = false;
        for probe in 0..u64::from(self.hashes) {
            let position = a.wrapping_add(probe.wrapping_mul(b)) % self.bits;
            let (byte, mask) = bloom_locate(self.hash, position);
            changed |= self.bitmap[byte] & mask == 0;
            self.bitmap[byte] |= mask;
        }
        changed
    }

    pub(super) fn bit_is_set(&self, position: u64) -> bool {
        let (byte, mask) = bloom_locate(self.hash, position);
        self.bitmap[byte] & mask != 0
    }

    /// The bits an item hashes to: `a + probe * b` modulo the bit count.
    pub(super) fn positions(&self, item: &[u8]) -> impl Iterator<Item = u64> + '_ {
        let (a, b) = self.hash_pair(item);
        (0..u64::from(self.hashes))
            .map(move |probe| a.wrapping_add(probe.wrapping_mul(b)) % self.bits)
    }

    /// The two hash values behind an item's bit positions.
    pub(super) fn hash_pair(&self, item: &[u8]) -> (u64, u64) {
        match self.hash {
            BloomHash::Murmur => {
                let a = murmur_hash64a(item, BLOOM_HASH_SEED);
                (a, murmur_hash64a(item, a))
            }
            BloomHash::Legacy => legacy_bloom_pair(item, self.bits),
        }
    }
}

/// The byte and mask of one bit. RedisBloom numbers bits from the least
/// significant one; the older layout counted from the top.
pub(super) fn bloom_locate(hash: BloomHash, position: u64) -> (usize, u8) {
    match hash {
        BloomHash::Murmur => ((position >> 3) as usize, 1 << (position & 7)),
        BloomHash::Legacy => ((position / 8) as usize, 0x80 >> (position % 8)),
    }
}

/// Bits per item and hash probes that give a layer its error rate.
pub(super) fn bloom_shape(error: f64) -> (f64, u32) {
    let ln2 = std::f64::consts::LN_2;
    let bits_per_item = -error.ln() / (ln2 * ln2);
    let hashes = (ln2 * bits_per_item).ceil();
    (
        bits_per_item,
        if hashes.is_finite() {
            hashes.clamp(1.0, u32::MAX as f64) as u32
        } else {
            1
        },
    )
}

/// The older layout's hash pair: two FNV-1a 64 passes with different
/// offsets, reduced to the bit count.
pub(super) fn legacy_bloom_pair(item: &[u8], bits: u64) -> (u64, u64) {
    let mut a: u64 = 0xcbf2_9ce4_8422_2325;
    let mut b: u64 = 0x6c62_272e_07bb_0142;
    for byte in item {
        a ^= u64::from(*byte);
        a = a.wrapping_mul(0x100_0000_01b3);
        b ^= u64::from(*byte);
        b = b.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    (a % bits, b % bits)
}

/// A filter in the older layout, carried over: its bitmap becomes a
/// full layer, so the next new item opens a layer sized the RedisBloom
/// way. Lookups keep using the hash the bits were set with.
pub(super) fn legacy_bloom(bits: Bytes, hash_count: u8, inserted: u64) -> ScalableBloom {
    // Nothing was ever set: any layer works.
    if bits.is_empty() {
        let mut bloom = ScalableBloom::new(
            DEFAULT_BLOOM_CAPACITY,
            DEFAULT_BLOOM_ERROR,
            DEFAULT_BLOOM_EXPANSION,
            false,
        )
        .expect("the default filter is always valid");
        bloom.items = inserted;
        return bloom;
    }
    ScalableBloom {
        layers: vec![BloomLayer {
            bits: bits.len() as u64 * 8,
            bitmap: bits.to_vec(),
            capacity: 0,
            size: 0,
            error: DEFAULT_BLOOM_ERROR,
            bits_per_item: 1.0,
            hashes: u32::from(hash_count.max(1)),
            hash: BloomHash::Legacy,
        }],
        items: inserted,
        growth: DEFAULT_BLOOM_EXPANSION,
        non_scaling: false,
    }
}

/// RedisBloom's hash: MurmurHash64A over little-endian words.
pub(super) fn murmur_hash64a(data: &[u8], seed: u64) -> u64 {
    const MULTIPLIER: u64 = 0xc6a4_a793_5bd1_e995;
    const ROTATE: u32 = 47;
    let mut hash = seed ^ (data.len() as u64).wrapping_mul(MULTIPLIER);
    let mut chunks = data.chunks_exact(8);
    for chunk in &mut chunks {
        let mut value =
            u64::from_le_bytes(chunk.try_into().expect("eight bytes")).wrapping_mul(MULTIPLIER);
        value ^= value >> ROTATE;
        value = value.wrapping_mul(MULTIPLIER);
        hash ^= value;
        hash = hash.wrapping_mul(MULTIPLIER);
    }
    let tail = chunks.remainder();
    if !tail.is_empty() {
        // The trailing bytes as one little-endian number.
        let mut value = 0_u64;
        for (index, byte) in tail.iter().enumerate() {
            value |= u64::from(*byte) << (8 * index);
        }
        hash ^= value;
        hash = hash.wrapping_mul(MULTIPLIER);
    }
    hash ^= hash >> ROTATE;
    hash = hash.wrapping_mul(MULTIPLIER);
    hash ^= hash >> ROTATE;
    hash
}

impl BloomSpec {
    pub(super) fn for_missing() -> Self {
        Self {
            error_rate: DEFAULT_BLOOM_ERROR.to_bits(),
            capacity: DEFAULT_BLOOM_CAPACITY,
            expansion: DEFAULT_BLOOM_EXPANSION,
            non_scaling: false,
        }
    }

    /// The options of BF.RESERVE after the key: the rate and capacity,
    /// then EXPANSION and NONSCALING in either order.
    pub(super) fn parse_reserve(options: &[Bytes]) -> Result<Self> {
        let rate =
            parse_bloom_rate(&options[0]).map_err(|()| Error::protocol("ERR bad error rate"))?;
        if rate <= 0.0 || rate >= 1.0 {
            return Err(Error::protocol(
                "ERR error rate must be in the range (0.000000, 1.000000)",
            ));
        }
        let mut spec = Self {
            // A rate above the ceiling is sized as the ceiling.
            error_rate: rate.min(BLOOM_ERROR_CAP).to_bits(),
            capacity: {
                let capacity = parse_bloom_capacity(&options[1], "ERR bad capacity")?;
                if capacity == 0 || capacity > MAX_BLOOM_CAPACITY {
                    return Err(Error::protocol(format!(
                        "ERR capacity must be in the range [1, {MAX_BLOOM_CAPACITY}]"
                    )));
                }
                capacity
            },
            expansion: DEFAULT_BLOOM_EXPANSION,
            non_scaling: false,
        };
        let mut expansion_given = false;
        let mut index = 2;
        while let Some(option) = options.get(index) {
            if option.eq_ignore_ascii_case(b"NONSCALING") {
                if spec.non_scaling {
                    return Err(syntax_error());
                }
                spec.non_scaling = true;
                index += 1;
            } else if option.eq_ignore_ascii_case(b"EXPANSION") {
                if expansion_given {
                    return Err(syntax_error());
                }
                let value = options
                    .get(index + 1)
                    .ok_or_else(|| Error::protocol("ERR no expansion"))?;
                let expansion = parse_bloom_expansion(value, "ERR bad expansion")?;
                if expansion > MAX_BLOOM_EXPANSION {
                    return Err(Error::protocol(
                        "ERR expansion must be in the range [0, 32768]",
                    ));
                }
                spec.expansion = expansion;
                expansion_given = true;
                index += 2;
            } else {
                return Err(syntax_error());
            }
        }
        // EXPANSION 0 means NONSCALING; a nonzero one contradicts it.
        if spec.expansion == 0 {
            spec.non_scaling = true;
        } else if spec.non_scaling && expansion_given {
            return Err(Error::protocol("ERR Nonscaling filters cannot expand"));
        }
        Ok(spec)
    }
}

/// A finite error rate, whatever its range; the callers check it.
pub(super) fn parse_bloom_rate(value: &Bytes) -> std::result::Result<f64, ()> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|text| text.parse::<f64>().ok())
        .filter(|rate| rate.is_finite())
        .ok_or(())
}

/// A capacity as the bloom commands take it: digits only, so that
/// `+1` and `01` are not one.
pub(super) fn parse_bloom_capacity(value: &Bytes, message: &'static str) -> Result<u64> {
    let bad = || Error::protocol(message);
    let text = std::str::from_utf8(value).map_err(|_| bad())?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad());
    }
    text.parse::<u64>().map_err(|_| bad())
}

/// An expansion factor as the bloom commands take it: digits only.
pub(super) fn parse_bloom_expansion(value: &Bytes, message: &'static str) -> Result<u32> {
    let bad = || Error::protocol(message);
    let text = std::str::from_utf8(value).map_err(|_| bad())?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad());
    }
    text.parse::<u32>().map_err(|_| bad())
}

/// The reply of a bloom lookup over a missing key: all zeros.
pub(super) fn empty_bloom_reply(value: i64, count: usize, many: bool) -> Frame {
    if many {
        Frame::Array(vec![Frame::Integer(value); count])
    } else {
        Frame::Integer(value)
    }
}

pub(super) fn oom_frame() -> Frame {
    Frame::error("OOM command not allowed when used memory > 'maxmemory'")
}

impl StateMachine {
    /// The filter behind a bloom key, for reading. `None` when the key is
    /// missing, `Err` for any other type. A filter in the older layout is
    /// carried over on the fly.
    pub(super) fn bloom(&self, key: &Bytes) -> Result<Option<std::borrow::Cow<'_, ScalableBloom>>> {
        match self.live_entry(key) {
            None => Ok(None),
            Some(entry) => match &entry.value {
                Value::ScalableBloom(bloom) => Ok(Some(std::borrow::Cow::Borrowed(bloom))),
                Value::BloomFilter {
                    bits,
                    hash_count,
                    inserted,
                } => Ok(Some(std::borrow::Cow::Owned(legacy_bloom(
                    bits.clone(),
                    *hash_count,
                    *inserted,
                )))),
                _ => Err(Error::protocol(WRONG_TYPE)),
            },
        }
    }

    /// A key's size as the memory counter sees it; 0 when it is missing.
    pub(super) fn live_size(&self, key: &Bytes) -> u64 {
        self.live_entry(key)
            .map_or(0, |entry| entry_size(key, entry))
    }

    /// Create a filter at a key that must be free. `Err` is the reply.
    pub(super) fn create_bloom(
        &mut self,
        key: &Bytes,
        capacity: u64,
        error_rate: f64,
        expansion: u32,
        non_scaling: bool,
    ) -> std::result::Result<Frame, Frame> {
        match self.live_entry(key).map(|entry| &entry.value) {
            None => {}
            Some(Value::ScalableBloom(_) | Value::BloomFilter { .. }) => {
                return Err(Frame::error("ERR item exists"));
            }
            Some(_) => return Err(wrong_type_frame()),
        }
        let first_error = if non_scaling || expansion == 0 {
            error_rate
        } else {
            error_rate * BLOOM_TIGHTENING
        };
        if self.exceeds_memory(BloomLayer::shape_bytes(capacity, first_error)) {
            return Err(oom_frame());
        }
        let bloom = ScalableBloom::new(capacity, error_rate, expansion, non_scaling)
            .map_err(Frame::error)?;
        self.insert_entry(
            key.clone(),
            Entry {
                value: Value::ScalableBloom(Box::new(bloom)),
                expire_at: None,
                version: 0,
            },
        );
        Ok(Frame::simple_string("OK"))
    }

    /// Bring a filter in the older layout up to the current one in
    /// place, memory counter included. `Err` is the reply for a key that
    /// holds something else.
    pub(super) fn upgrade_bloom(&mut self, key: &Bytes) -> std::result::Result<(), Frame> {
        let Some(entry) = self.live_entry_mut(key) else {
            return Ok(());
        };
        let carried = match &entry.value {
            Value::ScalableBloom(_) => return Ok(()),
            Value::BloomFilter {
                bits,
                hash_count,
                inserted,
            } => legacy_bloom(bits.clone(), *hash_count, *inserted),
            _ => return Err(wrong_type_frame()),
        };
        let before = entry_size(key, entry);
        entry.value = Value::ScalableBloom(Box::new(carried));
        let after = entry_size(key, entry);
        self.memory_bytes = self
            .memory_bytes
            .saturating_sub(before)
            .saturating_add(after);
        Ok(())
    }

    /// Add items to a filter, creating it from `create` when missing.
    pub(super) fn apply_bloom_add(
        &mut self,
        key: &Bytes,
        items: Vec<Bytes>,
        create: Option<BloomSpec>,
        single: bool,
    ) -> ApplyResult {
        if self.live_entry(key).is_none() {
            let Some(spec) = create else {
                return ApplyResult::Response(Frame::error(NOT_FOUND));
            };
            let spec = BloomSpec {
                non_scaling: spec.non_scaling || spec.expansion == 0,
                ..spec
            };
            match self.create_bloom(
                key,
                spec.capacity,
                f64::from_bits(spec.error_rate),
                spec.expansion,
                spec.non_scaling,
            ) {
                Ok(_) => {}
                Err(response) => return ApplyResult::Response(response),
            }
        }
        if let Err(response) = self.upgrade_bloom(key) {
            return ApplyResult::Response(response);
        }
        // Read before the entry is borrowed for the whole loop.
        let max_memory = self.max_memory;
        let memory_before = self.memory_bytes;
        let Some(entry) = self.live_entry_mut(key) else {
            unreachable!("the filter was created or borrowed above");
        };
        let size_before = entry_size(key, entry);
        let Value::ScalableBloom(bloom) = &mut entry.value else {
            unreachable!("upgrade_bloom leaves a scalable filter");
        };
        // What the layers opened along the way will add.
        let mut opening = 0_u64;
        let mut results = Vec::with_capacity(items.len());
        let mut failure = None;
        for item in &items {
            // The next layer is paid for before it is allocated.
            if let Some(capacity) = bloom.next_capacity().filter(|_| bloom.is_full()) {
                let last = bloom.layers.last().expect("a filter has a layer");
                let layer_bytes = BloomLayer::shape_bytes(capacity, last.error * BLOOM_TIGHTENING)
                    + BLOOM_LAYER_BYTES;
                let used = memory_before.saturating_add(opening);
                if max_memory.is_some_and(|limit| used.saturating_add(layer_bytes) > limit) {
                    failure = Some(oom_frame());
                    break;
                }
                opening = opening.saturating_add(layer_bytes);
            }
            match bloom.add(item) {
                Ok(added) => results.push(Frame::Integer(i64::from(added))),
                Err(message) => {
                    failure = Some(Frame::error(message));
                    break;
                }
            }
        }
        let size_after = entry_size(key, entry);
        entry.version = entry.version.wrapping_add(1);
        self.memory_bytes = memory_before
            .saturating_sub(size_before)
            .saturating_add(size_after);
        if let Some(failure) = failure {
            return ApplyResult::Response(failure);
        }
        ApplyResult::Response(if single {
            results[0].clone()
        } else {
            Frame::Array(results)
        })
    }

    /// BF.RESERVE key error_rate capacity [EXPANSION n] [NONSCALING]
    pub(super) fn execute_bloom_reserve(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let spec = BloomSpec::parse_reserve(&arguments[2..])?;
        if let Some(entry) = self.live_entry(&key) {
            return Err(Error::protocol(match entry.value {
                Value::ScalableBloom(_) | Value::BloomFilter { .. } => "ERR item exists",
                _ => WRONG_TYPE,
            }));
        }
        Ok((
            Some(Operation::BloomCreate { key, spec }),
            Frame::simple_string("OK"),
        ))
    }

    /// BF.ADD key item and BF.MADD key item [item ...]
    pub(super) fn prepare_bloom_add(
        &self,
        arguments: Vec<Bytes>,
        many: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        self.bloom(&key)?;
        let items = arguments[2..].to_vec();
        let added = Frame::Integer(1);
        let preview = if many {
            Frame::Array(vec![added; items.len()])
        } else {
            added
        };
        Ok((
            Some(Operation::BloomAddMany {
                key,
                items,
                create: Some(BloomSpec::for_missing()),
                single: !many,
            }),
            preview,
        ))
    }

    /// BF.INSERT key [CAPACITY n] [ERROR n] [EXPANSION n] [NONSCALING]
    ///           [NOCREATE] ITEMS item [item ...]
    pub(super) fn execute_bloom_insert(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let mut spec = BloomSpec::for_missing();
        let mut create = true;
        let mut index = 2;
        let items_at = loop {
            let Some(option) = arguments.get(index) else {
                return Err(Error::protocol(
                    "ERR wrong number of arguments for 'bf.insert' command",
                ));
            };
            if option.eq_ignore_ascii_case(b"ITEMS") {
                break index + 1;
            }
            if option.eq_ignore_ascii_case(b"NOCREATE") {
                create = false;
                index += 1;
                continue;
            }
            if option.eq_ignore_ascii_case(b"NONSCALING") {
                spec.non_scaling = true;
                index += 1;
                continue;
            }
            let value = arguments.get(index + 1).ok_or_else(|| {
                Error::protocol("ERR wrong number of arguments for 'bf.insert' command")
            })?;
            if option.eq_ignore_ascii_case(b"CAPACITY") {
                spec.capacity = parse_bloom_capacity(value, "ERR Bad capacity")?;
                if spec.capacity == 0 || spec.capacity > MAX_BLOOM_CAPACITY {
                    return Err(Error::protocol("ERR Bad capacity"));
                }
            } else if option.eq_ignore_ascii_case(b"ERROR") {
                let rate =
                    parse_bloom_rate(value).map_err(|()| Error::protocol("ERR Bad error rate"))?;
                if rate <= 0.0 || rate >= 1.0 {
                    return Err(Error::protocol("ERR Bad error rate"));
                }
                spec.error_rate = rate.min(BLOOM_ERROR_CAP).to_bits();
            } else if option.eq_ignore_ascii_case(b"EXPANSION") {
                spec.expansion = parse_bloom_expansion(value, "ERR Bad expansion")?;
                if spec.expansion > MAX_BLOOM_EXPANSION {
                    return Err(Error::protocol("ERR Bad expansion"));
                }
            } else {
                return Err(Error::protocol("ERR Unknown argument received"));
            }
            index += 2;
        };
        if items_at >= arguments.len() {
            return Err(Error::protocol(
                "ERR wrong number of arguments for 'bf.insert' command",
            ));
        }
        if !create && self.live_entry(&key).is_none() {
            return Err(Error::protocol(NOT_FOUND));
        }
        self.bloom(&key)?;
        let items = arguments[items_at..].to_vec();
        Ok((
            Some(Operation::BloomAddMany {
                key,
                items,
                create: create.then_some(spec),
                single: false,
            }),
            Frame::Array(vec![]),
        ))
    }

    pub(super) fn execute_bloom_exists(
        &self,
        arguments: Vec<Bytes>,
        many: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let Some(bloom) = self.bloom(&arguments[1])? else {
            return Ok((None, empty_bloom_reply(0, arguments.len() - 2, many)));
        };
        let found: Vec<Frame> = arguments[2..]
            .iter()
            .map(|item| Frame::Integer(i64::from(bloom.contains(item))))
            .collect();
        let response = if many {
            Frame::Array(found)
        } else {
            found[0].clone()
        };
        Ok((None, response))
    }

    /// BF.INFO key [CAPACITY|SIZE|FILTERS|ITEMS|EXPANSION]
    pub(super) fn execute_bloom_info(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        const INVALID: &str = "Invalid information value";
        let wanted = match arguments.get(2) {
            None => None,
            Some(value) if value.eq_ignore_ascii_case(b"CAPACITY") => Some(0),
            Some(value) if value.eq_ignore_ascii_case(b"SIZE") => Some(1),
            Some(value) if value.eq_ignore_ascii_case(b"FILTERS") => Some(2),
            Some(value) if value.eq_ignore_ascii_case(b"ITEMS") => Some(3),
            Some(value) if value.eq_ignore_ascii_case(b"EXPANSION") => Some(4),
            Some(_) => return Err(Error::protocol(INVALID)),
        };
        let Some(bloom) = self.bloom(&arguments[1])? else {
            return Err(Error::protocol(NOT_FOUND));
        };
        let size = (std::mem::size_of::<ScalableBloom>()
            + bloom.layers.len() * std::mem::size_of::<BloomLayer>()
            + bloom.bitmap_bytes()) as i64;
        let mut fields = vec![
            (
                Frame::simple_string("Capacity"),
                Frame::Integer(bloom.capacity() as i64),
            ),
            (Frame::simple_string("Size"), Frame::Integer(size)),
            (
                Frame::simple_string("Number of filters"),
                Frame::Integer(bloom.layers.len() as i64),
            ),
            (
                Frame::simple_string("Number of items inserted"),
                Frame::Integer(bloom.items as i64),
            ),
            (
                Frame::simple_string("Expansion rate"),
                match bloom.non_scaling {
                    true => Frame::Null,
                    false => Frame::Integer(i64::from(bloom.growth)),
                },
            ),
        ];
        Ok((
            None,
            match wanted {
                None => Frame::Map(fields),
                // Asked for one field, a RESP2 client gets the value alone
                // and a RESP3 one a map with the one entry.
                Some(wanted) => Frame::MapWithResp2 {
                    pairs: vec![fields.swap_remove(wanted)],
                    resp2: Resp2MapEncoding::Values,
                },
            },
        ))
    }

    /// BF.CARD key
    pub(super) fn execute_bloom_card(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let items = self
            .bloom(&arguments[1])?
            .map_or(0, |bloom| bloom.items.min(i64::MAX as u64) as i64);
        Ok((None, Frame::Integer(items)))
    }

    /// BF.SCANDUMP key iterator
    pub(super) fn execute_bloom_scandump(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let iterator = parse_canonical_i64(&arguments[2], "ERR Second argument must be numeric")?;
        let Some(bloom) = self.bloom(&arguments[1])? else {
            return Err(Error::protocol(NOT_FOUND));
        };
        match bloom.scan_dump(iterator) {
            Ok((iterator, data)) => Ok((
                None,
                Frame::Array(vec![Frame::Integer(iterator), Frame::BulkString(data)]),
            )),
            Err(message) => Err(Error::protocol(message)),
        }
    }

    /// BF.LOADCHUNK key iterator data
    pub(super) fn prepare_bloom_load_chunk(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let iterator = parse_canonical_i64(&arguments[2], "ERR Second argument must be numeric")?;
        // Only the header chunk can bring a filter into being.
        if self.live_entry(&arguments[1]).is_none() && iterator != 1 {
            return Err(Error::protocol(NOT_FOUND));
        }
        self.bloom(&arguments[1])?;
        Ok((
            Some(Operation::BloomLoadChunk {
                key: arguments[1].clone(),
                iterator,
                data: arguments[3].clone(),
            }),
            Frame::simple_string("OK"),
        ))
    }

    /// The bytes of a string key: `None` when it is missing or expired,
    /// `Err` for a key holding any other type.
    pub(super) fn string_bytes(&self, key: &Bytes) -> Result<Option<&[u8]>> {
        match self.values.get(key) {
            Some(entry) if !self.is_expired(entry) => match &entry.value {
                Value::String(bytes) => Ok(Some(bytes)),
                _ => Err(Error::protocol(WRONG_TYPE)),
            },
            _ => Ok(None),
        }
    }

    /// Whether a key is missing (or expired) or holds a string: what a
    /// bitmap command may write to.
    pub(super) fn holds_bytes_or_nothing(&self, key: &Bytes) -> bool {
        match self.values.get(key) {
            Some(entry) => {
                entry.expired_at(self.visible_now()) || matches!(entry.value, Value::String(_))
            }
            None => true,
        }
    }
}
