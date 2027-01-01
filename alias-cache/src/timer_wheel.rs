//! Hierarchical timing wheel for key-expiry discovery.
//!
//! A TTL'd key is inserted once at O(1) into one of 8×256 buckets chosen
//! by how far in the future it expires; the wheel ticks forward, jumping
//! over idle stretches and cascading higher-level buckets down as their
//! spans roll over, and fires each due key exactly once. Asking whether
//! anything is due opens only the buckets that can hold a timer at or
//! before now, so it costs time in what falls due around now, never in how
//! many timers the wheel holds — no full-keyspace scan. A sweep looks at a
//! bounded number of timers and the next one carries on from where it
//! stopped.
//!
//! A key's timer may be early, never late. Moving a deadline out, which is
//! what every renewed session, lease and cache entry does, leaves the timer
//! where it is: when it fires it asks for the deadline as it is by then, and
//! goes back in for that. So a key renewed a thousand times a second holds
//! one timer and not a thousand. Only moving a deadline in arms another, and
//! the one it replaces is dropped when a sweep reaches it.

const WHEEL_LEVELS: usize = 8;
const WHEEL_BITS: usize = 8;
const WHEEL_SIZE: usize = 1 << WHEEL_BITS;
const WHEEL_MASK: u64 = (WHEEL_SIZE as u64) - 1;
/// After this many ticks with nothing in them the clock jumps to the next
/// tick that has a timer waiting: an idle hour is not walked through one
/// millisecond at a time.
const IDLE_TICKS_BEFORE_JUMPING: u32 = 32;

use bytes::Bytes;
use std::collections::HashMap;
use std::mem;

#[derive(Debug, Clone)]
struct TimerEntry {
    key: Bytes,
    expire_at: u64,
}

#[derive(Debug, Clone)]
pub struct TimerWheel {
    /// The wheel's own clock: the last instant fully processed. It trails
    /// the state machine's logical clock and catches up on advance/sweep.
    current: u64,
    wheels: Vec<Vec<Vec<TimerEntry>>>,
    /// Timers that arrived already due, waiting for the next sweep. They
    /// wait apart from the buckets on purpose: the level-0 bucket of the
    /// clock's own slot is also where the timers of that slot's next turn
    /// land once they have come down a level, and a sweep that went through
    /// that bucket as if it were this list would keep handing those timers
    /// up and down without end.
    parked: Vec<TimerEntry>,
    /// When the timer that counts goes off, for every key that has one. Any
    /// other timer of the key's was replaced and is stale.
    armed: HashMap<Bytes, u64>,
    /// Timers held, live and stale alike.
    timers: usize,
}

impl Default for TimerWheel {
    fn default() -> Self {
        Self::new(0)
    }
}

impl TimerWheel {
    pub fn new(now: u64) -> Self {
        let mut wheels = Vec::with_capacity(WHEEL_LEVELS);
        for _ in 0..WHEEL_LEVELS {
            let mut level = Vec::with_capacity(WHEEL_SIZE);
            for _ in 0..WHEEL_SIZE {
                level.push(Vec::new());
            }
            wheels.push(level);
        }
        Self {
            current: now,
            wheels,
            parked: Vec::new(),
            armed: HashMap::new(),
            timers: 0,
        }
    }

    /// Re-arm the wheel after recovery: rebuild from scratch at the
    /// recovered logical clock.
    pub fn reset(&mut self, now: u64) {
        *self = Self::new(now);
    }

    /// Timers held, live and stale alike.
    pub fn len(&self) -> usize {
        self.timers
    }

    /// Whether the wheel holds no timer at all.
    pub fn is_empty(&self) -> bool {
        self.timers == 0
    }

    /// Arm a timer as of the wheel's own clock.
    pub fn insert(&mut self, key: Bytes, expire_at: u64) {
        self.insert_at(self.current, key, expire_at);
    }

    /// See that a timer goes off for `key` no later than `expire_at`, when
    /// the time is `now`. One that goes off earlier will do.
    ///
    /// A wheel that holds nothing takes the time it is told: it has no
    /// timers to walk past, so it loses nothing by jumping its clock there.
    /// A node that has just started has the clock at zero while the time is
    /// far ahead of it, and a timer armed from zero goes in at the top of
    /// the wheel, from where the clock has to carry it down a level at a
    /// time before it can fire.
    pub fn insert_at(&mut self, now: u64, key: Bytes, expire_at: u64) {
        if self.timers == 0 {
            self.current = self.current.max(now);
        }
        match self.armed.get_mut(&key) {
            Some(armed) if *armed <= expire_at => return,
            Some(armed) => *armed = expire_at,
            None => {
                self.armed.insert(key.clone(), expire_at);
            }
        }
        self.place(self.current, TimerEntry { key, expire_at });
        self.timers += 1;
    }

    /// Put a timer where it belongs when the clock reads `clock`: one that
    /// is due already waits with the others that are, one that is not goes
    /// into the bucket of its deadline.
    fn place(&mut self, clock: u64, item: TimerEntry) {
        if item.expire_at <= clock {
            self.parked.push(item);
            return;
        }
        let level = Self::level_for_delta(item.expire_at - clock);
        let slot = Self::slot_for(item.expire_at, level);
        self.wheels[level][slot].push(item);
    }

    /// Whether the wheel holds a timer at or before `now`. A peek: does not
    /// advance the wheel or fire anything.
    ///
    /// Early and stale timers count on purpose. Nothing but a sweep moves
    /// or drops one, and a sweep is only asked for when this says yes. Left
    /// out here, they were found and looked past again once a second, for
    /// as long as the keyspace lived.
    pub fn needs_sweep(&self, now: u64) -> bool {
        self.parked.iter().any(|item| item.expire_at <= now)
            || self.any_at_or_before(now, |item| item.expire_at <= now)
    }

    /// Run `matches` over the timers that can expire at or before `now`, and
    /// stop at the first hit.
    ///
    /// Such a timer expires between the wheel's own clock and `now`: at level
    /// 0 that puts it in the bucket of its own tick, above that in the
    /// bucket of the window its tick lies in. So only the buckets of the
    /// ticks and windows between those two times are opened, and what
    /// expires further out is never looked at.
    fn any_at_or_before(&self, now: u64, mut matches: impl FnMut(&TimerEntry) -> bool) -> bool {
        let (early, late) = if now < self.current {
            (now, self.current)
        } else {
            (self.current, now)
        };
        for level in 0..WHEEL_LEVELS {
            let shift = level * WHEEL_BITS;
            let first = early >> shift;
            let last = late >> shift;
            if last - first >= WHEEL_SIZE as u64 - 1 {
                // Every window of the level is in the stretch.
                if self.wheels[level]
                    .iter()
                    .any(|bucket| bucket.iter().any(&mut matches))
                {
                    return true;
                }
            } else {
                for window in first..=last {
                    let bucket = &self.wheels[level][(window & WHEEL_MASK) as usize];
                    if bucket.iter().any(&mut matches) {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Advance the clock to `now` and settle every timer due by then.
    /// `deadline` says when a key expires as things stand (`None`: it does
    /// not, or is gone); a key whose deadline has come goes to `on_due`,
    /// which performs the unlink.
    ///
    /// At most `budget` timers are looked at. A sweep runs inside apply,
    /// where every read and write waits for it, so a mass expiry is taken in
    /// slices rather than all at once. Returns false when the budget ran out:
    /// the clock then stopped short of `now`, and the next call picks up from
    /// the same tick.
    pub fn advance_to<F, G>(
        &mut self,
        now: u64,
        budget: usize,
        mut deadline: F,
        mut on_due: G,
    ) -> bool
    where
        F: FnMut(&Bytes) -> Option<u64>,
        G: FnMut(Bytes, u64),
    {
        let mut left = budget;
        // A timer that arrived already due waits apart from the buckets.
        // Take those first, even when the clock does not move.
        let mut parked = mem::take(&mut self.parked);
        let parked_done = self.empty_list(
            &mut parked,
            self.current,
            &mut left,
            &mut deadline,
            &mut on_due,
        );
        self.parked = parked;
        if !parked_done {
            return false;
        }
        let mut idle = 0;
        while self.current < now {
            let tick = self.current + 1;
            let before = left;
            for level in 1..WHEEL_LEVELS {
                if tick & Self::lower_mask(level) != 0 {
                    break;
                }
                // A higher-level bucket's span rolled over: cascade it down
                // so timers land where their remaining span belongs.
                let slot = Self::slot_for(tick, level);
                if !self.empty_bucket(level, slot, tick, &mut left, &mut deadline, &mut on_due) {
                    return false;
                }
            }
            let slot = Self::slot_for(tick, 0);
            if !self.empty_bucket(0, slot, tick, &mut left, &mut deadline, &mut on_due) {
                return false;
            }
            self.current = tick;
            if left != before {
                idle = 0;
                continue;
            }
            idle += 1;
            if idle == IDLE_TICKS_BEFORE_JUMPING {
                self.current = self
                    .next_work(tick)
                    .map_or(now, |next| next.saturating_sub(1))
                    .min(now);
                idle = 0;
            }
        }
        true
    }

    /// Empty one bucket, settling each of its timers against `clock`.
    /// Returns false when the budget ran out while timers were still inside.
    ///
    /// The bucket is lifted out for it: a timer put back into the same
    /// bucket on the way (one for a later turn of it) then waits with the
    /// rest, instead of being picked up again at once.
    fn empty_bucket<F, G>(
        &mut self,
        level: usize,
        slot: usize,
        clock: u64,
        left: &mut usize,
        deadline: &mut F,
        on_due: &mut G,
    ) -> bool
    where
        F: FnMut(&Bytes) -> Option<u64>,
        G: FnMut(Bytes, u64),
    {
        let mut lifted = mem::take(&mut self.wheels[level][slot]);
        let empty = self.empty_list(&mut lifted, clock, left, deadline, on_due);
        self.wheels[level][slot].extend(lifted);
        empty
    }

    /// Settle the timers of a list against `clock`, at most `*left` of them.
    /// Returns false when the budget ran out while timers were still inside.
    fn empty_list<F, G>(
        &mut self,
        list: &mut Vec<TimerEntry>,
        clock: u64,
        left: &mut usize,
        deadline: &mut F,
        on_due: &mut G,
    ) -> bool
    where
        F: FnMut(&Bytes) -> Option<u64>,
        G: FnMut(Bytes, u64),
    {
        while let Some(item) = list.pop() {
            if *left == 0 {
                list.push(item);
                return false;
            }
            *left -= 1;
            self.settle(clock, item, deadline, on_due);
        }
        true
    }

    /// Deal with one timer taken out of a bucket while the clock reads
    /// `clock`. One that is not due goes back where it belongs now, and one
    /// that was replaced is dropped. One that is due fires if its key is
    /// too, and goes back in for a key whose deadline has moved out.
    fn settle<F, G>(&mut self, clock: u64, mut item: TimerEntry, deadline: &mut F, on_due: &mut G)
    where
        F: FnMut(&Bytes) -> Option<u64>,
        G: FnMut(Bytes, u64),
    {
        if self.armed.get(&item.key) != Some(&item.expire_at) {
            self.timers -= 1;
            return;
        }
        if item.expire_at <= clock {
            match deadline(&item.key) {
                Some(later) if later > clock => {
                    self.armed.insert(item.key.clone(), later);
                    item.expire_at = later;
                }
                due => {
                    self.armed.remove(&item.key);
                    self.timers -= 1;
                    if let Some(due) = due {
                        on_due(item.key, due);
                    }
                    return;
                }
            }
        }
        self.place(clock, item);
    }

    /// The first tick after `after` that has work in it: one whose level-0
    /// bucket holds a timer, or one that rolls over a higher-level bucket
    /// that does. `None` when there is nothing left to wait for.
    fn next_work(&self, after: u64) -> Option<u64> {
        let mut next: Option<u64> = None;
        let mut consider =
            |tick: u64| next = Some(next.map_or(tick, |earliest| earliest.min(tick)));
        let window = after >> WHEEL_BITS;
        for slot in 0..WHEEL_SIZE as u64 {
            if self.wheels[0][slot as usize].is_empty() {
                continue;
            }
            let windows = if slot > (after & WHEEL_MASK) {
                window
            } else {
                window + 1
            };
            if let Some(tick) = windows.checked_mul(WHEEL_SIZE as u64) {
                consider(tick | slot);
            }
        }
        for level in 1..WHEEL_LEVELS {
            let shift = level * WHEEL_BITS;
            for step in 0..WHEEL_SIZE as u64 {
                let window = (after >> shift) + 1 + step;
                if !self.wheels[level][(window & WHEEL_MASK) as usize].is_empty() {
                    if let Some(tick) = window.checked_mul(1 << shift) {
                        consider(tick);
                    }
                    break;
                }
            }
        }
        next
    }

    fn level_for_delta(delta: u64) -> usize {
        let mut level = 0;
        let mut span = WHEEL_SIZE as u64;
        while level + 1 < WHEEL_LEVELS && delta >= span {
            level += 1;
            span <<= WHEEL_BITS;
        }
        level
    }

    fn lower_mask(level: usize) -> u64 {
        (1u64 << (level * WHEEL_BITS)) - 1
    }

    fn slot_for(at: u64, level: usize) -> usize {
        ((at >> (level * WHEEL_BITS)) & WHEEL_MASK) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn wheel(now: u64) -> TimerWheel {
        TimerWheel::new(now)
    }

    /// Every key is due: for the tests that ask which timers go off, and
    /// not why.
    fn due(_: &Bytes) -> Option<u64> {
        Some(0)
    }

    /// Advance to `until` over keys that expire when `live` says.
    fn fired(wheel: &mut TimerWheel, until: u64, live: &[(&str, u64)]) -> Vec<u64> {
        let mut out = Vec::new();
        wheel.advance_to(
            until,
            usize::MAX,
            |key| {
                let found = live.iter().find(|(name, _)| name.as_bytes() == key);
                found.map(|(_, at)| *at)
            },
            |_, at| out.push(at),
        );
        out.sort_unstable();
        out
    }

    #[test]
    fn fires_timers_in_order_across_levels() {
        let mut w = wheel(100);
        w.insert(Bytes::from_static(b"a"), 100 + 5);
        w.insert(Bytes::from_static(b"b"), 100 + 300);
        w.insert(Bytes::from_static(b"c"), 100 + 70_000);
        let live = [("a", 105), ("b", 400), ("c", 70_100)];
        assert!(fired(&mut w, 104, &live).is_empty());
        assert_eq!(fired(&mut w, 400, &live), vec![105, 400]);
        // Level-3 timers survive the cascade down to their slot.
        assert_eq!(fired(&mut w, 70_100, &live), vec![70_100]);
    }

    #[test]
    fn an_early_timer_goes_back_in_for_the_deadline_the_key_has() {
        let mut w = wheel(0);
        w.insert(Bytes::from_static(b"k"), 50);
        assert!(fired(&mut w, 60, &[("k", 80)]).is_empty());
        assert_eq!(w.len(), 1);
        assert!(!w.needs_sweep(79));
        assert_eq!(fired(&mut w, 80, &[("k", 80)]), vec![80]);
        // A key that is gone, or no longer expires, just loses its timer.
        w.insert(Bytes::from_static(b"k"), 90);
        assert!(fired(&mut w, 90, &[]).is_empty());
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn a_deadline_renewed_over_and_over_holds_one_timer() {
        let mut w = wheel(0);
        for now in 0..10_000 {
            w.insert_at(now, Bytes::from_static(b"session"), now + 1_800_000);
        }
        assert_eq!(w.len(), 1);
        // Set without a TTL and given one again, as `SET` and `EXPIRE` do.
        assert!(fired(&mut w, 1_800_000, &[("session", 1_809_999)]).is_empty());
        assert_eq!(w.len(), 1);
        assert_eq!(
            fired(&mut w, 1_809_999, &[("session", 1_809_999)]),
            vec![1_809_999]
        );
        assert_eq!((w.len(), w.armed.len()), (0, 0));
    }

    #[test]
    fn large_clock_jumps_fire_everything_due() {
        let mut w = wheel(1_000);
        for index in 0..1_000_u64 {
            w.insert(
                Bytes::from(format!("k{index}")),
                1_000 + 1 + (index % 5_000),
            );
        }
        let mut fired = 0;
        w.advance_to(1_000 + 6_000, usize::MAX, due, |_, _| fired += 1);
        assert_eq!(fired, 1_000);
    }

    #[test]
    fn needs_sweep_peeks_without_firing() {
        let mut w = wheel(0);
        w.insert(Bytes::from_static(b"k"), 10);
        assert!(!w.needs_sweep(5));
        assert!(w.needs_sweep(10));
        // Peek left the timer in place.
        assert!(w.needs_sweep(10));
        let mut fired = 0;
        w.advance_to(10, usize::MAX, due, |_, _| fired += 1);
        assert_eq!(fired, 1);
        assert!(!w.needs_sweep(10));
    }

    #[test]
    fn a_deadline_moved_in_replaces_the_timer_it_had() {
        let mut w = wheel(0);
        w.insert(Bytes::from_static(b"k"), 1_000);
        w.insert(Bytes::from_static(b"k"), 10);
        assert_eq!(w.len(), 2, "the first one is still in its bucket");
        assert_eq!(fired(&mut w, 10, &[("k", 10)]), vec![10]);
        // It asks for a sweep once more, and leaves with it.
        assert!(w.needs_sweep(1_000));
        assert!(fired(&mut w, 1_000, &[("k", 5_000)]).is_empty());
        assert!(!w.needs_sweep(1_000));
        assert_eq!((w.len(), w.armed.len()), (0, 0));
    }

    #[test]
    fn due_before_the_wheel_clock_waits_for_the_next_sweep() {
        let mut w = wheel(1_000);
        w.insert(Bytes::from_static(b"k"), 500);
        assert!(w.needs_sweep(1_000), "a timer that is due counts as one");
        let mut fired = Vec::new();
        w.advance_to(
            1_001,
            usize::MAX,
            |_| Some(500),
            |_, expire_at| fired.push(expire_at),
        );
        assert_eq!(fired, vec![500]);
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn timers_on_the_last_tick_of_a_window_do_not_bounce_and_hold_the_clock() {
        let mut w = wheel(0);
        // All due on the last tick of their 256-tick window, more of them
        // than half a slice, and one on an earlier tick of the window. They
        // come down a level at the window's start, which is also where the
        // clock's own slot is the one they land in.
        for index in 0..7_u64 {
            w.insert(Bytes::from(format!("late{index}")), 511);
        }
        w.insert(Bytes::from_static(b"early"), 300);
        let mut fired = Vec::new();
        let mut slices = 0;
        let deadline = |key: &Bytes| Some(if key == "early" { 300 } else { 511 });
        while !w.advance_to(600, 4, deadline, |_, at| fired.push(at)) {
            slices += 1;
            assert!(
                slices < 20,
                "the clock never got through the window: {} left at {}",
                w.len(),
                w.current
            );
        }
        fired.sort_unstable();
        assert_eq!(fired, vec![300, 511, 511, 511, 511, 511, 511, 511]);
        assert_eq!((w.len(), w.current), (0, 600));
    }

    #[test]
    fn an_empty_wheel_takes_the_time_of_the_first_timer_armed_on_it() {
        // A node that has just started has its clock at zero while the time
        // is far ahead of it.
        let start = 1_u64 << 40;
        let mut w = wheel(0);
        w.insert_at(start, Bytes::from_static(b"soon"), start + 300);
        w.insert_at(start, Bytes::from_static(b"far"), start + 70_000);
        let mut fired = Vec::new();
        // One timer a slice: a slice to bring "soon" down a level, one to
        // fire it. Armed from zero it would be carried down from the top
        // first, a level at a time.
        let mut slices = 0;
        while !w.advance_to(start + 301, 1, due, |key, _| fired.push(key.clone())) {
            slices += 1;
            assert!(slices < 3, "the clock is at {}", w.current);
        }
        assert_eq!(fired, vec![Bytes::from_static(b"soon")]);
        assert_eq!((w.len(), w.current), (1, start + 301));
    }

    #[test]
    fn a_sweep_looks_at_no_more_than_its_budget_and_picks_up_where_it_stopped() {
        // Armed from close by, so they already sit in the level-0 bucket of
        // their tick: nothing has to be cascaded down first.
        let mut w = wheel(1_400);
        for index in 0..10_000_u64 {
            w.insert(Bytes::from(format!("k{index}")), 1_500);
        }
        assert_eq!(w.len(), 10_000);
        let mut fired = 0;
        let mut slices = 0;
        // 10,000 timers, 350 to a slice: 28 slices stop short, the 29th
        // finishes and brings the clock in.
        while !w.advance_to(1_600, 350, due, |_, _| fired += 1) {
            slices += 1;
            assert_eq!(fired, slices * 350, "a slice fires exactly its budget");
            assert_eq!(w.current, 1_499, "the clock waits just before the tick");
            assert!(slices < 40, "the clock never arrived");
        }
        assert_eq!(slices, 28);
        assert_eq!(fired, 10_000);
        assert_eq!(w.current, 1_600);
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn bringing_timers_down_a_level_counts_against_the_budget_too() {
        let mut w = wheel(1_000);
        for index in 0..1_000_u64 {
            w.insert(Bytes::from(format!("k{index}")), 1_500);
        }
        let mut fired = 0;
        // Their 256-tick window starts at 1280: there they come down a level,
        // 350 of them in the first slice, and nothing fires yet.
        assert!(!w.advance_to(1_600, 350, due, |_, _| fired += 1));
        assert_eq!((fired, w.len(), w.current), (0, 1_000, 1_279));
        assert!(!w.advance_to(1_600, 350, due, |_, _| fired += 1));
        assert_eq!((fired, w.len(), w.current), (0, 1_000, 1_279));
        assert!(w.advance_to(1_600, usize::MAX, due, |_, _| fired += 1));
        assert_eq!((fired, w.len(), w.current), (1_000, 0, 1_600));
    }

    #[test]
    fn an_idle_stretch_is_jumped_over_without_missing_a_timer() {
        let mut w = wheel(1_000);
        // Two hours between the first and the last, and in the empty stretch
        // a timer on each side of a rollover of every level but the first.
        w.insert(Bytes::from_static(b"first"), 1_500);
        w.insert(Bytes::from_static(b"second"), 1_000 + 3_600_000);
        w.insert(Bytes::from_static(b"third"), 1_000 + 3_600_256);
        w.insert(Bytes::from_static(b"fourth"), 1_000 + 3_655_536);
        w.insert(Bytes::from_static(b"last"), 1_000 + 7_200_000);
        let mut fired = Vec::new();
        assert!(w.advance_to(1_000 + 3_599_999, usize::MAX, due, |key, _| fired.push(key),));
        assert_eq!(fired, vec!["first"]);
        assert_eq!(w.len(), 4);
        assert!(w.advance_to(1_000 + 7_200_000, usize::MAX, due, |key, _| fired.push(key),));
        assert_eq!(fired, vec!["first", "second", "third", "fourth", "last"]);
        assert_eq!(w.len(), 0);
    }

    /// Deterministic, so a failure repeats.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }
    }

    /// Every timer the wheel is holding, the parked ones included.
    fn every_timer(wheel: &TimerWheel) -> impl Iterator<Item = &TimerEntry> {
        wheel
            .parked
            .iter()
            .chain(wheel.wheels.iter().flatten().flatten())
    }

    /// The plain reading of the question: look inside every bucket.
    fn at_or_before_by_looking_in_every_bucket(wheel: &TimerWheel, now: u64) -> bool {
        every_timer(wheel).any(|item| item.expire_at <= now)
    }

    #[test]
    fn needs_sweep_finds_every_timer_a_look_in_every_bucket_finds() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for round in 0..300 {
            let start = (1_u64 << 40) + rng.below(1 << 20);
            let mut w = TimerWheel::new(start);
            // From already due to years out, so every level gets its share.
            for index in 0..48_u64 {
                let offset = match rng.below(4) {
                    0 => 0,
                    1 => rng.below(300),
                    2 => rng.below(70_000),
                    _ => rng.below(1 << 33),
                };
                w.insert(Bytes::from(format!("{index}")), start + offset);
            }
            // Many are early or for nothing when a sweep reaches them, which
            // is the case the question used to miss.
            let live = |key: &Bytes| match key[0] % 3 {
                0 => None,
                1 => Some(0),
                _ => Some(start + (1 << 30)),
            };
            for _ in 0..12 {
                let now = start
                    + match rng.below(4) {
                        0 => rng.below(4),
                        1 => rng.below(300),
                        2 => rng.below(70_000),
                        _ => rng.below(1 << 26),
                    };
                assert_eq!(
                    w.needs_sweep(now),
                    at_or_before_by_looking_in_every_bucket(&w, now),
                    "round {round}, wheel at {}, asking about {now}",
                    w.current
                );
                // Leave the wheel partway through its timers now and then, so
                // the next question meets cascaded and parked buckets.
                if rng.below(3) == 0 {
                    w.advance_to(
                        start + rng.below(1 << 26),
                        1 + rng.below(60) as usize,
                        live,
                        |_, _| {},
                    );
                }
            }
        }
    }

    /// Deadlines set, moved either way and dropped at random, against a plain
    /// map of them: a key fires once its deadline has come, once, and never
    /// before.
    #[test]
    fn a_random_wheel_fires_the_way_a_map_of_deadlines_would() {
        for seed in 0..200_u64 {
            let mut rng =
                Rng(0x2545_F491_4F6C_DD1D ^ (seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let start = 1_u64 << 40;
            let mut w = TimerWheel::new(start);
            let mut deadlines: HashMap<Bytes, u64> = HashMap::new();
            let mut clock = start;
            let mut last = start;
            for round in 0..30 {
                let at = format!("seed {seed}, round {round}, at {clock}");
                for _ in 0..rng.below(12) {
                    let key = Bytes::from(format!("k{}", rng.below(12)));
                    if rng.below(5) == 0 {
                        deadlines.remove(&key);
                        continue;
                    }
                    // Half of them bunched on the tick before.
                    if rng.below(2) == 0 {
                        last = start
                            + match rng.below(4) {
                                0 => rng.below(600),
                                1 => rng.below(70_000),
                                2 => rng.below(1 << 24),
                                _ => rng.below(1 << 32),
                            };
                    }
                    w.insert(key.clone(), last);
                    deadlines.insert(key, last);
                }
                // Move the clock on, a thin slice at a time.
                clock = clock.max(start + rng.below(1 << 30));
                let mut slices = 0;
                loop {
                    let mut fired = Vec::new();
                    let done = w.advance_to(
                        clock,
                        1 + rng.below(8) as usize,
                        |key| deadlines.get(key).copied(),
                        |key, due| fired.push((key, due)),
                    );
                    for (key, due) in fired {
                        assert!(due <= clock, "{at}: {key:?} fired early");
                        assert_eq!(deadlines.remove(&key), Some(due), "{at}: {key:?}");
                    }
                    if done {
                        break;
                    }
                    slices += 1;
                    assert!(slices < 4_000, "{at}: the clock stopped getting anywhere");
                }
                assert_eq!(w.current, clock, "{at}: the clock arrived");
                assert!(deadlines.values().all(|due| *due > clock), "{at}: overdue");
                assert!(!w.needs_sweep(clock), "{at}: a finished sweep left work");
                // Every key that expires has a timer in time for it.
                for (key, due) in &deadlines {
                    let armed = w.armed.get(key).copied();
                    assert!(armed.is_some_and(|armed| armed <= *due), "{at}: {key:?}");
                    assert!(
                        every_timer(&w)
                            .any(|item| item.key == key && Some(item.expire_at) == armed),
                        "{at}: {key:?} is armed without a timer"
                    );
                }
                assert_eq!(w.len(), every_timer(&w).count(), "{at}: the count");
            }
        }
    }
}
