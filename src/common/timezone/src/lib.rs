// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::RwLock;

use jiff::SignedDuration;
use jiff::civil::Date;
use jiff::civil::Time;
use jiff::civil::Weekday;
use jiff::civil::date;
use jiff::tz::TimeZone;

const LUT_MIN_YEAR: i32 = 1900;
const LUT_MAX_YEAR: i32 = 2299;
const SECONDS_PER_DAY: i64 = 86_400;
const MICROS_PER_SEC: i64 = 1_000_000;

#[derive(Clone)]
struct DayEntry {
    /// UTC seconds for the local midnight that starts this day.
    /// When a fold occurs (e.g. `America/New_York` 2024-11-03),
    /// the “later” midnight is chosen so that every instant maps
    /// to exactly one entry.
    start_utc: i64,
    /// Calendar components for the local day.
    year: i32,
    month: u8,
    day: u8,
    weekday: Weekday,
    days_in_month: u8,
    day_of_year: u16,
    /// UTC offset (seconds) that is active at `start_utc`.
    offset_at_start: i32,
    /// When a DST transition occurs inside this day, this stores the UTC
    /// second at which the new offset starts (e.g. `America/Los_Angeles`
    /// jumps ahead at `2024-03-10T10:00:00Z`).
    transition_utc: Option<i64>,
    /// Local seconds since midnight when the transition takes place.
    /// For the 2024-03-10 DST gap in Los Angeles, this is `2*3600`.
    transition_elapsed: Option<i32>,
    /// Offset delta (seconds) introduced by the transition: +3600 for a DST
    /// gap, -3600 for a fold, 0 when no change occurs that day.
    offset_change: i32,
}

impl DayEntry {
    fn new(date: Date, tz: &TimeZone) -> Self {
        let midnight = date.to_datetime(Time::midnight());
        let ambiguous = tz.to_ambiguous_zoned(midnight);
        let needs_later = ambiguous.is_ambiguous();
        let zoned = match (needs_later, ambiguous) {
            (true, ambiguous) => ambiguous
                .later()
                .expect("construct timezone lut: disambiguate midnight via later transition"),
            (false, ambiguous) => ambiguous
                .compatible()
                .expect("construct timezone lut: convert midnight to zoned"),
        };

        let start_ts = zoned.timestamp();
        let start_utc = start_ts.as_second();
        let offset = zoned.offset().seconds();

        let mut transition_utc = None;
        let mut offset_change = 0;
        let mut transition_elapsed = None;

        let follow_start = start_ts
            .saturating_sub(SignedDuration::from_secs(1))
            .unwrap_or(start_ts);

        let mut transitions = tz.following(follow_start);
        for trans in &mut transitions {
            let trans_sec = trans.timestamp().as_second();
            if trans_sec < start_utc {
                continue;
            }
            if trans_sec >= start_utc + SECONDS_PER_DAY {
                break;
            }

            transition_utc = Some(trans_sec);
            transition_elapsed = Some((trans_sec - start_utc) as i32);
            let before_ts = trans
                .timestamp()
                .saturating_sub(SignedDuration::from_secs(1))
                .unwrap_or(trans.timestamp());
            let before_offset = tz.to_offset(before_ts).seconds();
            offset_change = trans.offset().seconds() - before_offset;
            break;
        }

        let year = date.year() as i32;
        let month = date.month() as u8;
        let day = date.day() as u8;
        let day_of_year = day_of_year(year, month, day);

        Self {
            start_utc,
            year,
            month,
            day,
            weekday: date.weekday(),
            days_in_month: last_day_of_month(year, month),
            day_of_year,
            offset_at_start: offset,
            transition_utc,
            transition_elapsed,
            offset_change,
        }
    }

    fn applies_to(&self, seconds: i64, next: &DayEntry) -> bool {
        seconds >= self.start_utc && seconds < next.start_utc
    }

    fn build_components(&self, seconds: i64, micros: u32) -> DateTimeComponents {
        let mut local_seconds = seconds - self.start_utc;
        let mut offset = self.offset_at_start;
        if let (Some(trans), Some(transition_elapsed)) =
            (self.transition_utc, self.transition_elapsed)
            && seconds >= trans
        {
            if transition_elapsed == 0 {
                if self.offset_change > 0 {
                    // Gap at the top of the day: skip the missing span but retain
                    // the post-transition offset that `offset_at_start` already has.
                    local_seconds += self.offset_change as i64;
                }
            } else {
                local_seconds += self.offset_change as i64;
                offset += self.offset_change;
            }
        }
        debug_assert!(local_seconds >= 0);

        let hour = (local_seconds / 3600) as u8;
        let minute = ((local_seconds % 3600) / 60) as u8;
        let second = (local_seconds % 60) as u8;

        DateTimeComponents {
            year: self.year,
            month: self.month,
            day: self.day,
            hour,
            minute,
            second,
            micro: micros,
            weekday: self.weekday,
            days_in_month: self.days_in_month,
            day_of_year: self.day_of_year,
            offset_seconds: offset,
            unix_seconds: seconds,
        }
    }

    fn local_elapsed_seconds(&self, local_seconds: i64) -> Option<i64> {
        let mut elapsed = local_seconds;
        if let (Some(_), Some(transition_elapsed)) = (self.transition_utc, self.transition_elapsed)
        {
            let offset_change = self.offset_change as i64;
            if offset_change == 0 {
                return Some(self.start_utc + elapsed);
            }

            if transition_elapsed == 0 && offset_change < 0 {
                // This is a fold that happens exactly at the day boundary. Since the
                // day itself is anchored to the later midnight, treat it as if no
                // transition occurs within the day.
            } else if offset_change > 0 {
                let gap_start = transition_elapsed as i64;
                let gap_end = gap_start + offset_change;
                if local_seconds < gap_start {
                    elapsed = local_seconds;
                } else if local_seconds >= gap_end {
                    elapsed = local_seconds - offset_change;
                } else {
                    return None;
                }
            } else if local_seconds >= transition_elapsed as i64 {
                elapsed = local_seconds - offset_change;
            } else {
                elapsed = local_seconds;
            }
        }
        Some(self.start_utc + elapsed)
    }
}

struct TimeZoneLut {
    daynum_offset: i64,
    entries: Vec<DayEntry>,
}

impl TimeZoneLut {
    fn new(tz: &TimeZone) -> Self {
        let mut entries = Vec::with_capacity(days_between(LUT_MIN_YEAR, LUT_MAX_YEAR + 2));
        let mut date = date(LUT_MIN_YEAR as i16, 1, 1);

        loop {
            entries.push(DayEntry::new(date, tz));
            if date.year() as i32 == LUT_MAX_YEAR + 1 && date.month() == 1 && date.day() == 1 {
                break;
            }
            date = date
                .checked_add(SignedDuration::from_hours(24))
                .expect("construct timezone lut: increment date");
        }

        let daynum_offset = days_before_year(1970) - days_before_year(LUT_MIN_YEAR);

        Self {
            daynum_offset,
            entries,
        }
    }

    fn entry_for_local_date(&self, year: i32, month: u8, day: u8) -> Option<&DayEntry> {
        let index = day_index_for_date(year, month, day)?;
        if index >= self.entries.len() - 1 {
            return None;
        }
        Some(&self.entries[index])
    }

    fn lookup(&self, seconds: i64) -> Option<&DayEntry> {
        let guess = seconds.div_euclid(SECONDS_PER_DAY) + self.daynum_offset;
        if guess < 0 {
            return None;
        }

        let last_index = self.entries.len() - 1;
        if guess as usize >= last_index {
            return None;
        }

        let mut index = guess as usize;

        if seconds < self.entries[index].start_utc {
            if index == 0 {
                return None;
            }
            index -= 1;
        } else if !self.entries[index].applies_to(seconds, &self.entries[index + 1]) {
            index += 1;
            if index >= last_index {
                return None;
            }
        }

        Some(&self.entries[index])
    }
}

type LutCache = RwLock<Vec<(TimeZone, Arc<TimeZoneLut>)>>;

static TZ_LUTS: LazyLock<LutCache> = LazyLock::new(|| RwLock::new(Vec::new()));

fn get_or_init_lut(tz: &TimeZone) -> Arc<TimeZoneLut> {
    {
        let guard = TZ_LUTS.read().unwrap();
        if let Some((_, lut)) = guard.iter().find(|(key, _)| key == tz) {
            return lut.clone();
        }
    }

    let mut guard = TZ_LUTS.write().unwrap();
    if let Some((_, lut)) = guard.iter().find(|(key, _)| key == tz) {
        return lut.clone();
    }

    let lut = Arc::new(TimeZoneLut::new(tz));
    guard.push((tz.clone(), lut.clone()));
    lut
}

thread_local! {
    // The last LUT this thread used. Datetime functions resolve the LUT once
    // per row; going through TZ_LUTS each time takes its read lock and clones
    // and drops the Arc, four atomic writes to cache lines every thread shares.
    // Under parallel evaluation those writes serialize the threads: `to_date(ts)`
    // on 16 threads cost ~1.3us per row against ~0.11us on one.
    static LAST_LUT: RefCell<Option<(TimeZone, Arc<TimeZoneLut>)>> = const { RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static LUT_MISSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Runs `f` with the LUT for `tz`, touching no state shared between threads
/// when this thread last used the same timezone.
///
/// The cache is keyed by `TimeZone` equality, which compares the zone kind and,
/// for tzdb zones, the name and the TZif checksum, so a cached LUT is never
/// used for a different zone or for other data under the same name.
///
/// `f` runs while `LAST_LUT` is borrowed on the cache-hit path, so it must be a
/// pure lookup that never calls `with_lut` again. Keep this function private.
/// A panic in `f` leaves no borrow behind: the shared borrow guard is dropped
/// during unwinding, and the miss path holds no borrow while `f` runs.
fn with_lut<R>(tz: &TimeZone, f: impl FnOnce(&TimeZoneLut) -> R) -> R {
    LAST_LUT.with(|last| {
        {
            let cached = last.borrow();
            if let Some((key, lut)) = cached.as_ref()
                && key == tz
            {
                return f(lut);
            }
        }
        #[cfg(test)]
        LUT_MISSES.with(|misses| misses.set(misses.get() + 1));
        // No borrow is held here: `get_or_init_lut` may block on TZ_LUTS or
        // build a LUT, and `f` may panic.
        let lut = get_or_init_lut(tz);
        let result = f(&lut);
        *last.borrow_mut() = Some((tz.clone(), lut));
        result
    })
}

#[derive(Debug, Clone)]
pub struct DateTimeComponents {
    pub year: i32,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub micro: u32,
    pub weekday: Weekday,
    pub days_in_month: u8,
    pub day_of_year: u16,
    pub offset_seconds: i32,
    pub unix_seconds: i64,
}

impl DateTimeComponents {
    pub fn iso_year_week(&self) -> (i32, u32) {
        let day = self.day_of_year as i32;
        let weekday = self.weekday.to_monday_one_offset() as i32;
        let mut week = (day - weekday + 10).div_euclid(7);
        let mut year = self.year;

        if week < 1 {
            year -= 1;
            week = weeks_in_year(year) as i32;
        } else {
            let weeks_current = weeks_in_year(year) as i32;
            if week > weeks_current {
                year += 1;
                week = 1;
            }
        }

        (year, week as u32)
    }
}

pub fn fast_components_from_timestamp(micros: i64, tz: &TimeZone) -> Option<DateTimeComponents> {
    let seconds = micros.div_euclid(1_000_000);
    let micros = micros.rem_euclid(1_000_000) as u32;
    with_lut(tz, |lut| {
        lut.lookup(seconds)
            .map(|entry| entry.build_components(seconds, micros))
    })
}

/// Convert a local calendar time into UTC microseconds using the cached LUT.
/// Returns `None` when the request lies outside the supported year range
/// (1900–2299) or when the local timestamp falls in a DST gap. For DST folds
/// the “later” instant is returned, matching how `fast_components_from_timestamp`
/// anchors each day.
pub fn fast_utc_from_local(
    tz: &TimeZone,
    year: i32,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    micro: u32,
) -> Option<i64> {
    if hour >= 24 || minute >= 60 || second >= 60 || micro >= 1_000_000 {
        return None;
    }
    let local_seconds = (hour as i64) * 3600 + (minute as i64) * 60 + (second as i64);
    let utc_seconds = with_lut(tz, |lut| {
        lut.entry_for_local_date(year, month, day)
            .and_then(|entry| entry.local_elapsed_seconds(local_seconds))
    })?;
    let total = (utc_seconds as i128) * (MICROS_PER_SEC as i128) + micro as i128;
    if total > i64::MAX as i128 || total < i64::MIN as i128 {
        return None;
    }
    Some(total as i64)
}

fn days_before_year(year: i32) -> i64 {
    let y = (year - 1) as i64;
    365 * y + y / 4 - y / 100 + y / 400
}

fn days_between(start_year: i32, end_year: i32) -> usize {
    (days_before_year(end_year) - days_before_year(start_year)) as usize
}

const CUMULATIVE_DAYS: [u16; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];

fn day_of_year(year: i32, month: u8, day: u8) -> u16 {
    let mut ordinal = CUMULATIVE_DAYS[(month - 1) as usize] + day as u16;
    if month > 2 && is_leap_year(year) {
        ordinal += 1;
    }
    ordinal
}

fn day_index_for_date(year: i32, month: u8, day: u8) -> Option<usize> {
    if !(LUT_MIN_YEAR..=LUT_MAX_YEAR).contains(&year) {
        return None;
    }
    if month == 0 || month > 12 {
        return None;
    }
    let last = last_day_of_month(year, month);
    if day == 0 || day > last {
        return None;
    }
    let ordinal = day_of_year(year, month, day) as i64;
    let days_before = days_before_year(year);
    let offset = days_before - days_before_year(LUT_MIN_YEAR);
    Some((offset + ordinal - 1) as usize)
}

fn last_day_of_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => unreachable!("invalid month"),
    }
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn weeks_in_year(year: i32) -> u32 {
    let first_day = date(year as i16, 1, 1);
    match first_day.weekday() {
        Weekday::Thursday => 53,
        Weekday::Wednesday if is_leap_year(year) => 53,
        _ => 52,
    }
}

#[cfg(test)]
mod tests {
    use std::panic::AssertUnwindSafe;

    use jiff::Timestamp;
    use jiff::civil::DateTime;
    use jiff::tz::AmbiguousOffset;
    use jiff::tz::Offset;

    use super::*;

    type Fields = (i32, u8, u8, u8, u8, u8, u32, i32, Weekday, u8, u16, i64);

    fn fields(c: &DateTimeComponents) -> Fields {
        (
            c.year,
            c.month,
            c.day,
            c.hour,
            c.minute,
            c.second,
            c.micro,
            c.offset_seconds,
            c.weekday,
            c.days_in_month,
            c.day_of_year,
            c.unix_seconds,
        )
    }

    /// The components of `micros` in `tz`, computed by jiff without the LUT.
    fn jiff_fields(micros: i64, tz: &TimeZone) -> Fields {
        let zoned = Timestamp::from_microsecond(micros)
            .unwrap()
            .to_zoned(tz.clone());
        (
            zoned.year() as i32,
            zoned.month() as u8,
            zoned.day() as u8,
            zoned.hour() as u8,
            zoned.minute() as u8,
            zoned.second() as u8,
            (zoned.subsec_nanosecond() / 1000) as u32,
            zoned.offset().seconds(),
            zoned.weekday(),
            zoned.days_in_month() as u8,
            zoned.day_of_year() as u16,
            zoned.timestamp().as_second(),
        )
    }

    /// The UTC microseconds `fast_utc_from_local` must return for the local
    /// time `dt` in `tz`, computed by jiff without the LUT.
    ///
    /// For a fold inside a day (Paris 2024-10-27 02:30) the LUT returns the
    /// earlier instant, which is also what jiff's `compatible` gives. This pins
    /// that behaviour, although the doc comment of `fast_utc_from_local` says
    /// "later"; the doc's "later" only holds for a fold at local midnight.
    fn jiff_utc_from_local(dt: DateTime, tz: &TimeZone) -> Option<i64> {
        let ambiguous = tz.to_ambiguous_timestamp(dt);
        match ambiguous.offset() {
            AmbiguousOffset::Unambiguous { .. } => {
                Some(ambiguous.unambiguous().unwrap().as_microsecond())
            }
            AmbiguousOffset::Gap { .. } => None,
            AmbiguousOffset::Fold { .. } => Some(ambiguous.earlier().unwrap().as_microsecond()),
        }
    }

    fn utc_from_local(dt: DateTime, tz: &TimeZone) -> Option<i64> {
        fast_utc_from_local(
            tz,
            dt.year() as i32,
            dt.month() as u8,
            dt.day() as u8,
            dt.hour() as u8,
            dt.minute() as u8,
            dt.second() as u8,
            (dt.subsec_nanosecond() / 1000) as u32,
        )
    }

    fn misses() -> usize {
        LUT_MISSES.with(|misses| misses.get())
    }

    fn named(name: &str) -> TimeZone {
        // Session time zones are built the same way (`TimeZone::get` on the
        // `timezone` setting); fixed zones come from `TimeZone::fixed`.
        TimeZone::get(name).unwrap()
    }

    /// UTC, a DST zone, a 45-minute zone without DST, a 30-minute DST zone
    /// and a fixed offset: every pair differs in offset at every instant below.
    fn zones() -> Vec<TimeZone> {
        vec![
            TimeZone::UTC,
            named("Europe/Paris"),
            named("Asia/Kathmandu"),
            named("America/St_Johns"),
            TimeZone::fixed(Offset::from_seconds(-(9 * 3600 + 30 * 60)).unwrap()),
        ]
    }

    /// Three-day windows starting at 00:00 UTC that contain a DST change:
    /// St_Johns 2024-03-10, Paris 2024-03-31, Paris 2024-10-27, St_Johns 2024-11-03.
    const WINDOWS: [i64; 4] = [1_709_942_400, 1_711_756_800, 1_729_900_800, 1_730_505_600];
    const WINDOW_SECONDS: i64 = 3 * SECONDS_PER_DAY;
    /// 3 minutes 7 seconds, so the samples land on varying wall-clock times.
    const STEP_SECONDS: i64 = 187;
    const THREADS: usize = 4;

    /// Instants in every window. Thread `t` uses zone `(t + i / 3) % len` for
    /// sample `i`: three calls per zone, so both cache hits and switches occur.
    fn samples(t: usize, zones: &[TimeZone]) -> impl Iterator<Item = (i64, &TimeZone)> {
        WINDOWS.into_iter().flat_map(move |start| {
            (0..WINDOW_SECONDS / STEP_SECONDS).map(move |i| {
                let tz = &zones[(t + i as usize / 3) % zones.len()];
                (start + i * STEP_SECONDS, tz)
            })
        })
    }

    // The per-thread LUT cache must follow the time zone of every call: threads
    // alternating between zones get each zone's local time as jiff computes it.
    #[test]
    fn test_components_follow_timezone_switches() {
        let zones = zones();
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let zones = &zones;
                s.spawn(move || {
                    for (seconds, tz) in samples(t, zones) {
                        let micros = seconds * MICROS_PER_SEC + 123_456;
                        let got = fast_components_from_timestamp(micros, tz).map(|c| fields(&c));
                        assert_eq!(got, Some(jiff_fields(micros, tz)), "{tz:?} at {micros}");
                    }
                    assert!(misses() > 0);
                });
            }
        });
    }

    // Local times in the same windows, read back under the same zone switching:
    // unambiguous times round-trip, gap times are `None`, and folds give the
    // instant described at `jiff_utc_from_local`.
    #[test]
    fn test_utc_from_local_follows_timezone_switches() {
        let zones = zones();
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let zones = &zones;
                s.spawn(move || {
                    let (mut gaps, mut folds) = (0, 0);
                    for (seconds, tz) in samples(t, zones) {
                        let micros = seconds * MICROS_PER_SEC + 654_321;
                        // The UTC wall-clock time of the sample, read as a local time in `tz`.
                        let local = Timestamp::from_microsecond(micros)
                            .unwrap()
                            .to_zoned(TimeZone::UTC)
                            .datetime();
                        let got = utc_from_local(local, tz);
                        let ambiguous = tz.to_ambiguous_timestamp(local).offset();
                        match ambiguous {
                            AmbiguousOffset::Unambiguous { .. } => {
                                let utc = got.unwrap_or_else(|| panic!("{tz:?} {local}"));
                                let c = fast_components_from_timestamp(utc, tz).unwrap();
                                let back = date(c.year as i16, c.month as i8, c.day as i8).at(
                                    c.hour as i8,
                                    c.minute as i8,
                                    c.second as i8,
                                    c.micro as i32 * 1000,
                                );
                                assert_eq!(back, local, "{tz:?} {local}");
                            }
                            AmbiguousOffset::Gap { .. } => gaps += 1,
                            AmbiguousOffset::Fold { .. } => folds += 1,
                        }
                        assert_eq!(got, jiff_utc_from_local(local, tz), "{tz:?} {local}");
                    }
                    assert!(gaps > 0 && folds > 0, "gaps {gaps}, folds {folds}");
                });
            }
        });
    }

    // A fold at local midnight (Havana 2024-11-03 00:00-01:00) resolves to the
    // later instant, because each LUT day is anchored to the later midnight.
    #[test]
    fn test_utc_from_local_fold_at_midnight() {
        let havana = named("America/Havana");
        for minute in [0, 30, 59] {
            let local = date(2024, 11, 3).at(0, minute, 0, 0);
            let ambiguous = havana.to_ambiguous_timestamp(local);
            assert!(ambiguous.is_ambiguous(), "{local}");
            let want = ambiguous.later().unwrap().as_microsecond();
            assert_eq!(utc_from_local(local, &havana), Some(want), "{local}");
        }
    }

    // A thread that has a cached LUT still gets `None` outside 1900-2299.
    #[test]
    fn test_out_of_range_with_cached_lut() {
        let utc = |y, m, d| {
            date(y, m, d)
                .at(12, 0, 0, 0)
                .to_zoned(TimeZone::UTC)
                .unwrap()
                .timestamp()
                .as_microsecond()
        };
        for tz in zones() {
            let first = utc(1900, 1, 2);
            let last = utc(2299, 12, 30);
            for micros in [first, last] {
                let got = fast_components_from_timestamp(micros, &tz).map(|c| fields(&c));
                assert_eq!(got, Some(jiff_fields(micros, &tz)), "{tz:?} at {micros}");
            }
            for (y, m, d) in [(1900, 1, 1), (2299, 12, 31)] {
                let local = date(y, m, d).at(12, 0, 0, 0);
                let want = jiff_utc_from_local(local, &tz);
                assert!(want.is_some());
                assert_eq!(utc_from_local(local, &tz), want, "{tz:?} {local}");
            }

            let cached = misses();
            for micros in [utc(1899, 12, 30), utc(2300, 1, 2), i64::MIN, i64::MAX] {
                assert!(fast_components_from_timestamp(micros, &tz).is_none());
            }
            for (y, m, d) in [(1899, 12, 31), (2300, 1, 1), (1, 1, 1), (9999, 12, 31)] {
                let local = date(y, m, d).at(12, 0, 0, 0);
                assert_eq!(utc_from_local(local, &tz), None, "{tz:?} {local}");
            }
            assert_eq!(
                misses(),
                cached,
                "out-of-range calls must use the cached LUT"
            );
        }
    }

    // Switching zones on one thread at the same instant gives each zone its own result.
    #[test]
    fn test_cached_lut_not_used_for_other_zone() {
        let zones = [
            named("Asia/Shanghai"),
            named("Europe/Paris"),
            named("Asia/Kathmandu"),
            TimeZone::UTC,
            named("Asia/Shanghai"),
        ];
        // 2024-06-01 12:00:00.5 UTC
        let micros = 1_717_243_200 * MICROS_PER_SEC + 500_000;
        let local = date(2024, 6, 1).at(12, 0, 0, 0);
        let mut previous: Option<(Fields, i64)> = None;
        for tz in &zones {
            let before = misses();
            let components = fields(&fast_components_from_timestamp(micros, tz).unwrap());
            let utc = utc_from_local(local, tz).unwrap();
            assert_eq!(
                misses(),
                before + 1,
                "{tz:?}: a new zone must miss the cache"
            );
            assert_eq!(components, jiff_fields(micros, tz), "{tz:?}");
            assert_eq!(Some(utc), jiff_utc_from_local(local, tz), "{tz:?}");
            if let Some((prev_components, prev_utc)) = previous {
                assert_ne!(components, prev_components, "{tz:?}");
                assert_ne!(utc, prev_utc, "{tz:?}");
            }
            previous = Some((components, utc));
        }
    }

    // Separately obtained values of the same zone share the cached LUT.
    #[test]
    fn test_equal_zones_share_cached_lut() {
        let a = named("Asia/Shanghai");
        let b = named("Asia/Shanghai");
        assert_eq!(a, b);
        let micros = 1_717_243_200 * MICROS_PER_SEC + 1;
        let local = date(2024, 6, 1).at(23, 59, 59, 999_999_000);

        let from_a = fields(&fast_components_from_timestamp(micros, &a).unwrap());
        let utc_a = utc_from_local(local, &a);
        let cached = misses();
        let from_b = fields(&fast_components_from_timestamp(micros, &b).unwrap());
        let utc_b = utc_from_local(local, &b);
        assert_eq!(misses(), cached, "an equal zone must hit the cache");
        assert_eq!(from_a, from_b);
        assert_eq!(from_b, jiff_fields(micros, &b));
        assert_eq!(utc_a, utc_b);
        assert_eq!(utc_b, jiff_utc_from_local(local, &b));
    }

    // A panic inside the lookup must leave the cache usable on the same thread.
    #[test]
    #[allow(clippy::disallowed_methods)] // this crate does not depend on common-base
    fn test_panic_in_lookup_leaves_cache_usable() {
        let paris = named("Europe/Paris");
        let micros = 1_717_243_200 * MICROS_PER_SEC;
        let want = fields(&fast_components_from_timestamp(micros, &paris).unwrap());

        // Cache hit: `f` panics while the shared borrow is held.
        let cached = misses();
        let hit = std::panic::catch_unwind(AssertUnwindSafe(|| {
            with_lut(&paris, |_| panic!("lookup panics on a cache hit"))
        }));
        assert!(hit.is_err());
        assert_eq!(misses(), cached);
        assert!(LAST_LUT.with(|last| last.try_borrow_mut().is_ok()));
        let got = fields(&fast_components_from_timestamp(micros, &paris).unwrap());
        assert_eq!(got, want);
        assert_eq!(misses(), cached, "the cached LUT survives the panic");

        // Cache miss: `f` panics before the new zone is stored.
        let utc = TimeZone::UTC;
        let miss = std::panic::catch_unwind(AssertUnwindSafe(|| {
            with_lut(&utc, |_| panic!("lookup panics on a cache miss"))
        }));
        assert!(miss.is_err());
        assert!(LAST_LUT.with(|last| last.try_borrow_mut().is_ok()));
        let got = fields(&fast_components_from_timestamp(micros, &utc).unwrap());
        assert_eq!(got, jiff_fields(micros, &utc));
        let got = fields(&fast_components_from_timestamp(micros, &paris).unwrap());
        assert_eq!(got, want);
    }
}
