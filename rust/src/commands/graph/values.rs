// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Points and temporal values a graph query returns.
//!
//! Temporal values hold the whole seconds the server sends; each type's
//! accessors name the unit. The `chrono` and `time` features add conversions
//! to those crates' types: `From` where a conversion can't fail, `TryFrom`
//! otherwise.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{FromGraphValue, GraphValue, mismatch};
use crate::ValkeyResult;
use crate::error::GlideError;

/// Seconds in a day.
const DAY: i64 = 86_400;

/// A geographic point: latitude and longitude in degrees, within the
/// server's bounds. The server stores each as a 32-bit float, so
/// `point({latitude: 32.0705, …})` reads as `32.0705f32` widened,
/// 32.070499420166016.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Point {
    latitude: f64,
    longitude: f64,
}

impl Point {
    /// A point, if `latitude` is in -90 to 90 and `longitude` in -180 to 180
    /// (neither NaN), as the server requires; to build one in a test.
    pub fn new(latitude: f64, longitude: f64) -> Option<Self> {
        ((-90.0..=90.0).contains(&latitude) && (-180.0..=180.0).contains(&longitude)).then_some(
            Point {
                latitude,
                longitude,
            },
        )
    }

    /// Core checked the bounds.
    pub(super) fn from_core(point: glide_core::graph::GraphPoint) -> Self {
        Point {
            latitude: point.latitude(),
            longitude: point.longitude(),
        }
    }

    /// The latitude, in degrees, from -90 to 90.
    pub fn latitude(&self) -> f64 {
        self.latitude
    }

    /// The longitude, in degrees, from -180 to 180.
    pub fn longitude(&self) -> f64 {
        self.longitude
    }
}

/// A point in time, UTC, in whole seconds. FalkorDB's `localdatetime`
/// arrives as this, read as UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphDateTime(i64);

impl GraphDateTime {
    /// The datetime `seconds` after 1970-01-01T00:00:00 UTC, negative before;
    /// to build one in a test.
    pub const fn from_unix_seconds(seconds: i64) -> Self {
        GraphDateTime(seconds)
    }

    /// Seconds since 1970-01-01T00:00:00 UTC, negative before it.
    pub fn unix_seconds(&self) -> i64 {
        self.0
    }

    /// The datetime as a [`SystemTime`], or `None` past its range, which
    /// depends on the platform.
    pub fn to_system_time(&self) -> Option<SystemTime> {
        let offset = Duration::from_secs(self.0.unsigned_abs());
        if self.0 < 0 {
            UNIX_EPOCH.checked_sub(offset)
        } else {
            UNIX_EPOCH.checked_add(offset)
        }
    }
}

/// A date. The server sends the Unix seconds of its midnight UTC, not days:
/// `date('2020-01-02')` arrives as 1577923200. FalkorDB 6.4.1 sends a date
/// plus or minus less than a day off midnight
/// (`date('2020-01-02') + duration({seconds: 1})` is 1577923201), and this
/// keeps it as sent: `Eq`, `Hash` and `Ord` compare those seconds, so compare
/// [`Self::days_since_epoch`] for the calendar day.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphDate(i64);

impl GraphDate {
    /// The date whose midnight UTC is `seconds` after the Unix epoch; to build
    /// one in a test.
    pub const fn from_unix_seconds(seconds: i64) -> Self {
        GraphDate(seconds)
    }

    /// The Unix seconds the server sent: the date's midnight UTC, except as
    /// the type's docs say.
    pub fn unix_seconds(&self) -> i64 {
        self.0
    }

    /// Days since 1970-01-01, negative before it: 18263 for 2020-01-02. A
    /// value off midnight counts as the day it falls on.
    pub fn days_since_epoch(&self) -> i64 {
        self.0.div_euclid(DAY)
    }
}

/// A time of day, in whole seconds since midnight, 0 to 86399. FalkorDB's
/// `localtime` arrives as this.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphTime(u32);

impl GraphTime {
    /// A time, if `seconds` is below 86400; to build one in a test.
    pub const fn from_seconds_since_midnight(seconds: u32) -> Option<Self> {
        if seconds < DAY as u32 {
            Some(GraphTime(seconds))
        } else {
            None
        }
    }

    /// Core checked the range.
    pub(super) fn from_core(time: glide_core::graph::GraphTime) -> Self {
        GraphTime(time.seconds_since_midnight())
    }

    /// Seconds since midnight, 0 to 86399.
    pub fn seconds_since_midnight(&self) -> u32 {
        self.0
    }
}

/// A signed duration in whole seconds, exact as the server sent it. The
/// server counts months and years from 1970-01-01 when it builds a duration,
/// so `duration({months: 1})` arrives as 2678400 (31 days), the same as
/// `duration('P31D')`.
///
/// [`Self::years`] to [`Self::seconds`] split it as falkordb-py does (dateutil's
/// `relativedelta` from 1970-01-01): whole calendar months from the epoch,
/// then days, hours, minutes and seconds. Every part has the duration's
/// sign: -86400 is -1 day, and 2678400 is 1 month.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphDuration(i64);

impl GraphDuration {
    /// The duration of `seconds`, negative for a negative one; to build one
    /// in a test.
    pub const fn from_seconds(seconds: i64) -> Self {
        GraphDuration(seconds)
    }

    /// The duration in seconds, negative for a negative duration.
    pub fn total_seconds(&self) -> i64 {
        self.0
    }

    /// The whole years of the split. An `i64`: the server's seconds span
    /// more years than an `i32` holds.
    pub fn years(&self) -> i64 {
        self.split().years
    }

    /// The months of the split after the years, -11 to 11.
    pub fn months(&self) -> i32 {
        self.split().months
    }

    /// The days of the split after the months, -30 to 30.
    pub fn days(&self) -> i32 {
        self.split().days
    }

    /// The hours of the split after the days, -23 to 23.
    pub fn hours(&self) -> i32 {
        self.split().hours
    }

    /// The minutes of the split after the hours, -59 to 59.
    pub fn minutes(&self) -> i32 {
        self.split().minutes
    }

    /// The seconds of the split after the minutes, -59 to 59.
    pub fn seconds(&self) -> i32 {
        self.split().seconds
    }

    /// The duration as a [`Duration`], or `None` when it is negative, which a
    /// `Duration` can't hold.
    pub fn to_std(&self) -> Option<Duration> {
        u64::try_from(self.0).ok().map(Duration::from_secs)
    }

    /// relativedelta's split, every part with the duration's sign; Rust's
    /// `/` and `%` round toward zero, as relativedelta does.
    fn split(&self) -> Split {
        let (months, rest) = self.months_and_rest();
        Split {
            // |months| / 12 < 2^43, and |rest| < 31 days.
            years: (months / 12) as i64,
            months: (months % 12) as i32,
            days: (rest / DAY) as i32,
            hours: (rest % DAY / 3600) as i32,
            minutes: (rest % 3600 / 60) as i32,
            seconds: (rest % 60) as i32,
        }
    }

    /// The whole calendar months from 1970-01-01 toward the end of the
    /// duration, and the seconds left, with the same sign. In `i128`, so no
    /// value overflows.
    fn months_and_rest(&self) -> (i128, i64) {
        let seconds = i128::from(self.0);
        let (year, month, _) = civil_from_days(seconds.div_euclid(DAY.into()));
        let mut months = (year - 1970) * 12 + i128::from(month) - 1;
        // That month starts at or before the end. relativedelta counts a
        // negative duration's months toward the epoch: a month later, unless
        // the end is that month's first second.
        if seconds < 0 && seconds > month_start(months) {
            months += 1;
        }
        // Less than a month: |rest| < 31 days.
        (months, (seconds - month_start(months)) as i64)
    }
}

/// A [`GraphDuration`] split into calendar parts.
struct Split {
    years: i64,
    months: i32,
    days: i32,
    hours: i32,
    minutes: i32,
    seconds: i32,
}

/// The Unix seconds at which month `months` after January 1970 starts.
fn month_start(months: i128) -> i128 {
    days_from_civil(
        1970 + months.div_euclid(12),
        (months.rem_euclid(12) + 1) as u32,
        1,
    ) * i128::from(DAY)
}

/// Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant's
/// `days_from_civil`).
fn days_from_civil(year: i128, month: u32, day: u32) -> i128 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let shifted_month = i128::from((month + 9) % 12);
    let day_of_year = (153 * shifted_month + 2) / 5 + i128::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The proleptic Gregorian `(year, month, day)` of a day count since
/// 1970-01-01 (H. Hinnant's `civil_from_days`).
fn civil_from_days(days: i128) -> (i128, u32, u32) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * shifted_month + 2) / 5 + 1) as u32;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    } as u32;
    let year = year_of_era + era * 400 + i128::from(month <= 2);
    (year, month, day)
}

/// Writes a temporal value as the Cypher call that builds it, with a map,
/// which takes any year: `date({year: 2020, month: 1, day: 2})`. A date off
/// midnight prints as the day it falls on.
pub(super) fn cypher_temporal(f: &mut fmt::Formatter<'_>, value: &GraphValue) -> fmt::Result {
    let date = |f: &mut fmt::Formatter<'_>, seconds: i64| {
        let (year, month, day) = civil_from_days(seconds.div_euclid(DAY).into());
        write!(f, "year: {year}, month: {month}, day: {day}")
    };
    let time = |f: &mut fmt::Formatter<'_>, seconds: i64| {
        let (h, m, s) = (seconds / 3600, seconds % 3600 / 60, seconds % 60);
        write!(f, "hour: {h}, minute: {m}, second: {s}")
    };
    match value {
        GraphValue::DateTime(t) => {
            f.write_str("localdatetime({")?;
            date(f, t.0)?;
            f.write_str(", ")?;
            time(f, t.0.rem_euclid(DAY))?;
        }
        GraphValue::Date(d) => {
            f.write_str("date({")?;
            date(f, d.0)?;
        }
        GraphValue::Time(t) => {
            f.write_str("localtime({")?;
            time(f, t.0.into())?;
        }
        GraphValue::Duration(d) => write!(f, "duration({{seconds: {}", d.0)?,
        _ => unreachable!("only temporal values"),
    }
    f.write_str("})")
}

impl FromGraphValue for Point {
    fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
        match value {
            GraphValue::Point(p) => Ok(*p),
            other => mismatch("a point", other),
        }
    }
}

/// A single `f32` doesn't read: FalkorDB's doubles are 64-bit, and only a
/// vector's elements are 32-bit floats. `f32` reads only inside a
/// `Vec<f32>`, from a [`GraphValue::VectorF32`]; read a double as `f64`.
impl FromGraphValue for f32 {
    fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
        mismatch("a vector_f32, read as Vec<f32>", value)
    }

    fn from_graph_list(value: &GraphValue, _: super::private::Token) -> ValkeyResult<Vec<Self>> {
        match value {
            GraphValue::VectorF32(v) => Ok(v.clone()),
            other => mismatch("a vector_f32", other),
        }
    }
}

/// `FromGraphValue` for a type read from one variant, unchanged.
macro_rules! from_variant {
    ($ty:ty, $variant:ident, $what:literal) => {
        impl FromGraphValue for $ty {
            fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
                match value {
                    GraphValue::$variant(v) => Ok(*v),
                    other => mismatch($what, other),
                }
            }
        }
    };
}

from_variant!(GraphDateTime, DateTime, "a datetime");
from_variant!(GraphDate, Date, "a date");
from_variant!(GraphTime, Time, "a time");
from_variant!(GraphDuration, Duration, "a duration");

/// The error for a value outside the range of the type it converts to.
fn out_of_range(what: &str, target: &str) -> GlideError {
    GlideError::Request(format!("{what} outside the range of {target}"))
}

/// A datetime; an error past [`SystemTime`]'s range.
impl FromGraphValue for SystemTime {
    fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
        GraphDateTime::from_graph_value(value)?
            .to_system_time()
            .ok_or_else(|| out_of_range("a datetime", "SystemTime"))
    }
}

/// A duration; an error when it is negative.
impl FromGraphValue for Duration {
    fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
        GraphDuration::from_graph_value(value)?
            .to_std()
            .ok_or_else(|| out_of_range("a negative duration", "std::time::Duration"))
    }
}

/// For the `chrono` and `time` features: `From<$graph> for $target` where
/// the conversion can't fail, `TryFrom` (`None` out of range) otherwise, and
/// `FromGraphValue for $target` either way.
#[cfg(any(feature = "chrono", feature = "time"))]
macro_rules! convert {
    ($feature:literal, $graph:ident, $what:literal, $target:ty, try $v:ident => $convert:expr) => {
        #[doc = concat!("Fails with [`GlideError::Request`] outside the range of `", stringify!($target), "`.")]
        #[cfg_attr(docsrs, doc(cfg(feature = $feature)))]
        impl TryFrom<$graph> for $target {
            type Error = GlideError;

            fn try_from($v: $graph) -> Result<Self, GlideError> {
                $convert.ok_or_else(|| out_of_range($what, stringify!($target)))
            }
        }

        #[cfg_attr(docsrs, doc(cfg(feature = $feature)))]
        impl FromGraphValue for $target {
            fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
                $graph::from_graph_value(value)?.try_into()
            }
        }
    };
    ($feature:literal, $graph:ident, $what:literal, $target:ty, from $v:ident => $convert:expr) => {
        #[cfg_attr(docsrs, doc(cfg(feature = $feature)))]
        impl From<$graph> for $target {
            fn from($v: $graph) -> Self {
                $convert
            }
        }

        #[cfg_attr(docsrs, doc(cfg(feature = $feature)))]
        impl FromGraphValue for $target {
            fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
                $graph::from_graph_value(value).map(Into::into)
            }
        }
    };
}

#[cfg(feature = "chrono")]
mod chrono_types {
    use super::*;
    use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, Utc};

    convert!("chrono", GraphDateTime, "a datetime", DateTime<Utc>, try v => {
        DateTime::from_timestamp(v.0, 0)
    });
    convert!("chrono", GraphDate, "a date", NaiveDate, try v => {
        DateTime::from_timestamp(v.0, 0).map(|t| t.date_naive())
    });
    // A GraphTime is below 86400 seconds.
    convert!(
        "chrono",
        GraphTime,
        "a time",
        NaiveTime,
        from v => {
            NaiveTime::from_num_seconds_from_midnight_opt(v.0, 0)
                .expect("a GraphTime is within a day")
        }
    );
    convert!("chrono", GraphDuration, "a duration", TimeDelta, try v => {
        TimeDelta::try_seconds(v.0)
    });
}

#[cfg(feature = "time")]
mod time_types {
    use super::*;
    use time::{Date, OffsetDateTime, Time};

    convert!("time", GraphDateTime, "a datetime", OffsetDateTime, try v => {
        OffsetDateTime::from_unix_timestamp(v.0).ok()
    });
    convert!("time", GraphDate, "a date", Date, try v => {
        OffsetDateTime::from_unix_timestamp(v.0)
            .ok()
            .map(OffsetDateTime::date)
    });
    // A GraphTime is below 86400 seconds, so each part fits its range.
    convert!(
        "time",
        GraphTime,
        "a time",
        Time,
        from v => {
            let s = v.0;
            Time::from_hms((s / 3600) as u8, (s % 3600 / 60) as u8, (s % 60) as u8)
                .expect("a GraphTime is within a day")
        }
    );
    convert!(
        "time",
        GraphDuration,
        "a duration",
        time::Duration,
        from v => time::Duration::seconds(v.0)
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_point_holds_only_coordinates_in_the_servers_bounds() {
        assert!(Point::new(-90.0, 180.0).is_some());
        assert!(Point::new(90.0, -180.0).is_some());
        assert!(Point::new(90.5, 0.0).is_none());
        assert!(Point::new(0.0, -180.5).is_none());
        assert!(Point::new(f64::NAN, 0.0).is_none());
        assert!(Point::new(0.0, f64::INFINITY).is_none());
        let p = Point::new(1.5, -2.25).unwrap();
        assert_eq!((p.latitude(), p.longitude()), (1.5, -2.25));
    }

    #[test]
    fn a_time_holds_only_seconds_within_a_day() {
        assert_eq!(
            GraphTime::from_seconds_since_midnight(86399).map(|t| t.seconds_since_midnight()),
            Some(86399)
        );
        assert_eq!(GraphTime::from_seconds_since_midnight(86400), None);
    }

    #[test]
    fn a_date_counts_the_day_its_seconds_fall_on() {
        for (seconds, days) in [
            (1_577_923_200, 18263),
            (1_577_923_201, 18263),
            (1_577_919_600, 18262),
            (-1, -1),
            (-86_400, -1),
            (-86_401, -2),
            (i64::MIN, i64::MIN.div_euclid(DAY)),
        ] {
            assert_eq!(
                GraphDate::from_unix_seconds(seconds).days_since_epoch(),
                days,
                "{seconds}"
            );
        }
    }

    #[test]
    fn a_datetime_converts_to_system_time_on_both_sides_of_the_epoch() {
        let at = |s| {
            GraphDateTime::from_unix_seconds(s)
                .to_system_time()
                .unwrap()
        };
        assert_eq!(at(0), UNIX_EPOCH);
        assert_eq!(
            at(1_577_874_030),
            UNIX_EPOCH + Duration::from_secs(1_577_874_030)
        );
        assert_eq!(at(-1), UNIX_EPOCH - Duration::from_secs(1));
    }

    #[test]
    fn a_negative_duration_has_no_std_duration() {
        let std = |s| GraphDuration::from_seconds(s).to_std();
        assert_eq!(std(0), Some(Duration::ZERO));
        assert_eq!(std(i64::MAX), Some(Duration::from_secs(i64::MAX as u64)));
        assert_eq!(std(-1), None);
    }

    /// `(years, months, days, hours, minutes, seconds)` of a duration.
    fn split(seconds: i64) -> (i64, i32, i32, i32, i32, i32) {
        let d = GraphDuration::from_seconds(seconds);
        (
            d.years(),
            d.months(),
            d.days(),
            d.hours(),
            d.minutes(),
            d.seconds(),
        )
    }

    /// Expected values from falkordb-py's own split,
    /// `relativedelta(datetime.fromtimestamp(s, timezone.utc), epoch)`
    /// (python-dateutil 2.9).
    #[test]
    fn a_duration_splits_as_falkordb_py_does() {
        for (seconds, want) in [
            (0, (0, 0, 0, 0, 0, 0)),
            (-1, (0, 0, 0, 0, 0, -1)),
            (-86_400, (0, 0, -1, 0, 0, 0)),
            (3661, (0, 0, 0, 1, 1, 1)),
            // P1M and P31D arrive alike; P30D stays days.
            (2_678_400, (0, 1, 0, 0, 0, 0)),
            (2_592_000, (0, 0, 30, 0, 0, 0)),
            // February 1970 has 28 days.
            (5_097_600, (0, 2, 0, 0, 0, 0)),
            (31_536_000, (1, 0, 0, 0, 0, 0)),
            (1_577_874_030, (50, 0, 0, 10, 20, 30)),
            // Back from the epoch: December 1969 has 31 days.
            (-2_678_400, (0, -1, 0, 0, 0, 0)),
            (-2_678_401, (0, -1, 0, 0, 0, -1)),
            (-2_592_000, (0, 0, -30, 0, 0, 0)),
            (-31_536_000, (-1, 0, 0, 0, 0, 0)),
            (-2_208_988_800, (-70, 0, 0, 0, 0, 0)),
            (-2_208_988_801, (-70, 0, 0, 0, 0, -1)),
        ] {
            assert_eq!(split(seconds), want, "{seconds}");
        }
    }

    /// The extremes split without overflow, and the parts add back up.
    #[test]
    fn the_extreme_durations_split_without_overflow() {
        for seconds in [i64::MIN, i64::MAX] {
            let (years, months, days, hours, minutes, secs) = split(seconds);
            let months = i128::from(years) * 12 + i128::from(months);
            let rest = ((i128::from(days) * 24 + i128::from(hours)) * 60 + i128::from(minutes))
                * 60
                + i128::from(secs);
            assert_eq!(month_start(months) + rest, i128::from(seconds));
        }
    }

    #[test]
    fn civil_dates_round_trip_through_day_counts() {
        for days in [-719_528, -1, 0, 59, 60, 18_263, 2_932_896, 35_804_436_000] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days, "{y}-{m}-{d}");
        }
        assert_eq!(civil_from_days(18_263), (2020, 1, 2));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        // 2000 is a leap year, 1900 isn't.
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(
            days_from_civil(1900, 3, 1) - days_from_civil(1900, 2, 28),
            1
        );
    }

    fn read<T: FromGraphValue>(value: GraphValue) -> ValkeyResult<T> {
        T::from_graph_value(&value)
    }

    fn message<T: fmt::Debug>(result: ValkeyResult<T>) -> String {
        match result {
            Err(GlideError::Request(m)) => m,
            other => panic!("expected a request error, got {other:?}"),
        }
    }

    /// One test per type: reading a date as `$ty` fails naming `$what`.
    macro_rules! reads_only_its_own_value {
        ($name:ident, $ty:ty, $what:literal) => {
            #[test]
            fn $name() {
                let date = GraphValue::Date(GraphDate::from_unix_seconds(0));
                let other = if $what == "a date" {
                    GraphValue::Integer(0)
                } else {
                    date
                };
                let got = if $what == "a date" { "integer" } else { "date" };
                assert_eq!(
                    message(read::<$ty>(other)),
                    format!("expected {}, got {got}", $what)
                );
            }
        };
    }

    reads_only_its_own_value!(
        a_graph_datetime_reads_only_a_datetime,
        GraphDateTime,
        "a datetime"
    );
    reads_only_its_own_value!(a_graph_date_reads_only_a_date, GraphDate, "a date");
    reads_only_its_own_value!(a_graph_time_reads_only_a_time, GraphTime, "a time");
    reads_only_its_own_value!(
        a_graph_duration_reads_only_a_duration,
        GraphDuration,
        "a duration"
    );
    reads_only_its_own_value!(a_point_reads_only_a_point, Point, "a point");
    reads_only_its_own_value!(
        a_system_time_reads_only_a_datetime,
        SystemTime,
        "a datetime"
    );
    reads_only_its_own_value!(a_std_duration_reads_only_a_duration, Duration, "a duration");

    #[test]
    fn a_mismatch_names_each_new_type() {
        for (value, name) in [
            (GraphValue::Point(Point::new(0.0, 0.0).unwrap()), "point"),
            (GraphValue::VectorF32(vec![]), "vector_f32"),
            (
                GraphValue::DateTime(GraphDateTime::from_unix_seconds(0)),
                "datetime",
            ),
            (GraphValue::Date(GraphDate::from_unix_seconds(0)), "date"),
            (
                GraphValue::Time(GraphTime::from_seconds_since_midnight(0).unwrap()),
                "time",
            ),
            (
                GraphValue::Duration(GraphDuration::from_seconds(0)),
                "duration",
            ),
        ] {
            assert_eq!(
                message(read::<i64>(value)),
                format!("expected an integer, got {name}")
            );
        }
    }

    #[test]
    fn a_vector_reads_as_vec_f32_only() {
        let v = GraphValue::VectorF32(vec![0.5, f32::NAN]);
        let got: Vec<f32> = read(v.clone()).unwrap();
        assert_eq!(got[0], 0.5);
        assert!(got[1].is_nan());
        assert_eq!(read::<Option<Vec<f32>>>(GraphValue::Null).unwrap(), None);
        assert_eq!(
            read::<Vec<Vec<f32>>>(GraphValue::List(vec![GraphValue::VectorF32(vec![1.0])]))
                .unwrap(),
            [[1.0]]
        );
        assert_eq!(
            message(read::<Vec<f32>>(GraphValue::List(vec![]))),
            "expected a vector_f32, got list"
        );
        assert_eq!(
            message(read::<Vec<f64>>(v.clone())),
            "expected a list, got vector_f32"
        );
        assert_eq!(
            message(read::<f32>(GraphValue::Double(0.5))),
            "expected a vector_f32, read as Vec<f32>, got double"
        );
    }

    #[test]
    fn std_types_read_in_their_range_only() {
        let dt = GraphValue::DateTime(GraphDateTime::from_unix_seconds(-1));
        assert_eq!(
            read::<SystemTime>(dt).unwrap(),
            UNIX_EPOCH - Duration::from_secs(1)
        );
        let du = |s| GraphValue::Duration(GraphDuration::from_seconds(s));
        assert_eq!(read::<Duration>(du(90)).unwrap(), Duration::from_secs(90));
        assert_eq!(
            message(read::<Duration>(du(-1))),
            "a negative duration outside the range of std::time::Duration"
        );
    }

    /// A one-cell result, to read `value` through [`super::super::GraphRow::get`].
    #[cfg(any(feature = "chrono", feature = "time"))]
    fn row_of(value: GraphValue) -> super::super::GraphResult {
        super::super::GraphResult {
            columns: vec!["c".into()],
            rows: vec![vec![value]],
            statistics: Default::default(),
        }
    }

    /// 01:02:03: hours, minutes and seconds all differ.
    #[cfg(any(feature = "chrono", feature = "time"))]
    const ONE_TWO_THREE: u32 = 3723;

    #[cfg(feature = "chrono")]
    #[test]
    fn values_convert_to_chrono_types() {
        use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, Utc};
        let dt = DateTime::<Utc>::try_from(GraphDateTime::from_unix_seconds(-1)).unwrap();
        assert_eq!(dt.timestamp(), -1);
        let day = |s| NaiveDate::try_from(GraphDate::from_unix_seconds(s)).unwrap();
        assert_eq!(
            day(1_577_919_600),
            NaiveDate::from_ymd_opt(2020, 1, 1).unwrap()
        );
        assert_eq!(day(-1), NaiveDate::from_ymd_opt(1969, 12, 31).unwrap());
        let time = |s| NaiveTime::from(GraphTime::from_seconds_since_midnight(s).unwrap());
        assert_eq!(
            time(ONE_TWO_THREE),
            NaiveTime::from_hms_opt(1, 2, 3).unwrap()
        );
        assert_eq!(time(86399), NaiveTime::from_hms_opt(23, 59, 59).unwrap());
        let delta = TimeDelta::try_from(GraphDuration::from_seconds(-86_400)).unwrap();
        assert_eq!(delta, TimeDelta::days(-1));
    }

    #[cfg(feature = "chrono")]
    #[test]
    fn chrono_conversions_fail_out_of_range() {
        use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
        for (err, target) in [
            (
                message(DateTime::<Utc>::try_from(GraphDateTime::from_unix_seconds(
                    i64::MAX,
                ))),
                "a datetime outside the range of DateTime<Utc>",
            ),
            (
                message(NaiveDate::try_from(GraphDate::from_unix_seconds(i64::MIN))),
                "a date outside the range of NaiveDate",
            ),
            (
                message(TimeDelta::try_from(GraphDuration::from_seconds(i64::MIN))),
                "a duration outside the range of TimeDelta",
            ),
        ] {
            assert_eq!(err, target);
        }
    }

    #[cfg(feature = "chrono")]
    #[test]
    fn chrono_types_read_from_a_row() {
        use chrono::{NaiveDate, NaiveTime};
        let time = GraphValue::Time(GraphTime::from_seconds_since_midnight(ONE_TWO_THREE).unwrap());
        let res = row_of(time);
        let row = res.rows().next().unwrap();
        assert_eq!(
            row.get::<NaiveTime>(0).unwrap(),
            NaiveTime::from_hms_opt(1, 2, 3).unwrap()
        );
        assert_eq!(
            message(row.get::<NaiveDate>(0)),
            "graph column index 0: expected a date, got time"
        );
    }

    #[cfg(feature = "time")]
    #[test]
    fn values_convert_to_time_types() {
        use time::{Date, Month, OffsetDateTime, Time};
        let dt = OffsetDateTime::try_from(GraphDateTime::from_unix_seconds(-1)).unwrap();
        assert_eq!(dt.unix_timestamp(), -1);
        assert_eq!(dt.offset(), time::UtcOffset::UTC);
        let day = |s| Date::try_from(GraphDate::from_unix_seconds(s)).unwrap();
        assert_eq!(
            day(1_577_919_600),
            Date::from_calendar_date(2020, Month::January, 1).unwrap()
        );
        assert_eq!(
            day(-1),
            Date::from_calendar_date(1969, Month::December, 31).unwrap()
        );
        let t = |s| Time::from(GraphTime::from_seconds_since_midnight(s).unwrap());
        assert_eq!(t(ONE_TWO_THREE), Time::from_hms(1, 2, 3).unwrap());
        assert_eq!(t(86399), Time::from_hms(23, 59, 59).unwrap());
        let d = time::Duration::from(GraphDuration::from_seconds(i64::MIN));
        assert_eq!(d.whole_seconds(), i64::MIN);
    }

    #[cfg(feature = "time")]
    #[test]
    fn time_conversions_fail_out_of_range() {
        use time::{Date, OffsetDateTime};
        // time's default range is years -9999 to 9999.
        assert_eq!(
            message(OffsetDateTime::try_from(GraphDateTime::from_unix_seconds(
                253_402_300_800
            ))),
            "a datetime outside the range of OffsetDateTime"
        );
        assert_eq!(
            message(Date::try_from(GraphDate::from_unix_seconds(
                -377_705_116_801
            ))),
            "a date outside the range of Date"
        );
    }

    #[cfg(feature = "time")]
    #[test]
    fn time_types_read_from_a_row() {
        use time::{Date, Time};
        let time = GraphValue::Time(GraphTime::from_seconds_since_midnight(ONE_TWO_THREE).unwrap());
        let res = row_of(time);
        let row = res.rows().next().unwrap();
        assert_eq!(
            row.get::<Time>(0).unwrap(),
            Time::from_hms(1, 2, 3).unwrap()
        );
        assert_eq!(
            message(row.get::<Date>(0)),
            "graph column index 0: expected a date, got time"
        );
    }
}
