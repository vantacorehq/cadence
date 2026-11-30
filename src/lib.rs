//! Cadence: UTC cron parsing and a dependency-free job scheduler.

pub mod orchestrator;
pub mod tui;

pub use orchestrator::{JobConfig, JobState, Orchestrator, OverlapPolicy};

use std::time::{SystemTime, UNIX_EPOCH};

/// A parsed five-field cron expression (minute hour day month weekday).
/// Day-of-month and day-of-week follow traditional cron OR semantics when
/// both fields are restricted. All timestamps are interpreted as UTC.
#[derive(Clone, Debug)]
pub struct Cron {
    pub source: String,
    minutes: [bool; 60],
    hours: [bool; 24],
    days: [bool; 32],
    months: [bool; 13],
    weekdays: [bool; 7],
    day_any: bool,
    weekday_any: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub message: String,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ParseError {}

impl ParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

fn parse_number(value: &str, min: u8, max: u8, field: &str) -> Result<u8, ParseError> {
    let number = value
        .parse::<u8>()
        .map_err(|_| ParseError::new(format!("invalid {} value: {}", field, value)))?;
    if number < min || number > max {
        return Err(ParseError::new(format!(
            "{} value {} is outside {}..={}",
            field, number, min, max
        )));
    }
    Ok(number)
}

fn parse_field<const N: usize>(
    value: &str,
    min: u8,
    max: u8,
    field: &str,
    sunday_alias: bool,
) -> Result<[bool; N], ParseError> {
    let mut selected = [false; N];
    if value.is_empty() {
        return Err(ParseError::new(format!("empty {} field", field)));
    }

    for part in value.split(',') {
        if part.is_empty() {
            return Err(ParseError::new(format!("empty item in {} field", field)));
        }
        let mut slash = part.split('/');
        let range = slash.next().unwrap_or_default();
        let step = match slash.next() {
            Some(raw) => {
                if slash.next().is_some() {
                    return Err(ParseError::new(format!(
                        "too many '/' in {} item: {}",
                        field, part
                    )));
                }
                let parsed = raw
                    .parse::<u8>()
                    .map_err(|_| ParseError::new(format!("invalid {} step: {}", field, raw)))?;
                if parsed == 0 {
                    return Err(ParseError::new(format!("{} step must be positive", field)));
                }
                parsed
            }
            None => 1,
        };

        let (start, end) = if range == "*" {
            (min, max)
        } else if let Some((left, right)) = range.split_once('-') {
            let start = parse_number(left, min, max, field)?;
            let end = parse_number(right, min, max, field)?;
            if start > end {
                return Err(ParseError::new(format!(
                    "descending {} range: {}",
                    field, range
                )));
            }
            (start, end)
        } else {
            let start = parse_number(range, min, max, field)?;
            (start, if part.contains('/') { max } else { start })
        };

        let mut current = start;
        while current <= end {
            let index = if sunday_alias && current == 7 {
                0
            } else {
                current as usize
            };
            if index >= N {
                return Err(ParseError::new(format!("{} index out of range", field)));
            }
            selected[index] = true;
            match current.checked_add(step) {
                Some(next) => current = next,
                None => break,
            }
        }
    }

    if !selected.iter().any(|value| *value) {
        return Err(ParseError::new(format!(
            "{} field selects no values",
            field
        )));
    }
    Ok(selected)
}

impl Cron {
    pub fn parse(expression: &str) -> Result<Self, ParseError> {
        let fields: Vec<&str> = expression.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(ParseError::new(
                "cron expression must contain exactly five fields",
            ));
        }
        let days = parse_field::<32>(fields[2], 1, 31, "day-of-month", false)?;
        let weekdays = parse_field::<7>(fields[4], 0, 7, "day-of-week", true)?;
        Ok(Self {
            source: expression.to_owned(),
            minutes: parse_field::<60>(fields[0], 0, 59, "minute", false)?,
            hours: parse_field::<24>(fields[1], 0, 23, "hour", false)?,
            days,
            months: parse_field::<13>(fields[3], 1, 12, "month", false)?,
            weekdays,
            day_any: days[1..].iter().all(|selected| *selected),
            weekday_any: weekdays.iter().all(|selected| *selected),
        })
    }

    pub fn matches_unix(&self, timestamp: i64) -> bool {
        let days_since_epoch = timestamp.div_euclid(86_400);
        let seconds_in_day = timestamp.rem_euclid(86_400);
        let minute = (seconds_in_day / 60 % 60) as usize;
        let hour = (seconds_in_day / 3_600) as usize;
        let (_, month, day) = civil_from_days(days_since_epoch);
        let weekday = (days_since_epoch + 4).rem_euclid(7) as usize;

        self.minutes[minute]
            && self.hours[hour]
            && self.months[month as usize]
            && if self.day_any && self.weekday_any {
                true
            } else if self.day_any {
                self.weekdays[weekday]
            } else if self.weekday_any {
                self.days[day as usize]
            } else {
                self.days[day as usize] || self.weekdays[weekday]
            }
    }

    pub fn matches(&self, timestamp: &DateTime) -> bool {
        self.matches_unix(timestamp.unix_seconds())
    }

    pub fn describe(&self) -> String {
        format!("UTC cron schedule: {}", self.source)
    }

    pub fn upcoming(&self, start: DateTime, count: usize) -> Vec<DateTime> {
        let mut results = Vec::with_capacity(count.min(1_000));
        let mut cursor = start.unix_seconds();
        for _ in 0..count.min(1_000) {
            let Some(next) = self.next_after(cursor) else {
                break;
            };
            results.push(DateTime::from_unix_seconds(next));
            cursor = next;
        }
        results
    }

    /// Find the next matching UTC minute strictly after the given timestamp.
    pub fn next_after<T: Into<i64>>(&self, timestamp: T) -> Option<i64> {
        let timestamp = timestamp.into();
        let mut candidate = timestamp.div_euclid(60).checked_add(1)?.checked_mul(60)?;
        const SEARCH_LIMIT_MINUTES: i64 = 5 * 366 * 24 * 60;
        for _ in 0..SEARCH_LIMIT_MINUTES {
            if self.matches_unix(candidate) {
                return Some(candidate);
            }
            candidate = candidate.checked_add(60)?;
        }
        None
    }
}

fn civil_from_days(days: i64) -> (i64, u8, u8) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 }.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month as u8, day as u8)
}

/// UTC Unix timestamp wrapper used by scheduler status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DateTime(i64);

impl DateTime {
    pub fn now_utc() -> Self {
        Self::now()
    }

    pub fn now() -> Self {
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            .min(i64::MAX as u64) as i64;
        Self(seconds)
    }

    pub const fn from_unix_seconds(seconds: i64) -> Self {
        Self(seconds)
    }

    pub const fn unix_seconds(self) -> i64 {
        self.0
    }
}

impl From<DateTime> for i64 {
    fn from(value: DateTime) -> Self {
        value.0
    }
}

impl std::fmt::Display for DateTime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Backwards-compatible name for the orchestrator.
pub type Scheduler = Orchestrator;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_wildcards_steps_lists_and_ranges() {
        let cron = Cron::parse("*/15 9-17 1,15 * 1-5").unwrap();
        assert!(cron.matches_unix(1_704_110_400));
        assert!(!cron.matches_unix(1_704_110_460));
    }

    #[test]
    fn rejects_invalid_expressions() {
        for expression in ["", "* * * *", "60 * * * *", "*/0 * * * *", "5-2 * * * *"] {
            assert!(Cron::parse(expression).is_err(), "accepted {}", expression);
        }
    }

    #[test]
    fn sunday_seven_is_an_alias_for_zero() {
        let zero = Cron::parse("0 0 * * 0").unwrap();
        let seven = Cron::parse("0 0 * * 7").unwrap();
        assert_eq!(
            zero.matches_unix(1_704_585_600),
            seven.matches_unix(1_704_585_600)
        );
    }

    #[test]
    fn next_after_is_strictly_later() {
        let cron = Cron::parse("*/5 * * * *").unwrap();
        assert_eq!(cron.next_after(0), Some(300));
    }

    #[test]
    fn minute_field_is_bounded_to_zero_through_fifty_nine() {
        let every_fifteen = Cron::parse("*/15 * * * *").unwrap();
        assert!(every_fifteen.matches_unix(1_704_110_400));
        assert!(!every_fifteen.matches_unix(1_704_110_460));
    }

    #[test]
    fn date_conversion_handles_epoch_and_leap_day() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
    }
}
