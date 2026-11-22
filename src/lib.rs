//! Cadence — cron expressions and embedded scheduler.
//!
//! Parse standard 5-field cron, compute next fire times, describe schedules,
//! and run an in-process ticker. Pure Rust. Zero dependencies.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// UTC civil datetime (second resolution).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DateTime {
    pub year: i32,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
}

impl DateTime {
    pub fn now_utc() -> Self {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        Self::from_unix(secs)
    }

    pub fn from_unix(secs: i64) -> Self {
        let s = ((secs % 86400) + 86400) % 86400;
        let days = if secs >= 0 {
            secs / 86400
        } else {
            (secs - 86399) / 86400
        };
        let second = (s % 60) as u8;
        let minute = ((s / 60) % 60) as u8;
        let hour = (s / 3600) as u8;

        let z = days + 719468;
        let era = if z >= 0 { z } else { z - 146096 } / 146097;
        let doe = (z - era * 146097) as u32;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
        let y = yoe as i32 + era as i32 * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let y = if m <= 2 { y + 1 } else { y };

        Self {
            year: y,
            month: m as u8,
            day: d as u8,
            hour,
            minute,
            second,
        }
    }

    pub fn to_unix(self) -> i64 {
        let y = self.year as i64;
        let m = self.month as i64;
        let d = self.day as i64;
        let y = if m <= 2 { y - 1 } else { y };
        let era = if y >= 0 { y } else { y - 399 } / 400;
        let yoe = (y - era * 400) as u32;
        let mp = if m > 2 { m - 3 } else { m + 9 };
        let doy = (153 * mp as u32 + 2) / 5 + d as u32 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        let days = era * 146097 + doe as i64 - 719468;
        days * 86400
            + self.hour as i64 * 3600
            + self.minute as i64 * 60
            + self.second as i64
    }

    pub fn weekday(self) -> u8 {
        let days = self.to_unix().div_euclid(86400);
        let w = (days + 4).rem_euclid(7);
        w as u8
    }

    pub fn add_seconds(self, n: i64) -> Self {
        Self::from_unix(self.to_unix() + n)
    }
}

impl fmt::Display for DateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02} UTC",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        )
    }
}

#[derive(Debug, Clone)]
struct Field {
    values: BTreeSet<u8>,
}

impl Field {
    fn parse(s: &str, min: u8, max: u8, names: &[(&str, u8)]) -> Result<Self, ParseError> {
        let mut values = BTreeSet::new();
        for part in s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let (base, step) = match part.split_once('/') {
                Some((b, st)) => {
                    let step: u8 = st
                        .parse()
                        .map_err(|_| ParseError::msg(format!("bad step '{}'", st)))?;
                    if step == 0 {
                        return Err(ParseError::msg("step cannot be 0"));
                    }
                    (b, step)
                }
                None => (part, 1u8),
            };
            if base == "*" {
                let mut v = min;
                while v <= max {
                    values.insert(v);
                    v = v.saturating_add(step);
                    if step == 1 && v == 0 {
                        break;
                    }
                }
                continue;
            }
            let (lo, hi) = if let Some((a, b)) = base.split_once('-') {
                (parse_value(a, min, max, names)?, parse_value(b, min, max, names)?)
            } else {
                let v = parse_value(base, min, max, names)?;
                (v, v)
            };
            if lo > hi {
                return Err(ParseError::msg(format!("range {}-{} inverted", lo, hi)));
            }
            let mut v = lo;
            while v <= hi {
                if v >= min && v <= max {
                    values.insert(v);
                }
                let next = v.saturating_add(step);
                if next <= v {
                    break;
                }
                v = next;
            }
        }
        if values.is_empty() {
            return Err(ParseError::msg(format!("empty field '{}'", s)));
        }
        Ok(Self { values })
    }
}

fn parse_value(s: &str, min: u8, max: u8, names: &[(&str, u8)]) -> Result<u8, ParseError> {
    let s = s.trim();
    for (name, val) in names {
        if s.eq_ignore_ascii_case(name) {
            return Ok(*val);
        }
    }
    let v: u8 = s
        .parse()
        .map_err(|_| ParseError::msg(format!("bad value '{}'", s)))?;
    if v < min || v > max {
        return Err(ParseError::msg(format!(
            "value {} out of range {}\u2013{}",
            v, min, max
        )));
    }
    Ok(v)
}

const MONTH_NAMES: &[(&str, u8)] = &[
    ("JAN", 1), ("FEB", 2), ("MAR", 3), ("APR", 4), ("MAY", 5), ("JUN", 6),
    ("JUL", 7), ("AUG", 8), ("SEP", 9), ("OCT", 10), ("NOV", 11), ("DEC", 12),
];

const DOW_NAMES: &[(&str, u8)] = &[
    ("SUN", 0), ("MON", 1), ("TUE", 2), ("WED", 3),
    ("THU", 4), ("FRI", 5), ("SAT", 6),
];

#[derive(Debug, Clone)]
pub struct Cron {
    minute: Field,
    hour: Field,
    dom: Field,
    month: Field,
    dow: Field,
    pub source: String,
}

#[derive(Debug, Clone)]
pub struct ParseError {
    pub message: String,
}

impl ParseError {
    fn msg(m: impl Into<String>) -> Self {
        Self { message: m.into() }
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ParseError {}

impl FromStr for Cron {
    type Err = ParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Cron::parse(s)
    }
}

impl Cron {
    pub fn parse(expr: &str) -> Result<Self, ParseError> {
        let expr = expr.trim();
        let parts: Vec<&str> = expr.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(ParseError::msg(format!(
                "expected 5 fields, got {} ({})",
                parts.len(),
                expr
            )));
        }
        let minute = Field::parse(parts[0], 0, 59, &[])?;
        let hour = Field::parse(parts[1], 0, 23, &[])?;
        let dom = Field::parse(parts[2], 1, 31, &[])?;
        let month = Field::parse(parts[3], 1, 12, MONTH_NAMES)?;
        let mut dow = Field::parse(parts[4], 0, 7, DOW_NAMES)?;
        if dow.values.remove(&7) {
            dow.values.insert(0);
        }
        Ok(Self {
            minute,
            hour,
            dom,
            month,
            dow,
            source: expr.to_string(),
        })
    }

    pub fn matches(&self, dt: &DateTime) -> bool {
        self.minute.contains(dt.minute)
            && self.hour.contains(dt.hour)
            && self.month.contains(dt.month)
            && self.dom.contains(dt.day)
            && self.dow.contains(dt.weekday())
    }

    pub fn next_after(&self, after: DateTime) -> Option<DateTime> {
        let mut t = after.add_seconds(60 - after.second as i64);
        t.second = 0;
        for _ in 0..(60 * 24 * 366 * 2) {
            if self.month.contains(t.month)
                && self.dom.contains(t.day)
                && self.dow.contains(t.weekday())
                && self.hour.contains(t.hour)
                && self.minute.contains(t.minute)
            {
                return Some(t);
            }
            t = t.add_seconds(60);
        }
        None
    }

    pub fn upcoming(&self, after: DateTime, n: usize) -> Vec<DateTime> {
        let mut out = Vec::with_capacity(n);
        let mut cursor = after;
        for _ in 0..n {
            match self.next_after(cursor) {
                Some(next) => {
                    out.push(next);
                    cursor = next;
                }
                None => break,
            }
        }
        out
    }

    pub fn describe(&self) -> String {
        let mins: Vec<_> = self.minute.values.iter().copied().collect();
        let hours: Vec<_> = self.hour.values.iter().copied().collect();
        if mins.len() == 1
            && hours.len() == 1
            && self.dom.values.len() == 31
            && self.month.values.len() == 12
            && self.dow.values.len() == 7
        {
            return format!("every day at {:02}:{:02}", hours[0], mins[0]);
        }
        if mins.len() == 1
            && hours.len() == 24
            && self.dom.values.len() == 31
            && self.month.values.len() == 12
            && self.dow.values.len() == 7
        {
            return format!("every hour at minute {}", mins[0]);
        }
        if self.minute.values.len() == 60
            && hours.len() == 24
            && self.dom.values.len() == 31
            && self.month.values.len() == 12
            && self.dow.values.len() == 7
        {
            return "every minute".into();
        }
        if self.dow.values.len() < 7 && self.dom.values.len() == 31 {
            let days: Vec<&str> = self
                .dow
                .values
                .iter()
                .map(|d| match d {
                    0 => "Sun",
                    1 => "Mon",
                    2 => "Tue",
                    3 => "Wed",
                    4 => "Thu",
                    5 => "Fri",
                    6 => "Sat",
                    _ => "?",
                })
                .collect();
            if mins.len() == 1 && hours.len() == 1 {
                return format!(
                    "at {:02}:{:02} on {}",
                    hours[0],
                    mins[0],
                    days.join(",")
                );
            }
            return format!("on {}", days.join(","));
        }
        format!("cron {}", self.source)
    }
}

impl Field {
    fn contains(&self, v: u8) -> bool {
        self.values.contains(&v)
    }
}

pub struct Scheduler {
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

struct Job {
    cron: Cron,
    #[allow(dead_code)]
    name: String,
    run: Arc<dyn Fn() + Send + Sync>,
}

impl Scheduler {
    pub fn start<F>(jobs: Vec<(String, String, F)>) -> Result<Self, ParseError>
    where
        F: Fn() + Send + Sync + 'static,
    {
        let mut parsed = Vec::new();
        for (name, expr, f) in jobs {
            let cron = Cron::parse(&expr)?;
            parsed.push(Job {
                cron,
                name,
                run: Arc::new(f),
            });
        }
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = Arc::clone(&stop);
        let handle = thread::spawn(move || scheduler_loop(parsed, stop2));
        Ok(Self {
            stop,
            handle: Some(handle),
        })
    }

    pub fn stop(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn scheduler_loop(jobs: Vec<Job>, stop: Arc<AtomicBool>) {
    let mut last: Vec<Option<DateTime>> = vec![None; jobs.len()];
    while !stop.load(Ordering::SeqCst) {
        let now = DateTime::now_utc();
        let mut next_wake: Option<DateTime> = None;
        for (i, job) in jobs.iter().enumerate() {
            if job.cron.matches(&now) {
                let already = last[i]
                    .map(|t| {
                        t.year == now.year
                            && t.month == now.month
                            && t.day == now.day
                            && t.hour == now.hour
                            && t.minute == now.minute
                    })
                    .unwrap_or(false);
                if !already {
                    last[i] = Some(now);
                    (job.run)();
                }
            }
            if let Some(n) = job.cron.next_after(now) {
                next_wake = Some(match next_wake {
                    Some(w) if w <= n => w,
                    _ => n,
                });
            }
        }
        let sleep_ms = match next_wake {
            Some(n) => {
                let delta = n.to_unix() - now.to_unix();
                if delta <= 0 {
                    200
                } else {
                    ((delta * 1000).min(1000)) as u64
                }
            }
            None => 1000,
        };
        thread::sleep(Duration::from_millis(sleep_ms.max(100)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_every_minute() {
        let c = Cron::parse("* * * * *").unwrap();
        assert_eq!(c.describe(), "every minute");
        let now = DateTime {
            year: 2026, month: 11, day: 22, hour: 10, minute: 30, second: 15,
        };
        let next = c.next_after(now).unwrap();
        assert_eq!(next.minute, 31);
    }

    #[test]
    fn parse_daily() {
        let c = Cron::parse("30 9 * * *").unwrap();
        assert!(c.describe().contains("09:30"));
    }

    #[test]
    fn parse_weekday_names() {
        let c = Cron::parse("0 12 * * MON-FRI").unwrap();
        let mon = DateTime {
            year: 2026, month: 11, day: 23, hour: 12, minute: 0, second: 0,
        };
        assert_eq!(mon.weekday(), 1);
        assert!(c.matches(&mon));
    }

    #[test]
    fn step_and_list() {
        let c = Cron::parse("*/15 0,12 * * *").unwrap();
        let t = DateTime {
            year: 2026, month: 1, day: 1, hour: 12, minute: 45, second: 0,
        };
        assert!(c.matches(&t));
    }

    #[test]
    fn upcoming_count() {
        let c = Cron::parse("0 * * * *").unwrap();
        let after = DateTime {
            year: 2026, month: 1, day: 1, hour: 0, minute: 0, second: 0,
        };
        let list = c.upcoming(after, 5);
        assert_eq!(list.len(), 5);
        assert_eq!(list[0].hour, 1);
    }

    #[test]
    fn unix_roundtrip() {
        let t = DateTime {
            year: 2026, month: 11, day: 22, hour: 10, minute: 55, second: 30,
        };
        assert_eq!(t, DateTime::from_unix(t.to_unix()));
    }
}
