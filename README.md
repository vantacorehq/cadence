<p align="center">
  <img src="banner.svg" alt="cadence" width="100%">
</p>

<p align="center">
  <b>Cron expressions & embedded job scheduler</b><br>
  next-fire \u00b7 describe \u00b7 in-process ticker \u00b7 zero dependencies
</p>

<p align="center">
  <img src="https://img.shields.io/badge/rust-stable-orange?style=flat-square" alt="rust">
  <img src="https://img.shields.io/badge/license-MIT-blue?style=flat-square" alt="license">
  <img src="https://img.shields.io/badge/deps-zero-brightgreen?style=flat-square" alt="deps">
</p>

---

## Why

Almost every service needs "run this at 09:30 on weekdays".  
**cadence** parses standard cron, tells you the next fire times, and can tick jobs inside your process \u2014 no OS crontab, no extra crates.

## Install

```sh
cargo install --path .
# or
cargo build --release
```

## CLI

```sh
cadence "30 9 * * MON-FRI"
cadence next "*/15 * * * *"
cadence upcoming "0 0 * * *" -n 10
cadence describe "0 12 * * 0"
cadence match "0 * * * *"
```

## Library

```rust
use cadence::{Cron, DateTime, Scheduler};

let cron = Cron::parse("30 9 * * MON-FRI")?;
println!("{}", cron.describe());
let next = cron.next_after(DateTime::now_utc());

let sched = Scheduler::start(vec![
    ("reports".into(), "0 6 * * *".into(), || {
        println!("generate daily report");
    }),
])?;
sched.stop();
```

## Expression syntax

```
min hour dom month dow
* * * * *
```

Supports `*`, ranges, steps, lists, month/dow names. UTC in-tree (no chrono).

## License

MIT \u00b7 Copyright 2026 vantacorehq
