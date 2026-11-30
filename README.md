# cadence

**A dependency-free UTC cron scheduler with overlap control, retries and a live status view.**

Cadence parses standard five-field numeric cron expressions and executes registered jobs on worker threads. It is deliberately explicit about the limits of safe thread cancellation: a timeout is a watchdog, not a way to kill a Rust thread.

## Features

- Five-field cron parser: wildcards, lists, ranges and positive steps
- UTC scheduling with traditional cron day-of-month/day-of-week OR semantics
- Overlap policies: skip, queue one pending run, or allow concurrent runs
- Panic isolation with bounded exponential-backoff retries
- Per-run watchdog timeouts and observable timed-out state
- ANSI dashboard with a testable text renderer
- Standard library only; no runtime or third-party dependencies

## Quick start

```toml
[dependencies]
cadence = { git = "https://github.com/vantacorehq/cadence" }
```

```rust
use cadence::{JobConfig, Orchestrator, OverlapPolicy};

fn main() {
    let scheduler = Orchestrator::new();

    scheduler.add_job(
        JobConfig {
            name: "daily-reports".into(),
            cron: "0 6 * * *".into(),
            timeout_secs: 300,
            max_retries: 3,
            overlap: OverlapPolicy::Skip,
        },
        || println!("running reports"),
    ).expect("valid job");

    scheduler.run(); // blocks until scheduler.stop() is called
}
```

For a dashboard, run the scheduler on a worker thread and call
`cadence::tui::run_dashboard(&scheduler)` on the controlling thread. Call
`scheduler.stop()` from the controlling thread to stop both loops.

## Cron syntax

Fields are `minute hour day-of-month month day-of-week`.

| Field | Range |
|---|---:|
| Minute | 0–59 |
| Hour | 0–23 |
| Day of month | 1–31 |
| Month | 1–12 |
| Day of week | 0–7 (Sunday is 0 or 7) |

Supported forms include `*`, `*/5`, `1,5,10`, `1-5`, and `1-10/2`.
Month and weekday names, seconds, macros, and timezone databases are not
implemented. Expressions are evaluated in UTC. When both day-of-month and
day-of-week are restricted, either field may match, following traditional cron
semantics.

## Runtime behavior and limits

- `Skip` drops a scheduled occurrence while the same job is active.
- `Queue` retains at most one pending occurrence and starts it after the active
  run completes.
- `Allow` starts a separate worker for each scheduled occurrence.
- Panics are caught at the worker boundary. The scheduler retries failures up
  to `max_retries`, using bounded exponential backoff.
- A timeout marks the run as timed out. **It does not terminate the worker**:
  Rust does not provide safe forced thread cancellation. The scheduler waits
  for that worker to return before retrying the job. Use cooperative
  cancellation inside long-running job code when hard shutdown is required.
- Calling `stop()` stops the scheduler loop. Already-running worker threads
  are not forcibly terminated.

## Tests

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

## License

MIT
