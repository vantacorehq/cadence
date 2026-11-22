# cadence

Cron expressions and **battle-ready orchestrator**.

Pure Rust. Zero dependencies.

## New in this version

- Overlap protection (Skip if previous still running)
- Retry with exponential backoff
- Per-job timeouts
- Live TUI dashboard

## Why

Almost every service needs reliable scheduled work.
**cadence** parses cron, fires jobs, and now refuses to pile up overlapping runs, retries failures, and shows you what is happening right now.

## Usage

```rust
use cadence::orchestrator::{JobConfig, Orchestrator, OverlapPolicy};

let orch = Orchestrator::new();
orch.add_job(
    JobConfig {
        name: "reports".into(),
        cron: "0 6 * * *".into(),
        timeout_secs: 300,
        max_retries: 3,
        overlap: OverlapPolicy::Skip,
    },
    || {
        // your work
    },
).unwrap();

// cadence::tui::run_dashboard(&orch);
```

## License

MIT
