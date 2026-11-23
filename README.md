# cadence

**Cron expressions + battle-ready job orchestrator.**

Pure Rust · Zero dependencies · Overlap protection · Retries · Timeouts · Live TUI

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

---

## Why

Almost every service needs reliable scheduled work.  
Most cron crates only parse expressions. **cadence** also runs the jobs safely:

- Skip overlapping runs
- Exponential backoff retries
- Per-job timeouts
- Live terminal dashboard

## Quick start

```toml
[dependencies]
cadence = { git = "https://github.com/vantacorehq/cadence" }
```

```rust
use cadence::orchestrator::{JobConfig, Orchestrator, OverlapPolicy};

fn main() {
    let orch = Orchestrator::new();

    orch.add_job(
        JobConfig {
            name: "daily-reports".into(),
            cron: "0 6 * * *".into(),
            timeout_secs: 300,
            max_retries: 3,
            overlap: OverlapPolicy::Skip,
        },
        || {
            // your work here
            println!("running reports...");
        },
    ).expect("valid cron");

    // Optional live dashboard
    // cadence::tui::run_dashboard(&orch);

    orch.run(); // blocks
}
```

## Features

| Feature | Description |
|---------|-------------|
| Cron parser | Standard 5-field expressions |
| Overlap protection | `Skip` / `Queue` / `Allow` |
| Retries | Exponential backoff |
| Timeouts | Kill long-running jobs |
| TUI dashboard | Live status of all jobs |
| Zero deps | Only `std` |

## Tests

```bash
cargo test
```

## Commercial

Need distributed scheduling, persistent job store, or integration with your existing workers?

Typical engagement: **$900 – $2 800**.

## License

MIT
