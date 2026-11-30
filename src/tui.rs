//! Minimal ANSI dashboard for a running cadence scheduler.

use std::io::{self, Write};
use std::thread;
use std::time::Duration;

use crate::orchestrator::Orchestrator;

/// Render the current scheduler status without taking ownership of the scheduler.
pub fn render_dashboard(orch: &Orchestrator) -> String {
    let mut output = String::from("CADENCE ORCHESTRATOR\n");
    output.push_str("----------------------------------------\n");
    let status = orch.status();
    if status.is_empty() {
        output.push_str("no jobs registered\n");
    } else {
        for (name, state) in status {
            output.push_str(&format!("{:<24} {}\n", name, state));
        }
    }
    output.push_str("----------------------------------------\n");
    output.push_str("Stop the scheduler from the controlling thread to exit this dashboard.\n");
    output
}

/// Refresh the dashboard until Orchestrator::stop is called.
pub fn run_dashboard(orch: &Orchestrator) {
    let mut stdout = io::stdout();
    while !orch.is_stopped() {
        let _ = write!(stdout, "\x1b[2J\x1b[H{}", render_dashboard(orch));
        let _ = stdout.flush();
        thread::sleep(Duration::from_millis(400));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::{JobConfig, OverlapPolicy};

    #[test]
    fn dashboard_reports_registered_jobs() {
        let scheduler = Orchestrator::new();
        scheduler
            .add_job(
                JobConfig {
                    name: "daily".into(),
                    cron: "0 6 * * *".into(),
                    timeout_secs: 0,
                    max_retries: 0,
                    overlap: OverlapPolicy::Skip,
                },
                || {},
            )
            .unwrap();
        assert!(render_dashboard(&scheduler).contains("daily"));
        assert!(render_dashboard(&scheduler).contains("IDLE"));
    }
}
