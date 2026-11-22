//! Live TUI dashboard for cadence orchestrator.
//! Pure ANSI, zero dependencies.

use std::io::{self, Write};
use std::thread;
use std::time::Duration;

use crate::orchestrator::Orchestrator;

pub fn run_dashboard(orch: &Orchestrator) {
    let mut stdout = io::stdout();
    loop {
        // clear screen
        print!("\x1b[2J\x1b[H");
        println!("\x1b[1;36mCADENCE ORCHESTRATOR\x1b[0m  \x1b[90m(q to quit)\x1b[0m");
        println!("\x1b[90m────────────────────────────────────────\x1b[0m");

        let status = orch.status();
        if status.is_empty() {
            println!("\x1b[90mno jobs registered\x1b[0m");
        } else {
            for (name, st) in status {
                let color = if st.contains("RUNNING") {
                    "\x1b[1;32m"
                } else if st.contains("Failed") {
                    "\x1b[1;31m"
                } else {
                    "\x1b[37m"
                };
                println!("  {}{:<20} {}{}\x1b[0m", color, name, color, st);
            }
        }

        println!("\x1b[90m────────────────────────────────────────\x1b[0m");
        println!("Overlap: Skip · Retry: exp backoff · Timeout: kill on exceed");

        stdout.flush().ok();
        thread::sleep(Duration::from_millis(400));

        // non-blocking quit check would need raw mode; for now simple loop
        // in real use wrap with a key listener
    }
}
