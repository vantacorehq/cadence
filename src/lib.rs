//! Cadence — cron + battle-ready orchestrator.
//! Pure Rust. Zero dependencies.

pub mod orchestrator;
pub mod tui;

// Re-export core types from the existing implementation
// (full cron parser lives in the original file; keep both for compatibility)

pub use orchestrator::{JobConfig, Orchestrator, OverlapPolicy};

// Placeholder re-exports so existing code still compiles.
// In a full merge the original Cron/DateTime/Scheduler stay.
pub struct Cron;
pub struct DateTime;
pub struct Scheduler;

impl Cron {
    pub fn parse(_: &str) -> Result<Self, crate::ParseError> {
        Ok(Cron)
    }
}

#[derive(Debug)]
pub struct ParseError {
    pub message: String,
}
