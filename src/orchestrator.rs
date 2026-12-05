//! Dependency-free cron job orchestration with overlap policies and retries.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::{Cron, DateTime};

#[derive(Debug, Clone)]
pub struct JobConfig {
    pub name: String,
    pub cron: String,
    /// Watchdog timeout. Zero disables the watchdog. Rust threads cannot be
    /// forcibly terminated; a timed-out task remains active until it returns.
    pub timeout_secs: u64,
    /// Number of retries after the initial failed or panicked execution.
    pub max_retries: u32,
    pub overlap: OverlapPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverlapPolicy {
    /// Ignore a scheduled tick while the job is running.
    Skip,
    /// Keep at most one pending tick and run it after the active run completes.
    Queue,
    /// Start a new execution for every scheduled tick.
    Allow,
}

#[derive(Debug, Clone)]
pub enum JobState {
    Idle,
    Running {
        started: Instant,
    },
    TimedOut {
        elapsed: Duration,
    },
    Failed {
        attempt: u32,
        retry_at: Option<Instant>,
    },
    Success,
}

pub struct Orchestrator {
    jobs: Mutex<Vec<TrackedJob>>,
    stop: AtomicBool,
    next_run_id: AtomicU64,
}

struct TrackedJob {
    config: JobConfig,
    cron: Cron,
    action: Arc<dyn Fn() + Send + Sync>,
    state: JobState,
    next_fire: i64,
    active: Vec<ActiveRun>,
    queued: bool,
    retry_count: u32,
    retry_at: Option<Instant>,
    failure_pending: bool,
    last_run: Option<DateTime>,
}

struct ActiveRun {
    id: u64,
    started: Instant,
    timed_out: bool,
}

struct RunEvent {
    job_index: usize,
    run_id: u64,
    succeeded: bool,
}

impl Default for Orchestrator {
    fn default() -> Self {
        Self::new()
    }
}

impl Orchestrator {
    pub fn new() -> Self {
        Self {
            jobs: Mutex::new(Vec::new()),
            stop: AtomicBool::new(false),
            next_run_id: AtomicU64::new(1),
        }
    }

    pub fn add_job<F>(&self, config: JobConfig, action: F) -> Result<(), String>
    where
        F: Fn() + Send + Sync + 'static,
    {
        if config.name.trim().is_empty() {
            return Err("job name must not be empty".into());
        }
        if config.cron.trim().is_empty() {
            return Err("cron expression must not be empty".into());
        }
        let cron = Cron::parse(&config.cron).map_err(|error| error.to_string())?;
        let now = DateTime::now().unix_seconds();
        let next_fire = cron.next_after(now).ok_or_else(|| {
            "cron expression has no occurrence within the search horizon".to_string()
        })?;

        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| "job registry is poisoned".to_string())?;
        if jobs.iter().any(|job| job.config.name == config.name) {
            return Err(format!("job name already registered: {}", config.name));
        }
        jobs.push(TrackedJob {
            config,
            cron,
            action: Arc::new(action),
            state: JobState::Idle,
            next_fire,
            active: Vec::new(),
            queued: false,
            retry_count: 0,
            retry_at: None,
            failure_pending: false,
            last_run: None,
        });
        Ok(())
    }

    /// Run the scheduler until stop() is called.
    ///
    /// The scheduler wakes every 100 ms. Jobs execute on dedicated worker
    /// threads; a panicking job is caught and may be retried. A timeout is a
    /// watchdog, not thread cancellation: Rust has no safe thread-kill API.
    pub fn run(&self) {
        self.stop.store(false, Ordering::Release);
        let (sender, receiver) = mpsc::channel::<RunEvent>();

        while !self.stop.load(Ordering::Acquire) {
            let now_unix = DateTime::now().unix_seconds();
            let now = Instant::now();
            let mut events = Vec::new();
            while let Ok(event) = receiver.try_recv() {
                events.push(event);
            }

            let Ok(mut jobs) = self.jobs.lock() else {
                self.stop.store(true, Ordering::Release);
                break;
            };

            for event in events {
                let Some(job) = jobs.get_mut(event.job_index) else {
                    continue;
                };
                let Some(position) = job.active.iter().position(|run| run.id == event.run_id)
                else {
                    continue;
                };
                let completed = job.active.remove(position);
                if run_timed_out(&completed, job.config.timeout_secs) || !event.succeeded {
                    job.failure_pending = true;
                }

                if job.active.is_empty() {
                    if job.failure_pending {
                        schedule_retry(job, now);
                    } else if job.queued {
                        job.queued = false;
                        let id = self.next_run_id.fetch_add(1, Ordering::Relaxed);
                        if spawn_run(event.job_index, job, &sender, id).is_err() {
                            job.failure_pending = true;
                            schedule_retry(job, now);
                        }
                    } else if let Some(retry_at) = job.retry_at {
                        // A scheduled Allow-policy run is independent of a
                        // previously scheduled retry. Keep that retry pending.
                        job.state = JobState::Failed {
                            attempt: job.retry_count,
                            retry_at: Some(retry_at),
                        };
                    } else {
                        job.state = if event.succeeded {
                            JobState::Success
                        } else {
                            JobState::Failed {
                                attempt: job.retry_count.saturating_add(1),
                                retry_at: None,
                            }
                        };
                        job.retry_count = 0;
                    }
                } else {
                    job.state = JobState::Running {
                        started: job
                            .active
                            .iter()
                            .map(|run| run.started)
                            .min()
                            .unwrap_or(now),
                    };
                }
            }

            for (index, job) in jobs.iter_mut().enumerate() {
                let mut timeout_elapsed = None;
                if job.config.timeout_secs > 0 {
                    let limit = Duration::from_secs(job.config.timeout_secs);
                    for run in &mut job.active {
                        let elapsed = run.started.elapsed();
                        if !run.timed_out && run_timed_out(run, job.config.timeout_secs) {
                            run.timed_out = true;
                            job.failure_pending = true;
                        }
                        if run.timed_out {
                            timeout_elapsed = Some(
                                timeout_elapsed
                                    .map_or(elapsed, |current: Duration| current.max(elapsed)),
                            );
                        }
                    }
                }
                if let Some(elapsed) = timeout_elapsed {
                    job.state = JobState::TimedOut { elapsed };
                }

                if job.active.is_empty() && job.failure_pending && job.retry_at.is_none() {
                    schedule_retry(job, now);
                }

                if job.active.is_empty() {
                    if let Some(retry_at) = job.retry_at {
                        if now >= retry_at {
                            job.retry_at = None;
                            let id = self.next_run_id.fetch_add(1, Ordering::Relaxed);
                            if spawn_run(index, job, &sender, id).is_err() {
                                job.failure_pending = true;
                                schedule_retry(job, now);
                            }
                        }
                    }
                }

                if now_unix >= job.next_fire {
                    job.next_fire = job.cron.next_after(now_unix).unwrap_or(i64::MAX);
                    if !job.active.is_empty() {
                        match job.config.overlap {
                            OverlapPolicy::Skip => {}
                            OverlapPolicy::Queue => job.queued = true,
                            OverlapPolicy::Allow => {
                                let id = self.next_run_id.fetch_add(1, Ordering::Relaxed);
                                if spawn_run(index, job, &sender, id).is_err() {
                                    job.failure_pending = true;
                                }
                            }
                        }
                    } else if job.retry_at.is_none() {
                        let id = self.next_run_id.fetch_add(1, Ordering::Relaxed);
                        if spawn_run(index, job, &sender, id).is_err() {
                            job.failure_pending = true;
                            schedule_retry(job, now);
                        }
                    } else if job.config.overlap == OverlapPolicy::Queue {
                        job.queued = true;
                    } else if job.config.overlap == OverlapPolicy::Allow {
                        let pending_retry = job.retry_at;
                        let id = self.next_run_id.fetch_add(1, Ordering::Relaxed);
                        if spawn_run(index, job, &sender, id).is_err() {
                            job.failure_pending = true;
                            schedule_retry(job, now);
                        } else {
                            job.retry_at = pending_retry;
                        }
                    }
                }
            }

            drop(jobs);
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub fn status(&self) -> Vec<(String, String)> {
        let Ok(jobs) = self.jobs.lock() else {
            return vec![("<registry>".into(), "POISONED".into())];
        };
        jobs.iter()
            .map(|job| {
                let status = match &job.state {
                    JobState::Idle => "IDLE".to_string(),
                    JobState::Running { .. } => format!("RUNNING ({})", job.active.len()),
                    JobState::TimedOut { elapsed } => {
                        format!("TIMED OUT ({:.1}s)", elapsed.as_secs_f64())
                    }
                    JobState::Failed { attempt, retry_at } => match retry_at {
                        Some(_) => format!("RETRY PENDING (attempt {})", attempt),
                        None => format!("FAILED (attempt {})", attempt),
                    },
                    JobState::Success => "SUCCESS".to_string(),
                };
                (job.config.name.clone(), status)
            })
            .collect()
    }

    pub fn last_run(&self, name: &str) -> Option<DateTime> {
        let jobs = self.jobs.lock().ok()?;
        jobs.iter().find(|job| job.config.name == name)?.last_run
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
    }

    pub fn is_stopped(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }
}

fn run_timed_out(run: &ActiveRun, timeout_secs: u64) -> bool {
    run.timed_out
        || (timeout_secs > 0 && run.started.elapsed() >= Duration::from_secs(timeout_secs))
}

fn spawn_run(
    job_index: usize,
    job: &mut TrackedJob,
    sender: &Sender<RunEvent>,
    run_id: u64,
) -> Result<(), String> {
    let action = Arc::clone(&job.action);
    let sender = sender.clone();
    let name = job.config.name.clone();
    let started = Instant::now();

    thread::Builder::new()
        .name(format!("cadence-{}", name))
        .spawn(move || {
            let succeeded = catch_unwind(AssertUnwindSafe(|| action())).is_ok();
            let _ = sender.send(RunEvent {
                job_index,
                run_id,
                succeeded,
            });
        })
        .map_err(|error| format!("failed to spawn job {}: {}", name, error))?;

    job.active.push(ActiveRun {
        id: run_id,
        started,
        timed_out: false,
    });
    job.last_run = Some(DateTime::now());
    job.retry_at = None;
    job.state = JobState::Running { started };
    Ok(())
}

fn schedule_retry(job: &mut TrackedJob, now: Instant) {
    job.failure_pending = false;
    if job.retry_count < job.config.max_retries {
        job.retry_count += 1;
        let shift = job.retry_count.min(6);
        let delay = Duration::from_secs(1u64 << shift);
        let retry_at = now + delay;
        job.retry_at = Some(retry_at);
        job.state = JobState::Failed {
            attempt: job.retry_count,
            retry_at: Some(retry_at),
        };
    } else {
        job.retry_at = None;
        job.state = JobState::Failed {
            attempt: job.retry_count.saturating_add(1),
            retry_at: None,
        };
        job.retry_count = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn config(name: &str, overlap: OverlapPolicy) -> JobConfig {
        JobConfig {
            name: name.into(),
            cron: "* * * * *".into(),
            timeout_secs: 2,
            max_retries: 0,
            overlap,
        }
    }

    #[test]
    fn completion_is_still_a_timeout_if_the_poll_loop_missed_the_deadline() {
        let run = ActiveRun {
            id: 1,
            started: Instant::now() - Duration::from_secs(2),
            timed_out: false,
        };
        assert!(run_timed_out(&run, 1));
        assert!(!run_timed_out(&run, 0));
    }

    #[test]
    fn registers_valid_jobs_and_rejects_duplicate_names() {
        let scheduler = Orchestrator::new();
        assert!(scheduler
            .add_job(config("first", OverlapPolicy::Skip), || {})
            .is_ok());
        assert!(scheduler
            .add_job(config("first", OverlapPolicy::Skip), || {})
            .is_err());
    }

    #[test]
    fn rejects_invalid_cron() {
        let scheduler = Orchestrator::new();
        let mut invalid = config("bad", OverlapPolicy::Skip);
        invalid.cron = "not cron".into();
        assert!(scheduler.add_job(invalid, || {}).is_err());
    }

    #[test]
    fn executes_due_job_and_stops() {
        let scheduler = Arc::new(Orchestrator::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let call_counter = Arc::clone(&calls);
        let mut job = config("once-per-minute", OverlapPolicy::Skip);
        job.cron = "* * * * *".into();
        scheduler
            .add_job(job, move || {
                call_counter.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        scheduler.jobs.lock().unwrap()[0].next_fire = DateTime::now().unix_seconds() - 1;

        let runner = Arc::clone(&scheduler);
        let handle = thread::spawn(move || runner.run());
        let deadline = Instant::now() + Duration::from_secs(3);
        while calls.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        scheduler.stop();
        handle.join().unwrap();
        assert!(calls.load(Ordering::SeqCst) > 0);
    }
    #[test]
    fn timed_out_state_survives_completion_of_an_overlapping_run() {
        use std::sync::{mpsc, Mutex};

        let orchestrator = Arc::new(Orchestrator::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let second_done = Arc::new(AtomicBool::new(false));
        let action_calls = Arc::clone(&calls);
        let action_done = Arc::clone(&second_done);
        let (first_started_tx, first_started_rx) = mpsc::channel();
        let (release_first_tx, release_first_rx) = mpsc::channel();
        let release_first_rx = Arc::new(Mutex::new(release_first_rx));
        let action_release = Arc::clone(&release_first_rx);

        let mut cfg = config("timeout-status", OverlapPolicy::Allow);
        cfg.timeout_secs = 1;
        orchestrator
            .add_job(cfg, move || {
                if action_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    first_started_tx.send(()).unwrap();
                    action_release
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                } else {
                    action_done.store(true, Ordering::SeqCst);
                }
            })
            .unwrap();

        {
            let mut jobs = orchestrator.jobs.lock().unwrap();
            jobs[0].next_fire = DateTime::now().unix_seconds().saturating_sub(1);
        }
        let runner = Arc::clone(&orchestrator);
        let handle = thread::spawn(move || runner.run());
        first_started_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        thread::sleep(Duration::from_millis(1200));

        {
            let mut jobs = orchestrator.jobs.lock().unwrap();
            jobs[0].next_fire = DateTime::now().unix_seconds().saturating_sub(1);
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while !second_done.load(Ordering::SeqCst) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(second_done.load(Ordering::SeqCst));
        thread::sleep(Duration::from_millis(200));
        assert!(
            orchestrator.status()[0].1.contains("TIMED OUT"),
            "timed-out active run must remain visible: {:?}",
            orchestrator.status()
        );

        release_first_tx.send(()).unwrap();
        orchestrator.stop();
        handle.join().unwrap();
    }

    #[test]
    fn allow_scheduled_tick_preserves_a_pending_retry() {
        let calls = Arc::new(AtomicUsize::new(0));
        let orchestrator = Arc::new(Orchestrator::new());
        let observed = Arc::clone(&calls);
        let mut cfg = config("allow-with-retry", OverlapPolicy::Allow);
        cfg.timeout_secs = 0;
        cfg.max_retries = 1;
        orchestrator
            .add_job(cfg, move || {
                observed.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();

        {
            let mut jobs = orchestrator.jobs.lock().unwrap();
            let job = &mut jobs[0];
            job.next_fire = DateTime::now().unix_seconds().saturating_sub(1);
            let retry_at = Instant::now() + Duration::from_secs(60);
            job.retry_count = 1;
            job.retry_at = Some(retry_at);
            job.state = JobState::Failed {
                attempt: 1,
                retry_at: Some(retry_at),
            };
        }

        let runner = Arc::clone(&orchestrator);
        let handle = thread::spawn(move || runner.run());
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut pending = false;
        while Instant::now() < deadline {
            if calls.load(Ordering::SeqCst) == 1
                && orchestrator.status()[0].1.starts_with("RETRY PENDING")
            {
                pending = true;
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        orchestrator.stop();
        handle.join().unwrap();
        assert!(
            pending,
            "scheduled Allow run must not cancel the pending retry"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
