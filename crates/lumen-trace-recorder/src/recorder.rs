//! The archive writer every live recorder feeds.

use std::path::Path;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lumen_trace_format::{RunMetadata, StepInput, StoredStep, TraceArchive, TraceFormatError};

/// Milliseconds since the Unix epoch, the clock every `.trace` timestamp uses.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Called on the writer thread after each step commits, or with the error that kept it out.
pub type RecordObserver = Box<dyn FnMut(Result<&StoredStep, &TraceFormatError>) + Send>;

/// Owns one `.trace` archive on a dedicated thread and appends the steps recorders send it, in the order
/// they arrive, each in its own transaction, so a step is durable as soon as its call completes.
///
/// SQLite writes are synchronous, so they stay off the threads that relay traffic: a recorder hands a
/// finished step over and goes back to forwarding bytes.
pub struct Recorder {
    run_id: String,
    sender: Option<mpsc::Sender<StepInput>>,
    worker: Option<JoinHandle<()>>,
    done: mpsc::Receiver<RecorderReport>,
}

/// A cloneable way to hand finished steps to a [`Recorder`].
#[derive(Clone)]
pub struct RecorderHandle {
    sender: mpsc::Sender<StepInput>,
}

impl RecorderHandle {
    /// Queues `step` for the archive; its `step_index` is assigned when it is written. Steps sent after the
    /// recorder has stopped are dropped.
    pub fn record(&self, step: StepInput) {
        let _ = self.sender.send(step);
    }
}

/// What a recorder wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecorderReport {
    pub steps_written: u64,
    pub steps_failed: u64,
}

impl Recorder {
    /// Opens `archive` (creating it if needed) and makes sure `run` exists in it. Errors here, such as an
    /// unwritable path or an archive from a newer version, surface before any traffic is accepted.
    pub fn open(
        archive: &Path,
        run: &RunMetadata,
        mut observer: Option<RecordObserver>,
    ) -> Result<Self, TraceFormatError> {
        let mut store = TraceArchive::open(archive)?;
        store.ensure_run(run)?;
        let (sender, receiver) = mpsc::channel::<StepInput>();
        let (done_sender, done) = mpsc::channel();
        let run_id = run.run_id.clone();
        let worker_run_id = run_id.clone();
        let worker = std::thread::Builder::new()
            .name("lumen-trace-writer".to_owned())
            .spawn(move || {
                let mut report = RecorderReport::default();
                for step in receiver {
                    match store.append_next_step(&worker_run_id, &step) {
                        Ok(stored) => {
                            report.steps_written += 1;
                            if let Some(observe) = observer.as_mut() {
                                observe(Ok(&stored));
                            }
                        }
                        Err(err) => {
                            report.steps_failed += 1;
                            if let Some(observe) = observer.as_mut() {
                                observe(Err(&err));
                            }
                        }
                    }
                }
                let _ = done_sender.send(report);
            })?;
        Ok(Self {
            run_id,
            sender: Some(sender),
            worker: Some(worker),
            done,
        })
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn handle(&self) -> RecorderHandle {
        RecorderHandle {
            sender: self
                .sender
                .clone()
                .expect("the sender lives until the recorder closes"),
        }
    }

    /// Stops accepting steps and waits up to `timeout` for the writer to commit every step already sent by
    /// this recorder and by every [`RecorderHandle`], which must have been dropped (the writer finishes when
    /// the last sender goes). Returns `None` when the writer is still busy at the deadline.
    pub fn close(mut self, timeout: Duration) -> Option<RecorderReport> {
        self.sender = None;
        let report = self.done.recv_timeout(timeout).ok();
        if report.is_some()
            && let Some(worker) = self.worker.take()
        {
            let _ = worker.join();
        }
        report
    }
}
