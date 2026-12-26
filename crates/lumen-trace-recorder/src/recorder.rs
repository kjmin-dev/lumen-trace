//! The archive writer every live recorder feeds.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};
use std::path::Path;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lumen_trace_format::{
    Redactor, RunMetadata, StepId, StepInput, StepKind, StoredStep, TraceArchive, TraceFormatError,
};

/// Milliseconds since the Unix epoch, the clock every `.trace` timestamp uses.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// What became of one step handed to a recorder.
#[derive(Debug)]
pub enum RecordOutcome<'a> {
    Written(&'a StoredStep),
    /// Left out because the run already holds a record of the same call.
    Duplicate(&'a StepInput),
    /// Not written yet: the archive could not take it just now, and the writer will try again.
    Retrying(&'a TraceFormatError),
    Failed(&'a TraceFormatError),
    /// Something the user should know about what is, or is not, being recorded.
    Notice(&'a str),
}

/// Called on the writer thread with the outcome of each step.
pub type RecordObserver = Box<dyn FnMut(RecordOutcome<'_>) + Send>;

/// How to recognize a step that records the same call as one already in the run, seen from another
/// vantage point: an OpenTelemetry span for a call the proxy or an MCP relay also recorded.
///
/// Only records made some other way count: two steps a recorder queued with a `SameCall` never match each
/// other, so two identical calls made at once and both reported as spans are both kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SameCall {
    /// Kinds an earlier record of the call may have.
    pub kind: StepKind,
    /// The earlier record names one of these models or servers; empty to accept any.
    pub model_or_server: Vec<String>,
    /// The earlier record has this name; `None` to accept any.
    pub name: Option<String>,
    /// How far apart the two records' start and end times may be.
    pub tolerance_ms: i64,
}

impl SameCall {
    fn matches(&self, step: &StepInput, earlier: &StoredStep) -> bool {
        let ended = |start: i64, duration: u32| start + i64::from(duration);
        (self.model_or_server.is_empty() || self.model_or_server.contains(&earlier.model_or_server))
            && self.name.as_ref().is_none_or(|name| *name == earlier.name)
            && (earlier.started_at_ms - step.started_at_ms).abs() <= self.tolerance_ms
            && (ended(earlier.started_at_ms, earlier.duration_ms)
                - ended(step.started_at_ms, step.duration_ms))
            .abs()
                <= self.tolerance_ms
            // Token counts, when both records have them, must agree.
            && (step.input_tokens == 0
                || earlier.input_tokens == 0
                || step.input_tokens == earlier.input_tokens)
            && (step.output_tokens == 0
                || earlier.output_tokens == 0
                || step.output_tokens == earlier.output_tokens)
    }
}

struct Job {
    step: StepInput,
    same_call: Option<SameCall>,
    not_before: Option<Instant>,
    /// Writes that have failed so far.
    failures: u32,
}

enum Message {
    Step(Box<Job>),
    /// Work that ends in a step, such as parsing the bodies it is made of.
    Prepare(Box<dyn FnOnce() -> Prepared + Send>),
    /// A span that is not a step, and the span it was made under.
    Enclosed {
        span: String,
        parent: String,
    },
    Notice(String),
}

/// What [`RecorderHandle::record_prepared`]'s work came to.
#[derive(Debug, Default)]
pub struct Prepared {
    pub step: Option<StepInput>,
    /// What the user should know about it.
    pub notice: Option<String>,
}

/// How often a step the archive cannot take is tried again, after 1, 2, 4… seconds: a full disk or a lock
/// held longer than SQLite waits for may clear, and the call cannot be recorded any other way.
const WRITE_RETRIES: u32 = 6;

/// Owns one `.trace` archive on a dedicated thread and appends the steps recorders send it, each in its
/// own transaction, so a step is durable as soon as its call completes.
///
/// SQLite writes are synchronous, so they stay off the threads that relay traffic: a recorder hands a
/// finished step over and goes back to forwarding bytes. When the writer has been idle briefly it
/// checkpoints the write-ahead log into the main file, so a copy of the file taken while recording (what
/// the browser console reads) holds every step written so far. When it stops, it renumbers the run's
/// steps by start time.
pub struct Recorder {
    run_id: String,
    sender: Option<mpsc::Sender<Message>>,
    worker: Option<JoinHandle<()>>,
    done: mpsc::Receiver<RecorderReport>,
}

/// A cloneable way to hand finished steps to a [`Recorder`].
#[derive(Clone)]
pub struct RecorderHandle {
    sender: mpsc::Sender<Message>,
}

impl RecorderHandle {
    /// Queues `step` for the archive; its `step_index` is assigned when it is written. Steps sent after the
    /// recorder has stopped are dropped.
    pub fn record(&self, step: StepInput) {
        self.send(step, None, None);
    }

    /// Records the step `prepare` makes, which runs on the writer thread: parsing megabytes of JSON for
    /// the archive then takes no time from the thread that relays them.
    pub fn record_prepared(&self, prepare: impl FnOnce() -> Prepared + Send + 'static) {
        let _ = self.sender.send(Message::Prepare(Box::new(prepare)));
    }

    /// Notes that the span `span`, which records no step of its own, was made under `parent`: steps made
    /// under it then belong to `parent`, once the recorder stops.
    pub fn enclose(&self, span: String, parent: String) {
        let _ = self.sender.send(Message::Enclosed { span, parent });
    }

    /// Tells the recorder's observer something about the recording.
    pub fn notice(&self, message: impl Into<String>) {
        let _ = self.sender.send(Message::Notice(message.into()));
    }

    fn send(&self, step: StepInput, same_call: Option<SameCall>, not_before: Option<Instant>) {
        let _ = self.sender.send(Message::Step(Box::new(Job {
            step,
            same_call,
            not_before,
            failures: 0,
        })));
    }

    /// Queues `step` to be written no sooner than `delay` from now, and only if the run holds no record of
    /// the same call by then. The delay lets a record made from another vantage point, possibly by
    /// another process, land first. A recorder that stops writes delayed steps at once.
    pub fn record_unless_recorded(&self, step: StepInput, same_call: SameCall, delay: Duration) {
        self.send(step, Some(same_call), Some(Instant::now() + delay));
    }
}

/// What a recorder wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecorderReport {
    pub steps_written: u64,
    pub steps_failed: u64,
    /// Steps left out because the run already recorded the same call.
    pub duplicates_skipped: u64,
    /// Whether closing renumbered the run's steps into start order.
    pub reordered: bool,
}

/// How long the writer waits with nothing to do before it checkpoints the write-ahead log.
const CHECKPOINT_WHEN_IDLE_FOR: Duration = Duration::from_millis(250);

struct Writer {
    archive: TraceArchive,
    run_id: String,
    observer: Option<RecordObserver>,
    report: RecorderReport,
    /// Steps written since the last checkpoint.
    dirty: bool,
    /// The steps this writer wrote for jobs with a `SameCall` rule.
    written_unless_recorded: HashSet<StepId>,
    /// Spans that are not steps, and the spans they were made under.
    enclosing: HashMap<String, String>,
    redactor: Redactor,
    /// Kinds of secrets the user has been told of.
    redacted: BTreeSet<String>,
}

/// Spans remembered for finding the steps' parents. Past this many, steps keep the parents they came with.
const ENCLOSING_LIMIT: usize = 500_000;

impl Writer {
    /// Takes the secrets out of a step, and tells the user of each kind once.
    fn redact(&mut self, step: &mut StepInput) {
        for kind in self.redactor.redact_step(step) {
            if self.redacted.insert(kind.clone()) {
                self.observe(RecordOutcome::Notice(&format!(
                    "left a secret ({kind}) out of {}: it reads [redacted:{kind}] in the archive",
                    step.name
                )));
            }
        }
    }

    /// Writes `job`'s step, or returns the job if the archive cannot take it for now and `may_retry`.
    fn write(&mut self, mut job: Box<Job>, may_retry: bool) -> Option<Box<Job>> {
        if job.failures == 0 {
            self.redact(&mut job.step);
        }
        let outcome = match &job.same_call {
            None => self
                .archive
                .append_next_step(&self.run_id, &job.step)
                .map(Some),
            Some(same) => {
                let window = (
                    job.step.started_at_ms - same.tolerance_ms,
                    job.step.started_at_ms + same.tolerance_ms,
                );
                let own = &self.written_unless_recorded;
                let outcome = self.archive.append_next_step_unless_recorded(
                    &self.run_id,
                    &job.step,
                    window,
                    |id, earlier| !own.contains(&id) && same.matches(&job.step, earlier),
                );
                outcome.map(|written| {
                    written.map(|(id, stored)| {
                        self.written_unless_recorded.insert(id);
                        stored
                    })
                })
            }
        };
        let observed = match &outcome {
            Ok(Some(stored)) => {
                self.report.steps_written += 1;
                self.dirty = true;
                RecordOutcome::Written(stored)
            }
            Ok(None) => {
                self.report.duplicates_skipped += 1;
                RecordOutcome::Duplicate(&job.step)
            }
            Err(err) if may_retry && job.failures < WRITE_RETRIES && err.is_transient() => {
                job.not_before = Some(Instant::now() + Duration::from_secs(1 << job.failures));
                job.failures += 1;
                RecordOutcome::Retrying(err)
            }
            Err(err) => {
                self.report.steps_failed += 1;
                RecordOutcome::Failed(err)
            }
        };
        let retry = matches!(observed, RecordOutcome::Retrying(_));
        self.observe(observed);
        retry.then_some(job)
    }

    fn observe(&mut self, outcome: RecordOutcome<'_>) {
        if let Some(observe) = self.observer.as_mut() {
            observe(outcome);
        }
    }

    fn checkpoint_if_dirty(&mut self) {
        if std::mem::take(&mut self.dirty) {
            // A busy reader only postpones pages to the next checkpoint.
            let _ = self.archive.checkpoint();
        }
    }

    fn run(mut self, receiver: &mpsc::Receiver<Message>) -> RecorderReport {
        let mut delayed = DelayedJobs::default();
        loop {
            let now = Instant::now();
            while let Some(job) = delayed.pop_due(now) {
                if let Some(job) = self.write(job, true) {
                    delayed.push(job);
                }
            }
            let wait = delayed.next_due().map_or(CHECKPOINT_WHEN_IDLE_FOR, |due| {
                due.saturating_duration_since(now)
                    .min(CHECKPOINT_WHEN_IDLE_FOR)
            });
            match receiver.recv_timeout(wait) {
                Ok(Message::Enclosed { span, parent }) => {
                    if self.enclosing.len() < ENCLOSING_LIMIT {
                        self.enclosing.insert(span, parent);
                    }
                }
                Ok(Message::Notice(text)) => self.observe(RecordOutcome::Notice(&text)),
                Ok(Message::Prepare(prepare)) => {
                    let Prepared { step, notice } = prepare();
                    if let Some(text) = notice {
                        self.observe(RecordOutcome::Notice(&text));
                    }
                    if let Some(job) = step.and_then(|step| {
                        self.write(
                            Box::new(Job {
                                step,
                                same_call: None,
                                not_before: None,
                                failures: 0,
                            }),
                            true,
                        )
                    }) {
                        delayed.push(job);
                    }
                }
                Ok(Message::Step(job)) => {
                    let waits = if job.not_before.is_some_and(|due| due > Instant::now()) {
                        Some(job)
                    } else {
                        self.write(job, true)
                    };
                    if let Some(job) = waits {
                        delayed.push(job);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    if delayed.next_due().is_none_or(|due| due > Instant::now()) {
                        self.checkpoint_if_dirty();
                    }
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        // Every sender is gone: nothing else can arrive, so delayed steps need wait no longer.
        while let Some(job) = delayed.pop() {
            self.write(job, false);
        }
        if let Err(err) = self.archive.resolve_parents(&self.run_id, &self.enclosing) {
            self.observe(RecordOutcome::Notice(&format!(
                "could not work out which agent made which call: {err}"
            )));
        }
        self.report.reordered = self
            .archive
            .order_steps_by_start(&self.run_id)
            .unwrap_or(false);
        if self.archive.checkpoint_and_truncate().is_err() {
            self.checkpoint_if_dirty();
        }
        self.report
    }
}

/// Jobs waiting for their time, earliest first.
#[derive(Default)]
struct DelayedJobs {
    /// The sequence number keeps equal deadlines in arrival order.
    order: BinaryHeap<Reverse<(Instant, u64)>>,
    jobs: HashMap<u64, Box<Job>>,
    sequence: u64,
}

impl DelayedJobs {
    fn push(&mut self, job: Box<Job>) {
        self.sequence += 1;
        let due = job.not_before.unwrap_or_else(Instant::now);
        self.order.push(Reverse((due, self.sequence)));
        self.jobs.insert(self.sequence, job);
    }

    fn next_due(&self) -> Option<Instant> {
        self.order.peek().map(|Reverse((due, _))| *due)
    }

    fn pop(&mut self) -> Option<Box<Job>> {
        let Reverse((_, sequence)) = self.order.pop()?;
        self.jobs.remove(&sequence)
    }

    fn pop_due(&mut self, now: Instant) -> Option<Box<Job>> {
        self.next_due().filter(|due| *due <= now)?;
        self.pop()
    }
}

impl Recorder {
    /// Opens `archive` (creating it if needed) and makes sure `run` exists in it. Errors here, such as an
    /// unwritable path or an archive from a newer version, surface before any traffic is accepted.
    pub fn open(
        archive: &Path,
        run: &RunMetadata,
        observer: Option<RecordObserver>,
    ) -> Result<Self, TraceFormatError> {
        Self::open_redacting(archive, run, observer, Redactor::known())
    }

    /// [`Self::open`] with a choice of what is taken out of steps before they are stored.
    pub fn open_redacting(
        archive: &Path,
        run: &RunMetadata,
        observer: Option<RecordObserver>,
        redactor: Redactor,
    ) -> Result<Self, TraceFormatError> {
        let mut store = TraceArchive::open(archive)?;
        store.ensure_run(run)?;
        let (sender, receiver) = mpsc::channel::<Message>();
        let (done_sender, done) = mpsc::channel();
        let run_id = run.run_id.clone();
        let writer = Writer {
            archive: store,
            run_id: run_id.clone(),
            observer,
            report: RecorderReport::default(),
            dirty: false,
            written_unless_recorded: HashSet::new(),
            enclosing: HashMap::new(),
            redactor,
            redacted: BTreeSet::new(),
        };
        let worker = std::thread::Builder::new()
            .name("lumen-trace-writer".to_owned())
            .spawn(move || {
                let report = writer.run(&receiver);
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use serde_json::json;

    use lumen_trace_format::SpanLink;

    use super::*;

    fn step(name: &str, kind: StepKind, started_at_ms: i64) -> StepInput {
        StepInput {
            step_index: 0,
            kind,
            name: name.to_owned(),
            model_or_server: "mcp://fs".to_owned(),
            started_at_ms,
            duration_ms: 10,
            ttft_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            replayed_from_cassette: false,
            request_json: json!({ "name": name }),
            response_json: json!({}),
            span: SpanLink::default(),
        }
    }

    fn run() -> RunMetadata {
        RunMetadata {
            run_id: "r".to_owned(),
            agent_name: "a".to_owned(),
            created_at_ms: 0,
            parent_run_id: None,
            fork_step_index: None,
        }
    }

    #[test]
    fn delayed_steps_wait_their_turn_and_duplicates_are_skipped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.trace");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let recorder = Recorder::open(
            &path,
            &run(),
            Some(Box::new(move |outcome| {
                log.lock().expect("log").push(match outcome {
                    RecordOutcome::Written(s) => format!("wrote {}", s.name),
                    RecordOutcome::Duplicate(s) => format!("skipped {}", s.name),
                    RecordOutcome::Failed(e) => format!("failed {e}"),
                    RecordOutcome::Retrying(e) => format!("retrying {e}"),
                    RecordOutcome::Notice(text) => format!("notice {text}"),
                });
            })),
        )
        .expect("recorder");
        let handle = recorder.handle();
        let same = |name: &str| SameCall {
            kind: StepKind::McpToolCall,
            model_or_server: Vec::new(),
            name: Some(name.to_owned()),
            tolerance_ms: 500,
        };
        // A span for a call the relay records a moment later, and one for a call nobody else saw.
        handle.record_unless_recorded(
            step("tools/call:read", StepKind::McpToolCall, 1_000),
            same("tools/call:read"),
            Duration::from_millis(300),
        );
        handle.record_unless_recorded(
            step("tools/call:write", StepKind::McpToolCall, 1_100),
            same("tools/call:write"),
            Duration::from_secs(60),
        );
        handle.record(step("tools/call:read", StepKind::McpToolCall, 1_002));
        std::thread::sleep(Duration::from_millis(600));
        assert_eq!(
            *seen.lock().expect("log"),
            ["wrote tools/call:read", "skipped tools/call:read"],
            "the delayed span waited and found the relay's record"
        );
        drop(handle);
        let report = recorder.close(Duration::from_secs(5)).expect("closed");
        assert_eq!(
            *seen.lock().expect("log"),
            [
                "wrote tools/call:read",
                "skipped tools/call:read",
                "wrote tools/call:write"
            ],
            "closing writes delayed steps at once"
        );
        assert_eq!(
            (
                report.steps_written,
                report.duplicates_skipped,
                report.steps_failed
            ),
            (2, 1, 0)
        );
        assert!(
            !path.with_extension("trace-wal").exists()
                || std::fs::metadata(path.with_extension("trace-wal"))
                    .expect("wal")
                    .len()
                    == 0,
            "the log is folded into the main file on close"
        );
    }

    /// An MCP relay that exits renumbers the run it shares with a proxy still recording. The proxy must
    /// still tell the spans it wrote itself from other recorders' records of the same call.
    #[test]
    fn identical_spans_are_kept_when_another_recorder_renumbers_the_run() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.trace");
        let (sender, written) = mpsc::channel();
        let proxy = Recorder::open(
            &path,
            &run(),
            Some(Box::new(move |outcome| {
                let _ = sender.send(matches!(outcome, RecordOutcome::Written(_)));
            })),
        )
        .expect("proxy");
        let wait = || written.recv_timeout(Duration::from_secs(10));
        let span = |at| {
            proxy.handle().record_unless_recorded(
                step("read", StepKind::ToolCall, at),
                SameCall {
                    kind: StepKind::ToolCall,
                    model_or_server: Vec::new(),
                    name: Some("read".to_owned()),
                    tolerance_ms: 500,
                },
                Duration::ZERO,
            );
        };
        proxy
            .handle()
            .record(step("later", StepKind::ToolCall, 900_000));
        assert_eq!(wait(), Ok(true));
        span(1_000);
        assert_eq!(wait(), Ok(true));
        let relay = Recorder::open(&path, &run(), None).expect("relay");
        let renumbered = relay.close(Duration::from_secs(10)).expect("closed");
        assert!(renumbered.reordered, "the span started first");
        span(1_001);
        assert_eq!(wait(), Ok(true), "the second call is not the first");
        let report = proxy.close(Duration::from_secs(10)).expect("closed");
        assert_eq!((report.steps_written, report.duplicates_skipped), (3, 0));
    }

    #[test]
    fn a_step_the_archive_cannot_take_is_tried_again() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.trace");
        let mut store = TraceArchive::open(&path).expect("archive");
        store.ensure_run(&run()).expect("run");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let mut writer = Writer {
            archive: store,
            run_id: "r".to_owned(),
            observer: Some(Box::new(move |outcome| {
                log.lock().expect("log").push(match outcome {
                    RecordOutcome::Written(_) => "written",
                    RecordOutcome::Retrying(_) => "retrying",
                    RecordOutcome::Failed(_) => "failed",
                    RecordOutcome::Duplicate(_) | RecordOutcome::Notice(_) => "other",
                });
            })),
            report: RecorderReport::default(),
            dirty: false,
            written_unless_recorded: HashSet::new(),
            enclosing: HashMap::new(),
            redactor: Redactor::known(),
            redacted: BTreeSet::new(),
        };
        writer
            .archive
            .set_busy_timeout(Duration::ZERO)
            .expect("timeout");
        let job = Box::new(Job {
            step: step("read", StepKind::ToolCall, 1),
            same_call: None,
            not_before: None,
            failures: 0,
        });
        let lock = rusqlite::Connection::open(&path).expect("open");
        lock.execute_batch("BEGIN IMMEDIATE").expect("lock");
        let job = writer.write(job, true).expect("kept for later");
        assert_eq!(job.failures, 1);
        assert!(job.not_before.is_some_and(|due| due > Instant::now()));
        lock.execute_batch("ROLLBACK").expect("unlock");
        assert!(writer.write(job, true).is_none());
        assert_eq!(*seen.lock().expect("log"), ["retrying", "written"]);
        assert_eq!(
            (writer.report.steps_written, writer.report.steps_failed),
            (1, 0)
        );
    }

    #[test]
    fn closing_renumbers_steps_by_start() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.trace");
        let recorder = Recorder::open(&path, &run(), None).expect("recorder");
        let handle = recorder.handle();
        handle.record(step("second", StepKind::McpRequest, 20));
        handle.record(step("first", StepKind::McpRequest, 10));
        drop(handle);
        let report = recorder.close(Duration::from_secs(5)).expect("closed");
        assert!(report.reordered);
        let names: Vec<String> = TraceArchive::open(&path)
            .expect("open")
            .list_steps("r")
            .expect("steps")
            .into_iter()
            .map(|s| s.name)
            .collect();
        assert_eq!(names, ["first", "second"]);
    }

    #[test]
    fn same_call_compares_times_names_models_and_tokens() {
        let earlier = TraceArchive::open_in_memory()
            .and_then(|mut a| {
                a.ensure_run(&run())?;
                let mut s = step("chat", StepKind::LlmCompletion, 1_000);
                s.model_or_server = "gpt-4o".to_owned();
                s.input_tokens = 10;
                s.output_tokens = 5;
                a.append_next_step("r", &s)
            })
            .expect("stored");
        let rule = SameCall {
            kind: StepKind::LlmCompletion,
            model_or_server: vec!["gpt-4o".to_owned(), "gpt-4o-2024-08-06".to_owned()],
            name: None,
            tolerance_ms: 100,
        };
        let mut span = step("chat gpt-4o", StepKind::LlmCompletion, 1_050);
        assert!(rule.matches(&span, &earlier), "tokens unknown on the span");
        span.input_tokens = 10;
        span.output_tokens = 5;
        assert!(rule.matches(&span, &earlier));
        span.output_tokens = 6;
        assert!(!rule.matches(&span, &earlier), "different output");
        span.output_tokens = 5;
        span.duration_ms = 500;
        assert!(!rule.matches(&span, &earlier), "ends much later");
        span.duration_ms = 10;
        span.started_at_ms = 1_200;
        assert!(!rule.matches(&span, &earlier), "starts much later");
        let other_model = SameCall {
            model_or_server: vec!["gpt-5".to_owned()],
            ..rule
        };
        assert!(!other_model.matches(&step("x", StepKind::LlmCompletion, 1_000), &earlier));
    }
}
