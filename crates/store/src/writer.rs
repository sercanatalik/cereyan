//! The single writer thread. Every write is a `WriteCommand` carrying a reply
//! channel; commands are executed in batches inside one `BEGIN IMMEDIATE`
//! transaction and acknowledged only after the commit.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cereyan_core::{new_id, now_micros, propose, Event, Id, Proposal, RunPolicy, State, TaskRun};
use crossbeam_channel::{Receiver, Sender};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::StoreError;
use crate::row::{state_from_columns, task_run_from_row, TASK_RUN_COLUMNS, TASK_RUN_FROM};
use crate::Result;

pub type Reply<T> = Sender<Result<T>>;

const MAX_BATCH: usize = 8_192;

#[derive(Debug, Clone, Default)]
pub struct UpsertFlow {
    pub project: String,
    pub name: String,
    pub module: String,
    pub source_dir: String,
    pub description: Option<String>,
    pub tags: String,
    pub parameter_schema: String,
    pub options: String,
    /// The group declared in Python; `None` writes NULL, which reads as the project.
    pub group: Option<String>,
}

/// Refuse the creation when a run with `key` exists in one of `states`
/// (created at or after `since`, when set); the writer answers with its id.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UniqueCheck {
    pub key: String,
    /// Empty means every state.
    pub states: Vec<String>,
    pub since: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct CreateRun {
    pub flow_id: i64,
    pub name: String,
    pub parameters: String,
    pub tags: String,
    pub created_by: String,
    pub initial_state: Option<State>,
    pub schedule_id: Option<i64>,
    pub scheduled_time: Option<i64>,
    pub priority: i64,
    pub parent_run_id: Option<i64>,
    pub attempt: i64,
    pub backfill_id: Option<i64>,
    pub unique: Option<UniqueCheck>,
}

#[derive(Debug, Clone, Default)]
pub struct ScheduleWrite {
    pub id: Option<i64>,
    pub flow_id: i64,
    pub spec: String,
    pub catchup: String,
    pub catchup_max: i64,
    pub catchup_window: Option<i64>,
    pub jitter: i64,
    pub start_deadline: Option<i64>,
    pub active: bool,
    pub source: String,
    pub code_key: Option<String>,
    pub persist: bool,
}

#[derive(Debug, Clone, Default)]
pub struct SchedulePatch {
    pub spec: Option<String>,
    pub catchup: Option<String>,
    pub catchup_max: Option<i64>,
    pub catchup_window: Option<Option<i64>>,
    pub jitter: Option<i64>,
    pub start_deadline: Option<Option<i64>>,
    pub active: Option<bool>,
    pub paused_reason: Option<Option<String>>,
    pub paused_until: Option<Option<i64>>,
    pub persist: Option<bool>,
}

#[derive(Debug, Clone, Default)]
pub struct CreateBackfill {
    pub flow_id: i64,
    pub parameter: String,
    pub start_value: String,
    pub end_value: String,
    pub interval_secs: f64,
    pub concurrency: i64,
    pub total: i64,
    pub extra_parameters: String,
}

#[derive(Debug, Clone, Default)]
pub struct NewEvent {
    pub name: String,
    pub run_id: Option<i64>,
    pub flow_id: Option<i64>,
    pub payload: Value,
    pub resource: cereyan_core::Resource,
    pub related: Vec<cereyan_core::Resource>,
}

#[derive(Debug, Clone, Default)]
pub struct UpsertArtifact {
    pub run_id: i64,
    pub task_run_id: Option<i64>,
    pub kind: String,
    pub key: Option<String>,
    pub data: String,
    pub external_id: Option<Id>,
    /// The journal entry of a flow-body artifact, written with it.
    pub effect: Option<EffectMark>,
}

/// An engine effect a flow body performed: its slot (`<kind>:<name>-<n>`), a
/// hash of its content, and the pass that performed it. Recorded in the same
/// write as the effect, so a later pass or a crash rerun can skip it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EffectMark {
    pub slot: String,
    pub hash: String,
    #[serde(default)]
    pub pass: i64,
}

/// Input for arming an expectation.
#[derive(Clone, Debug)]
pub struct ArmExpectation {
    pub rule_id: i64,
    pub key: String,
    pub run_id: Option<i64>,
    pub flow_id: Option<i64>,
    pub armed_at: i64,
    pub deadline: i64,
}

#[derive(Debug, Clone, Default)]
pub struct RuleWrite {
    pub id: Option<i64>,
    pub name: String,
    pub enabled: bool,
    pub source: String,
    pub module: Option<String>,
    pub spec: String,
}

/// What a database reset deletes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetScope {
    /// Runs and everything they recorded; definitions stay.
    History,
    /// History, stale flows, UI-made schedules and rules, and variables.
    Everything,
}

/// Which rows of a set of flows a batched delete removes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowRows {
    Log,
    Event,
}

/// Rows deleted by a project removal or a reset.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DeletedCounts {
    pub flows: i64,
    pub runs: i64,
    pub task_runs: i64,
    pub logs: i64,
    pub events: i64,
    pub artifacts: i64,
    pub schedules: i64,
    pub backfills: i64,
    pub rules: i64,
    pub variables: i64,
}

#[derive(Debug, Clone, Default)]
pub struct CreateTaskRun {
    pub run_id: i64,
    pub name: String,
    pub task_key: String,
    pub dynamic_key: String,
    pub external_id: Option<Id>,
    pub parents: Vec<Id>,
    /// Which execution of the run's body this task run belongs to.
    pub pass: i64,
    /// A `once` task (recorded in `task_run_once`).
    pub once: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewLog {
    pub run_id: i64,
    #[serde(default)]
    pub task_run_id: Option<i64>,
    #[serde(default)]
    pub task_run_external_id: Option<Id>,
    pub level: i32,
    pub logger: String,
    pub timestamp: i64,
    pub message: String,
}

/// One event of a batched engine report. Events are ordered per run and
/// carry a sequence number so redelivery is harmless.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReportEvent {
    TaskRunCreated {
        seq: i64,
        external_id: Id,
        name: String,
        task_key: String,
        dynamic_key: String,
        #[serde(default)]
        parents: Vec<Id>,
        /// Absent in reports written before passes existed, which behaved as
        /// though every task run belonged to the first execution.
        #[serde(default)]
        pass: i64,
        /// A `once` task; absent from older engines, which had none.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        once: bool,
    },
    TaskRunTransition {
        seq: i64,
        external_id: Id,
        state: State,
        #[serde(default)]
        force: bool,
    },
    Logs {
        seq: i64,
        logs: Vec<NewLog>,
    },
    /// A custom event or an artifact reported by an engine.
    Custom {
        seq: i64,
        name: String,
        #[serde(default)]
        payload: Value,
        #[serde(default)]
        task_run_external_id: Option<Id>,
        /// The journal entry of a flow-body emit; absent from older engines.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effect: Option<EffectMark>,
    },
    Artifact {
        seq: i64,
        external_id: Id,
        #[serde(default)]
        task_run_external_id: Option<Id>,
        artifact_kind: String,
        #[serde(default)]
        key: Option<String>,
        data: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effect: Option<EffectMark>,
    },
}

impl ReportEvent {
    pub fn seq(&self) -> i64 {
        match self {
            ReportEvent::TaskRunCreated { seq, .. }
            | ReportEvent::TaskRunTransition { seq, .. }
            | ReportEvent::Logs { seq, .. }
            | ReportEvent::Custom { seq, .. }
            | ReportEvent::Artifact { seq, .. } => *seq,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReportOutcome {
    pub applied: usize,
    pub skipped: usize,
    pub task_runs: Vec<TaskRun>,
    /// (previous state type, new state type) for every task run the batch touched.
    pub task_run_transitions: Vec<(Option<String>, String)>,
    pub log_count: usize,
    pub last_log_id: Option<i64>,
    pub last_seq: i64,
    /// Every accepted task-run transition in this batch: (external id, state).
    pub task_run_states: Vec<(Id, State)>,
    /// Ids of custom events inserted by this batch.
    pub event_ids: Vec<i64>,
    /// Artifacts inserted or updated by this batch.
    pub artifact_ids: Vec<i64>,
    /// Events the store refused while the rest of the batch applied. The server
    /// records one `run.report_rejected` event for each, because a report that
    /// vanished silently is how a whole execution of a run once went missing
    /// from its history.
    pub rejected: Vec<RejectedEvent>,
}

/// One event of a report the store would not apply.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RejectedEvent {
    pub seq: i64,
    pub kind: String,
    pub reason: String,
}

/// A write given as a closure over the connection.
pub type ExecFn = Box<dyn FnOnce(&Connection) -> Result<serde_json::Value> + Send>;

pub enum WriteCommand {
    /// A write given as a closure over the connection, for small tables that do
    /// not warrant a command of their own (the worker registry). It runs inside
    /// the writer's transaction like every other command.
    Exec(ExecFn, Reply<serde_json::Value>),
    UpsertFlow(UpsertFlow, Reply<i64>),
    SetFlowError {
        flow_id: i64,
        error: Option<String>,
        reply: Reply<()>,
    },
    DeleteFlow {
        flow_id: i64,
        reply: Reply<bool>,
    },
    CreateRun(CreateRun, Reply<(i64, Id)>),
    CreateRunsBulk(Vec<CreateRun>, Reply<Vec<(i64, Id)>>),
    SetRunPriority {
        run_id: i64,
        priority: i64,
        reply: Reply<()>,
    },
    /// Replace a firing's per-action outcomes as they complete.
    UpdateFiring {
        id: i64,
        outcomes: String,
        reply: Reply<()>,
    },
    /// Merge a JSON object into the run's searchable attributes.
    MergeRunAttributes {
        run_id: i64,
        patch: String,
        effect: Option<EffectMark>,
        reply: Reply<bool>,
    },
    UpsertSchedule(ScheduleWrite, Reply<i64>),
    PatchSchedule {
        schedule_id: i64,
        patch: SchedulePatch,
        reply: Reply<bool>,
    },
    DeleteSchedule {
        schedule_id: i64,
        reply: Reply<bool>,
    },
    /// Record skipped fires of a schedule; existing ones are left as they are.
    AddSkips {
        schedule_id: i64,
        fires: Vec<i64>,
        created_by: String,
        reply: Reply<usize>,
    },
    DeleteSkips {
        schedule_id: i64,
        fires: Vec<i64>,
        reply: Reply<usize>,
    },
    /// Forget skips whose fire time is at or before `before`.
    DeleteSkipsBefore {
        schedule_id: i64,
        before: i64,
        reply: Reply<usize>,
    },
    /// Mark unstarted runs of skipped fires and unmark the rest; returns the runs changed.
    SyncSkipMarks {
        schedule_id: i64,
        reply: Reply<Vec<i64>>,
    },
    /// Delete Scheduled runs of a schedule that were never picked up; returns their ids.
    DeleteUnstartedRuns {
        schedule_id: i64,
        reply: Reply<Vec<i64>>,
    },
    CreateBackfill(CreateBackfill, Reply<(i64, Id)>),
    SetBackfillCancelled {
        backfill_id: i64,
        reply: Reply<()>,
    },
    KvSet {
        key: String,
        value: String,
        reply: Reply<()>,
    },
    TaskStateSet {
        run_id: i64,
        scope: String,
        key: String,
        value: String,
        effect: Option<EffectMark>,
        reply: Reply<bool>,
    },
    TaskStateDelete {
        run_id: i64,
        scope: String,
        key: String,
        reply: Reply<bool>,
    },
    /// Insert a pending message for a run.
    RunMessageInsert {
        run_id: i64,
        topic: String,
        payload: String,
        reply: Reply<()>,
    },
    /// Claim the oldest pending message for a run and topic, storing the
    /// answer in the run's input KV so replay finds it at the same ordinal.
    RunMessageClaim {
        run_id: i64,
        topic: String,
        index: i64,
        /// Skip the stored answers and claim only a queued message.
        queued_only: bool,
        reply: Reply<Option<String>>,
    },
    /// List pending messages for a run.
    RunMessageList {
        run_id: i64,
        reply: Reply<Vec<(String, String)>>,
    },
    /// Forget the checkpoint references of terminal runs that ended before `before`.
    ClearCheckpointsBefore {
        before: i64,
        reply: Reply<usize>,
    },
    KvDelete {
        key: String,
        reply: Reply<bool>,
    },
    /// An event, and the journal entry of the flow-body emit that made it.
    AppendEvent(NewEvent, Option<EffectMark>, Reply<(Event, Id)>),
    /// Many events in one transaction (task-run events from a report).
    AppendEvents(Vec<NewEvent>, Reply<Vec<(Event, Id)>>),
    UpsertRule(RuleWrite, Reply<i64>),
    /// Arm an expectation; returns the existing open one for the same key.
    ArmExpectation(ArmExpectation, Reply<i64>),
    /// Mark open expectations of a rule and key whose deadline is not
    /// before `at` as met; returns their ids.
    DisarmExpectations {
        rule_id: i64,
        key: String,
        at: i64,
        reply: Reply<Vec<i64>>,
    },
    /// Move an open expectation to `lapsed` or `cancelled`.
    SettleExpectation {
        id: i64,
        status: String,
        reply: Reply<bool>,
    },
    /// Cancel every open expectation of a rule.
    CancelRuleExpectations {
        rule_id: i64,
        reply: Reply<usize>,
    },
    DeleteRule {
        rule_id: i64,
        reply: Reply<bool>,
    },
    /// Delete code rules not in the keep list (re-registration on start).
    PruneCodeRules {
        keep: Vec<i64>,
        reply: Reply<usize>,
    },
    RecordFiring {
        rule_id: i64,
        event_id: Option<i64>,
        run_id: Option<i64>,
        outcomes: String,
        reply: Reply<i64>,
    },
    UpsertArtifact(UpsertArtifact, Reply<i64>),
    SetVariable {
        name: String,
        value: String,
        tags: String,
        secret: bool,
        reply: Reply<()>,
    },
    DeleteVariable {
        name: String,
        reply: Reply<bool>,
    },
    /// Delete up to `limit` rows of `table` older than `before`; returns the count.
    DeleteExpired {
        table: String,
        before: i64,
        limit: i64,
        reply: Reply<usize>,
    },
    /// Delete up to `limit` terminal runs older than their cutoff (`failed_before`
    /// for Failed and Crashed, `before` otherwise), sparing runs of live backfills
    /// and each flow's newest `keep_per_flow`; returns (id, flow id, state type).
    DeleteExpiredRuns {
        before: i64,
        failed_before: i64,
        keep_per_flow: i64,
        limit: i64,
        reply: Reply<Vec<(i64, i64, String)>>,
    },
    IncrementalVacuum {
        pages: i64,
        reply: Reply<()>,
    },
    TransitionRun {
        run_id: i64,
        state: State,
        force: bool,
        reply: Reply<State>,
    },
    /// Apply one state to many runs in one transaction; rejections are skipped.
    TransitionMany {
        run_ids: Vec<i64>,
        state: State,
        reply: Reply<Vec<i64>>,
    },
    SetRunEngine {
        run_id: i64,
        engine_pid: Option<i64>,
        engine_id: Option<String>,
        reply: Reply<()>,
    },
    /// A debounced run moves along: a new start time and the latest parameters.
    RescheduleRun {
        run_id: i64,
        scheduled_time: i64,
        parameters: String,
        reply: Reply<bool>,
    },
    CreateTaskRun(CreateTaskRun, Reply<(i64, Id)>),
    TransitionTaskRun {
        task_run_id: i64,
        state: State,
        force: bool,
        reply: Reply<State>,
    },
    AppendLogs(Vec<NewLog>, Reply<usize>),
    ApplyReport {
        run_id: i64,
        events: Vec<ReportEvent>,
        reply: Reply<ReportOutcome>,
    },
    DeleteRun {
        run_id: i64,
        reply: Reply<bool>,
    },
    /// Delete up to `limit` log or event rows of the given flows; returns the count.
    DeleteFlowRows {
        rows: FlowRows,
        flow_ids: Vec<i64>,
        limit: i64,
        reply: Reply<usize>,
    },
    /// Delete the given flows with everything that names them.
    DeleteFlows {
        flow_ids: Vec<i64>,
        reply: Reply<DeletedCounts>,
    },
    /// Delete the history, or everything but what the live flows registered from code.
    Reset {
        scope: ResetScope,
        live_flows: Vec<i64>,
        reply: Reply<DeletedCounts>,
    },
    /// Rebuild the file to its smallest size; runs outside any transaction.
    Vacuum(Reply<()>),
    Flush(Reply<()>),
    Shutdown,
}

impl WriteCommand {
    /// `VACUUM` in either form cannot run inside a transaction.
    fn outside_transaction(&self) -> bool {
        matches!(self, WriteCommand::Vacuum(_))
    }
}

/// Deferred acknowledgement, sent once the enclosing transaction settles.
///
/// `failed` records whether the command itself returned an error, so its
/// savepoint is rolled back; `send` receives the commit error, if any, so a
/// result computed inside a transaction that failed to commit is never
/// delivered as a success.
struct Ack {
    failed: bool,
    send: SendAck,
}

/// Delivers a reply, given the commit error of its transaction, if any.
type SendAck = Box<dyn FnOnce(Option<&str>) + Send>;

/// Commit latency bounds in seconds, a millisecond to a second.
pub const COMMIT_BOUNDS: [f64; 8] = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5, 1.0];

/// Cumulative commit-latency histogram over atomics, read at scrape time.
#[derive(Default)]
pub struct CommitStats {
    buckets: [AtomicU64; 8],
    sum_micros: AtomicU64,
    count: AtomicU64,
}

impl CommitStats {
    fn observe(&self, elapsed: Duration) {
        let secs = elapsed.as_secs_f64();
        for (bound, slot) in COMMIT_BOUNDS.iter().zip(&self.buckets) {
            if secs <= *bound {
                slot.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.sum_micros
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// `(bounds with cumulative counts, sum in seconds, count)`.
    pub fn snapshot(&self) -> (Vec<(f64, u64)>, f64, u64) {
        (
            COMMIT_BOUNDS
                .iter()
                .zip(&self.buckets)
                .map(|(b, c)| (*b, c.load(Ordering::Relaxed)))
                .collect(),
            self.sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.count.load(Ordering::Relaxed),
        )
    }
}

pub fn run(
    conn: Connection,
    rx: Receiver<WriteCommand>,
    commits: Arc<AtomicU64>,
    stats: Arc<CommitStats>,
) {
    loop {
        let first = match rx.recv() {
            Ok(c) => c,
            Err(_) => break,
        };
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH {
            match rx.try_recv() {
                Ok(c) => batch.push(c),
                Err(_) => break,
            }
        }
        // That is the whole of group commit: whatever queued while the last
        // transaction was being committed goes into this one. The writer does
        // not wait for more. It used to hold a commit until a 5 ms window
        // closed whenever two callers were writing at once; a caller waits for
        // its commit before its next write, so each of the fifteen or so
        // writes of a short run took the full window, and four engines ran
        // fewer runs a second between them than one did alone.

        // Acks settled with the outcome of their transaction, in order.
        let mut settled: Vec<(Ack, Option<String>)> = Vec::with_capacity(batch.len());
        // Acks of commands inside the open transaction, not yet committed.
        let mut group: Vec<Ack> = Vec::new();
        let mut shutdown = false;
        let mut in_tx = begin(&conn);
        for cmd in batch {
            if let WriteCommand::Shutdown = cmd {
                shutdown = true;
                continue;
            }
            if cmd.outside_transaction() {
                if in_tx {
                    let err = commit(&conn, &commits, &stats);
                    settled.extend(group.drain(..).map(|a| (a, err.clone())));
                }
                let ack = execute(&conn, cmd);
                settle_task_totals(&conn, ack.failed);
                settled.push((ack, None));
                in_tx = begin(&conn);
                continue;
            }
            if !in_tx {
                // No transaction (BEGIN failed): each statement autocommits.
                let ack = execute(&conn, cmd);
                settle_task_totals(&conn, ack.failed);
                settled.push((ack, None));
                continue;
            }
            // A savepoint per command keeps a command that fails partway
            // from committing its partial writes with the rest of the group.
            let savepoint = conn.execute_batch("SAVEPOINT cmd").is_ok();
            let ack = execute(&conn, cmd);
            if !conn.is_autocommit() {
                settle_task_totals(&conn, ack.failed);
            } else {
                settle_task_totals(&conn, true);
            }
            if conn.is_autocommit() {
                // SQLite rolled the whole transaction back (SQLITE_FULL,
                // IOERR, ...): nothing in this group was written.
                let err = Some("transaction rolled back by the database".to_string());
                settled.extend(group.drain(..).map(|a| (a, err.clone())));
                settled.push((ack, err));
                in_tx = begin(&conn);
                continue;
            }
            if savepoint {
                if ack.failed {
                    let _ = conn.execute_batch("ROLLBACK TO cmd; RELEASE cmd");
                } else {
                    let _ = conn.execute_batch("RELEASE cmd");
                }
            }
            group.push(ack);
        }
        if in_tx {
            let err = commit(&conn, &commits, &stats);
            settled.extend(group.drain(..).map(|a| (a, err.clone())));
        }
        for (ack, err) in settled {
            (ack.send)(err.as_deref());
        }
        if shutdown {
            break;
        }
    }
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
}

fn begin(conn: &Connection) -> bool {
    match conn.execute_batch("BEGIN IMMEDIATE") {
        Ok(()) => true,
        Err(e) => {
            eprintln!("cereyan writer: begin failed: {e}");
            false
        }
    }
}

/// Commits the open transaction; on failure rolls back and returns the error.
fn commit(conn: &Connection, commits: &AtomicU64, stats: &CommitStats) -> Option<String> {
    let started = Instant::now();
    match conn.execute_batch("COMMIT") {
        Ok(()) => {
            commits.fetch_add(1, Ordering::Relaxed);
            stats.observe(started.elapsed());
            None
        }
        Err(e) => {
            eprintln!("cereyan writer: commit failed: {e}");
            let _ = conn.execute_batch("ROLLBACK");
            Some(e.to_string())
        }
    }
}

fn ack<T: Send + 'static>(reply: Reply<T>, value: Result<T>) -> Ack {
    Ack {
        failed: value.is_err(),
        send: Box::new(move |commit_err| {
            let value = match commit_err {
                Some(e) if value.is_ok() => Err(StoreError::CommitFailed(e.to_string())),
                _ => value,
            };
            let _ = reply.send(value);
        }),
    }
}

fn execute(conn: &Connection, cmd: WriteCommand) -> Ack {
    match cmd {
        WriteCommand::Exec(f, reply) => ack(reply, f(conn)),
        WriteCommand::UpsertFlow(f, reply) => ack(reply, upsert_flow(conn, &f)),
        WriteCommand::SetFlowError {
            flow_id,
            error,
            reply,
        } => ack(
            reply,
            conn.execute(
                "UPDATE flow SET error = ?1 WHERE id = ?2",
                params![error, flow_id],
            )
            .map(|_| ())
            .map_err(Into::into),
        ),
        WriteCommand::DeleteFlow { flow_id, reply } => ack(
            reply,
            conn.execute("DELETE FROM flow WHERE id = ?1", params![flow_id])
                .map(|n| n > 0)
                .map_err(Into::into),
        ),
        WriteCommand::CreateRun(r, reply) => ack(reply, create_run(conn, &r)),
        WriteCommand::CreateRunsBulk(rs, reply) => ack(reply, {
            let mut out = Vec::with_capacity(rs.len());
            let mut err = None;
            for r in &rs {
                match create_run(conn, r) {
                    Ok(v) => out.push(v),
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
                }
            }
            match err {
                Some(e) => Err(e),
                None => Ok(out),
            }
        }),
        WriteCommand::UpdateFiring {
            id,
            outcomes,
            reply,
        } => ack(
            reply,
            conn.execute(
                "UPDATE rule_firing SET outcomes = ?1 WHERE id = ?2",
                params![outcomes, id],
            )
            .map(|_| ())
            .map_err(Into::into),
        ),
        WriteCommand::MergeRunAttributes {
            run_id,
            patch,
            effect,
            reply,
        } => ack(
            reply,
            conn.execute(
                "UPDATE run SET attributes = json_patch(attributes, ?1) WHERE id = ?2",
                params![patch, run_id],
            )
            .map_err(StoreError::from)
            .and_then(|n| {
                if let (true, Some(mark)) = (n > 0, &effect) {
                    record_effect(conn, run_id, mark, None)?;
                }
                Ok(n > 0)
            }),
        ),
        WriteCommand::SetRunPriority {
            run_id,
            priority,
            reply,
        } => ack(
            reply,
            conn.execute(
                "UPDATE run SET priority = ?1 WHERE id = ?2",
                params![priority, run_id],
            )
            .map(|_| ())
            .map_err(Into::into),
        ),
        WriteCommand::UpsertSchedule(sw, reply) => ack(reply, upsert_schedule(conn, &sw)),
        WriteCommand::PatchSchedule {
            schedule_id,
            patch,
            reply,
        } => ack(reply, patch_schedule(conn, schedule_id, &patch)),
        WriteCommand::AddSkips {
            schedule_id,
            fires,
            created_by,
            reply,
        } => ack(reply, add_skips(conn, schedule_id, &fires, &created_by)),
        WriteCommand::DeleteSkips {
            schedule_id,
            fires,
            reply,
        } => ack(reply, delete_skips(conn, schedule_id, &fires)),
        WriteCommand::DeleteSkipsBefore {
            schedule_id,
            before,
            reply,
        } => ack(
            reply,
            conn.execute(
                "DELETE FROM schedule_skip WHERE schedule_id = ?1 AND fire_time <= ?2",
                params![schedule_id, before],
            )
            .map_err(Into::into),
        ),
        WriteCommand::SyncSkipMarks { schedule_id, reply } => {
            ack(reply, sync_skip_marks(conn, schedule_id))
        }
        WriteCommand::DeleteSchedule { schedule_id, reply } => ack(reply, {
            let _ = conn.execute(
                "DELETE FROM run WHERE schedule_id = ?1 AND state_type = 'Scheduled' AND engine_pid IS NULL",
                params![schedule_id],
            );
            conn.execute("DELETE FROM schedule WHERE id = ?1", params![schedule_id])
                .map(|n| n > 0)
                .map_err(Into::into)
        }),
        WriteCommand::DeleteUnstartedRuns { schedule_id, reply } => ack(reply, {
            let ids: rusqlite::Result<Vec<i64>> = (|| {
                let mut stmt = conn.prepare_cached(
                    "SELECT id FROM run WHERE schedule_id = ?1 AND state_type = 'Scheduled' AND engine_pid IS NULL",
                )?;
                let ids = stmt
                    .query_map(params![schedule_id], |r| r.get(0))?
                    .collect::<rusqlite::Result<Vec<i64>>>()?;
                for id in &ids {
                    conn.execute("DELETE FROM run WHERE id = ?1", params![id])?;
                }
                Ok(ids)
            })();
            ids.map_err(Into::into)
        }),
        WriteCommand::CreateBackfill(b, reply) => ack(reply, {
            let id = new_id();
            conn.execute(
                "INSERT INTO backfill (external_id, flow_id, parameter, start_value, end_value, interval_secs, concurrency, total, extra_parameters, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    id.as_bytes().as_slice(),
                    b.flow_id,
                    b.parameter,
                    b.start_value,
                    b.end_value,
                    b.interval_secs,
                    b.concurrency,
                    b.total,
                    b.extra_parameters,
                    now_micros()
                ],
            )
            .map(|_| (conn.last_insert_rowid(), id))
            .map_err(Into::into)
        }),
        WriteCommand::SetBackfillCancelled { backfill_id, reply } => ack(
            reply,
            conn.execute(
                "UPDATE backfill SET cancelled = 1 WHERE id = ?1",
                params![backfill_id],
            )
            .map(|_| ())
            .map_err(Into::into),
        ),
        WriteCommand::KvDelete { key, reply } => ack(
            reply,
            conn.execute("DELETE FROM kv WHERE key = ?1", params![key])
                .map(|n| n > 0)
                .map_err(Into::into),
        ),
        WriteCommand::TaskStateSet {
            run_id,
            scope,
            key,
            value,
            effect,
            reply,
        } => ack(reply, {
            let exists: Result<bool> = conn
                .query_row("SELECT 1 FROM run WHERE id = ?1", [run_id], |_| Ok(true))
                .optional()
                .map(|r| r.is_some())
                .map_err(StoreError::from);
            match exists {
                Ok(false) => Ok(false),
                Ok(true) => conn
                    .execute(
                        "INSERT INTO task_state (run_id, scope, key, value, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT (run_id, scope, key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                        params![run_id, scope, key, value, now_micros()],
                    )
                    .map_err(StoreError::from)
                    .and_then(|_| {
                        if let Some(mark) = &effect {
                            record_effect(conn, run_id, mark, None)?;
                        }
                        Ok(true)
                    }),
                Err(e) => Err(e),
            }
        }),
        WriteCommand::TaskStateDelete {
            run_id,
            scope,
            key,
            reply,
        } => ack(
            reply,
            conn.execute(
                "DELETE FROM task_state WHERE run_id = ?1 AND scope = ?2 AND key = ?3",
                params![run_id, scope, key],
            )
            .map(|n| n > 0)
            .map_err(StoreError::from),
        ),
        WriteCommand::RunMessageInsert {
            run_id,
            topic,
            payload,
            reply,
        } => ack(
            reply,
            conn.execute(
                "INSERT INTO run_message (run_id, topic, payload, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![run_id, topic, payload, now_micros()],
            )
            .map(|_| ())
            .map_err(StoreError::from),
        ),
        WriteCommand::RunMessageClaim {
            run_id,
            topic,
            index,
            queued_only,
            reply,
        } => ack(
            reply,
            (|| {
                // A crash rerun continues the runs it reruns, so their answers
                // and queued messages are its own. Walk the chain once.
                let chain = crate::read::crash_chain(conn, run_id)?;
                let chain_ids = crate::read::chain_json(&chain);
                let answers_key = format!("run.input:{}", run_id);
                let mut stored: HashMap<String, String> = HashMap::new();
                {
                    let mut stmt = conn.prepare_cached(
                        "SELECT key, value FROM kv WHERE key IN
                           (SELECT 'run.input:' || value FROM json_each(?1))",
                    )?;
                    for row in stmt.query_map(params![chain_ids], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })? {
                        let (k, v) = row?;
                        stored.insert(k, v);
                    }
                }
                let existing: Option<String> = stored.get(&answers_key).cloned();
                // 1. An answer already stored at this index, by this run first and
                //    then by each run it continues, nearest first.
                for id in chain.iter().filter(|_| !queued_only) {
                    let Some(raw) = stored.get(&format!("run.input:{id}")) else {
                        continue;
                    };
                    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
                        continue;
                    };
                    let Some(answer) = value
                        .get("answers")
                        .and_then(|a| a.as_object())
                        .and_then(|a| a.get(&index.to_string()))
                    else {
                        continue;
                    };
                    // Return the full answer dict (topic, prompt, input) so the
                    // engine can check the prompt for wait_for_input.
                    let answer_topic = answer
                        .get("topic")
                        .and_then(|t| t.as_str())
                        .unwrap_or("input");
                    if answer_topic == topic {
                        return Ok(Some(answer.to_string()));
                    }
                }
                // 2. Claim the oldest pending message for this topic queued for
                //    any run of the chain. `ordinal` is global, so a message left
                //    for the crashed run goes before one sent to its rerun.
                let mut stmt = conn.prepare_cached(
                    "SELECT ordinal, payload FROM run_message
                     WHERE run_id IN (SELECT CAST(value AS INTEGER) FROM json_each(?1))
                       AND topic = ?2 AND consumed_at IS NULL ORDER BY ordinal LIMIT 1",
                )?;
                let row = stmt
                    .query_row(params![chain_ids, topic], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
                    .optional()?;
                if let Some((ordinal, payload)) = row {
                    let now = now_micros();
                    conn.execute(
                        "UPDATE run_message SET consumed_at = ?1 WHERE ordinal = ?2",
                        params![now, ordinal],
                    )?;
                    // 3. Store the binding in kv so replay finds it.
                    let mut answers: serde_json::Map<String, serde_json::Value> =
                        serde_json::Map::new();
                    if let Some(ref raw) = existing {
                        if let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) {
                            if let Some(a) = value.get("answers").and_then(|a| a.as_object()) {
                                answers = a.clone();
                            }
                        }
                    }
                    let payload_json: serde_json::Value =
                        serde_json::from_str(&payload).unwrap_or(serde_json::Value::String(payload));
                    let answer = serde_json::json!({"topic": topic, "input": payload_json});
                    answers.insert(
                        index.to_string(),
                        answer.clone(),
                    );
                    let new_value = serde_json::json!({"v": 2, "answers": answers}).to_string();
                    conn.execute(
                        "INSERT INTO kv (key, value, updated_at) VALUES (?1, ?2, ?3)
                         ON CONFLICT (key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                        params![answers_key, new_value, now],
                    )?;
                    return Ok(Some(answer.to_string()));
                }
                Ok(None)
            })(),
        ),
        WriteCommand::RunMessageList {
            run_id,
            reply,
        } => ack(
            reply,
            (|| {
                let mut stmt = conn.prepare_cached(
                    "SELECT topic, payload FROM run_message WHERE run_id = ?1 AND consumed_at IS NULL ORDER BY ordinal",
                )?;
                let rows = stmt
                    .query_map(params![run_id], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })?
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(StoreError::from)?;
                Ok(rows)
            })(),
        ),
        WriteCommand::ClearCheckpointsBefore { before, reply } => ack(reply, {
            let cleared = conn.execute(
                // Walks the task runs that still hold a checkpoint (a partial
                // index of only those) and looks up each one's run, instead of
                // every finished run and its task runs: an hourly pass with
                // nothing left to clear then reads next to nothing.
                CLEAR_CHECKPOINTS_SQL,
                params![before],
            );
            cleared.map_err(StoreError::from)
        }),
        WriteCommand::KvSet { key, value, reply } => ack(
            reply,
            conn.execute(
                "INSERT INTO kv (key, value, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                params![key, value, now_micros()],
            )
            .map(|_| ())
            .map_err(Into::into),
        ),
        WriteCommand::AppendEvent(e, effect, reply) => ack(
            reply,
            append_event(conn, &e).and_then(|out| {
                if let (Some(mark), Some(run_id)) = (&effect, e.run_id) {
                    record_effect(conn, run_id, mark, None)?;
                }
                Ok(out)
            }),
        ),
        WriteCommand::AppendEvents(events, reply) => ack(
            reply,
            events.iter().map(|e| append_event(conn, e)).collect::<Result<Vec<_>>>(),
        ),
        WriteCommand::UpsertRule(rw, reply) => ack(reply, upsert_rule(conn, &rw)),
        WriteCommand::ArmExpectation(a, reply) => ack(reply, arm_expectation(conn, &a)),
        WriteCommand::DisarmExpectations {
            rule_id,
            key,
            at,
            reply,
        } => ack(reply, {
            (|| {
                let mut stmt = conn.prepare_cached(
                    "SELECT id FROM expectation WHERE rule_id = ?1 AND key = ?2 AND status = 'open' AND deadline >= ?3",
                )?;
                let ids = stmt
                    .query_map(params![rule_id, key, at], |r| r.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for id in &ids {
                    conn.execute(
                        "UPDATE expectation SET status = 'met' WHERE id = ?1",
                        params![id],
                    )?;
                }
                Ok(ids)
            })()
        }),
        WriteCommand::SettleExpectation { id, status, reply } => ack(
            reply,
            conn.execute(
                "UPDATE expectation SET status = ?1 WHERE id = ?2 AND status = 'open'",
                params![status, id],
            )
            .map(|n| n > 0)
            .map_err(Into::into),
        ),
        WriteCommand::CancelRuleExpectations { rule_id, reply } => ack(
            reply,
            conn.execute(
                "UPDATE expectation SET status = 'cancelled' WHERE rule_id = ?1 AND status = 'open'",
                params![rule_id],
            )
            .map_err(Into::into),
        ),
        WriteCommand::DeleteRule { rule_id, reply } => ack(
            reply,
            conn.execute("DELETE FROM rule WHERE id = ?1", params![rule_id])
                .map(|n| n > 0)
                .map_err(Into::into),
        ),
        WriteCommand::PruneCodeRules { keep, reply } => ack(reply, {
            let list = keep
                .iter()
                .map(|i| i.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let sql = if list.is_empty() {
                "DELETE FROM rule WHERE source = 'code'".to_string()
            } else {
                format!("DELETE FROM rule WHERE source = 'code' AND id NOT IN ({list})")
            };
            conn.execute(&sql, []).map_err(Into::into)
        }),
        WriteCommand::RecordFiring {
            rule_id,
            event_id,
            run_id,
            outcomes,
            reply,
        } => ack(reply, {
            let now = now_micros();
            (|| {
                conn.execute(
                    "INSERT INTO rule_firing (rule_id, event_id, run_id, timestamp, outcomes) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![rule_id, event_id, run_id, now, outcomes],
                )?;
                let id = conn.last_insert_rowid();
                conn.execute(
                    "UPDATE rule SET fire_count = fire_count + 1, last_fired = ?1 WHERE id = ?2",
                    params![now, rule_id],
                )?;
                Ok::<i64, StoreError>(id)
            })()
        }),
        WriteCommand::UpsertArtifact(a, reply) => ack(reply, upsert_artifact(conn, &a)),
        WriteCommand::SetVariable {
            name,
            value,
            tags,
            secret,
            reply,
        } => ack(
            reply,
            conn.execute(
                "INSERT INTO variable (name, value, tags, secret, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                 ON CONFLICT (name) DO UPDATE SET value = excluded.value, tags = excluded.tags, secret = excluded.secret, updated_at = excluded.updated_at",
                params![name, value, tags, secret as i64, now_micros()],
            )
            .map(|_| ())
            .map_err(Into::into),
        ),
        WriteCommand::DeleteVariable { name, reply } => ack(
            reply,
            conn.execute("DELETE FROM variable WHERE name = ?1", params![name])
                .map(|n| n > 0)
                .map_err(Into::into),
        ),
        WriteCommand::DeleteExpired {
            table,
            before,
            limit,
            reply,
        } => ack(reply, {
            let col = "timestamp";
            let allowed = table == "event" || table == "log";
            if !allowed {
                Err(StoreError::Invalid(format!("retention does not apply to {table}")))
            } else {
                conn.execute(
                    // Only the oldest `limit` rows are read. Ids rise with time, so
                    // what has expired is at the head of the table; without the
                    // inner limit a pass that finds nothing old enough reads every
                    // row to learn that, inside the writer. A row stamped earlier
                    // than its neighbours waits until it reaches the head.
                    &format!(
                        "DELETE FROM {table} WHERE id IN (
                             SELECT id FROM (SELECT id, {col} AS stamp FROM {table} ORDER BY id LIMIT ?2)
                             WHERE stamp < ?1)"
                    ),
                    params![before, limit],
                )
                .map_err(Into::into)
            }
        }),
        WriteCommand::DeleteExpiredRuns {
            before,
            failed_before,
            keep_per_flow,
            limit,
            reply,
        } => ack(
            reply,
            delete_expired_runs(conn, before, failed_before, keep_per_flow, limit),
        ),
        WriteCommand::IncrementalVacuum { pages, reply } => ack(
            reply,
            conn.execute_batch(&format!("PRAGMA incremental_vacuum({pages})"))
                .map_err(Into::into),
        ),
        WriteCommand::TransitionRun {
            run_id,
            state,
            force,
            reply,
        } => ack(reply, transition(conn, Table::Run, run_id, state, force)),
        WriteCommand::TransitionMany {
            run_ids,
            state,
            reply,
        } => ack(reply, {
            let mut accepted = Vec::with_capacity(run_ids.len());
            let mut failure = None;
            for id in run_ids {
                match transition(conn, Table::Run, id, state.clone(), false) {
                    Ok(_) => accepted.push(id),
                    Err(StoreError::RejectedWith { .. }) | Err(StoreError::Rejected(_)) | Err(StoreError::NotFound(_)) => {}
                    Err(e) => {
                        failure = Some(e);
                        break;
                    }
                }
            }
            match failure {
                Some(e) => Err(e),
                None => Ok(accepted),
            }
        }),
        WriteCommand::RescheduleRun {
            run_id,
            scheduled_time,
            parameters,
            reply,
        } => ack(
            reply,
            conn.execute(
                "UPDATE run SET scheduled_time = ?1, parameters = ?2 WHERE id = ?3 AND state_type = 'Scheduled'",
                params![scheduled_time, parameters, run_id],
            )
            .map(|n| n > 0)
            .map_err(Into::into),
        ),
        WriteCommand::SetRunEngine {
            run_id,
            engine_pid,
            engine_id,
            reply,
        } => ack(
            reply,
            conn.execute(
                "UPDATE run SET engine_pid = ?1, engine_id = ?2 WHERE id = ?3",
                params![engine_pid, engine_id, run_id],
            )
            .map(|_| ())
            .map_err(Into::into),
        ),
        WriteCommand::CreateTaskRun(t, reply) => ack(reply, create_task_run(conn, &t)),
        WriteCommand::TransitionTaskRun {
            task_run_id,
            state,
            force,
            reply,
        } => ack(
            reply,
            transition(conn, Table::TaskRun, task_run_id, state, force),
        ),
        WriteCommand::AppendLogs(logs, reply) => ack(reply, append_logs(conn, &logs)),
        WriteCommand::ApplyReport {
            run_id,
            events,
            reply,
        } => ack(reply, apply_report(conn, run_id, events)),
        WriteCommand::DeleteRun { run_id, reply } => ack(reply, delete_run(conn, run_id)),
        WriteCommand::DeleteFlowRows {
            rows,
            flow_ids,
            limit,
            reply,
        } => ack(reply, delete_flow_rows(conn, rows, &flow_ids, limit)),
        WriteCommand::DeleteFlows { flow_ids, reply } => ack(reply, delete_flows(conn, &flow_ids)),
        WriteCommand::Reset {
            scope,
            live_flows,
            reply,
        } => ack(reply, reset(conn, scope, &live_flows)),
        WriteCommand::Vacuum(reply) => ack(reply, conn.execute_batch("VACUUM").map_err(Into::into)),
        WriteCommand::Flush(reply) => ack(reply, Ok(())),
        WriteCommand::Shutdown => Ack {
            failed: false,
            send: Box::new(|_| {}),
        },
    }
}

fn upsert_flow(conn: &Connection, f: &UpsertFlow) -> Result<i64> {
    let now = now_micros();
    let id = new_id();
    let options = if f.options.is_empty() {
        "{}"
    } else {
        &f.options
    };
    conn.execute(
        "INSERT INTO flow (external_id, project, name, module, source_dir, description, tags, parameter_schema, created_at, last_seen_at, options, flow_group)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9, ?10, ?11)
         ON CONFLICT (project, name) DO UPDATE SET
            module = excluded.module,
            source_dir = excluded.source_dir,
            description = excluded.description,
            tags = excluded.tags,
            parameter_schema = excluded.parameter_schema,
            options = excluded.options,
            flow_group = excluded.flow_group,
            error = NULL,
            last_seen_at = excluded.last_seen_at",
        params![
            id.as_bytes().as_slice(),
            f.project,
            f.name,
            f.module,
            f.source_dir,
            f.description,
            f.tags,
            f.parameter_schema,
            now,
            options,
            f.group
        ],
    )?;
    let flow_id: i64 = conn.query_row(
        "SELECT id FROM flow WHERE project = ?1 AND name = ?2",
        params![f.project, f.name],
        |r| r.get(0),
    )?;
    Ok(flow_id)
}

fn create_run(conn: &Connection, r: &CreateRun) -> Result<(i64, Id)> {
    if let Some(check) = &r.unique {
        // Inside the writer, so the lookup and the insert cannot interleave.
        let states = serde_json::to_string(&check.states).unwrap_or_else(|_| "[]".into());
        let existing: Option<i64> = conn
            .query_row(
                "SELECT id FROM run WHERE unique_key = ?1
                   AND (?2 = '[]' OR state_type IN (SELECT value FROM json_each(?2)))
                   AND (?3 IS NULL OR created_at >= ?3)
                 ORDER BY id DESC LIMIT 1",
                params![check.key, states, check.since],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(existing) = existing {
            return Err(StoreError::UniqueConflict { existing });
        }
    }
    let id = new_id();
    let mut stmt = conn.prepare_cached(
        "INSERT INTO run (external_id, flow_id, name, parameters, tags, created_at, created_by,
                          schedule_id, scheduled_time, priority, parent_run_id, attempt, backfill_id, unique_key)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
    )?;
    stmt.execute(params![
        id.as_bytes().as_slice(),
        r.flow_id,
        r.name,
        r.parameters,
        r.tags,
        now_micros(),
        r.created_by,
        r.schedule_id,
        r.scheduled_time,
        r.priority,
        r.parent_run_id,
        r.attempt,
        r.backfill_id,
        r.unique.as_ref().map(|u| u.key.clone())
    ])?;
    drop(stmt);
    let run_id = conn.last_insert_rowid();
    if let Some(state) = &r.initial_state {
        transition(conn, Table::Run, run_id, state.clone(), false)?;
    }
    Ok((run_id, id))
}

fn create_task_run(conn: &Connection, t: &CreateTaskRun) -> Result<(i64, Id)> {
    let id = t.external_id.unwrap_or_else(new_id);
    // Use RETURNING id to get the row ID directly from the INSERT.
    // If ON CONFLICT DO NOTHING skips the insert, fall back to SELECT.
    let inserted: Option<i64> = conn
        .prepare_cached(
            "INSERT INTO task_run (external_id, run_id, name, task_key, dynamic_key, created_at, parents, pass)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT (external_id) DO NOTHING
             RETURNING id",
        )?
        .query_row(
            params![
                id.as_bytes().as_slice(),
                t.run_id,
                t.name,
                t.task_key,
                t.dynamic_key,
                now_micros(),
                serde_json::to_string(&t.parents).unwrap_or_else(|_| "[]".into()),
                t.pass
            ],
            |r| r.get(0),
        )
        .optional()?;
    if inserted.is_some() {
        // A new task run has no state yet, which reads as Pending.
        task_total("Pending", 1);
    }
    let row_id: i64 = inserted.unwrap_or_else(|| {
        // Conflict was ignored: fetch the existing row's id.
        conn.query_row(
            "SELECT id FROM task_run WHERE external_id = ?1",
            params![id.as_bytes().as_slice()],
            |r| r.get(0),
        )
        .unwrap_or(0)
    });
    if t.once && row_id != 0 {
        conn.execute(
            "INSERT OR IGNORE INTO task_run_once (task_run_id) VALUES (?1)",
            params![row_id],
        )?;
    }
    Ok((row_id, id))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Table {
    Run,
    TaskRun,
}

impl Table {
    fn not_found(self) -> &'static str {
        match self {
            Table::Run => "run",
            Table::TaskRun => "task run",
        }
    }
}

pub(crate) const CLEAR_CHECKPOINTS_SQL: &str = "UPDATE task_run SET result_ref = NULL WHERE id IN (
        SELECT t.id FROM task_run t INDEXED BY task_run_checkpoint CROSS JOIN run r
        WHERE t.result_ref IS NOT NULL AND r.id = t.run_id
          AND r.end_time IS NOT NULL AND r.end_time < ?1
          AND r.state_type IN ('Completed', 'Failed', 'Cancelled', 'Crashed'))";

/// The prefix of a checkpoint reference that carries the result itself.
pub const INLINE_REF: &str = "inline:";

thread_local! {
    /// Changes to `task_run_total` made by the command being executed on this
    /// writer thread: state name to the change in its count. The writer applies
    /// them when the command succeeds and drops them when it fails, so the
    /// table moves with the rows it counts. A report of thousands of
    /// transitions leaves a handful of entries here.
    static TASK_TOTALS: std::cell::RefCell<HashMap<String, i64>> =
        std::cell::RefCell::new(HashMap::new());
}

fn task_total(state_name: &str, delta: i64) {
    TASK_TOTALS.with(|t| {
        let mut t = t.borrow_mut();
        match t.get_mut(state_name) {
            Some(n) => *n += delta,
            None => {
                t.insert(state_name.to_string(), delta);
            }
        }
    });
}

/// Write the pending task-run totals of a command that succeeded, or forget
/// those of one that failed. Called inside the command's savepoint.
fn settle_task_totals(conn: &Connection, failed: bool) {
    let deltas = TASK_TOTALS.with(|t| std::mem::take(&mut *t.borrow_mut()));
    if failed || deltas.is_empty() {
        return;
    }
    let Ok(mut stmt) = conn.prepare_cached(
        "INSERT INTO task_run_total (state_name, n) VALUES (?1, ?2)
         ON CONFLICT (state_name) DO UPDATE SET n = n + excluded.n",
    ) else {
        return;
    };
    for (name, delta) in deltas {
        if delta != 0 {
            let _ = stmt.execute(params![name, delta]);
        }
    }
}

const SQL_READ_RUN_STATE: &str =
    "SELECT state_type, state_name, state_message, state_details, state_timestamp,
            failure_count, crash_count, start_time, end_time, total_run_time
     FROM run WHERE id = ?1";
const SQL_READ_TASK_RUN_STATE: &str =
    "SELECT state_type, state_name, state_message, state_details, state_timestamp,
            failure_count, crash_count, start_time, end_time, total_run_time
     FROM task_run WHERE id = ?1";
const SQL_WRITE_RUN_STATE: &str =
    "UPDATE run SET state_type = ?1, state_name = ?2, state_message = ?3, state_details = ?4,
            state_timestamp = ?5, failure_count = ?6, crash_count = ?7,
            start_time = ?8, end_time = ?9, total_run_time = ?10
     WHERE id = ?11";
const SQL_WRITE_TASK_RUN_STATE: &str =
    "UPDATE task_run SET state_type = ?1, state_name = ?2, state_message = ?3, state_details = ?4,
            state_timestamp = ?5, failure_count = ?6, crash_count = ?7,
            start_time = ?8, end_time = ?9, total_run_time = ?10
     WHERE id = ?11";
const SQL_RUN_HISTORY: &str =
    "INSERT INTO run_state (run_id, type, name, message, details, timestamp) VALUES (?1, ?2, ?3, ?4, ?5, ?6)";
const SQL_TASK_RUN_HISTORY: &str =
    "INSERT INTO task_run_state (task_run_id, type, name, message, details, timestamp) VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

/// Apply the shared transition rules and record the accepted state.
fn transition(
    conn: &Connection,
    table: Table,
    id: i64,
    state: State,
    force: bool,
) -> Result<State> {
    // Fixed text per table, compiled once per connection: this runs for every
    // transition of every run and task run.
    let (read, write, history) = match table {
        Table::Run => (SQL_READ_RUN_STATE, SQL_WRITE_RUN_STATE, SQL_RUN_HISTORY),
        Table::TaskRun => (
            SQL_READ_TASK_RUN_STATE,
            SQL_WRITE_TASK_RUN_STATE,
            SQL_TASK_RUN_HISTORY,
        ),
    };
    let row = conn
        .prepare_cached(read)?
        .query_row(params![id], |r| {
            Ok((
                state_from_columns(r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?),
                cereyan_core::rules::RunCounters {
                    failure_count: r.get::<_, i64>(5)? as u32,
                    crash_count: r.get::<_, i64>(6)? as u32,
                    start_time: r.get(7)?,
                    end_time: r.get(8)?,
                    total_run_time: r.get(9)?,
                },
            ))
        })
        .optional()?;
    let (current, mut counters) = row.ok_or(StoreError::NotFound(table.not_found()))?;

    let proposal = Proposal { state, force };
    let outcome = propose(current.as_ref(), &proposal, &RunPolicy::default());
    let accepted = outcome
        .resolved(proposal.state)
        .map_err(|reason| StoreError::RejectedWith {
            reason,
            current: current.clone(),
        })?;
    counters.apply(&accepted);

    // A Completed task run reporting `checkpoint` in its details is the engine
    // saying where the result lives; the columns are what replay reads. A small
    // result arrives inside the reference itself (`inline:...`): that goes to
    // the column only, and the details keep a marker, so the bytes are stored
    // once and do not ride along wherever a state is shown.
    let mut accepted = accepted;
    let mut checkpoint: Option<(String, String)> = None;
    if table == Table::TaskRun {
        if let Some(cp) = accepted
            .details
            .get_mut("checkpoint")
            .and_then(|c| c.as_object_mut())
        {
            let reference = cp
                .get("result_ref")
                .and_then(|v| v.as_str())
                .map(String::from);
            let hash = cp
                .get("input_hash")
                .and_then(|v| v.as_str())
                .map(String::from);
            if let (Some(reference), Some(hash)) = (reference, hash) {
                if reference.starts_with(INLINE_REF) {
                    cp.insert("result_ref".into(), Value::String("inline".into()));
                }
                checkpoint = Some((reference, hash));
            }
        }
    }

    let details = serde_json::to_string(&accepted.details)?;
    conn.prepare_cached(write)?.execute(params![
        accepted.state_type.as_str(),
        accepted.name,
        accepted.message,
        details,
        accepted.timestamp,
        counters.failure_count as i64,
        counters.crash_count as i64,
        counters.start_time,
        counters.end_time,
        counters.total_run_time,
        id
    ])?;
    if table == Table::TaskRun {
        let before = current.as_ref().map_or("Pending", |s| s.name.as_str());
        if before != accepted.name {
            task_total(before, -1);
            task_total(&accepted.name, 1);
        }
    }
    if let Some((reference, hash)) = checkpoint {
        conn.prepare_cached("UPDATE task_run SET result_ref = ?1, input_hash = ?2 WHERE id = ?3")?
            .execute(params![reference, hash, id])?;
    }
    conn.prepare_cached(history)?.execute(params![
        id,
        accepted.state_type.as_str(),
        accepted.name,
        accepted.message,
        details,
        accepted.timestamp
    ])?;
    Ok(accepted)
}

fn task_run_id_by_external(conn: &Connection, ext: &Id) -> Result<Option<i64>> {
    Ok(conn
        .prepare_cached("SELECT id FROM task_run WHERE external_id = ?1")?
        .query_row(params![ext.as_bytes().as_slice()], |r| r.get(0))
        .optional()?)
}

fn append_logs(conn: &Connection, logs: &[NewLog]) -> Result<usize> {
    append_logs_with_map(conn, logs, &mut HashMap::new())
}

fn append_logs_with_map(
    conn: &Connection,
    logs: &[NewLog],
    ext_cache: &mut HashMap<Id, Option<i64>>,
) -> Result<usize> {
    let mut stmt = conn.prepare_cached(
        "INSERT INTO log (run_id, task_run_id, level, logger, timestamp, message) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?;
    for l in logs {
        let task_run_id = match (l.task_run_id, l.task_run_external_id) {
            (Some(id), _) => Some(id),
            (None, Some(ext)) => match ext_cache.get(&ext) {
                Some(v) => *v,
                None => {
                    let v = task_run_id_by_external(conn, &ext)?;
                    ext_cache.insert(ext, v);
                    v
                }
            },
            (None, None) => None,
        };
        stmt.execute(params![
            l.run_id,
            task_run_id,
            l.level,
            l.logger,
            l.timestamp,
            l.message
        ])?;
    }
    Ok(logs.len())
}

/// Apply a batch of engine events in order, skipping any whose sequence
/// number is not greater than the run's stored `report_seq`.
/// Which event a rejection came from, for the message the server records.
fn event_kind(event: &ReportEvent) -> &'static str {
    match event {
        ReportEvent::TaskRunCreated { .. } => "task_run_created",
        ReportEvent::TaskRunTransition { .. } => "task_run_transition",
        ReportEvent::Logs { .. } => "logs",
        ReportEvent::Custom { .. } => "custom",
        ReportEvent::Artifact { .. } => "artifact",
    }
}

/// Whether one event can be dropped while the rest of its report applies. A
/// constraint the engine broke concerns that event alone; a database that
/// cannot be read or written concerns every event, and still fails the report.
fn is_event_rejection(e: &StoreError) -> bool {
    match e {
        StoreError::Sqlite(rusqlite::Error::SqliteFailure(err, _)) => {
            matches!(err.code, rusqlite::ErrorCode::ConstraintViolation)
        }
        StoreError::Invalid(_) | StoreError::NotFound(_) => true,
        _ => false,
    }
}

fn apply_report(conn: &Connection, run_id: i64, events: Vec<ReportEvent>) -> Result<ReportOutcome> {
    let mut last_seq: i64 = conn
        .query_row(
            "SELECT report_seq FROM run WHERE id = ?1",
            params![run_id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(StoreError::NotFound("run"))?;
    let mut out = ReportOutcome {
        last_seq,
        ..Default::default()
    };
    let mut ext_cache: HashMap<Id, Option<i64>> = HashMap::new();
    let mut touched: Vec<Id> = Vec::new();
    let mut before: HashMap<Id, Option<String>> = HashMap::new();
    let remember_before =
        // True the first time a task run is seen in this report: `before`
        // doubles as the set of task runs the report touched.
        |conn: &Connection, ext: &Id, before: &mut HashMap<Id, Option<String>>| -> bool {
            if before.contains_key(ext) {
                return false;
            }
            let prev: Option<String> = conn
                .prepare_cached("SELECT state_type FROM task_run WHERE external_id = ?1")
                .and_then(|mut stmt| {
                    stmt.query_row(params![ext.as_bytes().as_slice()], |r| r.get(0))
                        .optional()
                })
                .ok()
                .flatten()
                .flatten();
            before.insert(*ext, prev);
            true
        };
    for event in events {
        if event.seq() <= last_seq {
            out.skipped += 1;
            continue;
        }
        // One rejected event is not a rejected report. A whole batch used to be
        // discarded for a single bad row, which is how an entire execution of a
        // run went missing from its history without a word anywhere.
        let step = (|| -> Result<bool> {
            match &event {
                ReportEvent::TaskRunCreated {
                    external_id,
                    name,
                    task_key,
                    dynamic_key,
                    parents,
                    pass,
                    once,
                    ..
                } => {
                    if remember_before(conn, external_id, &mut before) {
                        touched.push(*external_id);
                    }
                    let (row_id, _) = create_task_run(
                        conn,
                        &CreateTaskRun {
                            run_id,
                            name: name.clone(),
                            task_key: task_key.clone(),
                            dynamic_key: dynamic_key.clone(),
                            external_id: Some(*external_id),
                            parents: parents.clone(),
                            pass: *pass,
                            once: *once,
                        },
                    )?;
                    ext_cache.insert(*external_id, Some(row_id));
                }
                ReportEvent::TaskRunTransition {
                    external_id,
                    state,
                    force,
                    ..
                } => {
                    if remember_before(conn, external_id, &mut before) {
                        touched.push(*external_id);
                    }
                    let row_id = match ext_cache.get(external_id) {
                        Some(Some(id)) => *id,
                        _ => match task_run_id_by_external(conn, external_id)? {
                            Some(id) => {
                                ext_cache.insert(*external_id, Some(id));
                                id
                            }
                            None => {
                                // Unknown task run: the create event was lost; skip.
                                out.skipped += 1;
                                return Ok(false);
                            }
                        },
                    };
                    match transition(conn, Table::TaskRun, row_id, state.clone(), *force) {
                        Ok(accepted) => out.task_run_states.push((*external_id, accepted)),
                        Err(StoreError::RejectedWith { .. }) | Err(StoreError::Rejected(_)) => {
                            // Rules already applied once (redelivery or a stale
                            // proposal); the stored state wins.
                        }
                        Err(e) => return Err(e),
                    }
                }
                ReportEvent::Logs { logs, .. } => {
                    let n = append_logs_with_map(conn, logs, &mut ext_cache)?;
                    out.log_count += n;
                    if n > 0 {
                        out.last_log_id = Some(conn.last_insert_rowid());
                    }
                }
                ReportEvent::Custom {
                    name,
                    payload,
                    task_run_external_id,
                    effect,
                    ..
                } => {
                    let (resource, run_row) = run_resource(conn, run_id)?;
                    let mut related = run_related(conn, run_id)?;
                    if let Some(ext) = task_run_external_id {
                        related.push(cereyan_core::Resource {
                            kind: "task_run".into(),
                            id: ext.to_string(),
                            name: String::new(),
                        });
                    }
                    let (eid, _) = append_event(
                        conn,
                        &NewEvent {
                            name: name.clone(),
                            run_id: Some(run_id),
                            flow_id: run_row,
                            payload: payload.clone(),
                            resource,
                            related,
                        },
                    )?;
                    if let Some(mark) = effect {
                        record_effect(conn, run_id, mark, None)?;
                    }
                    out.event_ids.push(eid.id);
                }
                ReportEvent::Artifact {
                    external_id,
                    task_run_external_id,
                    artifact_kind,
                    key,
                    data,
                    effect,
                    ..
                } => {
                    let task_run_id = match task_run_external_id {
                        Some(ext) => match ext_cache.get(ext) {
                            Some(v) => *v,
                            None => {
                                let v = task_run_id_by_external(conn, ext)?;
                                ext_cache.insert(*ext, v);
                                v
                            }
                        },
                        None => None,
                    };
                    let aid = upsert_artifact(
                        conn,
                        &UpsertArtifact {
                            run_id,
                            task_run_id,
                            kind: artifact_kind.clone(),
                            key: key.clone(),
                            data: data.to_string(),
                            external_id: Some(*external_id),
                            effect: effect.clone(),
                        },
                    )?;
                    out.artifact_ids.push(aid);
                }
            }
            Ok(true)
        })();
        match step {
            Ok(true) => {
                last_seq = event.seq();
                out.applied += 1;
            }
            Ok(false) => last_seq = event.seq(),
            Err(e) if is_event_rejection(&e) => {
                out.rejected.push(RejectedEvent {
                    seq: event.seq(),
                    kind: event_kind(&event).into(),
                    reason: e.to_string(),
                });
                last_seq = event.seq();
            }
            Err(e) => return Err(e),
        }
    }
    if last_seq != out.last_seq {
        conn.execute(
            "UPDATE run SET report_seq = ?1 WHERE id = ?2",
            params![last_seq, run_id],
        )?;
        out.last_seq = last_seq;
    }
    let sql = format!("SELECT {TASK_RUN_COLUMNS} FROM {TASK_RUN_FROM} WHERE t.external_id = ?1");
    for ext in touched {
        if let Some(t) = conn
            .prepare_cached(&sql)?
            .query_row(params![ext.as_bytes().as_slice()], task_run_from_row)
            .optional()?
        {
            let prev = before.get(&ext).cloned().flatten();
            let next = t.state.state_type.as_str().to_string();
            if prev.as_deref() != Some(next.as_str()) {
                out.task_run_transitions.push((prev, next));
            }
            out.task_runs.push(t);
        }
    }
    Ok(out)
}

fn delete_run(conn: &Connection, run_id: i64) -> Result<bool> {
    let n = conn.execute("DELETE FROM run WHERE id = ?1", params![run_id])?;
    Ok(n > 0)
}

/// Terminal state types as the `run` table spells them.
const TERMINAL: &str = "'Completed', 'Failed', 'Cancelled', 'Crashed'";

/// The retention pass for runs. A run's age is its end time, else its state
/// time, else its creation time. A backfill is live while it is not cancelled
/// and still has a non-terminal run. `keep_per_flow` counts terminal runs, so
/// a flow always keeps that much finished history whatever is running. The schema cascades from `run` to task
/// runs, states, logs, events, artifacts and the effect journal; the `run.input`
/// answer and the `run.effects` seed are kv rows and go explicitly.
///
/// The candidates are read in id order, so the batch limit ends the read: the
/// unary `+` keeps the planner from choosing a state index, which would have
/// it collect every finished run and sort them before the limit applied. Ids
/// rise with creation time and a run ends after it is created, so the read
/// also stops at the first run created too recently for either limit.
fn delete_expired_runs(
    conn: &Connection,
    before: i64,
    failed_before: i64,
    keep_per_flow: i64,
    limit: i64,
) -> Result<Vec<(i64, i64, String)>> {
    let sql = format!(
        "SELECT r.id, r.flow_id, r.state_type FROM run r
         WHERE r.id < COALESCE((SELECT y.id FROM run y WHERE y.created_at >= MAX(?1, ?2)
                                ORDER BY y.id LIMIT 1), 9223372036854775807)
           AND +r.state_type IN ({TERMINAL})
           AND COALESCE(r.end_time, r.state_timestamp, r.created_at)
               < CASE WHEN r.state_type IN ('Failed', 'Crashed') THEN ?2 ELSE ?1 END
           AND (r.backfill_id IS NULL OR NOT EXISTS (
                 SELECT 1 FROM backfill b
                 WHERE b.id = r.backfill_id AND b.cancelled = 0
                   AND EXISTS (SELECT 1 FROM run x WHERE x.backfill_id = b.id
                               AND x.state_type NOT IN ({TERMINAL}))))
           AND r.id NOT IN (SELECT n.id FROM run n
                            WHERE n.flow_id = r.flow_id AND n.state_type IN ({TERMINAL})
                            ORDER BY n.id DESC LIMIT ?3)
         ORDER BY r.id LIMIT ?4"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows: Vec<(i64, i64, String)> = stmt
        .query_map(
            params![before, failed_before, keep_per_flow.max(0), limit],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?
        .collect::<std::result::Result<_, _>>()?;
    if rows.is_empty() {
        return Ok(rows);
    }
    let ids = id_list(&rows.iter().map(|r| r.0).collect::<Vec<_>>());
    conn.execute_batch(&format!(
        "DELETE FROM kv WHERE key IN (SELECT 'run.input:' || id FROM run WHERE id IN ({ids}));
         DELETE FROM kv WHERE key IN (SELECT 'run.effects:' || id FROM run WHERE id IN ({ids}));
         DELETE FROM kv WHERE key IN (SELECT 'run.lineage:' || id FROM run WHERE id IN ({ids}));
         DELETE FROM run WHERE id IN ({ids});"
    ))?;
    Ok(rows)
}

/// A comma-separated id list for `IN (...)`; SQLite reads `IN ()` as empty.
fn id_list(ids: &[i64]) -> String {
    ids.iter()
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

fn count(conn: &Connection, sql: &str) -> Result<i64> {
    Ok(conn.query_row(sql, [], |r| r.get(0))?)
}

fn delete_flow_rows(
    conn: &Connection,
    rows: FlowRows,
    flow_ids: &[i64],
    limit: i64,
) -> Result<usize> {
    let ids = id_list(flow_ids);
    let sql = match rows {
        FlowRows::Log => format!(
            "DELETE FROM log WHERE id IN (SELECT l.id FROM log l JOIN run r ON r.id = l.run_id WHERE r.flow_id IN ({ids}) LIMIT ?1)"
        ),
        FlowRows::Event => format!(
            "DELETE FROM event WHERE id IN (SELECT id FROM event WHERE flow_id IN ({ids}) LIMIT ?1)"
        ),
    };
    Ok(conn.execute(&sql, params![limit])?)
}

/// Delete flows; the cascades take their runs, task runs, logs, artifacts,
/// schedules and backfills. Events, expectations and stored answers have no
/// foreign key and are deleted here.
fn delete_flows(conn: &Connection, flow_ids: &[i64]) -> Result<DeletedCounts> {
    let ids = id_list(flow_ids);
    let runs = format!("SELECT id FROM run WHERE flow_id IN ({ids})");
    let out = DeletedCounts {
        flows: count(
            conn,
            &format!("SELECT COUNT(*) FROM flow WHERE id IN ({ids})"),
        )?,
        runs: count(
            conn,
            &format!("SELECT COUNT(*) FROM run WHERE flow_id IN ({ids})"),
        )?,
        task_runs: count(
            conn,
            &format!("SELECT COUNT(*) FROM task_run WHERE run_id IN ({runs})"),
        )?,
        logs: count(
            conn,
            &format!("SELECT COUNT(*) FROM log WHERE run_id IN ({runs})"),
        )?,
        events: count(
            conn,
            &format!("SELECT COUNT(*) FROM event WHERE flow_id IN ({ids})"),
        )?,
        artifacts: count(
            conn,
            &format!("SELECT COUNT(*) FROM artifact WHERE run_id IN ({runs})"),
        )?,
        schedules: count(
            conn,
            &format!("SELECT COUNT(*) FROM schedule WHERE flow_id IN ({ids})"),
        )?,
        backfills: count(
            conn,
            &format!("SELECT COUNT(*) FROM backfill WHERE flow_id IN ({ids})"),
        )?,
        ..Default::default()
    };
    conn.execute(
        &format!("DELETE FROM kv WHERE key IN (SELECT 'run.input:' || id FROM run WHERE flow_id IN ({ids}))"),
        [],
    )?;
    conn.execute(
        &format!("DELETE FROM kv WHERE key IN (SELECT 'run.effects:' || id FROM run WHERE flow_id IN ({ids}))"),
        [],
    )?;
    conn.execute(
        &format!("DELETE FROM kv WHERE key IN (SELECT 'run.lineage:' || id FROM run WHERE flow_id IN ({ids}))"),
        [],
    )?;
    conn.execute(
        &format!("DELETE FROM expectation WHERE flow_id IN ({ids}) OR run_id IN ({runs})"),
        [],
    )?;
    conn.execute(&format!("DELETE FROM event WHERE flow_id IN ({ids})"), [])?;
    conn.execute(&format!("DELETE FROM flow WHERE id IN ({ids})"), [])?;
    Ok(out)
}

/// Children are deleted before parents, so the cascades find nothing left to do.
fn reset(conn: &Connection, scope: ResetScope, live_flows: &[i64]) -> Result<DeletedCounts> {
    let mut out = DeletedCounts {
        runs: count(conn, "SELECT COUNT(*) FROM run")?,
        task_runs: count(conn, "SELECT COUNT(*) FROM task_run")?,
        logs: count(conn, "SELECT COUNT(*) FROM log")?,
        events: count(conn, "SELECT COUNT(*) FROM event")?,
        artifacts: count(conn, "SELECT COUNT(*) FROM artifact")?,
        backfills: count(conn, "SELECT COUNT(*) FROM backfill")?,
        ..Default::default()
    };
    conn.execute_batch(
        "DELETE FROM log;
         DELETE FROM task_run_state;
         DELETE FROM artifact;
         DELETE FROM task_run;
         DELETE FROM task_run_total;
         DELETE FROM run_state;
         DELETE FROM rule_firing;
         DELETE FROM expectation;
         DELETE FROM event;
         DELETE FROM run;
         DELETE FROM backfill;
         DELETE FROM kv WHERE key LIKE 'run.input:%';
         DELETE FROM kv WHERE key LIKE 'run.effects:%';
         DELETE FROM kv WHERE key LIKE 'run.lineage:%';
         UPDATE rule SET fire_count = 0, last_fired = NULL;",
    )?;
    if scope == ResetScope::Everything {
        let live = id_list(live_flows);
        out.flows = count(
            conn,
            &format!("SELECT COUNT(*) FROM flow WHERE id NOT IN ({live})"),
        )?;
        out.schedules = count(
            conn,
            &format!(
                "SELECT COUNT(*) FROM schedule WHERE source != 'code' OR flow_id NOT IN ({live})"
            ),
        )?;
        out.variables = count(conn, "SELECT COUNT(*) FROM variable")?;
        conn.execute(&format!("DELETE FROM flow WHERE id NOT IN ({live})"), [])?;
        conn.execute("DELETE FROM schedule WHERE source != 'code'", [])?;
        conn.execute(
            "DELETE FROM kv WHERE key IN (SELECT 'rules.clock_last:' || id FROM rule WHERE source != 'code')",
            [],
        )?;
        out.rules = conn.execute("DELETE FROM rule WHERE source != 'code'", [])? as i64;
        conn.execute("DELETE FROM variable", [])?;
    }
    Ok(out)
}

fn upsert_schedule(conn: &Connection, sw: &ScheduleWrite) -> Result<i64> {
    let now = now_micros();
    if let Some(id) = sw.id {
        conn.execute(
            "UPDATE schedule SET spec = ?1, catchup = ?2, catchup_max = ?3, active = ?4, source = ?5, code_key = ?6, persist = ?7, updated_at = ?8, catchup_window = ?10, jitter = ?11, start_deadline = ?12 WHERE id = ?9",
            params![sw.spec, sw.catchup, sw.catchup_max, sw.active as i64, sw.source, sw.code_key, sw.persist as i64, now, id, sw.catchup_window, sw.jitter, sw.start_deadline],
        )?;
        return Ok(id);
    }
    let ext = new_id();
    conn.execute(
        "INSERT INTO schedule (external_id, flow_id, spec, catchup, catchup_max, active, source, code_key, persist, created_at, updated_at, catchup_window, jitter, start_deadline)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10, ?11, ?12, ?13)",
        params![
            ext.as_bytes().as_slice(),
            sw.flow_id,
            sw.spec,
            sw.catchup,
            sw.catchup_max,
            sw.active as i64,
            sw.source,
            sw.code_key,
            sw.persist as i64,
            now,
            sw.catchup_window,
            sw.jitter,
            sw.start_deadline
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

fn patch_schedule(conn: &Connection, id: i64, p: &SchedulePatch) -> Result<bool> {
    let mut sets: Vec<String> = Vec::new();
    let mut args: Vec<rusqlite::types::Value> = Vec::new();
    let push = |col: &str,
                v: rusqlite::types::Value,
                sets: &mut Vec<String>,
                args: &mut Vec<rusqlite::types::Value>| {
        args.push(v);
        sets.push(format!("{col} = ?{}", args.len()));
    };
    if let Some(v) = &p.spec {
        push(
            "spec",
            rusqlite::types::Value::Text(v.clone()),
            &mut sets,
            &mut args,
        );
    }
    if let Some(v) = &p.catchup {
        push(
            "catchup",
            rusqlite::types::Value::Text(v.clone()),
            &mut sets,
            &mut args,
        );
    }
    if let Some(v) = p.catchup_max {
        push(
            "catchup_max",
            rusqlite::types::Value::Integer(v),
            &mut sets,
            &mut args,
        );
    }
    if let Some(v) = p.active {
        push(
            "active",
            rusqlite::types::Value::Integer(v as i64),
            &mut sets,
            &mut args,
        );
    }
    if let Some(v) = p.jitter {
        push(
            "jitter",
            rusqlite::types::Value::Integer(v),
            &mut sets,
            &mut args,
        );
    }
    for (col, v) in [
        ("catchup_window", &p.catchup_window),
        ("start_deadline", &p.start_deadline),
    ] {
        if let Some(v) = v {
            let val = match v {
                Some(n) => rusqlite::types::Value::Integer(*n),
                None => rusqlite::types::Value::Null,
            };
            push(col, val, &mut sets, &mut args);
        }
    }
    if let Some(v) = &p.paused_reason {
        let val = match v {
            Some(t) => rusqlite::types::Value::Text(t.clone()),
            None => rusqlite::types::Value::Null,
        };
        push("paused_reason", val, &mut sets, &mut args);
    }
    if let Some(v) = &p.paused_until {
        let val = match v {
            Some(t) => rusqlite::types::Value::Integer(*t),
            None => rusqlite::types::Value::Null,
        };
        push("paused_until", val, &mut sets, &mut args);
    }
    if let Some(v) = p.persist {
        push(
            "persist",
            rusqlite::types::Value::Integer(v as i64),
            &mut sets,
            &mut args,
        );
    }
    args.push(rusqlite::types::Value::Integer(now_micros()));
    sets.push(format!("updated_at = ?{}", args.len()));
    args.push(rusqlite::types::Value::Integer(id));
    let sql = format!(
        "UPDATE schedule SET {} WHERE id = ?{}",
        sets.join(", "),
        args.len()
    );
    let n = conn.execute(&sql, rusqlite::params_from_iter(args.iter()))?;
    Ok(n > 0)
}

fn add_skips(
    conn: &Connection,
    schedule_id: i64,
    fires: &[i64],
    created_by: &str,
) -> Result<usize> {
    let now = now_micros();
    let mut stmt = conn.prepare_cached(
        "INSERT OR IGNORE INTO schedule_skip (schedule_id, fire_time, created_at, created_by)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    let mut added = 0;
    for fire in fires {
        added += stmt.execute(params![schedule_id, fire, now, created_by])?;
    }
    Ok(added)
}

fn delete_skips(conn: &Connection, schedule_id: i64, fires: &[i64]) -> Result<usize> {
    let mut stmt =
        conn.prepare_cached("DELETE FROM schedule_skip WHERE schedule_id = ?1 AND fire_time = ?2")?;
    let mut deleted = 0;
    for fire in fires {
        deleted += stmt.execute(params![schedule_id, fire])?;
    }
    Ok(deleted)
}

/// The mark is `state_details.skip = "user"` on a run still waiting in Scheduled.
/// A mark is only ever derived from `schedule_skip`, so this is the one place
/// that sets or clears it.
fn sync_skip_marks(conn: &Connection, schedule_id: i64) -> Result<Vec<i64>> {
    let mut changed = Vec::new();
    for sql in [
        "UPDATE run SET state_details = json_set(state_details, '$.skip', 'user')
         WHERE schedule_id = ?1 AND state_type = 'Scheduled' AND engine_pid IS NULL
           AND json_extract(state_details, '$.skip') IS NULL
           AND scheduled_time IN (SELECT fire_time FROM schedule_skip WHERE schedule_id = ?1)
         RETURNING id",
        "UPDATE run SET state_details = json_remove(state_details, '$.skip')
         WHERE schedule_id = ?1 AND state_type = 'Scheduled'
           AND json_extract(state_details, '$.skip') IS NOT NULL
           AND scheduled_time NOT IN (SELECT fire_time FROM schedule_skip WHERE schedule_id = ?1)
         RETURNING id",
    ] {
        let mut stmt = conn.prepare_cached(sql)?;
        let ids = stmt
            .query_map(params![schedule_id], |r| r.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        changed.extend(ids);
    }
    Ok(changed)
}

/// Insert one event and return it as stored, alongside the external id.
///
/// Every column is already in hand here, so the row is assembled rather than
/// read back: the caller publishes and evaluates this event directly. `occurred`
/// is bound once and used for both the insert and the returned struct, so the
/// two can never disagree.
fn append_event(conn: &Connection, e: &NewEvent) -> Result<(Event, Id)> {
    let external_id = new_id();
    // An event about a run always names its flow too, so a project's events
    // can be found through `event_flow`.
    let flow_id = match (e.flow_id, e.run_id) {
        (None, Some(run_id)) => conn
            .prepare_cached("SELECT flow_id FROM run WHERE id = ?1")?
            .query_row(params![run_id], |r| r.get(0))
            .optional()?,
        (flow_id, _) => flow_id,
    };
    let occurred = now_micros();
    // Serialise once and derive the returned payload from the same text, so the
    // struct matches the row exactly (`event_from_row` parses this same string
    // and falls back to an empty map for a non-object payload).
    let payload_text = e.payload.to_string();
    conn.execute(
        "INSERT INTO event (external_id, kind, timestamp, run_id, flow_id, payload, resource_kind, resource_id, resource_name, related)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            external_id.as_bytes().as_slice(),
            e.name,
            occurred,
            e.run_id,
            flow_id,
            payload_text,
            e.resource.kind,
            e.resource.id,
            e.resource.name,
            serde_json::to_string(&e.related).unwrap_or_else(|_| "[]".into())
        ],
    )?;
    let id = conn.last_insert_rowid();
    Ok((
        Event {
            id,
            // The writer assigns ids in commit order, so the row id is the
            // sequence number; `event_from_row` derives `seq` the same way.
            seq: id,
            external_id,
            name: e.name.clone(),
            occurred,
            resource: e.resource.clone(),
            related: e.related.clone(),
            run_id: e.run_id,
            flow_id,
            payload: serde_json::from_str(&payload_text).unwrap_or_default(),
        },
        external_id,
    ))
}

/// The run resource and its flow id, for engine-reported custom events.
fn run_resource(conn: &Connection, run_id: i64) -> Result<(cereyan_core::Resource, Option<i64>)> {
    let row = conn
        .prepare_cached("SELECT external_id, name, flow_id FROM run WHERE id = ?1")?
        .query_row(params![run_id], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .optional()?;
    match row {
        Some((blob, name, flow_id)) => Ok((
            cereyan_core::Resource {
                kind: "run".into(),
                id: Id::from_bytes(&blob)
                    .map(|i| i.to_string())
                    .unwrap_or_default(),
                name,
            },
            Some(flow_id),
        )),
        None => Ok((cereyan_core::Resource::default(), None)),
    }
}

/// Related resources of a run: its flow and its tags.
fn run_related(conn: &Connection, run_id: i64) -> Result<Vec<cereyan_core::Resource>> {
    let row = conn
        .prepare_cached(
            "SELECT f.name, f.project, r.tags FROM run r JOIN flow f ON f.id = r.flow_id WHERE r.id = ?1",
        )?
        .query_row(
            params![run_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
        )
        .optional()?;
    let mut out = Vec::new();
    if let Some((flow, project, tags)) = row {
        out.push(cereyan_core::Resource {
            kind: "flow".into(),
            id: format!("{project}/{flow}"),
            name: flow,
        });
        for tag in serde_json::from_str::<Vec<String>>(&tags).unwrap_or_default() {
            out.push(cereyan_core::Resource {
                kind: "tag".into(),
                id: tag.clone(),
                name: tag,
            });
        }
    }
    Ok(out)
}

fn arm_expectation(conn: &Connection, a: &ArmExpectation) -> Result<i64> {
    let existing: Option<i64> = conn
        .query_row(
            "SELECT id FROM expectation WHERE rule_id = ?1 AND key = ?2 AND status = 'open'",
            params![a.rule_id, a.key],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = existing {
        return Ok(id);
    }
    conn.execute(
        "INSERT INTO expectation (rule_id, key, run_id, flow_id, armed_at, deadline, status) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'open')",
        params![a.rule_id, a.key, a.run_id, a.flow_id, a.armed_at, a.deadline],
    )?;
    Ok(conn.last_insert_rowid())
}

fn upsert_rule(conn: &Connection, rw: &RuleWrite) -> Result<i64> {
    let now = now_micros();
    if let Some(id) = rw.id {
        conn.execute(
            "UPDATE rule SET name = ?1, enabled = ?2, source = ?3, module = ?4, spec = ?5, updated_at = ?6 WHERE id = ?7",
            params![rw.name, rw.enabled as i64, rw.source, rw.module, rw.spec, now, id],
        )?;
        return Ok(id);
    }
    let ext = new_id();
    conn.execute(
        "INSERT INTO rule (external_id, name, enabled, source, module, spec, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
        params![ext.as_bytes().as_slice(), rw.name, rw.enabled as i64, rw.source, rw.module, rw.spec, now],
    )?;
    Ok(conn.last_insert_rowid())
}

/// Journal a flow-body effect, replacing what an earlier pass wrote to its slot.
fn record_effect(
    conn: &Connection,
    run_id: i64,
    mark: &EffectMark,
    r#ref: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO effect (run_id, pass, slot, hash, ref, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT (run_id, slot) DO UPDATE SET pass = excluded.pass, hash = excluded.hash,
             ref = excluded.ref, created_at = excluded.created_at",
        params![run_id, mark.pass, mark.slot, mark.hash, r#ref, now_micros()],
    )?;
    Ok(())
}

fn upsert_artifact(conn: &Connection, a: &UpsertArtifact) -> Result<i64> {
    let id = upsert_artifact_row(conn, a)?;
    if let Some(mark) = &a.effect {
        // The ref is what the call returned: the external id an engine chose,
        // or the row id offline.
        let r#ref = match a.external_id {
            Some(ext) => ext.to_string(),
            None => id.to_string(),
        };
        record_effect(conn, a.run_id, mark, Some(&r#ref))?;
    }
    Ok(id)
}

fn upsert_artifact_row(conn: &Connection, a: &UpsertArtifact) -> Result<i64> {
    let now = now_micros();
    if let Some(key) = &a.key {
        let existing: Option<i64> = conn
            .query_row(
                "SELECT id FROM artifact WHERE run_id = ?1 AND COALESCE(task_run_id, 0) = COALESCE(?2, 0) AND key = ?3",
                params![a.run_id, a.task_run_id, key],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = existing {
            conn.execute(
                "UPDATE artifact SET kind = ?1, data = ?2, updated_at = ?3 WHERE id = ?4",
                params![a.kind, a.data, now, id],
            )?;
            return Ok(id);
        }
    }
    let ext = a.external_id.unwrap_or_else(new_id);
    conn.execute(
        "INSERT INTO artifact (external_id, run_id, task_run_id, kind, key, data, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)
         ON CONFLICT (external_id) DO UPDATE SET data = excluded.data, updated_at = excluded.updated_at",
        params![ext.as_bytes().as_slice(), a.run_id, a.task_run_id, a.kind, a.key, a.data, now],
    )?;
    Ok(conn.last_insert_rowid())
}

#[cfg(test)]
mod retention_tests {
    use super::*;

    fn store() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();
        crate::migrations::apply(&conn).unwrap();
        conn.execute_batch(
            "INSERT INTO flow (id, external_id, project, name, module, source_dir, created_at, last_seen_at)
             VALUES (1, X'01', 'p', 'f', 'm', '/d', 0, 0), (2, X'02', 'p', 'g', 'm', '/d', 0, 0);
             INSERT INTO backfill (id, external_id, flow_id, parameter, start_value, end_value, interval_secs, concurrency, total, created_at)
             VALUES (7, X'07', 1, 'day', 'a', 'b', 1, 1, 2, 0);",
        )
        .unwrap();
        conn
    }

    fn run(conn: &Connection, id: i64, flow: i64, state: &str, end: i64, backfill: Option<i64>) {
        conn.execute(
            "INSERT INTO run (id, external_id, flow_id, name, state_type, created_at, end_time, backfill_id)
             VALUES (?1, ?2, ?3, 'r', ?4, ?5, ?5, ?6)",
            params![id, vec![id as u8], flow, state, end, backfill],
        )
        .unwrap();
    }

    fn ids(conn: &Connection) -> Vec<i64> {
        let mut s = conn.prepare("SELECT id FROM run ORDER BY id").unwrap();
        s.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    }

    #[test]
    fn keeps_running_backfill_and_newest_runs() {
        let conn = store();
        run(&conn, 1, 1, "Completed", 10, None);
        run(&conn, 2, 1, "Completed", 20, None);
        run(&conn, 3, 1, "Completed", 30, None);
        run(&conn, 4, 1, "Running", 5, None);
        run(&conn, 5, 2, "Completed", 10, Some(7));
        run(&conn, 6, 2, "Pending", 10, Some(7));
        run(&conn, 8, 2, "Failed", 10, None);
        run(&conn, 9, 2, "Completed", 15, None);
        conn.execute(
            "INSERT INTO kv (key, value, updated_at) VALUES ('run.input:1', 'x', 0)",
            [],
        )
        .unwrap();
        // Completed older than 100, failed older than 5: run 8 (failed at 10) survives.
        let gone = delete_expired_runs(&conn, 100, 5, 1, 500).unwrap();
        assert_eq!(gone.iter().map(|g| g.0).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(gone[0].2, "Completed");
        // 3 is flow 1's newest, 4 is running, 5 is in a live backfill, 8 is a
        // young failure, 9 is flow 2's newest.
        assert_eq!(ids(&conn), vec![3, 4, 5, 6, 8, 9]);
        let kv: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM kv WHERE key = 'run.input:1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(kv, 0);
        // Once the backfill's last run ends, its runs age out too.
        conn.execute("UPDATE run SET state_type = 'Completed' WHERE id = 6", [])
            .unwrap();
        let gone = delete_expired_runs(&conn, 100, 100, 1, 500).unwrap();
        assert_eq!(gone.iter().map(|g| g.0).collect::<Vec<_>>(), vec![5, 6, 8]);
        assert_eq!(ids(&conn), vec![3, 4, 9]);
    }
}

#[cfg(test)]
mod group_commit_tests {
    use super::*;

    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE t (k TEXT PRIMARY KEY);
             CREATE TABLE parent (id INTEGER PRIMARY KEY);
             CREATE TABLE child (pid INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);",
        )
        .unwrap();
        conn
    }

    type Exec = ExecFn;

    /// Queue every command before the writer starts, so they share one
    /// transaction, then run the writer to completion.
    fn run_batch(conn: Connection, cmds: Vec<Exec>) -> Vec<Result<Value>> {
        let (tx, rx) = crossbeam_channel::unbounded();
        let mut replies = Vec::new();
        for f in cmds {
            let (rtx, rrx) = crossbeam_channel::bounded(1);
            tx.send(WriteCommand::Exec(f, rtx)).unwrap();
            replies.push(rrx);
        }
        tx.send(WriteCommand::Shutdown).unwrap();
        run(
            conn,
            rx,
            Arc::new(AtomicU64::new(0)),
            Arc::new(CommitStats::default()),
        );
        replies.into_iter().map(|r| r.recv().unwrap()).collect()
    }

    fn insert(k: &'static str) -> Exec {
        Box::new(move |c: &Connection| {
            c.execute("INSERT INTO t (k) VALUES (?1)", [k])?;
            Ok(Value::Null)
        })
    }

    #[test]
    fn a_failed_command_does_not_commit_its_partial_writes() {
        let path = std::env::temp_dir().join(format!("cereyan-writer-{}.db", new_id()));
        let c = Connection::open(&path).unwrap();
        c.execute_batch("CREATE TABLE t (k TEXT PRIMARY KEY)")
            .unwrap();
        let failing: Exec = Box::new(|c: &Connection| {
            c.execute("INSERT INTO t (k) VALUES ('b')", [])?;
            Err(StoreError::Invalid("after a write".into()))
        });
        let out = run_batch(c, vec![insert("a"), failing, insert("c")]);
        assert!(out[0].is_ok() && out[1].is_err() && out[2].is_ok());
        let c = Connection::open(&path).unwrap();
        let keys: Vec<String> = c
            .prepare("SELECT k FROM t ORDER BY k")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        let _ = std::fs::remove_file(&path);
        assert_eq!(keys, vec!["a", "c"], "the failed command's write was kept");
    }

    #[test]
    fn a_failed_commit_fails_every_reply_in_the_group() {
        let orphan: Exec = Box::new(|c: &Connection| {
            // The deferred foreign key is checked only at COMMIT.
            c.execute("INSERT INTO child (pid) VALUES (99)", [])?;
            Ok(Value::Null)
        });
        let out = run_batch(conn(), vec![insert("a"), orphan]);
        for r in &out {
            assert!(
                matches!(r, Err(StoreError::CommitFailed(_))),
                "a reply claimed success for a rolled-back write: {r:?}"
            );
        }
    }
}
