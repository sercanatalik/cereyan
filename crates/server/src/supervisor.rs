//! Engine supervisor: a warm pool of Python engine processes keyed by source
//! directory, module, and isolation; a pull-based work queue; heartbeat and
//! exit monitoring; cancellation escalation; restart adoption.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use cereyan_core::{EventName, Flow, Run, State, StateType};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{watch, Notify};

use crate::process;
use crate::state::AppState;
use crate::{EngineScope, ServeConfig};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EngineKey {
    pub source_dir: String,
    pub module: String,
    #[serde(default)]
    pub isolated: bool,
    /// OS niceness of the engine (Unix); runs with negative priority go to
    /// engines started with `min(19, -priority)`.
    #[serde(default)]
    pub nice: u8,
}

/// The machine's CPU count: the most engines the pool may hold.
pub fn cpu_count() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

/// Niceness for a priority: negative priorities lower the OS priority.
pub fn nice_for(priority: i64) -> u8 {
    if priority < 0 {
        (-priority).min(19) as u8
    } else {
        0
    }
}

/// Where an engine runs: on the server's machine or on a registered worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Location {
    Local,
    Worker(i64),
}

impl Location {
    /// Engines a worker starts are named `w<worker id>-<n>` by the server, so
    /// their location survives a server restart; every other engine is local.
    pub fn of_engine(engine_id: &str) -> Location {
        engine_id
            .strip_prefix('w')
            .and_then(|rest| rest.split_once('-'))
            .and_then(|(n, _)| n.parse().ok())
            .map(Location::Worker)
            .unwrap_or(Location::Local)
    }
}

impl EngineKey {
    /// The module of a project-scoped engine: it serves every module of its
    /// source directory, importing each when it is first given a run of it.
    pub const PROJECT: &'static str = "*";

    pub fn is_project(&self) -> bool {
        self.module == Self::PROJECT
    }

    /// The same code wherever it sits: module, isolation and niceness, not the
    /// directory, which differs between a worker's checkout and the server's.
    pub fn same_code(&self, other: &EngineKey) -> bool {
        self.module == other.module && self.isolated == other.isolated && self.nice == other.nice
    }

    pub fn from_flow(flow: &Flow) -> EngineKey {
        let priority = flow
            .options
            .get("priority")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        EngineKey {
            source_dir: flow.source_dir.clone(),
            module: flow.module.clone(),
            isolated: flow
                .options
                .get("isolated")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            nice: nice_for(priority),
        }
    }

    pub fn module_path(&self) -> std::path::PathBuf {
        let rel = self.module.replace('.', "/");
        let base = Path::new(&self.source_dir);
        let file = base.join(format!("{rel}.py"));
        if file.exists() {
            file
        } else {
            base.join(rel).join("__init__.py")
        }
    }

    pub fn module_mtime(&self) -> Option<SystemTime> {
        std::fs::metadata(self.module_path())
            .ok()
            .and_then(|m| m.modified().ok())
    }
}

#[derive(Debug)]
pub struct Engine {
    pub id: String,
    pub key: EngineKey,
    pub pid: Option<u32>,
    pub child: Option<Child>,
    pub runs_done: u32,
    pub module_mtime: Option<SystemTime>,
    pub current_run: Option<i64>,
    pub exit_requested: bool,
    pub spawned_at: Instant,
    pub last_seen: Instant,
    pub adopted: bool,
    /// Set when the pool shrank below this busy engine: it finishes its run, then exits.
    pub drained_at: Option<Instant>,
    /// When the current run was handed over.
    pub run_since: Option<Instant>,
    /// Whether the engine has asked for work since it started.
    pub polled: bool,
    pub location: Location,
    /// The processor slot on its host, from 1.
    pub slot: usize,
    /// Why `exit_requested` was set, reported to the engine when it polls.
    pub exit_reason: Option<ExitReason>,
    /// When the engine last became idle: its start, or the end of its last run.
    /// The eviction victim is the one idle longest.
    pub idle_since: Instant,
    /// Executing a job (a hook or a backfill prefilter): busy until it asks
    /// for work again.
    pub on_job: bool,
    /// Whether its current run counts against the processors; true when idle.
    pub holds_processor: bool,
    /// Its run ended on the server and it has not asked for work since: it may
    /// still be executing that run's body, so it is busy until it polls, or
    /// until it reports the end itself.
    pub finishing: bool,
    /// The run `finishing` is about.
    pub last_run: Option<i64>,
}

/// Why an engine was told to exit. Sent to the engine with `exit` and logged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    /// Its processor was taken for another module's run.
    Evicted,
    /// It served `engine_max_runs` runs (or its one run, when isolated).
    MaxRuns,
    /// Its module changed on disk.
    StaleModule,
    /// The pool shrank, or an adopted engine is over the cap.
    OverCapacity,
    /// It gave up its processor to an earlier run of another module.
    Yielded,
    /// Its worker is draining or offline.
    WorkerOffline,
    /// The server is stopping.
    Shutdown,
    /// The server is resetting its database.
    Resetting,
    /// The server is ending it to stop the run it had.
    RunStopped,
}

impl ExitReason {
    pub const ALL: [ExitReason; 9] = [
        ExitReason::Evicted,
        ExitReason::MaxRuns,
        ExitReason::StaleModule,
        ExitReason::OverCapacity,
        ExitReason::Yielded,
        ExitReason::WorkerOffline,
        ExitReason::Shutdown,
        ExitReason::Resetting,
        ExitReason::RunStopped,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            ExitReason::Evicted => "evicted",
            ExitReason::MaxRuns => "max_runs",
            ExitReason::StaleModule => "stale_module",
            ExitReason::OverCapacity => "over_capacity",
            ExitReason::Yielded => "yielded",
            ExitReason::WorkerOffline => "worker_offline",
            ExitReason::Shutdown => "shutdown",
            ExitReason::Resetting => "resetting",
            ExitReason::RunStopped => "run_stopped",
        }
    }

    fn index(self) -> usize {
        self as usize
    }

    /// Exits that mean the pool is short of processors.
    fn is_churn(self) -> bool {
        matches!(self, ExitReason::Evicted | ExitReason::Yielded)
    }
}

/// Whether `CEREYAN_LOG=debug` was set when the server started. Read once, so
/// a disabled debug line costs one branch.
pub fn debug_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("CEREYAN_LOG")
            .map(|v| v.eq_ignore_ascii_case("debug"))
            .unwrap_or(false)
    })
}

/// The startup warning when the served modules need more engines than the
/// pool holds: each module needs its own engine, so some are stopped and
/// started to make room for others.
pub fn sizing_warning(modules: usize, warm_engines: usize) -> Option<String> {
    (modules > warm_engines).then(|| {
        format!(
            "cereyan: {modules} flow modules share {warm_engines} warm engine(s) (warm_engines); engines will be \
             stopped and started to make room for each other. Raise warm_engines to at least {modules}, or \
             see https://sercanatalik.github.io/cereyan/concepts/engines-and-home/#processors-and-the-queue"
        )
    })
}

/// The startup warning for a configured `warm_engines` above twice the CPU
/// count: allowed, since idle engines cost memory rather than CPU, but worth
/// watching.
pub fn warm_memory_warning(configured: Option<usize>, cpu: usize) -> Option<String> {
    configured.filter(|w| *w > 2 * cpu).map(|w| {
        format!(
            "cereyan: warm_engines {w} is above twice this machine's {cpu} CPUs; each idle engine is \
             a Python process, so watch memory (cereyan_engines_resident_bytes)"
        )
    })
}

/// Warm engines in force: the configured value, else one per module capped at
/// twice the CPU count; never fewer than the processors or 1.
/// The warning for processors above the CPU count: runs that compute then
/// share CPUs, while runs that wait (on a subprocess, the network, a database)
/// are what the extra processors are for.
pub fn processors_warning(processors: usize, cpu: usize) -> Option<String> {
    (processors > cpu).then(|| {
        format!(
            "cereyan: max_engines {processors} is above this machine's {cpu} CPUs: runs that compute will \
             share CPUs. That suits runs that mostly wait; for a flow that always waits, \
             @flow(holds_processor=False) frees its processor instead"
        )
    })
}

/// Warm engines when none are configured: one per engine scope (at most twice
/// the CPUs), and never fewer than the processors plus the flows that hold an
/// engine without a processor (`unheld`). Such a flow, a stream watcher say,
/// keeps an engine for as long as it runs; counted only among the processors,
/// it would take the one engine of a small project and leave every other flow
/// waiting for a warm engine that never frees.
pub fn resolve_warm_engines(
    configured: Option<usize>,
    module_count: usize,
    processors: usize,
    unheld: usize,
    cpu: usize,
) -> usize {
    configured
        .unwrap_or_else(|| module_count.min(2 * cpu).max(processors + unheld))
        .max(processors)
        .max(1)
}

/// A queued run that may not start yet counts towards the engines the pool
/// keeps when it becomes startable within this long.
const DEMAND_HORIZON_SECS: i64 = 5;

/// A run that could start waits for a processor: all are busy.
pub const NO_FREE_PROCESSOR: &str = "no free processor";
/// A run that could start waits for an engine: warm engines are all in use
/// and none can be asked to make room.
pub const NO_WARM_ENGINE: &str = "no warm engine";

/// Whether a waiting reason is about the pool rather than a resource: no
/// `waiting for` prefix, no `resource.exhausted` event.
fn is_slot_reason(reason: &str) -> bool {
    reason == NO_FREE_PROCESSOR || reason == NO_WARM_ENGINE
}

/// How long an engine that left the pool may take to exit before it is killed.
pub const RETIRE_GRACE: Duration = Duration::from_secs(10);

/// An engine process that left the pool and has not been reaped yet. Dropping
/// a `Child` neither kills nor reaps it, so every owned child ends up here
/// until `sweep` has collected its exit status.
#[derive(Debug)]
struct Retiring {
    id: String,
    child: Child,
    since: Instant,
}

/// Pool counters, kept outside `inner` so updating them never contends for
/// the supervisor lock.
#[derive(Default)]
pub struct PoolCounters {
    pub spawned: AtomicU64,
    pub spawn_failed: AtomicU64,
    exited: [AtomicU64; ExitReason::ALL.len()],
    /// Retired engine processes whose exit status was collected.
    pub reaped: AtomicU64,
    /// Retired engine processes killed after `RETIRE_GRACE`.
    pub killed: AtomicU64,
    /// Runs their engine let go of before starting them, put back in line.
    pub let_go_requeued: AtomicU64,
    /// Runs their engine let go of unfinished, ended through the crash path.
    pub let_go_crashed: AtomicU64,
}

impl PoolCounters {
    pub fn record_exit(&self, reason: ExitReason) {
        self.exited[reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub fn exited(&self, reason: ExitReason) -> u64 {
        self.exited[reason.index()].load(Ordering::Relaxed)
    }
}

/// Consecutive failures to start an engine and when the next attempt may be
/// made. Atomics only: `/api/health` reads it without taking any lock.
pub struct SpawnBackoff {
    origin: Instant,
    failures: AtomicU32,
    /// Milliseconds since `origin` before which no spawn is attempted.
    next_at_ms: AtomicU64,
    /// Milliseconds since `origin` of the last failed start.
    last_failure_ms: AtomicU64,
}

/// The longest wait between attempts to start an engine.
pub const SPAWN_BACKOFF_MAX: Duration = Duration::from_secs(60);
/// Consecutive start failures from which `/api/health` reports the server unhealthy.
pub const SPAWN_UNHEALTHY_AFTER: u32 = 3;
/// How long after the last failed start the server stays unhealthy without a
/// new attempt: two of the longest waits, so a server still trying keeps
/// failing within it.
pub const SPAWN_UNHEALTHY_FOR: Duration = Duration::from_secs(2 * SPAWN_BACKOFF_MAX.as_secs());

impl Default for SpawnBackoff {
    fn default() -> Self {
        SpawnBackoff {
            origin: Instant::now(),
            failures: AtomicU32::new(0),
            next_at_ms: AtomicU64::new(0),
            last_failure_ms: AtomicU64::new(0),
        }
    }
}

impl SpawnBackoff {
    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    /// Whether spawning must wait.
    pub fn blocked(&self) -> bool {
        self.blocked_at(self.now_ms())
    }

    fn blocked_at(&self, now_ms: u64) -> bool {
        now_ms < self.next_at_ms.load(Ordering::Relaxed)
    }

    /// Record a failed start; returns the wait before the next attempt.
    pub fn failed(&self) -> Duration {
        self.failed_at(self.now_ms())
    }

    fn failed_at(&self, now_ms: u64) -> Duration {
        let n = self
            .failures
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let wait = Duration::from_secs(1u64 << (n - 1).min(6)).min(SPAWN_BACKOFF_MAX);
        self.next_at_ms
            .store(now_ms + wait.as_millis() as u64, Ordering::Relaxed);
        self.last_failure_ms.store(now_ms, Ordering::Relaxed);
        wait
    }

    /// Whether `/api/health` should report the server unhealthy: several
    /// starts in a row failed, the last of them recently. A server with nothing
    /// left to start never retries, so without the time limit it would report
    /// unhealthy forever after the cause had cleared.
    pub fn unhealthy(&self) -> bool {
        self.unhealthy_at(self.now_ms())
    }

    fn unhealthy_at(&self, now_ms: u64) -> bool {
        self.consecutive_failures() >= SPAWN_UNHEALTHY_AFTER
            && now_ms.saturating_sub(self.last_failure_ms.load(Ordering::Relaxed))
                < SPAWN_UNHEALTHY_FOR.as_millis() as u64
    }

    /// Record a successful start: the next one may be attempted at once.
    pub fn succeeded(&self) {
        if self.failures.load(Ordering::Relaxed) != 0 {
            self.failures.store(0, Ordering::Relaxed);
            self.next_at_ms.store(0, Ordering::Relaxed);
        }
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.failures.load(Ordering::Relaxed)
    }
}

/// One module's evictions and yields in the current minute, for the churn line.
struct Churn {
    window_start: Instant,
    count: u32,
    logged: bool,
}

/// An engine to start: its id and key.
type SpawnRequest = (String, EngineKey);
/// Runs of a key the server cannot take now, offered to workers: the key,
/// how many, and their flows.
type SpillRequest = (EngineKey, usize, Vec<i64>);

/// Queued runs of one module that could start, for `ensure_capacity`.
#[derive(Debug)]
struct Demand {
    key: EngineKey,
    /// Runs (and jobs) waiting, all of them.
    pending: usize,
    /// Of those, runs that hold no processor while they execute.
    pending_free: usize,
    /// Flows of those runs that a worker may take.
    remote_flows: Vec<i64>,
}

/// A module's local engines, for sizing it: see [`Inner::key_engines`].
#[derive(Default, Debug, Clone, Copy)]
struct KeyEngines {
    have: usize,
    busy_held: usize,
    busy_free: usize,
}

impl Demand {
    /// Engines worth having for this module, busy ones included: no more of
    /// those serving runs that hold a processor than can execute at once,
    /// plus one per run that holds none.
    fn wanted_engines(&self, processors: usize, k: KeyEngines) -> usize {
        let held = self.pending - self.pending_free;
        (held + k.busy_held).min(processors) + self.pending_free + k.busy_free
    }

    fn new(key: EngineKey) -> Demand {
        Demand {
            key,
            pending: 0,
            pending_free: 0,
            remote_flows: Vec::new(),
        }
    }
}

/// The info line logged when one module churns.
fn churn_line(module: &str, count: u32, max_engines: usize, modules_with_demand: usize) -> String {
    format!(
        "cereyan: engine churn: module {module} gave up its processor {count} times in the last minute; max_engines={max_engines}, modules with queued runs={modules_with_demand}"
    )
}

/// More churn exits than this for one module within a minute is logged at info.
const CHURN_LOG_THRESHOLD: u32 = 10;
const CHURN_WINDOW: Duration = Duration::from_secs(60);

impl Engine {
    fn new(
        id: String,
        key: EngineKey,
        pid: Option<u32>,
        child: Option<Child>,
        adopted: bool,
    ) -> Engine {
        Engine {
            id,
            module_mtime: key.module_mtime(),
            key,
            pid,
            child,
            runs_done: 0,
            current_run: None,
            exit_requested: false,
            spawned_at: Instant::now(),
            last_seen: Instant::now(),
            adopted,
            drained_at: None,
            run_since: None,
            polled: false,
            location: Location::Local,
            slot: 0,
            exit_reason: None,
            idle_since: Instant::now(),
            on_job: false,
            holds_processor: true,
            finishing: false,
            last_run: None,
        }
    }

    /// Executing a run or a job, or not yet back from one: not available, not
    /// evictable.
    pub fn is_busy(&self) -> bool {
        self.current_run.is_some() || self.on_job || self.finishing
    }

    /// Ask the engine to exit at its next poll, for `reason`.
    fn request_exit(&mut self, reason: ExitReason) {
        self.exit_requested = true;
        self.exit_reason = Some(reason);
    }

    /// `starting`, `idle`, `running` or `draining`.
    pub fn status(&self) -> &'static str {
        match (self.current_run, self.drained_at, self.polled) {
            (Some(_), Some(_), _) => "draining",
            (Some(_), None, _) => "running",
            (None, _, _) if self.on_job || self.finishing => "running",
            (None, _, false) => "starting",
            (None, _, true) => "idle",
        }
    }
}

/// One engine as the Queue page shows it.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
pub struct EngineView {
    pub id: String,
    /// `server`, or the worker's name.
    pub host: String,
    /// The processor slot on that host, from 1.
    pub slot: usize,
    /// `starting`, `idle`, `running` or `draining`.
    pub status: &'static str,
    /// The module the engine has loaded.
    pub module: String,
    pub run_id: Option<i64>,
    /// Seconds in the current run, or since the engine started when it has none.
    pub since_secs: u64,
    /// The task runs of its run that are running now, by key, a few at most.
    /// Filled by `GET /api/queue`, so a page need not read every task run of
    /// every executing run to name the ones in progress.
    #[serde(default)]
    pub running_tasks: Vec<String>,
}

/// One engine with everything the server knows about it: `GET /api/engines`,
/// the `engines` of `GET /api/server` and the MCP `server_health` tool.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
pub struct EngineInfo {
    pub id: String,
    pub pid: Option<u32>,
    pub module: String,
    pub source_dir: String,
    pub isolated: bool,
    pub nice: u8,
    pub runs_done: u32,
    pub current_run: Option<i64>,
    /// Started by an earlier server, or not started by this one.
    pub adopted: bool,
    pub exit_requested: bool,
    pub uptime_secs: u64,
    /// `starting`, `idle`, `running`, `draining`, or `exiting` (idle and told
    /// to exit, not yet gone).
    pub status: &'static str,
    /// Whether it has asked for work since it started.
    pub polled: bool,
    /// `server`, or the worker's name.
    pub host: String,
    /// Its processor slot on that host, from 1.
    pub slot: usize,
    /// Seconds since it became idle, when it has no run.
    pub idle_secs: Option<u64>,
    /// Why it was told to exit, when it was.
    pub exit_reason: Option<ExitReason>,
    /// False while it runs a run of a `holds_processor=False` flow.
    pub holds_processor: bool,
}

/// An engine process that left the pool and is not reaped yet.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
pub struct RetiringInfo {
    pub id: String,
    /// Seconds since it left the pool.
    pub age_secs: u64,
}

/// The pool counters since the server started.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
pub struct PoolCountersInfo {
    pub spawned: u64,
    pub spawn_failed: u64,
    /// Exits by reason; every reason is present.
    #[schema(value_type = Object)]
    pub exited: BTreeMap<&'static str, u64>,
    pub reaped: u64,
    pub killed: u64,
    /// Runs an engine let go of before they ended.
    pub runs_let_go: RunsLetGo,
}

/// Runs an engine asked for work without finishing, by what was done.
#[derive(Clone, Copy, Debug, Default, Serialize, utoipa::ToSchema)]
pub struct RunsLetGo {
    /// Never started: put back in line.
    pub requeued: u64,
    /// Started, or let go twice: ended as a crash.
    pub crashed: u64,
}

/// `GET /api/engines`.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
pub struct EnginesReport {
    pub engines: Vec<EngineInfo>,
    /// Best effort: an entry being reaped at this instant can be missing.
    pub retiring: Vec<RetiringInfo>,
    pub counters: PoolCountersInfo,
}

/// One queued run that is due, in dispatch order.
#[derive(Clone, Debug)]
pub struct LineEntry {
    pub run_id: i64,
    pub module: String,
    pub priority: i64,
    /// 1 for the first run in line.
    pub position: usize,
    /// Scheduled or creation time (microseconds): when it joined the line.
    pub order: i64,
    pub can_start: bool,
    pub reason: Option<String>,
    pub overtaken_by: u32,
}

/// How long a worker has to start an engine it was asked for.
const REMOTE_START_TIMEOUT: Duration = Duration::from_secs(60);
/// A worker's idle engine long-polls every 25 s; after this long without a
/// poll it is gone.
const REMOTE_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// A queued run's place in line: priority first (highest first), then time
/// in line, then id.
type QKey = (i64, i64, i64);

fn qkey(q: &QueuedRun) -> QKey {
    (-q.priority, q.order, q.run_id)
}

#[derive(Clone, Debug)]
pub struct QueuedRun {
    pub run_id: i64,
    pub key: EngineKey,
    pub priority: i64,
    /// Scheduled time or creation time: ties are dispatched oldest first.
    pub order: i64,
    pub needs: Vec<(String, f64)>,
    /// Do not dispatch before this time (microseconds); engines may pre-warm.
    pub not_before: Option<i64>,
    /// The run's flow, for matching a worker's code.
    pub flow_id: i64,
    /// Whether a remote worker may take it (`runs_on` is not `server`).
    pub remote_ok: bool,
    /// A replay of a run last executed on this worker waits for it until
    /// `prefer_until` (microseconds), then any host may take it.
    pub prefer_worker: Option<i64>,
    pub prefer_until: i64,
    /// Whether the run counts against the processors while it executes
    /// (`@flow(holds_processor=False)` says no).
    pub holds_processor: bool,
}

impl QueuedRun {
    /// Whether the run is still reserved for another host than `location`.
    fn reserved_elsewhere(&self, location: Location, now: i64) -> bool {
        match self.prefer_worker {
            Some(w) if now < self.prefer_until => location != Location::Worker(w),
            _ => false,
        }
    }
}

/// One resource's limits and usage. See [`Supervisor::resource_rows`].
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct ResourceRow {
    /// The resource's name. Carried here because the metrics renderer labels its
    /// lines with it, but **not serialised into the entry**: the snapshot keys
    /// its object by name, so a `name` field inside the entry would be a wire
    /// change for the settings endpoint and the two MCP resource tools.
    #[serde(skip)]
    pub name: String,
    pub total: f64,
    pub used: f64,
    /// The declared pattern that matched this name, if any. A resource with its
    /// own exact total has none — it needs no pattern.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
}

/// A non-run job for an engine of a key (hooks, bulk_complete prefilter).
#[derive(Clone, Debug)]
pub struct QueuedJob {
    pub key: EngineKey,
    pub payload: serde_json::Value,
}

#[derive(Default)]
pub struct Resources {
    /// Declared limits, by exact name.
    ///
    /// Private so the pattern list below cannot fall out of step with it: every
    /// write goes through `insert_total`.
    totals: HashMap<String, f64>,
    /// The names in `totals` that contain `*`, sorted. Maintained on insert so
    /// `pattern_for` borrows and scans instead of rebuilding and sorting a
    /// vector on every call — which happens once per queued run.
    patterns: Vec<String>,
    pub used: HashMap<String, f64>,
    /// Leases per run: (lease id, name, amount).
    pub leases: HashMap<i64, Vec<(u64, String, f64)>>,
    next_lease: u64,
}

/// Whether `pattern` (with `*` matching any run of characters) matches `name`.
pub fn glob_matches(pattern: &str, name: &str) -> bool {
    fn go(p: &[u8], n: &[u8]) -> bool {
        match p.first() {
            None => n.is_empty(),
            Some(b'*') => (0..=n.len()).any(|i| go(&p[1..], &n[i..])),
            Some(c) => n.first() == Some(c) && go(&p[1..], &n[1..]),
        }
    }
    go(pattern.as_bytes(), name.as_bytes())
}

/// Keyed instances at zero usage are dropped past this many.
const IDLE_INSTANCES_KEPT: usize = 256;

impl Resources {
    /// The explicit total, else the first pattern total (`api:*`) that matches,
    /// else 1.
    pub fn total(&self, name: &str) -> f64 {
        if let Some(t) = self.totals.get(name) {
            return *t;
        }
        self.pattern_for(name)
            .and_then(|p| self.totals.get(p))
            .copied()
            .unwrap_or(1.0)
    }

    /// Register a total, keeping the pattern list in step.
    ///
    /// Only a *new* pattern name changes the list's order, so updating the
    /// value of an existing pattern skips the re-sort.
    fn insert_total(&mut self, name: &str, total: f64) {
        let is_new = self.totals.insert(name.to_string(), total).is_none();
        if is_new && name.contains('*') {
            self.patterns.push(name.to_string());
            self.patterns.sort();
        }
    }

    /// The pattern total that gives `name` its total, when it has no explicit one.
    pub fn pattern_for(&self, name: &str) -> Option<&str> {
        if self.totals.contains_key(name) {
            return None;
        }
        // Sorted, so the first match is the same one the old per-call sort
        // would have picked.
        self.patterns
            .iter()
            .find(|p| glob_matches(p, name))
            .map(|p| p.as_str())
    }

    /// Whether a limit exists for `name` at all, explicit or by pattern.
    pub fn is_declared(&self, name: &str) -> bool {
        self.totals.contains_key(name) || self.pattern_for(name).is_some()
    }

    /// Drop keyed instances nobody holds once there are many of them.
    fn evict_idle(&mut self) {
        // Below the threshold there is nothing to do, so do not walk the table
        // or build a vector of cloned keys to discover that.
        if self.used.len() <= IDLE_INSTANCES_KEPT {
            return;
        }
        let idle = self
            .used
            .iter()
            .filter(|(n, u)| **u <= 1e-9 && !self.totals.contains_key(*n))
            .count();
        if idle > IDLE_INSTANCES_KEPT {
            // Split the struct so the closure can read `totals` while `used` is
            // mutably borrowed.
            let Resources { used, totals, .. } = self;
            used.retain(|n, u| *u > 1e-9 || totals.contains_key(n));
        }
    }
    pub fn free(&self, name: &str) -> f64 {
        self.total(name) - *self.used.get(name).unwrap_or(&0.0)
    }
    /// The first need that cannot be met now, by name; `None` when all can.
    /// Borrowed from `needs`: this runs for every queued run on every pass
    /// over the queue, and a copy of the name for each was most of its cost.
    pub fn can_acquire<'a>(&self, needs: &'a [(String, f64)]) -> Option<&'a str> {
        needs
            .iter()
            .find(|(n, a)| self.free(n) + 1e-9 < *a)
            .map(|(n, _)| n.as_str())
    }
    pub fn acquire(&mut self, run_id: i64, needs: &[(String, f64)]) -> u64 {
        self.next_lease += 1;
        let lease = self.next_lease;
        for (n, a) in needs {
            *self.used.entry(n.clone()).or_insert(0.0) += a;
            self.leases
                .entry(run_id)
                .or_default()
                .push((lease, n.clone(), *a));
        }
        lease
    }
    pub fn release_lease(&mut self, run_id: i64, lease: u64) {
        if let Some(list) = self.leases.get_mut(&run_id) {
            let mut kept = Vec::new();
            for (l, n, a) in list.drain(..) {
                if l == lease {
                    if let Some(u) = self.used.get_mut(&n) {
                        *u = (*u - a).max(0.0);
                    }
                } else {
                    kept.push((l, n, a));
                }
            }
            *list = kept;
        }
        self.evict_idle();
    }
    pub fn release_all(&mut self, run_id: i64) {
        if let Some(list) = self.leases.remove(&run_id) {
            for (_, n, a) in list {
                if let Some(u) = self.used.get_mut(&n) {
                    *u = (*u - a).max(0.0);
                }
            }
        }
        self.evict_idle();
    }
}

/// What the supervisor knows of a registered worker.
#[derive(Debug)]
pub struct WorkerSlot {
    pub name: String,
    pub processors: usize,
    /// `online`, `draining`, or `offline`.
    pub state: String,
    /// Flows whose code on the worker matches the server's.
    pub eligible: std::collections::HashSet<i64>,
    pub last_seen: Instant,
    /// Commands for the worker, handed over on its next heartbeat.
    pub commands: Vec<serde_json::Value>,
    /// Modules its engines failed to import; skipped until its checkout changes.
    pub broken: std::collections::HashSet<String>,
    next_engine: u64,
}

#[derive(Default)]
struct Inner {
    engines: HashMap<String, Engine>,
    workers: HashMap<i64, WorkerSlot>,
    /// The one queue, in dispatch order.
    queue: BTreeMap<QKey, QueuedRun>,
    /// Each queued run's place in `queue`.
    positions: HashMap<i64, QKey>,
    /// How many later runs were dispatched while a queued run could not start.
    overtaken: HashMap<i64, u32>,
    jobs: VecDeque<QueuedJob>,
    next_engine: u64,
    /// Runs already reported as waiting for a resource (avoid repeated transitions).
    waiting_marked: HashMap<i64, String>,
    failures: HashMap<i64, Vec<i64>>,
    /// Local engines queued for creation but not yet registered, by key.
    /// Creation happens with `inner` released, so without this the cap check
    /// and the usable count would both miss engines already on their way.
    starting: HashMap<EngineKey, usize>,
    /// Runs taken off the queue whose work item has not yet reached the
    /// engine. Kept so a failed or abandoned hand-off can put the run back in
    /// line instead of leaving it dequeued with its resources held.
    handoff: HashMap<i64, QueuedRun>,
    /// Runs whose end is being reported by their own engine right now: that
    /// engine is past the body, so `run_finished` leaves it idle, not finishing.
    engine_ending: std::collections::HashSet<i64>,
    /// Runs put back in line once because their engine let go of them before
    /// starting them. Cleared when the run ends or pauses.
    relet: std::collections::HashSet<i64>,
    /// Engine processes that left the pool and are not reaped yet.
    retiring: Vec<Retiring>,
    /// Evictions and yields per module in the current minute.
    churn: HashMap<String, Churn>,
}

impl Inner {
    /// Take an engine out of the pool. Its process, when this server spawned
    /// it, moves to `retiring` so `sweep` reaps it: every removal of a local
    /// engine goes through here, never through `engines.remove` directly.
    #[must_use]
    fn retire(&mut self, engine_id: &str) -> Option<Engine> {
        let mut engine = self.engines.remove(engine_id)?;
        if let Some(child) = engine.child.take() {
            self.retiring.push(Retiring {
                id: engine.id.clone(),
                child,
                since: Instant::now(),
            });
        }
        Some(engine)
    }

    /// Retire every engine matching `pred`.
    fn retire_where(&mut self, pred: impl Fn(&Engine) -> bool) {
        let ids: Vec<String> = self
            .engines
            .values()
            .filter(|e| pred(e))
            .map(|e| e.id.clone())
            .collect();
        for id in ids {
            let _ = self.retire(&id);
        }
    }

    /// Count a churn exit for `module`; returns the count when it first crosses
    /// the threshold in the current minute, so the caller logs one line.
    fn note_churn(&mut self, module: &str) -> Option<u32> {
        let now = Instant::now();
        let c = self.churn.entry(module.to_string()).or_insert(Churn {
            window_start: now,
            count: 0,
            logged: false,
        });
        if now.duration_since(c.window_start) >= CHURN_WINDOW {
            *c = Churn {
                window_start: now,
                count: 0,
                logged: false,
            };
        }
        c.count += 1;
        if c.count > CHURN_LOG_THRESHOLD && !c.logged {
            c.logged = true;
            return Some(c.count);
        }
        None
    }

    /// Modules with at least one queued run.
    fn modules_with_demand(&self) -> usize {
        self.queue
            .values()
            .map(|q| &q.key)
            .collect::<std::collections::HashSet<_>>()
            .len()
    }

    /// `server`, or the worker's name.
    fn host_name(&self, location: Location) -> String {
        match location {
            Location::Local => "server".to_string(),
            Location::Worker(w) => self
                .workers
                .get(&w)
                .map(|slot| slot.name.clone())
                .unwrap_or_else(|| format!("worker {w}")),
        }
    }

    /// The local engine to evict for a run of `key`: idle, not already exiting,
    /// past its first run, of another module, idle the longest.
    fn eviction_victim(&self, key: &EngineKey) -> Option<String> {
        // Engines per module, so a module's only warm engine goes last: taking
        // a duplicate leaves every module warm.
        let mut per_key: HashMap<&EngineKey, usize> = HashMap::new();
        for e in self.engines.values() {
            if e.location == Location::Local && !e.exit_requested {
                *per_key.entry(&e.key).or_default() += 1;
            }
        }
        self.engines
            .values()
            .filter(|e| {
                e.location == Location::Local
                    && e.key != *key
                    && !e.is_busy()
                    && !e.exit_requested
                    && e.runs_done > 0
            })
            .min_by_key(|e| (per_key.get(&e.key).copied().unwrap_or(0) <= 1, e.idle_since))
            .map(|e| e.id.clone())
    }

    /// Local engines of `key` that are not on their way out, plus those being
    /// started, and how many of them are busy with a run that holds a
    /// processor or one that holds none.
    fn key_engines(&self, key: &EngineKey) -> KeyEngines {
        let mut k = KeyEngines {
            have: self.starting.get(key).copied().unwrap_or(0),
            ..KeyEngines::default()
        };
        for e in self.engines.values() {
            if e.location != Location::Local || e.key != *key || (e.exit_requested && !e.is_busy())
            {
                continue;
            }
            k.have += 1;
            if e.current_run.is_some() || e.finishing {
                if e.holds_processor {
                    k.busy_held += 1;
                } else {
                    k.busy_free += 1;
                }
            }
        }
        k
    }
    /// Whether an engine holds `run_id` or is being handed it.
    fn is_held(&self, run_id: i64) -> bool {
        self.handoff.contains_key(&run_id)
            || self.engines.values().any(|e| e.current_run == Some(run_id))
    }

    /// Put a run in line. A run already in line, or one an engine holds or is
    /// being handed, is left alone: callers decide to queue from a read of the
    /// store, which cannot see a run taken a moment ago, and a run queued
    /// again then would be handed to a second engine.
    fn push(&mut self, item: QueuedRun) {
        if self.positions.contains_key(&item.run_id) || self.is_held(item.run_id) {
            return;
        }
        self.push_unheld(item);
    }

    /// `push` for a caller that has already ruled out a held run.
    fn push_unheld(&mut self, item: QueuedRun) {
        if self.positions.contains_key(&item.run_id) {
            return;
        }
        let k = qkey(&item);
        self.positions.insert(item.run_id, k);
        self.queue.insert(k, item);
    }

    fn remove(&mut self, run_id: i64) -> Option<QueuedRun> {
        self.overtaken.remove(&run_id);
        let k = self.positions.remove(&run_id)?;
        self.queue.remove(&k)
    }

    /// Keys that currently have an engine able to take a run right now.
    ///
    /// Built once per queue scan so the per-run test is a hash lookup instead
    /// of comparing an `EngineKey` — three `String` comparisons — against every
    /// engine. The predicate is exactly the one this replaces, including not
    /// filtering on location, so the answers are unchanged.
    fn idle_engine_keys(&self) -> std::collections::HashSet<&EngineKey> {
        self.engines
            .values()
            .filter(|e| !e.is_busy() && !e.exit_requested)
            .map(|e| &e.key)
            .collect()
    }

    /// Is there an idle engine for `key` other than `engine_id`? The work taker
    /// must not count the engine that is asking for work.
    ///
    /// The set short-circuits the common case: if no engine is idle for the key
    /// the answer is false without touching the engine table. Only when one is
    /// does the exact per-engine test run, which is bounded by the engine cap.
    fn has_idle_other(
        &self,
        idle_keys: &std::collections::HashSet<&EngineKey>,
        key: &EngineKey,
        engine_id: &str,
    ) -> bool {
        if !idle_keys.contains(key) {
            return false;
        }
        self.engines
            .values()
            .any(|e| e.id != engine_id && e.key == *key && !e.is_busy() && !e.exit_requested)
    }

    /// Flow ids that at least one worker is eligible for, so the per-run test for
    /// "no processor with matching code" is a lookup rather than a scan of every
    /// worker.
    fn worker_eligible_flows(&self) -> std::collections::HashSet<i64> {
        self.workers
            .values()
            .flat_map(|w| w.eligible.iter().copied())
            .collect()
    }

    /// Engines counted against the warm-engine budget: every local one but
    /// those told to exit while idle (they are on their way out), plus those
    /// being started.
    fn warm_in_use(&self) -> usize {
        self.occupying_at(Location::Local) + self.starting.values().sum::<usize>()
    }

    /// Local engines running something that holds a processor: a run that
    /// holds one, or a job. Starting engines hold none.
    fn processors_busy(&self) -> usize {
        self.engines
            .values()
            .filter(|e| {
                e.location == Location::Local
                    && (((e.current_run.is_some() || e.finishing) && e.holds_processor) || e.on_job)
            })
            .count()
    }

    /// Queue a local engine for creation once `inner` is released.
    fn request_spawn(&mut self, key: &EngineKey, requests: &mut Vec<(String, EngineKey)>) {
        let id = format!("engine-{}-{}", std::process::id(), self.next_engine);
        self.next_engine += 1;
        *self.starting.entry(key.clone()).or_default() += 1;
        requests.push((id, key.clone()));
    }

    /// Drop the reservations of requests whose creation has finished,
    /// successfully or not.
    fn finish_starting<'a>(&mut self, keys: impl IntoIterator<Item = &'a EngineKey>) {
        for key in keys {
            if let Some(n) = self.starting.get_mut(key) {
                *n -= 1;
                if *n == 0 {
                    self.starting.remove(key);
                }
            }
        }
    }

    fn occupying_at(&self, location: Location) -> usize {
        self.engines
            .values()
            .filter(|e| e.location == location && (!e.exit_requested || e.is_busy()))
            .count()
    }

    /// The lowest processor slot not taken at `location`.
    fn free_slot(&self, location: Location) -> usize {
        let taken: std::collections::HashSet<usize> = self
            .engines
            .values()
            .filter(|e| e.location == location)
            .map(|e| e.slot)
            .collect();
        (1..).find(|n| !taken.contains(n)).unwrap_or(1)
    }
}

pub struct Supervisor {
    inner: Mutex<Inner>,
    pub resources: Mutex<Resources>,
    pub notify: Notify,
    python: String,
    home: std::path::PathBuf,
    token: Option<String>,
    /// Processors: runs that hold a processor and may execute at once.
    max_engines: AtomicUsize,
    /// The machine's CPU count: `max_engines` above it is warned about.
    pub cpu_cap: usize,
    /// Engine processes that may exist, idle or busy.
    warm_engines: AtomicUsize,
    engine_max_runs: u32,
    pub cancel_grace: Duration,
    pub heartbeat: Duration,
    /// Module mtimes by engine key, each with when it was read. `take_work`
    /// runs on every engine poll and every wake-up, so the stat is cached for
    /// `MTIME_TTL` and never taken under `inner`.
    mtimes: Mutex<HashMap<EngineKey, (Instant, Option<SystemTime>)>>,
    pub counters: PoolCounters,
    pub spawn_backoff: SpawnBackoff,
    /// How long a retired engine may take to exit before it is killed.
    retire_grace: Duration,
    /// Runs whose engine asked for work again while the server still had the
    /// run on it: the engine let go without the run ending here. The work
    /// handler drains this to end a run that was being cancelled.
    returned: Mutex<Vec<(i64, String)>>,
    /// Whether `returned` holds anything, so a poll with nothing to report
    /// takes no extra lock.
    has_returned: std::sync::atomic::AtomicBool,
    /// What a warm engine serves: one module, or a whole source directory.
    pub scope: EngineScope,
    /// In project scope, the modules seen in runs queued for each source
    /// directory: a project engine is stale when the newest of them changes.
    project_modules: Mutex<HashMap<String, std::collections::BTreeSet<String>>>,
}

/// How long a module's mtime is trusted before it is read again: an edit is
/// noticed within this long, rather than on the very next poll.
const MTIME_TTL: Duration = Duration::from_secs(1);

/// Work handed to an engine.
#[derive(Clone, Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct WorkItem {
    /// `run`, `hooks`, or `bulk_complete`.
    #[serde(default = "default_kind")]
    pub kind: String,
    pub run_id: i64,
    pub run_name: String,
    pub external_id: String,
    pub project: String,
    pub flow: String,
    /// The flow's module. A project-scoped engine imports it before the run or
    /// job; an engine started for one module already has it.
    #[serde(default)]
    pub module: String,
    #[schema(value_type = Object)]
    pub parameters: serde_json::Value,
    #[schema(value_type = Object)]
    pub options: serde_json::Value,
    pub cancel_requested: bool,
    /// Which execution of the run's body this is: 0 the first time, the next
    /// after a resume. The engine counts its own retries up from here and
    /// reports it with every task run it creates.
    #[serde(default)]
    pub pass: i64,
    /// Checkpoints a new attempt may replay: the run's earlier passes and, for a
    /// crash rerun, the chain of crashed runs before it.
    #[serde(default)]
    pub checkpoints: Vec<cereyan_store::Checkpoint>,
    /// The effect journal of the same attempts: the flow-body effects (events,
    /// artifacts, published state, attributes) that already happened, so the
    /// engine skips them instead of performing them again.
    #[serde(default)]
    pub effects: Vec<cereyan_store::EffectRow>,
    /// The external id of the run that started this logical attempt; every
    /// task call's effect key derives from it.
    #[serde(default)]
    pub lineage: String,
    /// `once` calls an earlier run of the lineage started and never finished.
    #[serde(default)]
    pub in_doubt: Vec<String>,
    /// A forced (restated) run: the engine ignores targets, caches and checkpoints.
    #[serde(default)]
    pub force: bool,
    /// The last report sequence the store recorded for this run. A fresh engine
    /// process buffers from zero, and the store skips any event at or below the
    /// run's sequence as a redelivery, so an engine picking up a run someone
    /// else already reported on has to continue that count rather than restart
    /// it. Without this a resumed run's whole report was silently dropped.
    #[serde(default)]
    pub report_seq: i64,
    #[serde(default)]
    #[schema(value_type = Object)]
    pub payload: serde_json::Value,
    /// The hand-off this execution belongs to. The engine sends it back as
    /// `X-Cereyan-Lease` on reports, heartbeats and transitions; an older lease
    /// is refused, so a run rerun elsewhere is not also finished here.
    #[serde(default)]
    pub lease: i64,
}

fn default_kind() -> String {
    "run".into()
}

impl Supervisor {
    pub fn new(config: &ServeConfig) -> Supervisor {
        let mut resources = Resources::default();
        for (name, total) in &config.resources {
            resources.insert_total(name, *total);
        }
        let cpu_cap = cpu_count();
        let processors = config.max_engines.max(1);
        if let Some(warning) = processors_warning(processors, cpu_cap) {
            eprintln!("{warning}");
        }
        let warm = resolve_warm_engines(
            config.warm_engines,
            config.module_count,
            processors,
            config.unheld_flows,
            cpu_cap,
        );
        if let Some(warning) = warm_memory_warning(config.warm_engines, cpu_cap) {
            eprintln!("{warning}");
        }
        if let Some(warning) = sizing_warning(config.module_count, warm) {
            eprintln!("{warning}");
        }
        Supervisor {
            inner: Mutex::new(Inner::default()),
            resources: Mutex::new(resources),
            notify: Notify::new(),
            python: config.python.clone(),
            home: config.home.clone(),
            token: config.token.clone(),
            max_engines: AtomicUsize::new(processors),
            cpu_cap,
            warm_engines: AtomicUsize::new(warm),
            engine_max_runs: config.engine_max_runs.max(1),
            cancel_grace: Duration::from_secs(config.cancel_grace_secs.max(1)),
            heartbeat: Duration::from_secs(config.heartbeat_secs.max(1)),
            mtimes: Mutex::new(HashMap::new()),
            counters: PoolCounters::default(),
            spawn_backoff: SpawnBackoff::default(),
            retire_grace: RETIRE_GRACE,
            returned: Mutex::new(Vec::new()),
            has_returned: std::sync::atomic::AtomicBool::new(false),
            scope: config.engine_scope,
            project_modules: Mutex::new(HashMap::new()),
        }
    }

    /// The key an engine of this scope serves `key` with. In project scope a
    /// non-isolated key becomes its directory's project key, and its module is
    /// remembered for staleness. Applied where runs and jobs enter the pool,
    /// never to the key an engine reports: that is the key it was started with.
    pub fn scoped(&self, mut key: EngineKey) -> EngineKey {
        if self.scope == EngineScope::Project && !key.isolated && !key.is_project() {
            let module = std::mem::replace(&mut key.module, EngineKey::PROJECT.to_string());
            self.project_modules
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(key.source_dir.clone())
                .or_default()
                .insert(module);
        }
        key
    }

    fn note_returned(&self, run_id: i64, engine_id: &str) {
        self.returned
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((run_id, engine_id.to_string()));
        self.has_returned.store(true, Ordering::Release);
    }

    /// Runs engines let go of without the run ending on the server, each with
    /// its engine, since the last call. Lock-free when there are none.
    pub fn take_returned(&self) -> Vec<(i64, String)> {
        if !self.has_returned.swap(false, Ordering::AcqRel) {
            return Vec::new();
        }
        std::mem::take(&mut *self.returned.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// The engine executing `run_id` is about to report its end (a transition
    /// under its lease). Call before the transition; `run_finished` then leaves
    /// that engine idle at once. Pair with [`Self::engine_reported_end`].
    pub fn engine_is_ending(&self, run_id: i64) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .engine_ending
            .insert(run_id);
    }

    /// After the engine's own end-of-run transition, accepted or not: clears
    /// the mark, and frees an engine `run_finished` had already marked
    /// finishing for this run.
    pub fn engine_reported_end(&self, run_id: i64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut freed = false;
        inner.engine_ending.remove(&run_id);
        for e in inner.engines.values_mut() {
            if e.finishing && e.last_run == Some(run_id) {
                e.finishing = false;
                e.holds_processor = true;
                freed = true;
            }
        }
        drop(inner);
        if freed {
            self.notify.notify_waiters();
        }
    }

    /// Whether an engine holds `run_id` or is being handed it. Authoritative
    /// for a cancel: a run not in the queue and not held has no engine and
    /// cannot get one.
    pub fn run_is_held(&self, run_id: i64) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_held(run_id)
    }

    /// Whether `run_id` is in line, or an engine holds it or is being handed
    /// it: something will act on it without further help.
    pub fn has_owner(&self, run_id: i64) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.positions.contains_key(&run_id) || inner.is_held(run_id)
    }

    /// A run its engine let go of before starting it is about to be queued
    /// again: give back what it held. Returns false when it was already
    /// queued again once, in which case nothing is released and the caller
    /// ends the run instead.
    pub fn release_for_requeue(&self, run_id: i64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !inner.relet.insert(run_id) {
            return false;
        }
        inner.waiting_marked.remove(&run_id);
        drop(inner);
        self.resources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_all(run_id);
        true
    }

    /// Retire `engine_id` and tell it to exit for `reason`: counted, logged at
    /// debug, and for evictions and yields watched for churn. The caller holds
    /// `inner`.
    fn exit_engine(&self, inner: &mut Inner, engine_id: &str, reason: ExitReason) -> WorkDecision {
        self.counters.record_exit(reason);
        let module = inner.retire(engine_id).map(|e| e.key.module);
        if let Some(module) = module {
            if debug_enabled() {
                eprintln!(
                    "cereyan: engine {engine_id} ({module}) exits: {}",
                    reason.as_str()
                );
            }
            if reason.is_churn() {
                if let Some(count) = inner.note_churn(&module) {
                    eprintln!(
                        "{}",
                        churn_line(
                            &module,
                            count,
                            self.max_engines(),
                            inner.modules_with_demand()
                        )
                    );
                }
            }
        }
        WorkDecision::Exit(reason)
    }

    /// The module's mtime, read at most once per `MTIME_TTL` per key.
    fn module_mtime(&self, key: &EngineKey) -> Option<SystemTime> {
        if let Some((at, mtime)) = self
            .mtimes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
        {
            if at.elapsed() < MTIME_TTL {
                return *mtime;
            }
        }
        // The stat runs with no lock held.
        let mtime = if key.is_project() {
            self.project_mtime(key)
        } else {
            key.module_mtime()
        };
        self.mtimes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone(), (Instant::now(), mtime));
        mtime
    }

    /// The newest mtime among the modules seen for a project key's directory,
    /// leaving out any in the future: a file copied with a skewed clock is no
    /// edit, and counting it would retire every engine started before that
    /// time, one after another, until the clock caught up.
    fn project_mtime(&self, key: &EngineKey) -> Option<SystemTime> {
        let now = SystemTime::now();
        let modules: Vec<String> = self
            .project_modules
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key.source_dir)
            .map(|m| m.iter().cloned().collect())
            .unwrap_or_default();
        modules
            .into_iter()
            .filter_map(|module| {
                EngineKey {
                    module,
                    ..key.clone()
                }
                .module_mtime()
            })
            .filter(|mtime| *mtime <= now)
            .max()
    }

    /// Processors in force: how many runs that hold a processor may execute at once.
    pub fn max_engines(&self) -> usize {
        self.max_engines.load(Ordering::Relaxed)
    }

    /// Warm engines in force: how many engine processes may exist.
    pub fn warm_engines(&self) -> usize {
        self.warm_engines.load(Ordering::Relaxed)
    }

    /// Local runs and jobs holding a processor now.
    pub fn processors_busy(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .processors_busy()
    }

    /// The warm-engine count above which the server warns: twice the CPUs.
    pub fn warm_cap_hint(&self) -> usize {
        2 * self.cpu_cap
    }

    /// Resize the pool while the server runs. Growing lets `ensure_capacity`
    /// start engines up to `n`, cancelling drains first. Shrinking tells idle
    /// engines above `n` to exit and drains busy ones, youngest run first: a
    /// draining engine finishes its run and then exits, so no run is
    /// interrupted. `n` is at least 1; it may exceed the CPU count, which the
    /// caller warns about.
    pub fn set_max_engines(&self, n: usize) {
        let n = n.max(1);
        self.max_engines.store(n, Ordering::Relaxed);
        // Processors never exceed warm engines. Lowering processors stops no
        // engine: busy ones finish, and the processor gate holds new runs back.
        if self.warm_engines() < n {
            self.warm_engines.store(n, Ordering::Relaxed);
        }
        self.notify.notify_waiters();
    }

    /// Change the warm-engine budget (at least the processors), at once.
    /// Growing undoes drains; shrinking asks idle engines to exit first, then
    /// busy ones after their run, youngest run first.
    pub fn set_warm_engines(&self, n: usize) {
        let n = n.max(self.max_engines()).max(1);
        self.warm_engines.store(n, Ordering::Relaxed);
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut live = inner
            .engines
            .values()
            .filter(|e| e.location == Location::Local && !e.exit_requested)
            .count();
        // Growing: undo drains, most recent first.
        while live < n {
            let undo = inner
                .engines
                .values_mut()
                .filter(|e| {
                    e.location == Location::Local
                        && e.drained_at.is_some()
                        && e.current_run.is_some()
                })
                .max_by_key(|e| e.drained_at);
            match undo {
                Some(e) => {
                    e.drained_at = None;
                    e.exit_requested = false;
                    e.exit_reason = None;
                    live += 1;
                }
                None => break,
            }
        }
        // Shrinking: idle engines first, then busy ones, youngest run first.
        let mut live: Vec<&mut Engine> = inner
            .engines
            .values_mut()
            .filter(|e| e.location == Location::Local && !e.exit_requested)
            .collect();
        if live.len() > n {
            let excess = live.len() - n;
            live.sort_by_key(|e| {
                (
                    e.current_run.is_some(),
                    std::cmp::Reverse(e.run_since.unwrap_or(e.spawned_at)),
                )
            });
            for e in live.into_iter().take(excess) {
                e.request_exit(ExitReason::OverCapacity);
                if e.current_run.is_some() {
                    e.drained_at = Some(Instant::now());
                }
            }
        }
        drop(inner);
        self.notify.notify_waiters();
    }

    // ---- workers -----------------------------------------------------------

    /// Learn or refresh a worker: its name, processors, state, and the flows
    /// whose code matches the server's.
    pub fn sync_worker(
        &self,
        worker_id: i64,
        name: &str,
        processors: usize,
        state: &str,
        eligible: std::collections::HashSet<i64>,
    ) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let known = inner.workers.contains_key(&worker_id);
        let slot = inner
            .workers
            .entry(worker_id)
            .or_insert_with(|| WorkerSlot {
                name: name.to_string(),
                processors,
                state: state.to_string(),
                eligible: Default::default(),
                last_seen: Instant::now(),
                commands: Vec::new(),
                broken: Default::default(),
                next_engine: 0,
            });
        // What a waiting engine or run could act on: a new worker, or one whose
        // processors, state or matching flows differ. A sync that only says
        // "still here, same as before" wakes nobody.
        let changed = !known
            || slot.processors != processors.max(1)
            || slot.state != state
            || slot.eligible != eligible;
        slot.name = name.to_string();
        slot.processors = processors.max(1);
        slot.state = state.to_string();
        slot.eligible = eligible;
        slot.last_seen = Instant::now();
        drop(inner);
        if changed {
            self.notify.notify_waiters();
        }
    }

    /// A worker's heartbeat: it is alive, and these are the engines it runs.
    /// Engines the server expects there but the worker no longer has are
    /// forgotten (their runs, if any, are left to the runs' own heartbeats).
    /// Returns the commands waiting for the worker, or `None` when the server
    /// does not know it (it should register again).
    pub fn worker_heartbeat(
        &self,
        worker_id: i64,
        engines: &[String],
    ) -> Option<Vec<serde_json::Value>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let slot = inner.workers.get_mut(&worker_id)?;
        slot.last_seen = Instant::now();
        let mut changed = false;
        if slot.state == "offline" {
            slot.state = "online".into();
            changed = true;
        }
        let commands = std::mem::take(&mut slot.commands);
        let location = Location::Worker(worker_id);
        let reported: std::collections::HashSet<&String> = engines.iter().collect();
        let gone: Vec<String> = inner
            .engines
            .values()
            .filter(|e| {
                e.location == location
                    && e.current_run.is_none()
                    && !reported.contains(&e.id)
                    && (e.polled || e.spawned_at.elapsed() > Duration::from_secs(15))
            })
            .map(|e| e.id.clone())
            .collect();
        changed |= !gone.is_empty();
        for id in gone {
            let _ = inner.retire(&id);
        }
        drop(inner);
        // A beat that found the worker online with the engines the server
        // expects changed nothing an engine waits for: every worker beats
        // every five seconds, and each beat used to wake every waiting engine
        // into a pass over the queue.
        if changed {
            self.notify.notify_waiters();
        }
        Some(commands)
    }

    /// `online`, `draining`, or `offline`. A worker that is not online takes
    /// no new run: its idle engines are told to exit and engines it was asked
    /// to start but has not are forgotten.
    pub fn set_worker_state(&self, worker_id: i64, state: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = inner.workers.get_mut(&worker_id) else {
            return;
        };
        slot.state = state.to_string();
        if state != "online" {
            slot.commands.retain(|c| c["cmd"] != "spawn");
            let location = Location::Worker(worker_id);
            inner.retire_where(|e| e.location == location && !e.polled && e.current_run.is_none());
            for e in inner.engines.values_mut() {
                if e.location == location && e.current_run.is_none() {
                    e.request_exit(ExitReason::WorkerOffline);
                }
            }
        }
        drop(inner);
        self.notify.notify_waiters();
    }

    pub fn set_worker_processors(&self, worker_id: i64, processors: usize) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = inner.workers.get_mut(&worker_id) {
            slot.processors = processors.max(1);
        }
        drop(inner);
        self.notify.notify_waiters();
    }

    /// Forget a worker and every engine it had.
    pub fn forget_worker(&self, worker_id: i64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.workers.remove(&worker_id);
        let location = Location::Worker(worker_id);
        inner.retire_where(|e| e.location == location);
    }

    /// A worker's engine could not import `module`: stop sending it that
    /// module's runs until the worker reports a changed checkout.
    pub fn mark_broken(&self, worker_id: i64, module: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = inner.workers.get_mut(&worker_id) {
            slot.broken.insert(module.to_string());
        }
    }

    /// The worker reported new fingerprints: give its modules another chance.
    pub fn clear_broken(&self, worker_id: i64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = inner.workers.get_mut(&worker_id) {
            slot.broken.clear();
        }
    }

    /// Queue a command for a worker's next heartbeat.
    pub fn command_worker(&self, worker_id: i64, command: serde_json::Value) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = inner.workers.get_mut(&worker_id) {
            slot.commands.push(command);
        }
    }

    /// Workers not heard from within `timeout`: they turn offline, and their
    /// idle engines are forgotten. Returns the ids that changed.
    pub fn mark_quiet_workers(&self, timeout: Duration) -> Vec<i64> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let quiet: Vec<i64> = inner
            .workers
            .iter()
            .filter(|(_, s)| s.state != "offline" && s.last_seen.elapsed() > timeout)
            .map(|(id, _)| *id)
            .collect();
        for id in &quiet {
            Self::take_offline(&mut inner, *id);
        }
        quiet
    }

    /// A worker said it is stopping: it turns offline now rather than after
    /// three missed heartbeats.
    pub fn worker_left(&self, worker_id: i64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::take_offline(&mut inner, worker_id);
    }

    /// Mark a worker offline and forget its idle engines. The caller holds `inner`.
    fn take_offline(inner: &mut Inner, worker_id: i64) {
        if let Some(slot) = inner.workers.get_mut(&worker_id) {
            slot.state = "offline".into();
            slot.commands.clear();
        }
        let location = Location::Worker(worker_id);
        inner.retire_where(|e| e.location == location && e.current_run.is_none());
    }

    /// The worker whose engine holds `run_id`, if a worker's does.
    pub fn run_worker(&self, run_id: i64) -> Option<i64> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .engines
            .values()
            .find_map(|e| match (e.current_run, e.location) {
                (Some(r), Location::Worker(w)) if r == run_id => Some(w),
                _ => None,
            })
    }

    /// The engine holding `run_id`: its location and processor slot.
    pub fn run_placement(&self, run_id: i64) -> Option<(Location, usize)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .engines
            .values()
            .find(|e| e.current_run == Some(run_id))
            .map(|e| (e.location, e.slot))
    }

    /// Per worker: (id, name, state, processors, running, idle or starting).
    pub fn workers_snapshot(&self) -> Vec<(i64, String, String, usize, usize, usize)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<_> = inner
            .workers
            .iter()
            .map(|(id, s)| {
                let location = Location::Worker(*id);
                let mine = inner.engines.values().filter(|e| e.location == location);
                let running = mine.clone().filter(|e| e.current_run.is_some()).count();
                let idle = mine.filter(|e| e.current_run.is_none()).count();
                (
                    *id,
                    s.name.clone(),
                    s.state.clone(),
                    s.processors,
                    running,
                    idle,
                )
            })
            .collect();
        out.sort_by(|a, b| a.1.cmp(&b.1));
        out
    }

    /// One worker's engines, by slot: what its status page lists under Now.
    pub fn worker_engines(&self, worker_id: i64) -> Vec<EngineView> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let location = Location::Worker(worker_id);
        let host = inner
            .workers
            .get(&worker_id)
            .map(|slot| slot.name.clone())
            .unwrap_or_else(|| format!("worker {worker_id}"));
        let mut engines: Vec<EngineView> = inner
            .engines
            .values()
            .filter(|e| e.location == location && (!e.exit_requested || e.is_busy()))
            .map(|e| EngineView {
                host: host.clone(),
                slot: e.slot,
                id: e.id.clone(),
                status: e.status(),
                module: e.key.module.clone(),
                run_id: e.current_run,
                since_secs: e.run_since.unwrap_or(e.spawned_at).elapsed().as_secs(),
                running_tasks: Vec::new(),
            })
            .collect();
        engines.sort_by(|a, b| a.slot.cmp(&b.slot).then_with(|| a.id.cmp(&b.id)));
        engines
    }

    /// The worker name for an id the supervisor knows.
    pub fn worker_name(&self, worker_id: i64) -> Option<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.workers.get(&worker_id).map(|s| s.name.clone())
    }

    pub fn enqueue(&self, mut item: QueuedRun) {
        item.key = self.scoped(item.key);
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.push(item);
        drop(inner);
        self.notify.notify_waiters();
    }

    /// Queue many runs at once (backfills), notifying waiters once.
    pub fn enqueue_many(&self, items: Vec<QueuedRun>) {
        let items: Vec<QueuedRun> = items
            .into_iter()
            .map(|mut item| {
                item.key = self.scoped(item.key);
                item
            })
            .collect();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // The held runs once, not a scan of the engines per item.
        let held: std::collections::HashSet<i64> = inner
            .handoff
            .keys()
            .copied()
            .chain(inner.engines.values().filter_map(|e| e.current_run))
            .collect();
        for item in items {
            if !held.contains(&item.run_id) {
                inner.push_unheld(item);
            }
        }
        drop(inner);
        self.notify.notify_waiters();
    }

    /// Convenience for callers that only know the run and key.
    pub fn enqueue_job(&self, key: EngineKey, payload: serde_json::Value) {
        let key = self.scoped(key);
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.jobs.push_back(QueuedJob { key, payload });
        drop(inner);
        self.notify.notify_waiters();
    }

    // ---- resources ----------------------------------------------------------

    pub fn set_total(&self, name: &str, total: f64) {
        let mut r = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        r.insert_total(name, total);
    }

    pub fn set_totals(&self, totals: &HashMap<String, f64>) {
        let mut r = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        for (k, v) in totals {
            r.insert_total(k, *v);
        }
        drop(r);
        self.notify.notify_waiters();
    }

    pub fn available(&self, name: &str, amount: f64) -> bool {
        let r = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        r.free(name) + 1e-9 >= amount
    }

    /// Try to lease task-level resources for a run. Returns the lease id or the blocking name.
    pub fn try_acquire(
        &self,
        run_id: i64,
        needs: &[(String, f64)],
    ) -> std::result::Result<u64, String> {
        let mut r = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(blocking) = r.can_acquire(needs) {
            return Err(blocking.to_string());
        }
        Ok(r.acquire(run_id, needs))
    }

    pub fn release_lease(&self, run_id: i64, lease: u64) {
        let mut r = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        r.release_lease(run_id, lease);
        drop(r);
        self.notify.notify_waiters();
    }

    /// Every resource as a typed row: name, declared total, usage, and the
    /// declared pattern that matched, if any.
    ///
    /// For callers that want the *values* — the metrics renderer, which was
    /// building a `serde_json::Value` object and then reading each total back out
    /// of it by string key. That read-back ended in `unwrap_or(0.0)`, so a
    /// renamed or missing field reported a resource total of zero, which looks
    /// exactly like an idle resource.
    ///
    /// `pattern` is owned rather than borrowed because the row outlives the lock:
    /// `pattern_for` returns a `&str` from the guarded map.
    pub fn resource_rows(&self) -> Vec<ResourceRow> {
        let r = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        let mut names: Vec<&String> = r.totals.keys().chain(r.used.keys()).collect();
        names.sort();
        names.dedup();
        names
            .into_iter()
            .map(|n| ResourceRow {
                name: n.clone(),
                total: r.total(n),
                used: r.used.get(n).copied().unwrap_or(0.0),
                pattern: r.pattern_for(n).map(|p| p.to_string()),
            })
            .collect()
    }

    /// The same rows, as a JSON object keyed by resource name.
    ///
    /// For the three callers whose response *is* JSON — the settings endpoint and
    /// the two MCP resource tools. Built from [`Self::resource_rows`] rather than
    /// written out again, so the JSON endpoint cannot drift from the values the
    /// metrics report.
    pub fn resources_snapshot(&self) -> serde_json::Value {
        // Keyed by name, as before, with the entry serialised from the row so the
        // field names cannot drift from the ones the metrics read. A row is a
        // `f64`/`Option<String>` struct and always serialises, so this cannot fail.
        serde_json::Value::Object(
            self.resource_rows()
                .into_iter()
                .map(|r| {
                    let name = r.name.clone();
                    // `name` is `serde(skip)`, so the entry is {total, used} plus
                    // `pattern` when set -- exactly the shape the hand-built
                    // `json!` produced.
                    (
                        name,
                        serde_json::to_value(&r).unwrap_or(serde_json::Value::Null),
                    )
                })
                .collect(),
        )
    }

    /// Whether a total is declared for `name`, explicitly or by pattern.
    pub fn resource_declared(&self, name: &str) -> bool {
        self.resources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_declared(name)
    }

    pub fn resource_totals(&self) -> HashMap<String, f64> {
        self.resources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .totals
            .clone()
    }

    /// Record a failure of a flow and return how many fell inside the window.
    pub fn record_failure(&self, flow_id: i64, now: i64, window_micros: i64) -> usize {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let list = inner.failures.entry(flow_id).or_default();
        list.push(now);
        list.retain(|t| now - *t <= window_micros);
        list.len()
    }

    pub fn clear_failures(&self, flow_id: i64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.failures.remove(&flow_id);
    }

    pub fn forget_engine(&self, engine_id: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let _ = inner.retire(engine_id);
    }

    /// Forget the engine with `pid`, as after a cancel killed it. Its process
    /// is retired, so it is still reaped.
    pub fn forget_pid(&self, pid: u32) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.retire_where(|e| e.pid == Some(pid));
    }

    /// Runs queued and waiting for a resource that were not yet marked.
    ///
    /// Lock ordering invariant: `inner` is always acquired before `resources`.
    /// No code path may acquire `resources` then `inner` — that would deadlock.
    pub fn take_waiting_marks(&self) -> Vec<(i64, String)> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let resources = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        let now = cereyan_core::now_micros();
        let processors_full = inner.processors_busy() >= self.max_engines();
        // No warm-engine room and no idle engine that could be asked to make it.
        let warm_full = inner.warm_in_use() >= self.warm_engines()
            && inner
                .engines
                .values()
                .all(|e| e.is_busy() || e.exit_requested);
        // Collect modifications first to avoid borrow conflict (iterating inner.queue
        // while mutating inner.waiting_marked).
        let idle_keys = inner.idle_engine_keys();
        let mut marks: Vec<(i64, String)> = Vec::new();
        for q in inner.queue.values() {
            if q.not_before.map(|t| t > now).unwrap_or(false) {
                continue;
            }
            let reason: Option<&str> = match resources.can_acquire(&q.needs) {
                Some(name) => Some(name),
                None if q.holds_processor && processors_full => Some(NO_FREE_PROCESSOR),
                None if warm_full && !idle_keys.contains(&q.key) => Some(NO_WARM_ENGINE),
                None => None,
            };
            if let Some(reason) = reason {
                // Only a run whose reason changed is copied out; one already
                // marked with the same reason costs a comparison.
                if inner.waiting_marked.get(&q.run_id).map(String::as_str) != Some(reason) {
                    marks.push((q.run_id, reason.to_string()));
                }
            }
        }
        for (run_id, reason) in &marks {
            inner.waiting_marked.insert(*run_id, reason.clone());
            out.push((*run_id, reason.clone()));
        }
        out
    }

    /// Remove a queued run (cancel before pickup). Returns whether it was queued.
    pub fn dequeue(&self, run_id: i64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.waiting_marked.remove(&run_id);
        inner.remove(run_id).is_some()
    }

    pub fn dequeue_many(&self, run_ids: &[i64]) {
        let set: std::collections::HashSet<i64> = run_ids.iter().copied().collect();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for id in &set {
            inner.remove(*id);
            inner.waiting_marked.remove(id);
        }
    }

    pub fn queued(&self, run_id: i64) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .positions
            .contains_key(&run_id)
    }

    /// Track an engine that a previous server started. `holds_processor`
    /// comes from the run's flow, so a run that holds none keeps not counting.
    pub fn adopt(&self, run: &Run, key: EngineKey, holds_processor: bool, needs: &[(String, f64)]) {
        let key = self.scoped(key);
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // Lock order: `inner`, then `resources`. Taken unconditionally, like a
        // lease already granted: the run is executing whatever the totals say.
        if !needs.is_empty() {
            self.resources
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .acquire(run.id, needs);
        }
        let id = run
            .engine_id
            .clone()
            .unwrap_or_else(|| format!("adopted-{}", run.engine_pid.unwrap_or(0)));
        let mut engine = Engine::new(
            id.clone(),
            key,
            run.engine_pid.map(|p| p as u32),
            None,
            true,
        );
        engine.module_mtime = None;
        engine.current_run = Some(run.id);
        engine.run_since = Some(Instant::now());
        engine.polled = true;
        engine.holds_processor = holds_processor;
        engine.location = Location::of_engine(&id);
        engine.slot = run
            .processor
            .map(|p| p.max(1) as usize)
            .unwrap_or_else(|| inner.free_slot(engine.location));
        inner.engines.insert(id, engine);
    }

    /// Spawn engines so that every queued run has an engine that can take it,
    /// within `max_engines`. When the pool is full, the module first in line
    /// that cannot get a processor may have one idle engine of another module
    /// asked to exit.
    pub fn ensure_capacity(&self, _state: &AppState) {
        let (mut demand, preferred) = self.collect_demand();
        // Collect spawn requests under the lock, then spawn outside it.
        // Engines queued by the post-spawn re-check, and the handles they
        // produce. Both are filled and drained with `inner` released.
        let mut respawn_requests: Vec<(String, EngineKey)> = Vec::new();
        let (spawn_requests, spill_requests) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            self.plan_capacity(&mut inner, &mut demand)
        };
        // Spawn processes outside the lock so other threads can enqueue/dequeue.
        let spawn_keys: Vec<EngineKey> = spawn_requests.iter().map(|(_, k)| k.clone()).collect();
        let spawned = self.spawn_all(spawn_requests);
        // Re-acquire the lock to insert engine records and handle spill-over.
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.finish_starting(&spawn_keys);
            Self::register_engines(&mut inner, spawned);
            for (key, to_spawn, remote_flows) in spill_requests {
                Self::spill_over(&mut inner, &key, to_spawn, &remote_flows);
            }
            // Replays reserved for the worker that ran them before.
            for (key, worker_id) in preferred {
                Self::spawn_on(&mut inner, &key, worker_id);
            }
            // Re-check demand after spawning: other threads may have enqueued
            // more runs while we were spawning. Only spawn more if there is
            // still unmet demand and we haven't hit the engine cap.
            for d in demand.iter() {
                let key = &d.key;
                let k = inner.key_engines(key);
                let still_needed = d
                    .wanted_engines(self.max_engines(), k)
                    .saturating_sub(k.have);
                if still_needed > 0
                    && inner.warm_in_use() < self.warm_engines()
                    && !self.spawn_backoff.blocked()
                {
                    // Queue one more engine for this key; it is created after
                    // the lock is released, like the first round.
                    inner.request_spawn(key, &mut respawn_requests);
                }
            }
        }
        // The re-check found demand that appeared while we were spawning. Fork
        // and exec with the lock released, exactly as the first round does:
        // `spawn` starts a Python interpreter, and holding `inner` across that
        // blocks every other supervisor operation.
        let respawn_keys: Vec<EngineKey> =
            respawn_requests.iter().map(|(_, k)| k.clone()).collect();
        let respawned = self.spawn_all(respawn_requests);
        if !respawn_keys.is_empty() {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.finish_starting(&respawn_keys);
            Self::register_engines(&mut inner, respawned);
        }
        self.notify.notify_waiters();
    }

    /// Queued runs that could start now or soon, per module, in line order:
    /// a module comes where its earliest such run stands. The same order
    /// `take_work` uses when an engine decides whether to give up its slot.
    /// Also returns replays reserved for a worker.
    fn collect_demand(&self) -> (Vec<Demand>, Vec<(EngineKey, i64)>) {
        // Lock ordering invariant: `inner` before `resources` when both are needed.
        let mut demand: Vec<Demand> = Vec::new();
        let mut index: HashMap<EngineKey, usize> = HashMap::new();
        let mut preferred: Vec<(EngineKey, i64)> = Vec::new();
        let now = cereyan_core::now_micros();
        let horizon = now + DEMAND_HORIZON_SECS * 1_000_000;
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let resources = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        // What runs earlier in line would take: a run counts as demand only if
        // its resources still have room after those, so three queued runs of a
        // one-at-a-time flow ask for one engine, not three.
        let mut claimed: HashMap<&str, f64> = HashMap::new();
        for q in inner.queue.values() {
            if q.not_before.map(|t| t > horizon).unwrap_or(false) {
                continue;
            }
            if !q.needs.is_empty() {
                let fits = q.needs.iter().all(|(n, a)| {
                    resources.free(n) - claimed.get(n.as_str()).copied().unwrap_or(0.0) + 1e-9 >= *a
                });
                if !fits {
                    continue;
                }
                for (n, a) in &q.needs {
                    *claimed.entry(n.as_str()).or_insert(0.0) += a;
                }
            }
            if let Some(w) = q.prefer_worker.filter(|_| q.prefer_until > now) {
                preferred.push((q.key.clone(), w));
                continue;
            }
            // Look up before inserting: the common case is a key already seen,
            // and that must not clone it.
            let i = match index.get(&q.key) {
                Some(i) => *i,
                None => {
                    index.insert(q.key.clone(), demand.len());
                    demand.push(Demand::new(q.key.clone()));
                    demand.len() - 1
                }
            };
            demand[i].pending += 1;
            if !q.holds_processor {
                demand[i].pending_free += 1;
            }
            if q.remote_ok {
                demand[i].remote_flows.push(q.flow_id);
            }
        }
        (demand, preferred)
    }

    /// Decide, under `inner`, which engines to start and what spills over to
    /// workers. Jobs are added to `demand` after the queued runs. At most one
    /// engine is asked to exit per pass, for the first module in line that
    /// finds the pool full, and the processor it frees goes to that module.
    fn plan_capacity(
        &self,
        inner: &mut Inner,
        demand: &mut Vec<Demand>,
    ) -> (Vec<SpawnRequest>, Vec<SpillRequest>) {
        for j in &inner.jobs {
            match demand.iter_mut().find(|d| d.key == j.key) {
                Some(d) => d.pending += 1,
                None => {
                    let mut d = Demand::new(j.key.clone());
                    d.pending = 1;
                    demand.push(d);
                }
            }
        }
        let mut spawn_requests: Vec<SpawnRequest> = Vec::new();
        let mut spill_requests: Vec<SpillRequest> = Vec::new();
        // While starting engines keeps failing, start none and evict none: an
        // eviction would free a processor nothing can fill.
        let backed_off = self.spawn_backoff.blocked();
        let processors = self.max_engines();
        let warm = self.warm_engines();
        // Engines still wanted per module, in line order.
        let mut need: Vec<usize> = demand
            .iter()
            .map(|d| {
                let k = inner.key_engines(&d.key);
                d.wanted_engines(processors, k).saturating_sub(k.have)
            })
            .collect();
        if !backed_off {
            // First a warm engine for every module that has none, in line
            // order. When warm engines are all in use, the first such module
            // may have one idle engine asked to exit (at most one per pass),
            // and takes the slot it frees.
            let mut evicted = false;
            for (d, n) in demand.iter().zip(need.iter_mut()) {
                if *n == 0 || inner.key_engines(&d.key).have > 0 {
                    continue;
                }
                if inner.warm_in_use() >= warm {
                    if evicted {
                        continue;
                    }
                    evicted = true;
                    let Some(victim) = inner.eviction_victim(&d.key) else {
                        continue;
                    };
                    if let Some(v) = inner.engines.get_mut(&victim) {
                        v.request_exit(ExitReason::Evicted);
                    }
                }
                inner.request_spawn(&d.key, &mut spawn_requests);
                *n -= 1;
            }
            // Then more engines for modules with several runs that can
            // execute at once, while warm engines have room. Never by eviction:
            // that would trade another module's only engine for a second one.
            for (d, n) in demand.iter().zip(need.iter_mut()) {
                while *n > 0 && inner.warm_in_use() < warm {
                    inner.request_spawn(&d.key, &mut spawn_requests);
                    *n -= 1;
                }
            }
        }
        // What the server's processors cannot take now spills over to workers:
        // in line order, each module's runs that hold a processor take the
        // local processors still free, and the rest are offered to workers.
        // Warm engines do not decide this: an idle local engine waiting for a
        // processor is no reason to keep a run from an idle worker. While
        // local starts are failing, every such run is offered.
        let mut free_left = if backed_off {
            0
        } else {
            processors.saturating_sub(inner.processors_busy())
        };
        for d in demand.iter() {
            let held = d.pending - d.pending_free;
            let local = held.min(free_left);
            free_left -= local;
            let spill = held - local;
            if spill > 0 && !d.remote_flows.is_empty() {
                spill_requests.push((d.key.clone(), spill, d.remote_flows.clone()));
            }
        }
        (spawn_requests, spill_requests)
    }

    /// Create every requested engine with `inner` released, returning the
    /// handles for registration. Forking a Python interpreter takes
    /// milliseconds; doing it under the lock would stall every other
    /// supervisor operation, so callers must invoke this outside their lock
    /// scope.
    fn spawn_all(
        &self,
        requests: Vec<(String, EngineKey)>,
    ) -> Vec<(String, EngineKey, std::process::Child)> {
        let mut spawned = Vec::with_capacity(requests.len());
        for (id, key) in requests {
            match self.spawn(&id, &key) {
                Ok(child) => {
                    self.counters.spawned.fetch_add(1, Ordering::Relaxed);
                    self.spawn_backoff.succeeded();
                    spawned.push((id, key, child));
                }
                Err(e) => {
                    // The next start in this batch would fail the same way
                    // (typically EAGAIN at the process limit): stop, and wait
                    // longer after each consecutive failure.
                    self.counters.spawn_failed.fetch_add(1, Ordering::Relaxed);
                    let wait = self.spawn_backoff.failed();
                    eprintln!(
                        "cereyan: failed to start engine: {e}; retrying in {}s ({} consecutive failures)",
                        wait.as_secs(),
                        self.spawn_backoff.consecutive_failures()
                    );
                    break;
                }
            }
        }
        spawned
    }

    /// Record freshly started engines. The caller holds `inner`.
    fn register_engines(inner: &mut Inner, spawned: Vec<(String, EngineKey, std::process::Child)>) {
        for (id, key, child) in spawned {
            let pid = Some(child.id());
            let mut engine = Engine::new(id.clone(), key.clone(), pid, Some(child), false);
            engine.slot = inner.free_slot(Location::Local);
            inner.engines.insert(id, engine);
        }
    }

    /// Make sure `worker_id` has an engine for `key` idle or starting, asking it
    /// to start one when it has a free processor.
    fn spawn_on(inner: &mut Inner, key: &EngineKey, worker_id: i64) {
        let location = Location::Worker(worker_id);
        let ready = inner.engines.values().any(|e| {
            e.location == location
                && e.key.same_code(key)
                && e.current_run.is_none()
                && !e.exit_requested
        });
        let busy = inner.occupying_at(location);
        let Some(slot) = inner.workers.get(&worker_id) else {
            return;
        };
        if ready
            || slot.state != "online"
            || slot.broken.contains(&key.module)
            || busy >= slot.processors
        {
            return;
        }
        let slot_no = inner.free_slot(location);
        let slot = inner.workers.get_mut(&worker_id).expect("checked above");
        slot.next_engine += 1;
        let engine_id = format!("w{worker_id}-{}", slot.next_engine);
        slot.commands.push(json!({
            "cmd": "spawn", "engine_id": engine_id, "module": key.module,
            "isolated": key.isolated, "nice": key.nice,
        }));
        let mut engine = Engine::new(engine_id.clone(), key.clone(), None, None, false);
        engine.module_mtime = None;
        engine.location = location;
        engine.slot = slot_no;
        inner.engines.insert(engine_id, engine);
    }

    /// The id of the worker named `name`, when the supervisor knows it.
    pub fn worker_id(&self, name: &str) -> Option<i64> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .workers
            .iter()
            .find(|(_, s)| s.name == name)
            .map(|(id, _)| *id)
    }

    /// Ask workers to start engines for `wanted` runs of `key`. Idle engines a
    /// worker already has for the code count first; then the eligible worker
    /// with the most free processors is asked, one engine at a time.
    fn spill_over(inner: &mut Inner, key: &EngineKey, wanted: usize, flows: &[i64]) {
        let eligible_for = |slot: &WorkerSlot| {
            slot.state == "online"
                && !slot.broken.contains(&key.module)
                && flows.iter().any(|f| slot.eligible.contains(f))
        };
        let idle_remote = inner
            .engines
            .values()
            .filter(|e| {
                matches!(e.location, Location::Worker(w)
                    if inner.workers.get(&w).is_some_and(eligible_for))
                    && e.key.same_code(key)
                    && !e.exit_requested
                    && e.current_run.is_none()
            })
            .count();
        let mut wanted = wanted.saturating_sub(idle_remote);
        while wanted > 0 {
            let choice = inner
                .workers
                .iter()
                .filter(|(_, slot)| eligible_for(slot))
                .map(|(id, slot)| {
                    let busy = inner.occupying_at(Location::Worker(*id));
                    (*id, slot.processors.saturating_sub(busy))
                })
                .filter(|(_, free)| *free > 0)
                .max_by_key(|(id, free)| (*free, -*id));
            let Some((worker_id, _)) = choice else { break };
            let location = Location::Worker(worker_id);
            let slot_no = inner.free_slot(location);
            let slot = inner.workers.get_mut(&worker_id).expect("chosen above");
            slot.next_engine += 1;
            let engine_id = format!("w{worker_id}-{}", slot.next_engine);
            slot.commands.push(json!({
                "cmd": "spawn", "engine_id": engine_id, "module": key.module,
                "isolated": key.isolated, "nice": key.nice,
            }));
            let mut engine = Engine::new(engine_id.clone(), key.clone(), None, None, false);
            engine.module_mtime = None;
            engine.location = location;
            engine.slot = slot_no;
            inner.engines.insert(engine_id, engine);
            wanted -= 1;
        }
    }

    /// Spill-over alone, for tests: what `ensure_capacity` asks of workers
    /// when no local engine can be started.
    #[cfg(test)]
    fn spill_for_test(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut wanted: HashMap<EngineKey, Vec<i64>> = HashMap::new();
        for q in inner.queue.values().filter(|q| q.remote_ok) {
            wanted.entry(q.key.clone()).or_default().push(q.flow_id);
        }
        for (key, flows) in wanted {
            let n = flows.len();
            Self::spill_over(&mut inner, &key, n, &flows);
        }
    }

    fn spawn(&self, id: &str, key: &EngineKey) -> std::io::Result<Child> {
        let mut cmd = Command::new(&self.python);
        cmd.args([
            "-m",
            "cereyan.engine",
            "--engine-id",
            id,
            "--source-dir",
            &key.source_dir,
            "--module",
            &key.module,
        ]);
        if key.isolated {
            cmd.arg("--once");
        }
        if key.nice > 0 {
            cmd.args(["--nice", &key.nice.to_string()]);
        }
        if let Some(token) = &self.token {
            cmd.env("CEREYAN_TOKEN", token);
        }
        cmd.env("CEREYAN_HOME", &self.home)
            .env("CEREYAN_ENGINE_ID", id)
            .env("PYTHONUNBUFFERED", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            // Own process group: the engine survives the server and is not
            // hit by a terminal Ctrl-C aimed at the server.
            cmd.process_group(0);
        }
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            // The same intent on Windows, where a console control event otherwise
            // reaches every process sharing the server's group — including the
            // engine executing a run, which Restart adoption needs to outlive it.
            const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
            cmd.creation_flags(CREATE_NEW_PROCESS_GROUP);
        }
        cmd.spawn()
    }

    /// Work for an engine a worker started: the first run in line it may take.
    /// A remote engine takes a run only when the flow allows remote execution
    /// and the worker's code for it matches the server's. It never takes jobs
    /// (hooks, backfill prefilters: they run on the server), and it never
    /// gives up its slot for another module, since its worker has its own.
    fn take_remote_work(
        &self,
        inner: &mut Inner,
        engine_id: &str,
        pid: u32,
        key: &EngineKey,
        worker_id: i64,
    ) -> WorkDecision {
        let max_runs = self.engine_max_runs;
        let location = Location::Worker(worker_id);
        let occupying = inner.occupying_at(location);
        let Some(worker) = inner.workers.get(&worker_id) else {
            // A server that restarted learns the worker again on its next heartbeat.
            return WorkDecision::Wait;
        };
        let (processors, state) = (worker.processors, worker.state.clone());
        let engine = inner.engines.get_mut(engine_id).expect("tracked above");
        engine.last_seen = Instant::now();
        engine.pid = Some(pid);
        engine.polled = true;
        let returned = engine.current_run.take();
        if returned.is_some() || std::mem::take(&mut engine.finishing) {
            engine.idle_since = Instant::now();
        }
        if let Some(run_id) = returned {
            self.note_returned(run_id, engine_id);
        }
        engine.run_since = None;
        engine.drained_at = None;
        let reason = if engine.exit_requested {
            Some(engine.exit_reason.unwrap_or(ExitReason::Evicted))
        } else if engine.runs_done >= max_runs {
            Some(ExitReason::MaxRuns)
        } else if state != "online" {
            Some(ExitReason::WorkerOffline)
        } else if occupying > processors && engine.adopted {
            Some(ExitReason::OverCapacity)
        } else {
            None
        };
        if let Some(reason) = reason {
            return self.exit_engine(inner, engine_id, reason);
        }
        let eligible = &inner.workers[&worker_id].eligible;
        let broken = &inner.workers[&worker_id].broken;
        let now = cereyan_core::now_micros();
        let mut resources = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        let mut blocked_ahead: Vec<i64> = Vec::new();
        let mut take: Option<QKey> = None;
        for (k, q) in inner.queue.iter() {
            if q.not_before.map(|t| t > now).unwrap_or(false)
                || !q.remote_ok
                || !eligible.contains(&q.flow_id)
                || !q.key.same_code(key)
                || broken.contains(&q.key.module)
                || q.reserved_elsewhere(Location::Worker(worker_id), now)
            {
                continue;
            }
            if resources.can_acquire(&q.needs).is_some() {
                blocked_ahead.push(q.run_id);
                continue;
            }
            take = Some(*k);
            break;
        }
        let Some(k) = take else {
            return WorkDecision::Wait;
        };
        let item = inner.queue.remove(&k).expect("key exists");
        inner.positions.remove(&item.run_id);
        inner.overtaken.remove(&item.run_id);
        for id in blocked_ahead {
            *inner.overtaken.entry(id).or_insert(0) += 1;
        }
        resources.acquire(item.run_id, &item.needs);
        inner.waiting_marked.remove(&item.run_id);
        if let Some(engine) = inner.engines.get_mut(engine_id) {
            engine.current_run = Some(item.run_id);
            engine.run_since = Some(Instant::now());
        }
        let run_id = item.run_id;
        inner.handoff.insert(run_id, item);
        WorkDecision::Run(run_id)
    }

    /// Give an engine its next run, or tell it to exit. Returns Ok(None)
    /// when nothing is queued for its key.
    pub fn take_work(
        &self,
        engine_id: &str,
        pid: u32,
        key: &EngineKey,
        server_url: &str,
    ) -> WorkDecision {
        let location = Location::of_engine(engine_id);
        // Read before taking `inner`: a filesystem stat must not hold up every
        // other engine poll and enqueue, least of all on a network mount.
        let mtime = if location == Location::Local {
            self.module_mtime(key)
        } else {
            None
        };
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let inner = &mut *guard;
        let known = inner.engines.contains_key(engine_id);
        if !known && location == Location::Local {
            // One of ours that was told to exit and asked again: the exit never
            // reached it (a dropped response), so it is still running. Take its
            // process back from `retiring`, or the grace period would kill it
            // in the middle of whatever it takes next.
            if let Some(i) = inner.retiring.iter().position(|r| r.id == engine_id) {
                let r = inner.retiring.swap_remove(i);
                let mut engine = Engine::new(
                    engine_id.to_string(),
                    key.clone(),
                    Some(pid),
                    Some(r.child),
                    false,
                );
                engine.polled = true;
                engine.slot = inner.free_slot(location);
                inner.engines.insert(engine_id.to_string(), engine);
            }
        }
        let known = inner.engines.contains_key(engine_id);
        if !known {
            // An engine we did not spawn (previous server) or one that
            // reconnected after a restart: track it.
            let mut engine = Engine::new(engine_id.to_string(), key.clone(), Some(pid), None, true);
            engine.location = location;
            engine.slot = inner.free_slot(location);
            inner.engines.insert(engine_id.to_string(), engine);
        }
        if let Location::Worker(worker_id) = location {
            return self.take_remote_work(inner, engine_id, pid, key, worker_id);
        }
        let max_runs = self.engine_max_runs;
        let warm_engines = self.warm_engines();
        let over_capacity = inner.warm_in_use() > warm_engines;
        let engine = inner.engines.get_mut(engine_id).expect("just inserted");
        engine.last_seen = Instant::now();
        engine.pid = Some(pid);
        engine.polled = true;
        // Asking again means a run or job it had is over.
        let returned = engine.current_run.take();
        let was_busy = returned.is_some()
            || std::mem::take(&mut engine.on_job)
            || std::mem::take(&mut engine.finishing);
        if was_busy {
            engine.idle_since = Instant::now();
            // This poll is what frees its processor: engines parked waiting
            // for one were last woken when the run ended, before it was free.
            self.notify.notify_waiters();
        }
        engine.holds_processor = true;
        if let Some(run_id) = returned {
            self.note_returned(run_id, engine_id);
        }
        engine.run_since = None;
        engine.drained_at = None;
        // A project engine's key names no file, so its baseline is a time:
        // its first poll. It imports each module at that module's first run,
        // which comes later, so only a module written after that moment can
        // differ from what it imported. Comparing against the newest mtime
        // seen instead would retire it whenever a module older than that but
        // newer than the others ran for the first time.
        let project = key.is_project() && location == Location::Local;
        if project && engine.module_mtime.is_none() {
            engine.module_mtime = Some(SystemTime::now());
        }
        let stale = match (engine.module_mtime, mtime) {
            (Some(a), Some(b)) if project => b > a,
            (Some(a), Some(b)) => a != b,
            _ => false,
        };
        // Checked in this order, so each exit has exactly one reason.
        let reason = if engine.exit_requested {
            Some(engine.exit_reason.unwrap_or(ExitReason::Evicted))
        } else if engine.runs_done >= max_runs {
            Some(ExitReason::MaxRuns)
        } else if stale {
            Some(ExitReason::StaleModule)
        } else if over_capacity && engine.adopted {
            Some(ExitReason::OverCapacity)
        } else {
            None
        };
        // An engine that has not completed a run yet paid for its start and
        // import; it serves a run of its own before it gives up its processor.
        let fresh = engine.runs_done == 0;
        if let Some(reason) = reason {
            return self.exit_engine(inner, engine_id, reason);
        }
        let _ = server_url;
        // Processors free for runs that hold one. This engine is idle now, so
        // it is not among the busy ones.
        let mut free = self.max_engines().saturating_sub(inner.processors_busy());
        // A job holds a processor: it waits for one like a run does.
        if free > 0 {
            if let Some(pos) = inner.jobs.iter().position(|j| &j.key == key) {
                let job = inner.jobs.remove(pos).expect("position exists");
                if let Some(engine) = inner.engines.get_mut(engine_id) {
                    engine.on_job = true;
                }
                return WorkDecision::Job(job.payload);
            }
        }
        // The first run in line that can start goes to a free engine, whatever
        // its module. When it is another module's and nothing can serve it (no
        // idle engine of that module, no warm-engine room to start one), this
        // engine exits to make that room rather than take a later run of its
        // own, unless it is fresh: then it takes the first run of its own
        // module and yields only when it has none.
        //
        // Processors are given out in the same order: an earlier run that an
        // idle engine of another module will take claims a free processor, and
        // this engine takes its own run only if one is left (or its run holds
        // none). Otherwise it waits, warm, for the next one.
        let now = cereyan_core::now_micros();
        let mut resources = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        let mut blocked_ahead: Vec<i64> = Vec::new();
        let mut take: Option<QKey> = None;
        let mut room = inner.warm_in_use() < warm_engines;
        let mut served_keys: std::collections::HashSet<&EngineKey> =
            std::collections::HashSet::new();
        let idle_keys = inner.idle_engine_keys();
        // Set when a run ahead needs this processor: the engine yields unless
        // it is fresh and finds a run of its own further down the line.
        let mut must_yield = false;
        for (k, q) in inner.queue.iter() {
            if q.not_before.map(|t| t > now).unwrap_or(false)
                || q.reserved_elsewhere(Location::Local, now)
            {
                continue;
            }
            if resources.can_acquire(&q.needs).is_some() {
                blocked_ahead.push(q.run_id);
                continue;
            }
            if &q.key == key {
                if !q.holds_processor || free > 0 {
                    take = Some(*k);
                }
                break;
            }
            if must_yield || served_keys.contains(&q.key) {
                continue;
            }
            let idle_other = inner.has_idle_other(&idle_keys, &q.key, engine_id);
            if idle_other {
                served_keys.insert(&q.key);
                if q.holds_processor {
                    free = free.saturating_sub(1);
                }
                continue;
            }
            if room {
                // An engine for it can start; count it against the room.
                room = false;
                served_keys.insert(&q.key);
                continue;
            }
            if inner.key_engines(&q.key).have > 0 {
                // Its module has an engine, busy for now: that engine takes it
                // in turn. Stopping this one would only start a second copy.
                served_keys.insert(&q.key);
                continue;
            }
            // Warm engines all in use and that run's module has none: give up
            // this slot.
            must_yield = true;
            if !fresh {
                break;
            }
        }
        if must_yield && take.is_none() {
            drop(resources);
            return self.exit_engine(inner, engine_id, ExitReason::Yielded);
        }
        let Some(k) = take else {
            return WorkDecision::Wait;
        };
        let item = inner.queue.remove(&k).expect("key exists");
        inner.positions.remove(&item.run_id);
        inner.overtaken.remove(&item.run_id);
        for id in blocked_ahead {
            *inner.overtaken.entry(id).or_insert(0) += 1;
        }
        resources.acquire(item.run_id, &item.needs);
        inner.waiting_marked.remove(&item.run_id);
        if let Some(engine) = inner.engines.get_mut(engine_id) {
            engine.current_run = Some(item.run_id);
            engine.run_since = Some(Instant::now());
            engine.holds_processor = item.holds_processor;
        }
        let run_id = item.run_id;
        inner.handoff.insert(run_id, item);
        WorkDecision::Run(run_id)
    }

    /// The work item for a taken run reached its engine: nothing to undo.
    pub fn handoff_done(&self, run_id: i64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.handoff.remove(&run_id);
    }

    /// Undo `take_work` for a run whose work item never reached its engine:
    /// free the engine and the resources and put the run back in line.
    /// Returns whether the run was requeued.
    pub fn abort_handoff(&self, run_id: i64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(item) = inner.handoff.remove(&run_id) else {
            return false;
        };
        for e in inner.engines.values_mut() {
            if e.current_run == Some(run_id) {
                e.current_run = None;
                e.run_since = None;
                e.idle_since = Instant::now();
                e.holds_processor = true;
            }
        }
        inner.push(item);
        drop(inner);
        self.resources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_all(run_id);
        self.notify.notify_waiters();
        true
    }

    pub fn run_finished(&self, run_id: i64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.handoff.remove(&run_id);
        // Ended by its own engine: that engine is past the body and idle now.
        let by_engine = inner.engine_ending.remove(&run_id);
        for e in inner.engines.values_mut() {
            if e.current_run == Some(run_id) {
                e.current_run = None;
                e.runs_done += 1;
                e.idle_since = Instant::now();
                // Otherwise the server's books say the run is over while the
                // engine may still be executing it: it is busy, and holds its
                // processor, until it asks for work again.
                e.finishing = !by_engine;
                if by_engine {
                    e.holds_processor = true;
                }
                e.last_run = Some(run_id);
                if e.key.isolated {
                    e.request_exit(ExitReason::MaxRuns);
                }
            }
        }
        inner.remove(run_id);
        inner.waiting_marked.remove(&run_id);
        inner.relet.remove(&run_id);
        drop(inner);
        self.resources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_all(run_id);
        self.notify.notify_waiters();
    }

    /// Give the engine that holds `run_id` no more work, because it is about to
    /// be ended. It may let go of the run and ask for work before that happens,
    /// and the run it was given then would be ended in its place. Returns
    /// whether an engine holds the run.
    pub fn retire_engine_of(&self, run_id: i64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let holder = inner
            .engines
            .values_mut()
            .find(|e| e.current_run == Some(run_id));
        let held = holder.is_some();
        if let Some(e) = holder {
            e.request_exit(ExitReason::RunStopped);
        }
        held
    }

    pub fn engine_for_run(&self, run_id: i64) -> Option<(String, Option<u32>)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .engines
            .values()
            .find(|e| e.current_run == Some(run_id))
            .map(|e| (e.id.clone(), e.pid))
    }

    /// Fail every queued run of a key whose module cannot be imported and
    /// forget the engine.
    pub fn take_queued_for_key(&self, key: &EngineKey, engine_id: &str) -> Vec<i64> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let out: Vec<i64> = inner
            .queue
            .values()
            .filter(|q| &q.key == key)
            .map(|q| q.run_id)
            .collect();
        for id in &out {
            inner.remove(*id);
        }
        let _ = inner.retire(engine_id);
        out
    }

    /// The pool and the queue as the Queue page shows them: each engine with
    /// its status, and the first `limit` queued runs in dispatch order with
    /// whether each can start now. Returns (engines, in line, total queued).
    pub fn queue_snapshot(&self, limit: usize) -> (Vec<EngineView>, Vec<LineEntry>, usize) {
        // Lock ordering invariant: `inner` before `resources`.
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let resources = self.resources.lock().unwrap_or_else(|e| e.into_inner());
        let now = cereyan_core::now_micros();
        let mut engines: Vec<EngineView> = inner
            .engines
            .values()
            .filter(|e| !e.exit_requested || e.is_busy())
            .map(|e| EngineView {
                host: inner.host_name(e.location),
                slot: e.slot,
                id: e.id.clone(),
                status: e.status(),
                module: e.key.module.clone(),
                run_id: e.current_run,
                since_secs: e.run_since.unwrap_or(e.spawned_at).elapsed().as_secs(),
                running_tasks: Vec::new(),
            })
            .collect();
        engines.sort_by(|a, b| a.id.cmp(&b.id));
        let room = inner.warm_in_use() < self.warm_engines();
        let processors_full = inner.processors_busy() >= self.max_engines();
        // Built once: the per-run tests below are lookups, not scans.
        let idle_keys = inner.idle_engine_keys();
        let eligible_flows = inner.worker_eligible_flows();
        let mut line = Vec::new();
        let mut position = 0;
        for q in inner.queue.values() {
            if q.not_before.map(|t| t > now).unwrap_or(false) {
                continue;
            }
            position += 1;
            if line.len() >= limit {
                continue;
            }
            let blocked = resources.can_acquire(&q.needs);
            let engine_free = room || idle_keys.contains(&q.key);
            let reason = match &blocked {
                Some(name) if name.starts_with("flow:") => Some("max_concurrent".to_string()),
                Some(name) if name.starts_with("backfill:") => {
                    Some("backfill concurrency".to_string())
                }
                Some(name) => Some(format!("resource:{name}")),
                None if !engine_free
                    && q.remote_ok
                    && !inner.workers.is_empty()
                    && !eligible_flows.contains(&q.flow_id) =>
                {
                    Some("no processor with matching code".to_string())
                }
                // The same order as the waiting marks: a busy processor first.
                None if q.holds_processor && processors_full => Some(NO_FREE_PROCESSOR.to_string()),
                None if !engine_free => Some(NO_WARM_ENGINE.to_string()),
                None => None,
            };
            line.push(LineEntry {
                run_id: q.run_id,
                module: q.key.module.clone(),
                priority: q.priority,
                position,
                order: q.order,
                can_start: reason.is_none(),
                reason,
                overtaken_by: inner.overtaken.get(&q.run_id).copied().unwrap_or(0),
            });
        }
        (engines, line, position)
    }

    /// Queued runs not yet due before `until` (microseconds), soonest first.
    pub fn joining(&self, until: i64, limit: usize) -> Vec<(i64, i64)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = cereyan_core::now_micros();
        let mut out: Vec<(i64, i64)> = inner
            .queue
            .values()
            .filter_map(|q| {
                q.not_before
                    .filter(|t| *t > now && *t <= until)
                    .map(|t| (q.run_id, t))
            })
            .collect();
        out.sort_by_key(|(id, t)| (*t, *id));
        out.truncate(limit);
        out
    }

    /// How many engines have a run in progress.
    ///
    /// For the metrics sampler, which wants this one number every five seconds.
    /// Counting under the lock rather than filtering a serialised snapshot keeps
    /// the hold on `inner` — contended by every enqueue, poll and hand-off — down
    /// to a counter increment instead of a JSON object per engine.
    ///
    /// The predicate is `current_run.is_some()`, which is what the sampler
    /// derived from `engines_snapshot`. It is deliberately not `warm_in_use()`,
    /// which counts idle engines against the pool and answers a different
    /// question.
    pub fn engines_busy_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .engines
            .values()
            .filter(|e| e.is_busy())
            .count()
    }

    pub fn engines_snapshot(&self) -> Vec<EngineInfo> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::engine_infos(&inner)
    }

    /// Every engine as [`EngineInfo`]. The caller holds `inner`.
    fn engine_infos(inner: &Inner) -> Vec<EngineInfo> {
        let mut out: Vec<EngineInfo> = inner
            .engines
            .values()
            .map(|e| EngineInfo {
                id: e.id.clone(),
                pid: e.pid,
                module: e.key.module.clone(),
                source_dir: e.key.source_dir.clone(),
                isolated: e.key.isolated,
                nice: e.key.nice,
                runs_done: e.runs_done,
                current_run: e.current_run,
                adopted: e.adopted,
                exit_requested: e.exit_requested,
                uptime_secs: e.spawned_at.elapsed().as_secs(),
                status: if e.exit_requested && !e.is_busy() {
                    "exiting"
                } else {
                    e.status()
                },
                polled: e.polled,
                host: inner.host_name(e.location),
                slot: e.slot,
                idle_secs: (!e.is_busy()).then(|| e.idle_since.elapsed().as_secs()),
                exit_reason: e.exit_requested.then_some(e.exit_reason).flatten(),
                holds_processor: e.holds_processor,
            })
            .collect();
        out.sort_by(|a, b| (&a.host, a.slot, &a.id).cmp(&(&b.host, b.slot, &b.id)));
        out
    }

    /// The pool counters, read without any lock.
    pub fn counters_info(&self) -> PoolCountersInfo {
        let c = &self.counters;
        PoolCountersInfo {
            spawned: c.spawned.load(Ordering::Relaxed),
            spawn_failed: c.spawn_failed.load(Ordering::Relaxed),
            exited: ExitReason::ALL
                .iter()
                .map(|r| (r.as_str(), c.exited(*r)))
                .collect(),
            reaped: c.reaped.load(Ordering::Relaxed),
            killed: c.killed.load(Ordering::Relaxed),
            runs_let_go: RunsLetGo {
                requeued: c.let_go_requeued.load(Ordering::Relaxed),
                crashed: c.let_go_crashed.load(Ordering::Relaxed),
            },
        }
    }

    /// Engines, unreaped processes and counters for `GET /api/engines`, from
    /// one acquisition of `inner`.
    pub fn engines_report(&self) -> EnginesReport {
        let (engines, retiring) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let retiring = inner
                .retiring
                .iter()
                .map(|r| RetiringInfo {
                    id: r.id.clone(),
                    age_secs: r.since.elapsed().as_secs(),
                })
                .collect();
            (Self::engine_infos(&inner), retiring)
        };
        EnginesReport {
            engines,
            retiring,
            counters: self.counters_info(),
        }
    }

    /// PIDs of engines with no run in progress, for the shutdown backstop. An engine that is
    /// executing a run is deliberately left alone: `Restart adoption` requires it to outlive
    /// the server so a restarted one can adopt its run.
    pub fn idle_engine_pids(&self) -> Vec<u32> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .engines
            .values()
            .filter(|e| !e.is_busy())
            .filter_map(|e| e.pid)
            .collect()
    }

    pub fn queue_len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .queue
            .len()
    }

    /// Reap exited children and detect engines that died mid-run. Returns
    /// the runs that need a terminal state: (run_id, was_cancelling).
    fn sweep(&self) -> Vec<(i64, bool, String)> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // Retired processes are waited on with the lock released.
        let retiring = std::mem::take(&mut inner.retiring);
        let mut dead: Vec<String> = Vec::new();
        for e in inner.engines.values_mut() {
            // A worker's engine has no process here to check. One that never
            // started, or went quiet while idle, is forgotten; one holding a run
            // is left to the run's heartbeats.
            if e.location != Location::Local {
                let quiet = if e.polled {
                    e.current_run.is_none() && e.last_seen.elapsed() > REMOTE_IDLE_TIMEOUT
                } else {
                    e.spawned_at.elapsed() > REMOTE_START_TIMEOUT
                };
                if quiet {
                    dead.push(e.id.clone());
                }
                continue;
            }
            let exited = match e.child.as_mut() {
                Some(child) => matches!(child.try_wait(), Ok(Some(_))),
                None => e.pid.map(|p| !process::is_alive(p)).unwrap_or(true),
            };
            if exited {
                dead.push(e.id.clone());
            }
        }
        let mut out = Vec::new();
        for id in dead {
            // An owned child here already answered `try_wait`, so it is reaped;
            // the rest have no process of ours.
            if let Some(e) = inner.engines.remove(&id) {
                if let Some(run_id) = e.current_run {
                    // It died mid-run: what the run started is still going,
                    // and would run beside the crash rerun. An engine that
                    // died idle is left alone.
                    if e.location == Location::Local {
                        if let Some(pid) = e.pid {
                            process::kill_leftovers(pid);
                        }
                    }
                    out.push((run_id, false, id));
                }
            }
        }
        drop(inner);
        self.reap(retiring);
        out
    }

    /// Collect the exit status of retired engine processes, killing any still
    /// alive after `retire_grace`. Runs without `inner`; the ones not done yet
    /// go back for the next tick.
    fn reap(&self, mut retiring: Vec<Retiring>) {
        if retiring.is_empty() {
            return;
        }
        // Past their grace: candidates to kill. One that polled again while
        // this list was outside the lock was adopted without its process;
        // give the process back to its engine instead of killing it.
        if retiring
            .iter()
            .any(|r| r.since.elapsed() >= self.retire_grace)
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut kept = Vec::with_capacity(retiring.len());
            for r in retiring.drain(..) {
                match inner.engines.get_mut(&r.id) {
                    Some(e) if e.child.is_none() && e.location == Location::Local => {
                        e.child = Some(r.child);
                        e.adopted = false;
                    }
                    _ => kept.push(r),
                }
            }
            retiring = kept;
        }
        retiring.retain_mut(|r| match r.child.try_wait() {
            Ok(Some(_)) => {
                self.counters.reaped.fetch_add(1, Ordering::Relaxed);
                false
            }
            Ok(None) if r.since.elapsed() < self.retire_grace => true,
            Ok(None) => {
                eprintln!(
                    "cereyan: engine {} did not exit within {}s of leaving the pool; killing it",
                    r.id,
                    self.retire_grace.as_secs()
                );
                // The group, so whatever its last run started goes with it.
                process::kill(r.child.id());
                let _ = r.child.wait();
                self.counters.killed.fetch_add(1, Ordering::Relaxed);
                self.counters.reaped.fetch_add(1, Ordering::Relaxed);
                false
            }
            // Not waitable any more (already reaped elsewhere): nothing to hold.
            Err(_) => false,
        });
        if !retiring.is_empty() {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retiring
                .extend(retiring);
        }
    }

    /// Hold the supervisor lock, for tests that check something does not need it.
    #[cfg(test)]
    pub(crate) fn hold_lock_for_test(&self) -> impl Drop + '_ {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A copy of the queued run `run_id`, for tests.
    #[cfg(test)]
    pub(crate) fn queued_item(&self, run_id: i64) -> Option<QueuedRun> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let k = inner.positions.get(&run_id)?;
        inner.queue.get(k).cloned()
    }

    /// Retired engine processes not reaped yet.
    pub fn retiring_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retiring
            .len()
    }
}

pub enum WorkDecision {
    Run(i64),
    Job(serde_json::Value),
    Exit(ExitReason),
    Wait,
}

/// Periodic supervision: reap engines, detect crashes, escalate cancels,
/// and keep the pool sized to the queue.
pub async fn monitor_loop(state: Arc<AppState>, mut shutdown: watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.changed() => { if *shutdown.borrow() { return; } }
        }
        let st = state.clone();
        let _ = tokio::task::spawn_blocking(move || supervise_once(&st)).await;
    }
}

fn supervise_once(state: &Arc<AppState>) {
    let sup = &state.supervisor;
    // 1. Engines that exited.
    for (run_id, _, _engine) in sup.sweep() {
        if let Some(active) = state.index.get(run_id) {
            if active.state.is_terminal() {
                continue;
            }
            if active.cancel_requested {
                let _ = state.transition_run(
                    run_id,
                    State::new(StateType::Cancelled).with_message("cancelled"),
                    false,
                );
            } else {
                crate::dispatch::crash_run(state, run_id, "engine process exited unexpectedly");
            }
        }
    }
    // 2. Heartbeat timeouts for runs whose engine we do not own as a child.
    let heartbeat_limit = sup.heartbeat * 3;
    for active in state
        .index
        .active_runs_in(&[StateType::Running, StateType::Cancelling])
    {
        let Some(pid) = active.engine_pid else {
            continue;
        };
        // A worker's engine is on another machine: its heartbeats are the only
        // sign of life, never a process check here.
        let remote = active
            .engine_id
            .as_deref()
            .is_some_and(|id| Location::of_engine(id) != Location::Local);
        if active.last_heartbeat.elapsed() > heartbeat_limit && (remote || !process::is_alive(pid))
        {
            if let Some(id) = active.engine_id.as_deref().filter(|_| remote) {
                sup.forget_engine(id);
            }
            if active.cancel_requested {
                let _ = state.transition_run(
                    active.id,
                    State::new(StateType::Cancelled).with_message("cancelled"),
                    false,
                );
            } else {
                crate::dispatch::crash_run(state, active.id, "engine process exited unexpectedly");
            }
        }
    }
    // 2b. Runs waiting on a resource or an engine slot.
    for (run_id, reason) in sup.take_waiting_marks() {
        if let Some(active) = state.index.get(run_id) {
            if active.state.state_type == StateType::Scheduled && active.state.name != "Late" {
                let mut s = State::named(cereyan_core::StateName::AwaitingResource);
                s.message = Some(if is_slot_reason(&reason) {
                    reason.clone()
                } else {
                    format!("waiting for {reason}")
                });
                s.details
                    .insert("resource".into(), serde_json::Value::String(reason.clone()));
                if let Ok(crate::state::TransitionResult::Accepted(_)) =
                    state.transition_run(run_id, s, false)
                {
                    if !is_slot_reason(&reason) {
                        let _ = state.record_engine_event(
                            EventName::ResourceExhausted,
                            Some(run_id),
                            Some(active.flow_id),
                            json!({"resource": reason}),
                        );
                    }
                }
            }
        }
    }
    // 3. Cancellation escalation.
    for active in state.index.active_runs_in(&[StateType::Cancelling]) {
        let Some(since) = active.cancelling_since else {
            continue;
        };
        let Some(pid) = active.engine_pid else {
            let _ = state.transition_run(active.id, State::new(StateType::Cancelled), false);
            continue;
        };
        let elapsed = since.elapsed();
        // On a worker, the worker ends its own engine; signalling the pid here
        // would reach whatever process on this machine has the same number.
        if let Some(Location::Worker(worker_id)) =
            active.engine_id.as_deref().map(Location::of_engine)
        {
            if elapsed > sup.cancel_grace * 2 {
                let _ = state.transition_run(
                    active.id,
                    State::new(StateType::Cancelled)
                        .with_message("the worker did not stop the run in time"),
                    false,
                );
            } else if elapsed > sup.cancel_grace
                && active.terminated_at.is_none()
                && sup.retire_engine_of(active.id)
            {
                sup.command_worker(
                    worker_id,
                    json!({"cmd": "cancel", "run_id": active.id, "engine_id": active.engine_id}),
                );
                state
                    .index
                    .update(active.id, |r| r.terminated_at = Some(Instant::now()));
            }
            continue;
        }
        // Signal an engine only while it still holds this run. One that has
        // asked for work again may be executing another run by now.
        if sup.engine_for_run(active.id).is_none() {
            let _ = state.transition_run(
                active.id,
                State::new(StateType::Cancelled).with_message("cancelled"),
                false,
            );
            continue;
        }
        if elapsed > sup.cancel_grace * 2 {
            if sup.retire_engine_of(active.id) {
                process::kill(pid);
            }
            let _ = state.transition_run(
                active.id,
                State::new(StateType::Cancelled).with_message("killed"),
                false,
            );
        } else if elapsed > sup.cancel_grace
            && active.terminated_at.is_none()
            && sup.retire_engine_of(active.id)
        {
            process::terminate(pid);
            state
                .index
                .update(active.id, |r| r.terminated_at = Some(Instant::now()));
        }
    }
    // 3b. Workers that stopped heartbeating turn offline.
    for worker_id in sup.mark_quiet_workers(sup.heartbeat * 3) {
        let _ = state.store.set_worker_state(worker_id, "offline");
        let _ = state.record_engine_event(
            EventName::WorkerOffline,
            None,
            None,
            json!({"worker_id": worker_id, "name": sup.worker_name(worker_id)}),
        );
    }
    // 4. Keep the pool sized to the queue.
    if sup.queue_len() > 0 {
        sup.ensure_capacity(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sup(max: usize) -> Supervisor {
        let config: ServeConfig = serde_json::from_value(json!({
            "home": std::env::temp_dir(), "engine_scope": "module",
            "max_engines": max,
        }))
        .unwrap();
        Supervisor::new(&config)
    }

    fn key(module: &str) -> EngineKey {
        EngineKey {
            source_dir: "/nonexistent".into(),
            module: module.into(),
            isolated: false,
            nice: 0,
        }
    }

    fn queued(run_id: i64, module: &str, priority: i64, order: i64) -> QueuedRun {
        QueuedRun {
            run_id,
            key: key(module),
            priority,
            order,
            needs: Vec::new(),
            not_before: None,
            flow_id: 1,
            remote_ok: true,
            prefer_worker: None,
            prefer_until: 0,
            holds_processor: true,
        }
    }

    fn take(s: &Supervisor, engine: &str, module: &str) -> Option<i64> {
        match s.take_work(engine, 1, &key(module), "") {
            WorkDecision::Run(id) => Some(id),
            WorkDecision::Exit(_) => Some(-1),
            _ => None,
        }
    }

    #[test]
    fn a_deep_backlog_does_not_starve_another_module() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup(2);
        assert_eq!(take(&s, "a", "etl"), None);
        assert_eq!(take(&s, "b", "etl"), None);
        s.enqueue_many((1..=500).map(|i| queued(i, "etl", 0, i)).collect());
        assert_eq!(take(&s, "a", "etl"), Some(1));
        assert_eq!(take(&s, "b", "etl"), Some(2));
        s.enqueue(queued(900, "ml", 5, 1_000));
        s.run_finished(1);
        // The next free etl engine gives up its slot for the ml run ahead of it.
        assert_eq!(take(&s, "a", "etl"), Some(-1));
        // An ml engine started in its place takes the ml run.
        assert_eq!(take(&s, "m", "ml"), Some(900));
    }

    #[test]
    fn oldest_first_across_modules() {
        let s = sup(1);
        assert_eq!(take(&s, "a", "etl"), None);
        s.enqueue(queued(1, "etl", 0, 10));
        s.enqueue(queued(2, "ml", 0, 20));
        assert_eq!(take(&s, "a", "etl"), Some(1));
    }

    #[test]
    fn an_engine_does_not_leave_for_a_run_behind_its_own() {
        let s = sup(1);
        assert_eq!(take(&s, "a", "etl"), None);
        s.enqueue(queued(1, "etl", 0, 10));
        s.enqueue(queued(2, "ml", 0, 20));
        s.enqueue(queued(3, "etl", 0, 30));
        assert_eq!(take(&s, "a", "etl"), Some(1));
        s.run_finished(1);
        // ml is now first: with the pool full, the etl engine exits.
        assert_eq!(take(&s, "a", "etl"), Some(-1));
    }

    #[test]
    fn a_blocked_run_is_overtaken() {
        let s = sup(1);
        s.set_total("gpu", 1.0);
        s.try_acquire(500, &[("gpu".into(), 1.0)]).unwrap();
        let mut first = queued(1, "etl", 0, 10);
        first.needs = vec![("gpu".into(), 1.0)];
        s.enqueue(first);
        s.enqueue(queued(2, "etl", 0, 20));
        assert_eq!(take(&s, "a", "etl"), Some(2));
        let inner = s.inner.lock().unwrap();
        assert_eq!(inner.overtaken.get(&1), Some(&1));
        assert!(inner.positions.contains_key(&1));
    }

    #[test]
    fn shrinking_drains_busy_engines_and_growing_undoes_it() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup(2);
        s.enqueue(queued(1, "etl", 0, 10));
        s.enqueue(queued(2, "etl", 0, 20));
        assert_eq!(take(&s, "a", "etl"), Some(1));
        assert_eq!(take(&s, "b", "etl"), Some(2));
        // Draining is about warm engines now; processors go first so the
        // budget can go below 2.
        s.set_max_engines(1);
        s.set_warm_engines(1);
        let draining = |s: &Supervisor| {
            s.inner
                .lock()
                .unwrap()
                .engines
                .values()
                .filter(|e| e.status() == "draining")
                .map(|e| e.id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(draining(&s), vec!["b".to_string()]);
        // Undo: the drain is cancelled, no new engine is needed.
        s.set_warm_engines(2);
        assert!(draining(&s).is_empty());
        // Drain again, then let the run end: the engine exits instead of taking work.
        s.set_warm_engines(1);
        s.enqueue(queued(3, "etl", 0, 30));
        s.run_finished(2);
        assert_eq!(take(&s, "b", "etl"), Some(-1));
        assert_eq!(s.inner.lock().unwrap().engines.len(), 1);
    }

    #[test]
    fn the_pool_is_not_capped_at_the_cpu_count() {
        // Processors above the CPUs are kept as configured, and warned about
        // (processor_cap_tests); below one becomes one.
        let s = sup(cpu_count() + 1);
        assert_eq!(s.max_engines(), cpu_count() + 1);
        s.set_max_engines(0);
        assert_eq!(s.max_engines(), 1);
    }

    fn worker(s: &Supervisor, id: i64, processors: usize, flows: &[i64]) {
        s.sync_worker(
            id,
            &format!("w{id}"),
            processors,
            "online",
            flows.iter().copied().collect(),
        );
    }

    fn commands(s: &Supervisor, id: i64) -> Vec<serde_json::Value> {
        s.worker_heartbeat(id, &[]).unwrap_or_default()
    }

    #[test]
    fn a_remote_engine_takes_only_runs_it_may_and_whose_code_matches() {
        let s = sup(1);
        worker(&s, 7, 2, &[1]);
        let mut pinned = queued(1, "etl", 0, 10);
        pinned.remote_ok = false;
        s.enqueue(pinned);
        let mut drifted = queued(2, "etl", 0, 20);
        drifted.flow_id = 99;
        s.enqueue(drifted);
        s.enqueue(queued(3, "etl", 0, 30));
        // runs_on="server" and a flow whose code differs are passed over.
        assert_eq!(take(&s, "w7-1", "etl"), Some(3));
        // The server's own engine still takes the pinned run first.
        assert_eq!(take(&s, "a", "etl"), Some(1));
    }

    #[test]
    fn a_full_server_spills_over_to_a_worker_with_the_code() {
        let s = sup(1);
        worker(&s, 7, 2, &[1]);
        worker(&s, 8, 4, &[]);
        assert_eq!(take(&s, "a", "etl"), None);
        s.enqueue(queued(1, "etl", 0, 10));
        assert_eq!(take(&s, "a", "etl"), Some(1));
        s.enqueue(queued(2, "etl", 0, 20));
        s.spill_for_test();
        let sent = commands(&s, 7);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0]["cmd"], "spawn");
        assert_eq!(sent[0]["module"], "etl");
        let engine = sent[0]["engine_id"].as_str().unwrap().to_string();
        assert!(engine.starts_with("w7-"));
        // Worker 8 has no matching code, so nothing was asked of it.
        assert!(commands(&s, 8).is_empty());
        assert_eq!(take(&s, &engine, "etl"), Some(2));
    }

    #[test]
    fn a_draining_worker_takes_nothing_new() {
        let s = sup(1);
        worker(&s, 7, 2, &[1]);
        s.enqueue(queued(1, "etl", 0, 10));
        s.set_worker_state(7, "draining");
        assert_eq!(take(&s, "w7-1", "etl"), Some(-1));
        s.set_worker_state(7, "online");
        assert_eq!(take(&s, "w7-2", "etl"), Some(1));
    }

    #[test]
    fn a_quiet_worker_turns_offline() {
        let s = sup(1);
        worker(&s, 7, 2, &[1]);
        assert!(s.mark_quiet_workers(Duration::from_secs(60)).is_empty());
        assert_eq!(s.mark_quiet_workers(Duration::from_secs(0)), vec![7]);
        assert_eq!(s.workers_snapshot()[0].2, "offline");
        // A heartbeat brings it back.
        commands(&s, 7);
        assert_eq!(s.workers_snapshot()[0].2, "online");
    }

    #[test]
    fn a_replay_waits_for_the_worker_that_ran_it() {
        let s = sup(1);
        worker(&s, 7, 2, &[1]);
        let mut replay = queued(1, "etl", 0, 10);
        replay.prefer_worker = Some(7);
        replay.prefer_until = cereyan_core::now_micros() + 60_000_000;
        s.enqueue(replay);
        assert_eq!(take(&s, "a", "etl"), None, "the server leaves it for w7");
        assert_eq!(take(&s, "w7-1", "etl"), Some(1));
    }

    #[test]
    fn a_module_a_worker_cannot_import_is_not_sent_there_again() {
        let s = sup(1);
        worker(&s, 7, 2, &[1]);
        s.mark_broken(7, "etl");
        s.enqueue(queued(1, "etl", 0, 10));
        assert_eq!(take(&s, "w7-1", "etl"), None);
        s.clear_broken(7);
        assert_eq!(take(&s, "w7-1", "etl"), Some(1));
    }

    #[test]
    fn take_waiting_marks_does_not_deadlock_under_concurrent_access() {
        use std::sync::Arc;
        use std::thread;

        let s = Arc::new(sup(2));
        // Enqueue some runs so take_waiting_marks has work to do.
        for i in 1..=10 {
            s.enqueue(queued(i, "etl", 0, i));
        }
        let mut handles = Vec::new();
        // Spawn threads that call take_waiting_marks (acquires resources then inner).
        for _ in 0..4 {
            let s = Arc::clone(&s);
            handles.push(thread::spawn(move || {
                for _ in 0..100 {
                    let _ = s.take_waiting_marks();
                }
            }));
        }
        // Spawn threads that enqueue (acquires inner only).
        for _ in 0..2 {
            let s = Arc::clone(&s);
            handles.push(thread::spawn(move || {
                for i in 100..200 {
                    s.enqueue(queued(i, "etl", 0, i));
                }
            }));
        }
        // Spawn threads that call try_acquire (acquires resources only).
        for _ in 0..2 {
            let s = Arc::clone(&s);
            handles.push(thread::spawn(move || {
                for _ in 0..100 {
                    let _ = s.try_acquire(9999, &[("gpu".into(), 1.0)]);
                }
            }));
        }
        for h in handles {
            h.join().expect("thread should not deadlock");
        }
    }

    /// Engines queued for creation count against the cap and as usable for
    /// their key until registered, so neither one pass nor a concurrent
    /// `ensure_capacity` can queue past `max_engines`.
    #[test]
    fn starting_engines_count_against_the_cap() {
        let s = sup(2);
        let mut inner = s.inner.lock().unwrap();
        let mut requests = Vec::new();
        let etl = key("etl");
        while inner.warm_in_use() < s.warm_engines() {
            inner.request_spawn(&etl, &mut requests);
        }
        assert_eq!(
            requests.len(),
            2,
            "the cap stops the pass at two queued engines"
        );
        assert_eq!(inner.key_engines(&etl).have, 2);
        assert_eq!(inner.key_engines(&key("ml")).have, 0);
        let keys: Vec<EngineKey> = requests.iter().map(|(_, k)| k.clone()).collect();
        inner.finish_starting(&keys);
        assert_eq!(
            inner.warm_in_use(),
            0,
            "a failed or registered start frees its reservation"
        );
        assert!(inner.starting.is_empty());
    }

    /// `spawn_all` must never take `inner` itself.
    ///
    /// The test is deterministic rather than a race: the main thread holds
    /// `inner` for the whole duration, and a worker calls `spawn_all`. If
    /// `spawn_all` acquired the lock it could not finish until the main thread
    /// released it, so observing the worker complete *while the lock is still
    /// held* proves the spawn path never needs the supervisor lock.
    ///
    /// The engine module points at a nonexistent directory, so `spawn` fails
    /// fast without starting a real interpreter. The lock discipline is the same
    /// on the success and failure paths.
    #[test]
    fn spawn_all_does_not_take_the_lock() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use std::thread;
        use std::time::Duration;

        let s = Arc::new(sup(4));
        let finished = Arc::new(AtomicBool::new(false));

        // Hold the supervisor lock for the whole test.
        let held = s.inner.lock().unwrap_or_else(|e| e.into_inner());

        let worker = {
            let s = Arc::clone(&s);
            let finished = Arc::clone(&finished);
            thread::spawn(move || {
                let requests: Vec<(String, EngineKey)> = (0..4)
                    .map(|i| (format!("engine-test-{i}"), key("etl")))
                    .collect();
                s.spawn_all(requests);
                finished.store(true, Ordering::SeqCst);
            })
        };

        // The worker must finish while we still hold the lock. A spawn that
        // needs the lock blocks here, so the wait doubles as the assertion.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !finished.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        let completed_while_locked = finished.load(Ordering::SeqCst);

        drop(held);
        worker.join().expect("worker must not deadlock");

        assert!(
            completed_while_locked,
            "spawn_all did not finish while the supervisor lock was held: it \
             must create processes without taking `inner`"
        );
    }
}

#[cfg(test)]
mod resources_tests {
    use super::*;

    fn res(pairs: &[(&str, f64)]) -> Resources {
        let mut r = Resources::default();
        for (n, t) in pairs {
            r.insert_total(n, *t);
        }
        r
    }

    /// The pre-change algorithm, kept as the oracle.
    fn pattern_for_the_old_way(r: &Resources, name: &str) -> Option<String> {
        if r.totals.contains_key(name) {
            return None;
        }
        let mut patterns: Vec<&String> = r.totals.keys().filter(|k| k.contains('*')).collect();
        patterns.sort();
        patterns
            .into_iter()
            .find(|p| glob_matches(p, name))
            .map(|p| p.to_string())
    }

    #[test]
    fn pattern_lookup_matches_the_previous_implementation() {
        let r = res(&[
            ("gpu", 2.0),
            ("db", 1.0),
            ("tag:*", 4.0),
            ("flow:*/nightly", 3.0),
            ("flow:*", 8.0),
        ]);
        let names = [
            "gpu",
            "db",
            "tag:urgent",
            "flow:p/nightly",
            "flow:p/daily",
            "other",
        ];
        for n in names {
            assert_eq!(
                r.pattern_for(n).map(str::to_string),
                pattern_for_the_old_way(&r, n),
                "pattern_for differs for {n}"
            );
        }
    }

    #[test]
    fn totals_are_unchanged() {
        let r = res(&[("gpu", 2.0), ("tag:*", 4.0)]);
        assert_eq!(r.total("gpu"), 2.0, "explicit total");
        assert_eq!(r.total("tag:urgent"), 4.0, "pattern total");
        assert_eq!(r.total("nothing"), 1.0, "default is 1");
    }

    #[test]
    fn the_first_pattern_in_sorted_order_wins() {
        // Sorting is by the raw pattern, so a prefix sorts before the longer
        // pattern that extends it: "flow:*" < "flow:*/nightly". Both match
        // "flow:p/nightly", and the shorter one is the one that applies. This
        // is the pre-existing behaviour and it is user-visible through the
        // limit that takes effect, so it is pinned here.
        let r = res(&[("flow:*/nightly", 3.0), ("flow:*", 8.0)]);
        assert_eq!(r.pattern_for("flow:p/nightly"), Some("flow:*"));
        assert_eq!(r.total("flow:p/nightly"), 8.0);

        // A bare "*" sorts before any named pattern and shadows it.
        let r2 = res(&[("gpu*", 2.0), ("*", 9.0)]);
        assert_eq!(r2.pattern_for("gpu1"), Some("*"));
        assert_eq!(r2.total("gpu1"), 9.0);
    }

    #[test]
    fn an_explicit_total_beats_a_matching_pattern() {
        let r = res(&[("tag:*", 4.0), ("tag:urgent", 1.0)]);
        assert_eq!(r.pattern_for("tag:urgent"), None);
        assert_eq!(r.total("tag:urgent"), 1.0);
    }

    #[test]
    fn a_pattern_registered_later_is_found() {
        let mut r = res(&[]);
        assert_eq!(r.total("tag:x"), 1.0, "no patterns yet");
        r.insert_total("tag:*", 6.0);
        assert_eq!(r.total("tag:x"), 6.0, "the new pattern applies");
        // And a non-pattern registered later is not mistaken for one.
        r.insert_total("plain", 2.0);
        assert_eq!(r.pattern_for("plain"), None);
    }

    #[test]
    fn updating_a_pattern_value_does_not_disturb_it() {
        let mut r = res(&[("tag:*", 4.0)]);
        r.insert_total("tag:*", 9.0);
        assert_eq!(r.total("tag:x"), 9.0);
        // Registered once, so the list must not have grown a duplicate.
        assert_eq!(r.patterns.iter().filter(|p| *p == "tag:*").count(), 1);
    }

    #[test]
    fn is_declared_tracks_both_kinds() {
        let r = res(&[("gpu", 1.0), ("tag:*", 2.0)]);
        assert!(r.is_declared("gpu"));
        assert!(r.is_declared("tag:x"));
        assert!(!r.is_declared("other"));
    }

    #[test]
    fn eviction_keeps_held_and_declared_instances() {
        let mut r = res(&[("gpu", 2.0)]);
        // Fill past the retention threshold with idle, undeclared instances.
        for i in 0..(IDLE_INSTANCES_KEPT + 50) {
            r.used.insert(format!("tag:{i}"), 0.0);
        }
        r.used.insert("held".into(), 1.0); // in use, must survive
        r.used.insert("gpu".into(), 0.0); // declared, must survive
        assert!(r.used.len() > IDLE_INSTANCES_KEPT);

        r.evict_idle();

        assert!(
            r.used.contains_key("held"),
            "an in-use instance was evicted"
        );
        assert!(
            r.used.contains_key("gpu"),
            "a declared instance was evicted"
        );
        assert!(
            !r.used.contains_key("tag:0"),
            "an idle undeclared instance survived"
        );
        assert!(r.used.len() <= IDLE_INSTANCES_KEPT, "not pruned enough");
    }

    #[test]
    fn a_small_table_is_never_pruned() {
        let mut r = res(&[("gpu", 1.0)]);
        for i in 0..10 {
            r.used.insert(format!("tag:{i}"), 0.0);
        }
        r.evict_idle();
        assert_eq!(r.used.len(), 10, "a table below the threshold was pruned");
    }

    #[test]
    fn releasing_a_lease_returns_the_amount_to_zero() {
        let mut r = res(&[]);
        let lease = r.acquire(1, &[("tag:a".into(), 1.0), ("tag:b".into(), 2.0)]);
        assert_eq!(r.used.get("tag:a").copied(), Some(1.0));
        r.release_lease(1, lease);
        // Zero-usage instances are retained up to the retention threshold; the
        // amount is what matters, and `free` treats a zero entry as absent.
        assert_eq!(r.used.get("tag:a").copied(), Some(0.0));
        assert_eq!(r.free("tag:a"), 1.0, "not fully released");
        assert_eq!(r.free("tag:b"), 1.0, "default total, fully released");

        // Past the threshold they are pruned.
        for i in 0..(IDLE_INSTANCES_KEPT + 10) {
            r.used.insert(format!("other:{i}"), 0.0);
        }
        r.evict_idle();
        assert!(!r.used.contains_key("tag:a"), "idle instance not pruned");
    }

    #[test]
    fn can_acquire_reports_the_blocking_name() {
        let mut r = res(&[("tag:*", 1.0)]);
        // A pattern total is the limit for each name it covers, not a shared
        // pool, so exhausting one name does not block another.
        r.acquire(1, &[("tag:a".into(), 1.0)]);
        assert_eq!(r.can_acquire(&[("tag:b".into(), 1.0)]), None);
        // The name that is exhausted is the one reported.
        assert_eq!(r.can_acquire(&[("tag:a".into(), 1.0)]), Some("tag:a"));
        // With the limit raised, it is acquirable again.
        r.insert_total("tag:*", 2.0);
        assert_eq!(r.can_acquire(&[("tag:a".into(), 1.0)]), None);
    }

    #[test]
    fn can_acquire_reports_the_first_blocking_need() {
        let mut r = res(&[("tag:*", 1.0)]);
        r.acquire(1, &[("tag:b".into(), 1.0)]);
        let needs = vec![
            ("tag:a".to_string(), 1.0), // fine
            ("tag:b".to_string(), 1.0), // blocked
            ("tag:c".to_string(), 1.0),
        ];
        assert_eq!(r.can_acquire(&needs), Some("tag:b"));
    }
}

/// Engine-availability lookups: the set is built once per queue scan so the
/// per-run test is a hash lookup rather than a scan of the engine table.
#[cfg(test)]
mod idle_key_tests {
    use super::*;

    fn k(module: &str) -> EngineKey {
        EngineKey {
            source_dir: "/nonexistent".into(),
            module: module.into(),
            isolated: false,
            nice: 0,
        }
    }

    /// An engine row in the given state.
    fn engine(id: &str, key: &EngineKey, busy: bool, exiting: bool) -> Engine {
        let mut e = Engine::new(id.to_string(), key.clone(), None, None, false);
        e.current_run = busy.then_some(1);
        e.exit_requested = exiting;
        e
    }

    fn inner_with(engines: Vec<Engine>) -> Inner {
        let mut inner = Inner::default();
        for e in engines {
            inner.engines.insert(e.id.clone(), e);
        }
        inner
    }

    fn slot(name: &str, flows: &[i64]) -> WorkerSlot {
        WorkerSlot {
            name: name.into(),
            processors: 2,
            state: "online".into(),
            eligible: flows.iter().copied().collect(),
            last_seen: Instant::now(),
            commands: Vec::new(),
            broken: Default::default(),
            next_engine: 0,
        }
    }

    #[test]
    fn an_idle_engine_puts_its_key_in_the_set() {
        let key = k("etl");
        let inner = inner_with(vec![engine("e1", &key, false, false)]);
        assert!(inner.idle_engine_keys().contains(&key));
    }

    #[test]
    fn a_busy_engine_does_not() {
        let key = k("etl");
        let inner = inner_with(vec![engine("e1", &key, true, false)]);
        assert!(
            inner.idle_engine_keys().is_empty(),
            "a running engine counts as idle"
        );
    }

    #[test]
    fn an_exiting_engine_does_not() {
        let key = k("etl");
        let inner = inner_with(vec![engine("e1", &key, false, true)]);
        assert!(
            inner.idle_engine_keys().is_empty(),
            "an engine on its way out counts as idle"
        );
    }

    #[test]
    fn only_idle_keys_appear() {
        let idle = k("etl");
        let busy = k("ml");
        let inner = inner_with(vec![
            engine("e1", &idle, false, false),
            engine("e2", &busy, true, false),
        ]);
        let set = inner.idle_engine_keys();
        assert!(set.contains(&idle));
        assert!(!set.contains(&busy));
        assert_eq!(set.len(), 1);
    }

    #[test]
    fn has_idle_other_ignores_the_asking_engine() {
        let key = k("etl");
        // Only this engine is idle, so it must not count itself.
        let alone = inner_with(vec![engine("me", &key, false, false)]);
        let set = alone.idle_engine_keys();
        assert!(
            !alone.has_idle_other(&set, &key, "me"),
            "the engine asking for work counted itself"
        );

        // A second idle engine for the same key does count.
        let two = inner_with(vec![
            engine("me", &key, false, false),
            engine("other", &key, false, false),
        ]);
        let set2 = two.idle_engine_keys();
        assert!(two.has_idle_other(&set2, &key, "me"));
    }

    #[test]
    fn has_idle_other_is_false_when_the_key_has_none() {
        let a = k("etl");
        let b = k("ml");
        let inner = inner_with(vec![engine("e1", &a, false, false)]);
        let set = inner.idle_engine_keys();
        assert!(!inner.has_idle_other(&set, &b, "e1"));
    }

    #[test]
    fn worker_eligible_flows_unions_every_worker() {
        let mut inner = Inner::default();
        inner.workers.insert(1, slot("w1", &[1, 2]));
        inner.workers.insert(2, slot("w2", &[2, 3]));

        let flows = inner.worker_eligible_flows();
        assert_eq!(flows.len(), 3, "a flow claimed twice appears once");
        assert!(flows.contains(&1) && flows.contains(&2) && flows.contains(&3));
        assert!(!flows.contains(&4));
    }

    #[test]
    fn no_workers_means_no_eligible_flows() {
        assert!(Inner::default().worker_eligible_flows().is_empty());
    }

    // ---- end to end through take_waiting_marks ---------------------------

    fn sup_with_cap(max: usize) -> Supervisor {
        let config: ServeConfig = serde_json::from_value(json!({
            "home": std::env::temp_dir(), "engine_scope": "module",
            "max_engines": max,
        }))
        .unwrap();
        Supervisor::new(&config)
    }

    /// An adopted run of a flow that holds no processor keeps not counting,
    /// and an engine's run ending makes it count again for its next run.
    #[test]
    fn adoption_keeps_whether_a_run_holds_a_processor() {
        let s = sup_with_cap(1);
        s.adopt(&busy_run(98), k("stream"), false, &[]);
        s.adopt(&busy_run(99), k("etl"), true, &[]);
        assert_eq!(
            s.inner.lock().unwrap().processors_busy(),
            1,
            "only etl's run"
        );
        s.run_finished(98);
        let inner = s.inner.lock().unwrap();
        assert!(
            inner.engines.values().all(|e| e.holds_processor),
            "reset at run end"
        );
        assert_eq!(inner.processors_busy(), 1);
    }

    /// Two adopted runs of a one-at-a-time flow both hold the slot: it reads
    /// over its total, and a third run cannot take it until they end.
    #[test]
    fn adopted_runs_over_a_limit_block_the_next() {
        let s = sup_with_cap(4);
        s.set_total("flow:p/f", 1.0);
        let slot = vec![("flow:p/f".to_string(), 1.0)];
        s.adopt(&busy_run(98), k("etl"), true, &slot);
        s.adopt(&busy_run(99), k("etl"), true, &slot);
        assert_eq!(s.resources_snapshot()["flow:p/f"]["used"], 2.0);
        assert!(!s.available("flow:p/f", 1.0));
        s.run_finished(98);
        assert!(!s.available("flow:p/f", 1.0), "one still holds it");
        s.run_finished(99);
        assert!(s.available("flow:p/f", 1.0));
    }

    /// A run in `Running`, for adopting a busy engine.
    fn busy_run(id: i64) -> Run {
        Run {
            id,
            external_id: cereyan_core::new_id(),
            flow_id: 1,
            flow_name: "f".into(),
            project: "p".into(),
            group: String::new(),
            name: format!("r{id}"),
            parameters: serde_json::Map::new(),
            tags: vec![],
            attributes: serde_json::Map::new(),
            state: cereyan_core::State::new(cereyan_core::StateType::Running),
            failure_count: 0,
            crash_count: 0,
            created_at: 0,
            start_time: Some(0),
            end_time: None,
            total_run_time: None,
            engine_pid: Some(4242),
            engine_id: Some("adopted".into()),
            created_by: String::new(),
            report_seq: 0,
            schedule_id: None,
            scheduled_time: None,
            priority: 0,
            parent_run_id: None,
            attempt: 0,
            backfill_id: None,
            task_counts: Default::default(),
            unique_key: None,
            host: None,
            processor: None,
            lease: 0,
            source_hash: None,
        }
    }

    fn run_in(run_id: i64, module: &str) -> QueuedRun {
        QueuedRun {
            run_id,
            key: k(module),
            priority: 0,
            order: run_id,
            needs: Vec::new(),
            not_before: None,
            flow_id: 1,
            remote_ok: true,
            prefer_worker: None,
            prefer_until: 0,
            holds_processor: true,
        }
    }

    /// A full pool whose only engine is busy: every queued run lacks a slot.
    ///
    /// `max_engines` is clamped to at least 1, so the pool is filled by
    /// adopting a running engine rather than by setting the cap to zero.
    #[test]
    fn a_full_pool_with_only_a_busy_engine_marks_every_run() {
        let s = sup_with_cap(1);
        s.adopt(&busy_run(99), k("other"), true, &[]);
        assert_eq!(s.max_engines(), 1, "cap should be one engine");
        for i in 1..=3 {
            s.enqueue(run_in(i, "etl"));
        }
        let marks = s.take_waiting_marks();
        let mut ids: Vec<i64> = marks.iter().map(|(id, _)| *id).collect();
        ids.sort();
        assert_eq!(ids, vec![1, 2, 3], "not every run was marked");
        assert!(
            marks.iter().all(|(_, r)| r == NO_FREE_PROCESSOR),
            "wrong reasons: {marks:?}"
        );
    }

    /// The same pool, but the queued run's key matches the idle-able engine, so
    /// the key lookup must find it and not report a slot shortage.
    #[test]
    fn a_matching_idle_engine_clears_the_slot_shortage() {
        let s = sup_with_cap(2);
        // An engine that exists but is idle: adopted then released.
        s.adopt(&busy_run(99), k("etl"), true, &[]);
        {
            let mut inner = s.inner.lock().unwrap();
            for e in inner.engines.values_mut() {
                e.current_run = None;
            }
        }
        s.enqueue(run_in(1, "etl"));
        assert!(
            s.take_waiting_marks().is_empty(),
            "an idle engine for the run's key was not seen"
        );
    }

    /// Note on `take_waiting_marks`: the slot check is gated on `engines_full`,
    /// which requires *every* engine to be busy, so the idle-key set is always
    /// empty when that branch runs. The lookup is equivalent there by
    /// construction — a cost reduction, not a behaviour change.
    ///
    /// `queue_snapshot` is where the key decides the answer, and the next two
    /// tests cover that.
    #[test]
    fn the_queue_page_reports_an_idle_engine_for_a_matching_key() {
        let s = sup_with_cap(1);
        s.adopt(&busy_run(99), k("etl"), true, &[]);
        {
            // One engine, idle: the pool is full, so `room` is false and the
            // answer turns on whether the run's key matches.
            let mut inner = s.inner.lock().unwrap();
            for e in inner.engines.values_mut() {
                e.current_run = None;
            }
        }
        s.enqueue(run_in(1, "etl")); // key matches the idle engine
        s.enqueue(run_in(2, "ml")); // key does not

        let (_, line, _) = s.queue_snapshot(10);
        let entry = |id: i64| {
            line.iter()
                .find(|l| l.run_id == id)
                .map(|l| (l.can_start, l.reason.clone()))
        };
        assert_eq!(
            entry(1),
            Some((true, None)),
            "a run matching the idle engine's key was reported as blocked"
        );
        assert_eq!(
            entry(2),
            Some((false, Some(NO_WARM_ENGINE.to_string()))),
            "a run with no engine for its key was reported as startable"
        );
    }

    /// With no idle engine, every key is equally short of one.
    #[test]
    fn the_queue_page_reports_a_shortage_for_every_key() {
        let s = sup_with_cap(1);
        s.adopt(&busy_run(99), k("etl"), true, &[]); // stays busy
        s.enqueue(run_in(1, "etl"));
        s.enqueue(run_in(2, "ml"));

        let (_, line, _) = s.queue_snapshot(10);
        assert_eq!(line.len(), 2);
        for l in &line {
            assert!(!l.can_start, "run {} should not start", l.run_id);
            assert_eq!(
                l.reason.as_deref(),
                Some(NO_FREE_PROCESSOR),
                "the processor is busy"
            );
        }
    }

    /// With room in the pool, nothing is reported as lacking a slot.
    #[test]
    fn room_in_the_pool_marks_nothing() {
        let s = sup_with_cap(4);
        for i in 1..=3 {
            s.enqueue(run_in(i, "etl"));
        }
        assert!(s.take_waiting_marks().is_empty());
    }

    /// A run blocked on a resource reports the resource, not the engine slot.
    #[test]
    fn a_resource_block_reports_the_resource_name() {
        let s = sup_with_cap(0);
        s.set_total("gpu", 0.0);
        let mut q = run_in(1, "etl");
        q.needs = vec![("gpu".into(), 1.0)];
        s.enqueue(q);
        assert_eq!(s.take_waiting_marks(), vec![(1, "gpu".to_string())]);
    }

    /// A run that is not yet due is skipped entirely.
    #[test]
    fn a_run_not_yet_due_is_not_marked() {
        let s = sup_with_cap(0);
        let mut q = run_in(1, "etl");
        q.not_before = Some(cereyan_core::now_micros() + 10_000_000);
        s.enqueue(q);
        assert!(s.take_waiting_marks().is_empty());
    }
}

#[cfg(test)]
mod busy_count_tests {
    use super::*;

    fn k(module: &str) -> EngineKey {
        EngineKey {
            source_dir: "/nonexistent".into(),
            module: module.into(),
            isolated: false,
            nice: 0,
        }
    }

    fn sup_with_engines(specs: &[(&str, bool, bool)]) -> Supervisor {
        // (module, busy, exit_requested)
        let config: ServeConfig = serde_json::from_value(serde_json::json!({
            "home": std::env::temp_dir(), "engine_scope": "module",
            "max_engines": 64,
        }))
        .unwrap();
        let s = Supervisor::new(&config);
        for (i, (module, busy, exiting)) in specs.iter().enumerate() {
            let key = k(module);
            let mut e = Engine::new(format!("e{i}"), key, None, None, false);
            e.current_run = busy.then_some(100 + i as i64);
            e.exit_requested = *exiting;
            s.inner.lock().unwrap().engines.insert(format!("e{i}"), e);
        }
        s
    }

    /// The invariant: the sampler previously derived this number from
    /// `engines_snapshot`, so the two must agree.
    #[test]
    fn the_count_agrees_with_the_snapshot() {
        for specs in [
            vec![("etl", false, false)],
            vec![("etl", true, false)],
            vec![
                ("etl", true, false),
                ("ml", false, false),
                ("reports", true, false),
            ],
            vec![("etl", false, true), ("ml", true, true)],
            vec![],
        ] {
            let s = sup_with_engines(&specs);
            let from_snapshot = s
                .engines_snapshot()
                .iter()
                .filter(|e| e.current_run.is_some())
                .count();
            assert_eq!(
                s.engines_busy_count(),
                from_snapshot,
                "count disagrees with the snapshot for {specs:?}"
            );
        }
    }

    #[test]
    fn an_idle_engine_is_not_counted() {
        let s = sup_with_engines(&[("etl", false, false)]);
        assert_eq!(s.engines_busy_count(), 0);
    }

    #[test]
    fn every_busy_engine_is_counted() {
        let s = sup_with_engines(&[
            ("etl", true, false),
            ("ml", true, false),
            ("reports", false, false),
            ("mail", true, false),
        ]);
        assert_eq!(s.engines_busy_count(), 3);
    }

    /// An engine told to exit while holding a run is still running something, so
    /// it counts. This is the pre-existing behaviour and the test pins it.
    #[test]
    fn an_exiting_engine_holding_a_run_is_counted() {
        let s = sup_with_engines(&[("etl", true, true)]);
        assert_eq!(
            s.engines_busy_count(),
            1,
            "an exiting engine that still holds a run is busy"
        );
    }

    #[test]
    fn no_engines_counts_zero() {
        let config: ServeConfig = serde_json::from_value(serde_json::json!({
            "home": std::env::temp_dir(), "engine_scope": "module", "max_engines": 4,
        }))
        .unwrap();
        assert_eq!(Supervisor::new(&config).engines_busy_count(), 0);
    }

    /// This count is not the pool's occupancy: an idle engine occupies the pool
    /// without being busy. If the two were ever conflated, this would catch it.
    #[test]
    fn the_count_is_not_pool_occupancy() {
        let s = sup_with_engines(&[("etl", false, false), ("ml", false, false)]);
        assert_eq!(s.engines_busy_count(), 0, "nothing is running");
        let inner = s.inner.lock().unwrap();
        assert_eq!(
            inner.warm_in_use(),
            2,
            "both idle engines still occupy the pool, which is a different number"
        );
    }

    /// The snapshot must keep serving its JSON consumers unchanged.
    #[test]
    fn the_snapshot_still_reports_every_engine() {
        let s = sup_with_engines(&[("etl", true, false), ("ml", false, false)]);
        let snap = serde_json::to_value(s.engines_snapshot()).unwrap();
        let snap = snap.as_array().unwrap();
        assert_eq!(snap.len(), 2);
        for e in snap {
            for k in [
                "id",
                "pid",
                "module",
                "source_dir",
                "isolated",
                "nice",
                "runs_done",
                "current_run",
                "adopted",
                "exit_requested",
                "uptime_secs",
                // Added for `GET /api/engines`.
                "status",
                "polled",
                "host",
                "slot",
                "idle_secs",
                "exit_reason",
            ] {
                assert!(e.get(k).is_some(), "the snapshot lost the key {k}");
            }
        }
        let busy: Vec<_> = snap
            .iter()
            .filter(|e| !e["current_run"].is_null())
            .collect();
        assert_eq!(busy.len(), 1);
        assert_eq!(busy[0]["module"], "etl");
    }
}

#[cfg(test)]
mod resource_row_tests {
    use super::*;

    fn sup(max: usize) -> Supervisor {
        let config: ServeConfig = serde_json::from_value(json!({
            "home": std::env::temp_dir(), "engine_scope": "module",
            "max_engines": max,
        }))
        .unwrap();
        Supervisor::new(&config)
    }

    /// A supervisor with declared totals including a pattern, plus one resource
    /// in use that was never declared.
    fn sup_with_resources() -> Supervisor {
        let config: ServeConfig = serde_json::from_value(json!({
            "home": std::env::temp_dir(), "engine_scope": "module",
            "max_engines": 4,
            "resources": {
                "cpu": 4,
                "memory": 1024,
                "gpu-*": 2,
                "exact": 7,
            },
        }))
        .unwrap();
        let s = Supervisor::new(&config);
        {
            let mut r = s.resources.lock().unwrap();
            // In use, never declared: `total` falls back to the default.
            r.used.insert("undeclared".into(), 2.0);
            r.used.insert("gpu-0".into(), 1.0);
            r.used.insert("exact".into(), 0.0);
        }
        s
    }

    /// The rows and the serialised snapshot are two representations of one thing.
    /// The snapshot is built from the rows, so this checks the *shape* survived
    /// that derivation -- in particular that `name` is the object key and not a
    /// field inside the entry, which is what the settings endpoint and the two
    /// MCP resource tools receive.
    #[test]
    fn the_rows_and_the_snapshot_agree() {
        let s = sup_with_resources();
        let rows = s.resource_rows();
        let obj = s.resources_snapshot();
        let obj = obj.as_object().expect("the snapshot is an object");

        assert_eq!(
            rows.len(),
            obj.len(),
            "row count differs from snapshot size"
        );
        for r in &rows {
            let e = obj
                .get(&r.name)
                .unwrap_or_else(|| panic!("no snapshot entry for {}", r.name));
            let e = e.as_object().expect("an entry is an object");
            assert_eq!(
                e["total"],
                serde_json::json!(r.total),
                "total for {}",
                r.name
            );
            assert_eq!(e["used"], serde_json::json!(r.used), "used for {}", r.name);
            let want_pattern = r.pattern.clone().map(serde_json::Value::String);
            assert_eq!(
                e.get("pattern"),
                want_pattern.as_ref(),
                "pattern for {}",
                r.name
            );
            // The name is the key, never a field inside the entry.
            assert!(
                e.get("name").is_none(),
                "{} must not carry a name field; it is the object key",
                r.name
            );
        }
        // And the entry carries exactly the keys it always did.
        for (name, e) in obj {
            let e = e.as_object().unwrap();
            let mut keys: Vec<&str> = e.keys().map(|k| k.as_str()).collect();
            keys.sort();
            assert_eq!(
                keys,
                if e.contains_key("pattern") {
                    vec!["pattern", "total", "used"]
                } else {
                    vec!["total", "used"]
                },
                "the keys of {name} changed"
            );
        }
    }

    #[test]
    fn a_row_carries_its_name_total_usage_and_pattern() {
        let s = sup_with_resources();
        let rows = s.resource_rows();
        let by = |n: &str| rows.iter().find(|r| r.name == n).cloned();

        // An exact declaration: its own total, and no pattern.
        let exact = by("exact").expect("exact");
        assert_eq!(exact.total, 7.0);
        assert_eq!(exact.used, 0.0, "declared but unused is zero usage");
        assert_eq!(exact.pattern, None, "an exact total needs no pattern");

        // A pattern match: the pattern's total, and the pattern itself.
        let gpu = by("gpu-0").expect("gpu-0");
        assert_eq!(gpu.total, 2.0, "the pattern's total applies");
        assert_eq!(gpu.used, 1.0);
        assert_eq!(gpu.pattern.as_deref(), Some("gpu-*"));

        // Never declared, but in use: listed, with the default total.
        let undeclared = by("undeclared").expect("undeclared");
        assert_eq!(undeclared.used, 2.0);
        assert_eq!(
            undeclared.total, 1.0,
            "an undeclared resource's default total"
        );
        assert_eq!(undeclared.pattern, None);

        // Sorted by name, as the snapshot has always been.
        let names: Vec<&str> = rows.iter().map(|r| r.name.as_str()).collect();
        let mut sorted = names.clone();
        sorted.sort_unstable();
        assert_eq!(names, sorted, "rows are sorted by name");
    }

    /// The case the old `unwrap_or(0.0)` hid: a resource whose usage really is
    /// zero, and one whose usage is not. Both must be reported as themselves.
    #[test]
    fn zero_usage_is_the_resource_s_own_zero() {
        let s = sup_with_resources();
        let rows = s.resource_rows();
        let zero = rows.iter().find(|r| r.name == "exact").unwrap();
        let nonzero = rows.iter().find(|r| r.name == "gpu-0").unwrap();
        assert_eq!(zero.used, 0.0);
        assert_eq!(nonzero.used, 1.0);
        // The snapshot reports them the same way, with no fallback in between.
        let obj = s.resources_snapshot();
        assert_eq!(obj["exact"]["used"], serde_json::json!(0.0));
        assert_eq!(obj["gpu-0"]["used"], serde_json::json!(1.0));
    }

    /// The snapshot must be byte-identical to what the hand-built `json!`
    /// produced, because three endpoints return it as their response body. This
    /// re-implements the old code and compares, over a set that includes a
    /// pattern match and an undeclared resource.
    #[test]
    fn the_snapshot_is_identical_to_the_previous_implementation() {
        fn the_old_way(s: &Supervisor) -> serde_json::Value {
            let r = s.resources.lock().unwrap_or_else(|e| e.into_inner());
            let mut names: Vec<&String> = r.totals.keys().chain(r.used.keys()).collect();
            names.sort();
            names.dedup();
            serde_json::Value::Object(
                names
                    .into_iter()
                    .map(|n| {
                        let mut entry = json!({
                            "total": r.total(n),
                            "used": r.used.get(n).copied().unwrap_or(0.0),
                        });
                        if let Some(p) = r.pattern_for(n) {
                            entry["pattern"] = serde_json::Value::String(p.to_string());
                        }
                        (n.clone(), entry)
                    })
                    .collect(),
            )
        }

        let s = sup_with_resources();
        let old = the_old_way(&s);
        let new = s.resources_snapshot();
        assert_eq!(
            new, old,
            "the snapshot's shape changed for its three JSON callers"
        );
        // String comparison too, so key ordering is covered and not just values.
        assert_eq!(
            serde_json::to_string(&new).unwrap(),
            serde_json::to_string(&old).unwrap()
        );
    }

    #[test]
    fn no_resources_yields_no_rows_and_an_empty_object() {
        let s = sup(4);
        // Only whatever `Supervisor::new` declares by default.
        let rows = s.resource_rows();
        let obj = s.resources_snapshot();
        assert_eq!(
            rows.len(),
            obj.as_object().unwrap().len(),
            "rows and snapshot disagree when empty"
        );
    }

    #[test]
    fn declaring_a_resource_total_updates_the_row_and_the_snapshot() {
        let s = sup(4);
        let before = s.resource_rows();
        {
            let mut r = s.resources.lock().unwrap();
            r.insert_total("brand-new", 12.0);
            r.used.insert("brand-new".into(), 3.0);
        }
        let after = s.resource_rows();
        assert_eq!(after.len(), before.len() + 1, "the new resource is listed");
        let row = after.iter().find(|r| r.name == "brand-new").unwrap();
        assert_eq!(row.total, 12.0);
        assert_eq!(row.used, 3.0);
        let obj = s.resources_snapshot();
        assert_eq!(obj["brand-new"]["total"], serde_json::json!(12.0));
        assert_eq!(obj["brand-new"]["used"], serde_json::json!(3.0));
    }
}

/// Engine lifecycle and pool order: reaping retired engines, exit reasons,
/// churn accounting, spawn order and eviction, and spawn backoff.
#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    fn sup_with(max: usize, extra: serde_json::Value) -> Supervisor {
        let mut config =
            json!({"home": std::env::temp_dir(), "engine_scope": "module", "max_engines": max});
        if let (Some(c), Some(e)) = (config.as_object_mut(), extra.as_object()) {
            c.extend(e.clone());
        }
        let config: ServeConfig = serde_json::from_value(config).unwrap();
        Supervisor::new(&config)
    }

    fn sup(max: usize) -> Supervisor {
        sup_with(max, json!({}))
    }

    fn key(module: &str) -> EngineKey {
        EngineKey {
            source_dir: "/nonexistent".into(),
            module: module.into(),
            isolated: false,
            nice: 0,
        }
    }

    fn queued(run_id: i64, module: &str, order: i64) -> QueuedRun {
        QueuedRun {
            run_id,
            key: key(module),
            priority: 0,
            order,
            needs: Vec::new(),
            not_before: None,
            flow_id: 1,
            remote_ok: false,
            prefer_worker: None,
            prefer_until: 0,
            holds_processor: true,
        }
    }

    /// A local engine this server "spawned", optionally owning `child`.
    fn engine(id: &str, module: &str, child: Option<Child>) -> Engine {
        let pid = child.as_ref().map(|c| c.id());
        let mut e = Engine::new(id.into(), key(module), pid, child, false);
        e.polled = true;
        e
    }

    fn insert(s: &Supervisor, e: Engine) {
        s.inner.lock().unwrap().engines.insert(e.id.clone(), e);
    }

    #[cfg(unix)]
    fn sleeper(secs: &str) -> Child {
        Command::new("sleep")
            .arg(secs)
            .spawn()
            .expect("sleep starts")
    }

    /// Sweep until nothing is retiring, or give up after `limit`.
    #[cfg(unix)]
    fn sweep_until_reaped(s: &Supervisor, limit: Duration) {
        let end = Instant::now() + limit;
        while s.retiring_count() > 0 && Instant::now() < end {
            s.sweep();
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn decide(s: &Supervisor, engine_id: &str, module: &str) -> WorkDecision {
        s.take_work(engine_id, 1, &key(module), "")
    }

    fn exit_reason(d: WorkDecision) -> Option<ExitReason> {
        match d {
            WorkDecision::Exit(r) => Some(r),
            _ => None,
        }
    }

    // -- 1. reaping ----------------------------------------------------------

    #[cfg(unix)]
    #[test]
    fn retiring_an_engine_keeps_its_process_for_reaping() {
        let s = sup(2);
        insert(&s, engine("a", "etl", Some(sleeper("0"))));
        let mut inner = s.inner.lock().unwrap();
        assert!(inner.retire("a").is_some());
        assert!(!inner.engines.contains_key("a"));
        assert_eq!(inner.retiring.len(), 1, "its child waits to be reaped");
    }

    #[test]
    fn retiring_an_adopted_engine_holds_no_process() {
        let s = sup(2);
        let mut e = Engine::new("adopted-1".into(), key("etl"), Some(999_999), None, true);
        e.polled = true;
        insert(&s, e);
        s.forget_pid(999_999);
        let inner = s.inner.lock().unwrap();
        assert!(inner.engines.is_empty());
        assert!(inner.retiring.is_empty(), "not ours to wait on or kill");
    }

    /// Every removal of an engine goes through `retire`, so no future path can
    /// drop an owned `Child` unreaped. `sweep` is the one exception: it removes
    /// engines whose process already answered `try_wait`.
    #[test]
    fn no_engine_is_removed_without_retire() {
        let src = include_str!("supervisor.rs");
        // Line-ending agnostic: a Windows checkout has CRLF.
        let body = &src[..src.find("\nmod tests {").expect("test module")];
        let mut current_fn = "";
        let mut offenders = Vec::new();
        for (n, line) in body.lines().enumerate() {
            let t = line.trim_start();
            if let Some(rest) = t
                .strip_prefix("fn ")
                .or_else(|| t.strip_prefix("pub fn "))
                .or_else(|| t.strip_prefix("pub(crate) fn "))
            {
                current_fn = rest.split(['(', '<']).next().unwrap_or("");
            }
            if t.starts_with("//") {
                continue;
            }
            if (t.contains("engines.remove(") || t.contains("engines.retain("))
                && !matches!(current_fn, "retire" | "sweep")
            {
                offenders.push(format!("line {}: {} (in fn {current_fn})", n + 1, t));
            }
        }
        assert!(offenders.is_empty(), "use Inner::retire: {offenders:?}");
    }

    #[cfg(unix)]
    #[test]
    fn sweep_reaps_every_retired_engine() {
        let s = sup(4);
        // The retirement paths that take an engine out of the pool.
        let mut pids = Vec::new();
        for (id, module) in [
            ("a", "max"),
            ("b", "evicted"),
            ("c", "forget"),
            ("d", "pid"),
        ] {
            let e = engine(id, module, Some(sleeper("0")));
            pids.push(e.pid.unwrap());
            insert(&s, e);
        }
        s.inner
            .lock()
            .unwrap()
            .engines
            .get_mut("a")
            .unwrap()
            .runs_done = u32::MAX;
        assert_eq!(
            exit_reason(decide(&s, "a", "max")),
            Some(ExitReason::MaxRuns)
        );
        s.inner
            .lock()
            .unwrap()
            .engines
            .get_mut("b")
            .unwrap()
            .request_exit(ExitReason::Evicted);
        assert_eq!(
            exit_reason(decide(&s, "b", "evicted")),
            Some(ExitReason::Evicted)
        );
        s.forget_engine("c");
        s.forget_pid(pids[3]);
        assert_eq!(s.retiring_count(), 4);
        sweep_until_reaped(&s, Duration::from_secs(5));
        assert_eq!(s.retiring_count(), 0);
        assert_eq!(s.counters.reaped.load(Ordering::Relaxed), 4);
        for pid in pids {
            // A zombie still answers signal 0; a reaped process does not.
            assert!(!process::is_alive(pid), "pid {pid} was left a zombie");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_retired_engine_that_does_not_exit_is_killed_and_reaped() {
        let mut s = sup(2);
        s.retire_grace = Duration::from_millis(100);
        let e = engine("a", "etl", Some(sleeper("60")));
        let pid = e.pid.unwrap();
        insert(&s, e);
        s.forget_engine("a");
        s.sweep();
        assert_eq!(s.retiring_count(), 1, "still within its grace");
        std::thread::sleep(Duration::from_millis(150));
        s.sweep();
        assert_eq!(s.retiring_count(), 0);
        assert_eq!(s.counters.killed.load(Ordering::Relaxed), 1);
        assert!(!process::is_alive(pid));
    }

    /// A process leading its own group, as an engine is started, with a
    /// `sleep` it started in the background. Returns it and the sleep's pid.
    #[cfg(unix)]
    fn engine_with_a_program() -> (Child, u32) {
        use std::io::BufRead;
        use std::os::unix::process::CommandExt;
        let mut shell = Command::new("sh")
            .args(["-c", "sleep 600 & echo $!; wait"])
            .stdout(std::process::Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("sh starts");
        let mut line = String::new();
        std::io::BufReader::new(shell.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        (shell, line.trim().parse().unwrap())
    }

    /// Whether `pid` is gone within two seconds (an orphan is reaped by init).
    #[cfg(unix)]
    fn gone(pid: u32) -> bool {
        let until = Instant::now() + Duration::from_secs(2);
        while Instant::now() < until {
            if !process::is_alive(pid) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }

    #[cfg(unix)]
    #[test]
    fn a_retired_engine_that_does_not_exit_is_killed_with_what_it_started() {
        let mut s = sup(2);
        s.retire_grace = Duration::from_millis(100);
        let (shell, program) = engine_with_a_program();
        let e = engine("a", "etl", Some(shell));
        let pid = e.pid.unwrap();
        insert(&s, e);
        s.forget_engine("a");
        std::thread::sleep(Duration::from_millis(150));
        s.sweep();
        assert_eq!(s.counters.killed.load(Ordering::Relaxed), 1);
        assert!(!process::is_alive(pid));
        assert!(gone(program), "the program its run started outlived it");
    }

    #[cfg(unix)]
    #[test]
    fn an_engine_that_dies_mid_run_leaves_nothing_running() {
        let s = sup(2);
        let (shell, program) = engine_with_a_program();
        let mut e = engine("a", "etl", Some(shell));
        e.current_run = Some(7);
        let pid = e.pid.unwrap();
        insert(&s, e);
        // Killed alone, as the system kills a process for memory.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        let until = Instant::now() + Duration::from_secs(2);
        let mut crashed = Vec::new();
        while crashed.is_empty() && Instant::now() < until {
            crashed = s.sweep();
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            crashed.first().map(|c| c.0),
            Some(7),
            "the run goes to the crash path"
        );
        assert!(
            gone(program),
            "the program would run beside the crash rerun"
        );
    }

    #[cfg(unix)]
    #[test]
    fn an_engine_that_dies_idle_leaves_its_processes_alone() {
        let s = sup(2);
        let (shell, program) = engine_with_a_program();
        let e = engine("a", "etl", Some(shell));
        let pid = e.pid.unwrap();
        insert(&s, e);
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        let until = Instant::now() + Duration::from_secs(2);
        while s.inner.lock().unwrap().engines.contains_key("a") && Instant::now() < until {
            s.sweep();
            std::thread::sleep(Duration::from_millis(20));
        }
        let alive = process::is_alive(program);
        unsafe { libc::kill(program as libc::pid_t, libc::SIGKILL) };
        assert!(alive, "an idle engine's leftovers are not signalled");
    }

    #[cfg(unix)]
    #[test]
    fn a_busy_draining_engine_is_never_retired() {
        let mut s = sup(2);
        s.retire_grace = Duration::ZERO;
        let mut e = engine("a", "etl", Some(sleeper("60")));
        let pid = e.pid.unwrap();
        e.current_run = Some(7);
        e.drained_at = Some(Instant::now());
        e.request_exit(ExitReason::OverCapacity);
        insert(&s, e);
        s.sweep();
        s.sweep();
        assert!(s.inner.lock().unwrap().engines.contains_key("a"));
        assert_eq!(s.retiring_count(), 0);
        assert!(process::is_alive(pid), "its run is not interrupted");
        // Clean up the sleeper.
        let mut inner = s.inner.lock().unwrap();
        let mut child = inner.engines.get_mut("a").unwrap().child.take().unwrap();
        let _ = child.kill();
        let _ = child.wait();
    }

    /// Take the sleeper back out of the pool and end it.
    #[cfg(unix)]
    fn end_child(s: &Supervisor, id: &str) {
        let child = s
            .inner
            .lock()
            .unwrap()
            .engines
            .get_mut(id)
            .and_then(|e| e.child.take());
        if let Some(mut c) = child {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// An exit the engine never received: it asks again and gets its own
    /// process back, so the grace period cannot kill it mid-run.
    #[cfg(unix)]
    #[test]
    fn an_engine_that_missed_its_exit_keeps_its_process() {
        let mut s = sup(2);
        s.retire_grace = Duration::ZERO;
        let mut e = engine("a", "etl", Some(sleeper("60")));
        let pid = e.pid.unwrap();
        e.request_exit(ExitReason::Evicted);
        insert(&s, e);
        assert_eq!(
            exit_reason(decide(&s, "a", "etl")),
            Some(ExitReason::Evicted)
        );
        assert_eq!(s.retiring_count(), 1);
        // The response was lost; the engine polls again.
        assert!(matches!(decide(&s, "a", "etl"), WorkDecision::Wait));
        assert_eq!(s.retiring_count(), 0, "its process came back");
        {
            let inner = s.inner.lock().unwrap();
            let e = &inner.engines["a"];
            assert!(e.child.is_some() && !e.adopted);
        }
        s.sweep();
        assert!(process::is_alive(pid), "not killed after the grace period");
        end_child(&s, "a");
    }

    /// The same, when the engine polls while `sweep` has the retiring list
    /// outside the lock: the kill step gives the process back instead.
    #[cfg(unix)]
    #[test]
    fn an_engine_that_polls_during_a_sweep_is_not_killed() {
        let mut s = sup(2);
        s.retire_grace = Duration::ZERO;
        let mut e = engine("a", "etl", Some(sleeper("60")));
        let pid = e.pid.unwrap();
        e.request_exit(ExitReason::Evicted);
        insert(&s, e);
        let _ = decide(&s, "a", "etl");
        let taken = std::mem::take(&mut s.inner.lock().unwrap().retiring);
        // Polls now: not found in `retiring`, so adopted without a process.
        assert!(matches!(decide(&s, "a", "etl"), WorkDecision::Wait));
        s.reap(taken);
        assert_eq!(s.counters.killed.load(Ordering::Relaxed), 0);
        assert!(process::is_alive(pid));
        {
            let inner = s.inner.lock().unwrap();
            assert!(
                inner.engines["a"].child.is_some(),
                "the process went back to its engine"
            );
            assert!(inner.retiring.is_empty());
        }
        end_child(&s, "a");
    }

    // -- 2. exit reasons -----------------------------------------------------

    #[test]
    fn exit_reasons_follow_the_check_order() {
        let s = sup(4);
        // Asked to exit and over its run limit: the request wins.
        let mut e = engine("a", "etl", None);
        e.runs_done = u32::MAX;
        e.request_exit(ExitReason::OverCapacity);
        insert(&s, e);
        assert_eq!(
            exit_reason(decide(&s, "a", "etl")),
            Some(ExitReason::OverCapacity)
        );
        // An eviction mark with no recorded reason reads as evicted.
        let mut e = engine("b", "etl", None);
        e.exit_requested = true;
        insert(&s, e);
        assert_eq!(
            exit_reason(decide(&s, "b", "etl")),
            Some(ExitReason::Evicted)
        );
        // Run limit.
        let mut e = engine("c", "etl", None);
        e.runs_done = u32::MAX;
        insert(&s, e);
        assert_eq!(
            exit_reason(decide(&s, "c", "etl")),
            Some(ExitReason::MaxRuns)
        );
        assert_eq!(s.counters.exited(ExitReason::MaxRuns), 1);
        assert_eq!(s.counters.exited(ExitReason::Evicted), 1);
    }

    #[test]
    fn an_engine_whose_module_changed_exits_as_stale() {
        let dir = std::env::temp_dir().join(format!("cereyan-stale-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("mod_stale.py");
        std::fs::write(&path, "x = 1\n").unwrap();
        let k = EngineKey {
            source_dir: dir.display().to_string(),
            module: "mod_stale".into(),
            isolated: false,
            nice: 0,
        };
        let s = sup(2);
        let mut e = Engine::new("a".into(), k.clone(), None, None, false);
        e.polled = true;
        insert(&s, e);
        let later = SystemTime::now() + Duration::from_secs(60);
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(later)
            .unwrap();
        s.mtimes.lock().unwrap().clear();
        let d = s.take_work("a", 1, &k, "");
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(exit_reason(d), Some(ExitReason::StaleModule));
    }

    #[test]
    fn shrinking_the_pool_tells_engines_they_are_over_capacity() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup(2);
        insert(&s, engine("a", "etl", None));
        insert(&s, engine("b", "etl", None));
        s.set_max_engines(1);
        s.set_warm_engines(1);
        let reasons: Vec<_> = ["a", "b"]
            .iter()
            .filter_map(|id| exit_reason(decide(&s, id, "etl")))
            .collect();
        assert_eq!(reasons, vec![ExitReason::OverCapacity]);
    }

    #[test]
    fn a_worker_engine_exits_when_its_worker_goes_offline() {
        let s = sup(2);
        {
            let mut inner = s.inner.lock().unwrap();
            inner.workers.insert(
                3,
                WorkerSlot {
                    name: "w3".into(),
                    processors: 2,
                    state: "draining".into(),
                    eligible: Default::default(),
                    last_seen: Instant::now(),
                    commands: Vec::new(),
                    broken: Default::default(),
                    next_engine: 0,
                },
            );
        }
        assert_eq!(
            exit_reason(decide(&s, "w3-1", "etl")),
            Some(ExitReason::WorkerOffline)
        );
    }

    #[test]
    fn more_modules_than_engines_is_warned_about() {
        let w = sizing_warning(9, 4).expect("warned");
        assert!(w.contains("9 flow modules share 4 warm engine(s)"), "{w}");
        assert_eq!(sizing_warning(4, 4), None, "one engine each is enough");
        assert_eq!(sizing_warning(2, 4), None);
        assert_eq!(sizing_warning(0, 1), None, "unknown count");
    }

    #[test]
    fn exit_reasons_serialise_in_snake_case() {
        for r in ExitReason::ALL {
            assert_eq!(serde_json::to_value(r).unwrap(), json!(r.as_str()));
        }
    }

    #[test]
    fn churn_is_reported_once_per_module_per_minute() {
        let s = sup(2);
        let mut inner = s.inner.lock().unwrap();
        let lines: Vec<u32> = (0..40)
            .filter_map(|_| inner.note_churn("flows.options"))
            .collect();
        assert_eq!(
            lines,
            vec![CHURN_LOG_THRESHOLD + 1],
            "one line, when it crosses"
        );
        assert_eq!(inner.note_churn("flows.pnl"), None, "counted per module");
        // A new minute starts a new window.
        inner.churn.get_mut("flows.options").unwrap().window_start -= CHURN_WINDOW;
        let again: Vec<u32> = (0..40)
            .filter_map(|_| inner.note_churn("flows.options"))
            .collect();
        assert_eq!(again.len(), 1);
        assert!(
            !ExitReason::MaxRuns.is_churn(),
            "normal retirement is not churn"
        );
        let line = churn_line("flows.options", 40, 4, 9);
        for part in [
            "flows.options",
            "40 times",
            "max_engines=4",
            "modules with queued runs=9",
        ] {
            assert!(line.contains(part), "{line}");
        }
    }

    // -- 3. pool order and eviction -----------------------------------------

    /// An idle engine of `module` that has served a run, idle for `idle_secs`.
    fn served(id: &str, module: &str, idle_secs: u64) -> Engine {
        let mut e = engine(id, module, None);
        e.runs_done = 1;
        e.idle_since = Instant::now() - Duration::from_secs(idle_secs);
        e
    }

    fn plan(s: &Supervisor) -> Vec<String> {
        let (mut demand, _) = s.collect_demand();
        let mut inner = s.inner.lock().unwrap();
        let (spawns, _) = s.plan_capacity(&mut inner, &mut demand);
        let keys: Vec<EngineKey> = spawns.iter().map(|(_, k)| k.clone()).collect();
        inner.finish_starting(&keys);
        keys.into_iter().map(|k| k.module).collect()
    }

    fn evicted(s: &Supervisor) -> Vec<String> {
        let inner = s.inner.lock().unwrap();
        let mut v: Vec<String> = inner
            .engines
            .values()
            .filter(|e| e.exit_reason == Some(ExitReason::Evicted))
            .map(|e| e.id.clone())
            .collect();
        v.sort();
        v
    }

    #[test]
    fn demand_is_in_line_order() {
        let s = sup(8);
        for (i, m) in ["c", "a", "b", "a", "c"].iter().enumerate() {
            s.enqueue(queued(i as i64 + 1, m, i as i64));
        }
        let (demand, _) = s.collect_demand();
        let order: Vec<(&str, usize)> = demand
            .iter()
            .map(|d| (d.key.module.as_str(), d.pending))
            .collect();
        assert_eq!(order, vec![("c", 2), ("a", 2), ("b", 1)]);
    }

    #[test]
    fn a_full_pool_frees_its_slot_for_the_module_heading_the_line() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup(2);
        insert(&s, served("b", "b", 50));
        insert(&s, served("c", "c", 2));
        s.enqueue(queued(1, "a", 1));
        s.enqueue(queued(2, "d", 2));
        assert_eq!(plan(&s), vec!["a"], "the head of the line, and only it");
        assert_eq!(evicted(&s), vec!["b"], "the engine idle longest");
    }

    #[test]
    fn engines_that_have_not_served_a_run_are_not_evicted() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup(2);
        insert(&s, engine("b", "b", None));
        let mut busy = served("c", "c", 99);
        busy.current_run = Some(42);
        insert(&s, busy);
        s.enqueue(queued(1, "a", 1));
        assert!(plan(&s).is_empty(), "nothing to evict: the run waits");
        assert!(evicted(&s).is_empty());
    }

    #[test]
    fn a_fresh_engine_takes_its_own_run_before_yielding() {
        let s = sup(1);
        insert(&s, engine("b", "b", None));
        s.enqueue(queued(1, "a", 1));
        s.enqueue(queued(2, "b", 2));
        assert!(matches!(decide(&s, "b", "b"), WorkDecision::Run(2)));
    }

    #[test]
    fn an_engine_that_has_served_yields_to_the_head_of_the_line() {
        let s = sup(1);
        insert(&s, served("b", "b", 1));
        s.enqueue(queued(1, "a", 1));
        s.enqueue(queued(2, "b", 2));
        assert_eq!(exit_reason(decide(&s, "b", "b")), Some(ExitReason::Yielded));
        assert_eq!(s.counters.exited(ExitReason::Yielded), 1);
    }

    #[test]
    fn a_fresh_engine_with_nothing_of_its_own_yields() {
        let s = sup(1);
        insert(&s, engine("b", "b", None));
        s.enqueue(queued(1, "a", 1));
        assert_eq!(exit_reason(decide(&s, "b", "b")), Some(ExitReason::Yielded));
    }

    // -- 4. spawn backoff ---------------------------------------------------

    #[test]
    fn spawn_backoff_doubles_to_a_minute_and_resets() {
        let b = SpawnBackoff::default();
        let waits: Vec<u64> = (0..8).map(|_| b.failed_at(0).as_secs()).collect();
        assert_eq!(waits, vec![1, 2, 4, 8, 16, 32, 60, 60]);
        assert!(b.blocked_at(59_999));
        assert!(!b.blocked_at(60_000));
        assert_eq!(b.consecutive_failures(), 8);
        b.succeeded();
        assert_eq!(b.consecutive_failures(), 0);
        assert!(!b.blocked_at(0));
    }

    #[test]
    fn unhealthy_only_while_failures_are_recent() {
        let b = SpawnBackoff::default();
        b.failed_at(0);
        b.failed_at(1_000);
        assert!(!b.unhealthy_at(1_000), "two failures are not enough");
        b.failed_at(3_000);
        assert!(b.unhealthy_at(3_000));
        let limit = SPAWN_UNHEALTHY_FOR.as_millis() as u64;
        assert!(b.unhealthy_at(3_000 + limit - 1));
        // Nothing left to start, so nothing retried: the failure ages out.
        assert!(!b.unhealthy_at(3_000 + limit));
        // A new failure while still trying makes it unhealthy again.
        b.failed_at(3_000 + limit);
        assert!(b.unhealthy_at(3_000 + limit));
    }

    #[test]
    fn a_failed_spawn_stops_the_batch_and_backs_off() {
        let s = sup_with(4, json!({"python": "/nonexistent/python"}));
        let requests: Vec<(String, EngineKey)> =
            (0..3).map(|i| (format!("e{i}"), key("etl"))).collect();
        assert!(s.spawn_all(requests).is_empty());
        assert_eq!(
            s.counters.spawn_failed.load(Ordering::Relaxed),
            1,
            "one try, not three"
        );
        assert!(s.spawn_backoff.blocked());
    }

    #[test]
    fn nothing_is_started_or_evicted_while_backed_off() {
        let s = sup(1);
        insert(&s, served("b", "b", 50));
        s.enqueue(queued(1, "a", 1));
        s.spawn_backoff.failed();
        assert!(plan(&s).is_empty());
        assert!(evicted(&s).is_empty());
    }
}

/// What `GET /api/engines` and the engine listings report.
#[cfg(test)]
mod observability_tests {
    use super::*;

    fn sup() -> Supervisor {
        let config: ServeConfig = serde_json::from_value(
            json!({"home": std::env::temp_dir(), "engine_scope": "module", "max_engines": 4}),
        )
        .unwrap();
        Supervisor::new(&config)
    }

    fn engine(id: &str, module: &str) -> Engine {
        let key = EngineKey {
            source_dir: "/nonexistent".into(),
            module: module.into(),
            isolated: false,
            nice: 0,
        };
        Engine::new(id.into(), key, None, None, false)
    }

    fn status_of(s: &Supervisor, id: &str) -> EngineInfo {
        s.engines_snapshot()
            .into_iter()
            .find(|e| e.id == id)
            .expect("listed")
    }

    #[test]
    fn every_status_is_reported() {
        let s = sup();
        {
            let mut inner = s.inner.lock().unwrap();
            // Started, never asked for work.
            inner
                .engines
                .insert("starting".into(), engine("starting", "a"));
            let mut idle = engine("idle", "b");
            idle.polled = true;
            inner.engines.insert("idle".into(), idle);
            let mut running = engine("running", "c");
            running.polled = true;
            running.current_run = Some(42);
            inner.engines.insert("running".into(), running);
            let mut draining = engine("draining", "d");
            draining.polled = true;
            draining.current_run = Some(43);
            draining.drained_at = Some(Instant::now());
            draining.request_exit(ExitReason::OverCapacity);
            inner.engines.insert("draining".into(), draining);
            let mut exiting = engine("exiting", "e");
            exiting.polled = true;
            exiting.runs_done = 1;
            exiting.request_exit(ExitReason::Evicted);
            inner.engines.insert("exiting".into(), exiting);
        }
        for (id, status) in [
            ("starting", "starting"),
            ("idle", "idle"),
            ("running", "running"),
            ("draining", "draining"),
            ("exiting", "exiting"),
        ] {
            assert_eq!(status_of(&s, id).status, status, "{id}");
        }
        let running = status_of(&s, "running");
        assert_eq!(running.current_run, Some(42));
        assert_eq!(running.idle_secs, None, "busy engines have no idle time");
        assert_eq!(running.host, "server");
        assert_eq!(status_of(&s, "idle").idle_secs, Some(0));
        assert_eq!(
            status_of(&s, "exiting").exit_reason,
            Some(ExitReason::Evicted)
        );
        assert_eq!(
            status_of(&s, "draining").exit_reason,
            Some(ExitReason::OverCapacity)
        );
        assert_eq!(status_of(&s, "idle").exit_reason, None);
        assert!(!status_of(&s, "starting").polled);
    }

    #[cfg(unix)]
    #[test]
    fn the_report_lists_unreaped_processes_and_counters() {
        let s = sup();
        let child = Command::new("sleep").arg("60").spawn().unwrap();
        let mut e = engine("gone", "a");
        e.pid = Some(child.id());
        e.child = Some(child);
        e.polled = true;
        e.runs_done = u32::MAX;
        s.inner.lock().unwrap().engines.insert("gone".into(), e);
        let key = s.inner.lock().unwrap().engines["gone"].key.clone();
        assert!(matches!(
            s.take_work("gone", 1, &key, ""),
            WorkDecision::Exit(ExitReason::MaxRuns)
        ));
        let report = s.engines_report();
        assert!(report.engines.is_empty());
        assert_eq!(report.retiring.len(), 1);
        assert_eq!(report.retiring[0].id, "gone");
        assert_eq!(report.counters.exited["max_runs"], 1);
        assert_eq!(report.counters.exited.len(), ExitReason::ALL.len());
        let body = serde_json::to_value(&report).unwrap();
        assert_eq!(body["counters"]["exited"]["evicted"], 0);
        // Clean up the sleeper.
        let mut r = s.inner.lock().unwrap().retiring.pop().unwrap();
        let _ = r.child.kill();
        let _ = r.child.wait();
    }
}

/// Processors and warm engines: two budgets, `holds_processor`, engines on jobs.
#[cfg(test)]
mod warm_engine_tests {
    use super::*;

    fn sup_with(extra: serde_json::Value) -> Supervisor {
        let mut config =
            json!({"home": std::env::temp_dir(), "engine_scope": "module", "max_engines": 1});
        if let (Some(c), Some(e)) = (config.as_object_mut(), extra.as_object()) {
            c.extend(e.clone());
        }
        let config: ServeConfig = serde_json::from_value(config).unwrap();
        Supervisor::new(&config)
    }

    fn key(module: &str) -> EngineKey {
        EngineKey {
            source_dir: "/nonexistent".into(),
            module: module.into(),
            isolated: false,
            nice: 0,
        }
    }

    fn queued(run_id: i64, module: &str, order: i64) -> QueuedRun {
        QueuedRun {
            run_id,
            key: key(module),
            priority: 0,
            order,
            needs: Vec::new(),
            not_before: None,
            flow_id: 1,
            remote_ok: false,
            prefer_worker: None,
            prefer_until: 0,
            holds_processor: true,
        }
    }

    /// An idle engine of `module` that has served a run.
    fn served(id: &str, module: &str, idle_secs: u64) -> Engine {
        let mut e = Engine::new(id.into(), key(module), None, None, false);
        e.polled = true;
        e.runs_done = 1;
        e.idle_since = Instant::now() - Duration::from_secs(idle_secs);
        e
    }

    fn insert(s: &Supervisor, e: Engine) {
        s.inner.lock().unwrap().engines.insert(e.id.clone(), e);
    }

    fn decide(s: &Supervisor, id: &str, module: &str) -> WorkDecision {
        s.take_work(id, 1, &key(module), "")
    }

    fn run_of(d: WorkDecision) -> Option<i64> {
        match d {
            WorkDecision::Run(id) => Some(id),
            _ => None,
        }
    }

    /// Two processors, four warm engines with work each: two run, two wait
    /// warm (no exit), and a finished run lets a waiting engine in.
    #[test]
    fn engines_wait_warm_for_a_processor() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 4}));
        for (i, m) in ["a", "b", "c", "d"].iter().enumerate() {
            insert(&s, served(m, m, 0));
            s.enqueue(queued(i as i64 + 1, m, i as i64));
        }
        let ran: Vec<_> = ["a", "b"]
            .iter()
            .filter_map(|m| run_of(decide(&s, m, m)))
            .collect();
        assert_eq!(ran, vec![1, 2]);
        for m in ["c", "d"] {
            assert!(
                matches!(decide(&s, m, m), WorkDecision::Wait),
                "{m} waits, warm"
            );
        }
        assert_eq!(s.inner.lock().unwrap().engines.len(), 4, "nobody exits");
        assert_eq!(s.counters.exited(ExitReason::Yielded), 0);
        s.run_finished(1);
        assert!(
            matches!(decide(&s, "c", "c"), WorkDecision::Wait),
            "a's processor is its own until a asks for work again"
        );
        assert!(matches!(decide(&s, "a", "a"), WorkDecision::Wait));
        assert_eq!(
            run_of(decide(&s, "c", "c")),
            Some(3),
            "the freed processor is taken"
        );
        assert_eq!(
            s.counters.spawned.load(Ordering::Relaxed),
            0,
            "no engine was started"
        );
    }

    /// One processor free, idle engines for A and B, A earlier in line: B
    /// asking first does not take it.
    #[test]
    fn a_free_processor_goes_to_the_earlier_run() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        insert(&s, served("a", "a", 0));
        insert(&s, served("b", "b", 0));
        s.enqueue(queued(1, "a", 1));
        s.enqueue(queued(2, "b", 2));
        assert!(
            matches!(decide(&s, "b", "b"), WorkDecision::Wait),
            "B leaves it to A"
        );
        assert_eq!(run_of(decide(&s, "a", "a")), Some(1));
        assert!(
            matches!(decide(&s, "b", "b"), WorkDecision::Wait),
            "and now none is free"
        );
    }

    /// With every processor busy, a run that holds none still starts.
    #[test]
    fn a_run_that_holds_no_processor_starts_when_processors_are_full() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 3}));
        insert(&s, served("busy", "etl", 0));
        insert(&s, served("w", "stream", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "busy", "etl")), Some(1));
        let mut watch = queued(2, "stream", 2);
        watch.holds_processor = false;
        s.enqueue(watch);
        assert_eq!(
            run_of(decide(&s, "w", "stream")),
            Some(2),
            "starts beside the busy one"
        );
        let inner = s.inner.lock().unwrap();
        assert!(!inner.engines["w"].holds_processor);
        assert_eq!(inner.processors_busy(), 1, "only the etl run holds one");
    }

    /// A job waits for a processor like a run.
    #[test]
    fn a_job_waits_for_a_processor() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        insert(&s, served("busy", "etl", 0));
        insert(&s, served("hooks", "a", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "busy", "etl")), Some(1));
        s.inner.lock().unwrap().jobs.push_back(QueuedJob {
            key: key("a"),
            payload: json!({"kind": "hooks"}),
        });
        assert!(matches!(decide(&s, "hooks", "a"), WorkDecision::Wait));
        s.run_finished(1);
        assert!(
            matches!(decide(&s, "busy", "etl"), WorkDecision::Wait),
            "back from its run"
        );
        assert!(matches!(decide(&s, "hooks", "a"), WorkDecision::Job(_)));
    }

    /// The engines `ensure_capacity` would start now, by module.
    fn plan(s: &Supervisor) -> Vec<String> {
        let (mut demand, _) = s.collect_demand();
        let mut inner = s.inner.lock().unwrap();
        let (spawns, _) = s.plan_capacity(&mut inner, &mut demand);
        let keys: Vec<EngineKey> = spawns.iter().map(|(_, k)| k.clone()).collect();
        inner.finish_starting(&keys);
        keys.into_iter().map(|k| k.module).collect()
    }

    #[test]
    fn a_deep_backlog_of_one_module_gets_no_more_engines_than_can_run() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 8}));
        s.enqueue_many((1..=100).map(|i| queued(i, "etl", i)).collect());
        assert_eq!(plan(&s), vec!["etl", "etl"]);
        // Runs that hold no processor each want an engine of their own.
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 8}));
        s.enqueue_many(
            (1..=3)
                .map(|i| {
                    let mut q = queued(i, "stream", i);
                    q.holds_processor = false;
                    q
                })
                .collect(),
        );
        assert_eq!(plan(&s).len(), 3);
    }

    #[test]
    fn a_warm_engine_starts_for_a_run_waiting_only_on_a_processor() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 3}));
        insert(&s, served("busy", "etl", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "busy", "etl")), Some(1));
        s.enqueue(queued(2, "report", 2));
        assert_eq!(plan(&s), vec!["report"], "warmed ahead of a free processor");
        assert!(evicted_none(&s));
    }

    fn evicted_none(s: &Supervisor) -> bool {
        s.inner
            .lock()
            .unwrap()
            .engines
            .values()
            .all(|e| !e.exit_requested)
    }

    /// The spec's scenario: one processor busy, an idle warm engine for the
    /// waiting run's module; and warm engines full with no engine for it.
    #[test]
    fn waiting_runs_say_what_they_wait_for() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        insert(&s, served("busy", "etl", 0));
        insert(&s, served("idle", "report", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "busy", "etl")), Some(1));
        s.enqueue(queued(2, "report", 2));
        let marks = s.take_waiting_marks();
        assert_eq!(marks, vec![(2, NO_FREE_PROCESSOR.to_string())]);
        let (_, line, _) = s.queue_snapshot(10);
        assert_eq!(line[0].reason.as_deref(), Some(NO_FREE_PROCESSOR));
        // A run that holds no processor, for a module with no engine, while
        // both warm engines are busy: it waits for a warm engine.
        {
            let mut inner = s.inner.lock().unwrap();
            let e = inner.engines.get_mut("idle").unwrap();
            e.current_run = Some(77);
            e.holds_processor = false;
        }
        let mut watch = queued(3, "stream", 3);
        watch.holds_processor = false;
        s.enqueue(watch);
        let marks = s.take_waiting_marks();
        assert!(
            marks.contains(&(3, NO_WARM_ENGINE.to_string())),
            "{marks:?}"
        );
        assert!(!marks.iter().any(|(_, r)| r == "no engine slot"));
    }

    /// The listing marks a run that holds no processor, and the busy-processor
    /// gauge counts runs and jobs that hold one.
    #[test]
    fn the_listing_and_the_gauge_tell_processor_runs_apart() {
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 4}));
        insert(&s, served("etl", "etl", 0));
        insert(&s, served("w", "stream", 0));
        insert(&s, served("hooks", "a", 0));
        s.enqueue(queued(1, "etl", 1));
        let mut watch = queued(2, "stream", 2);
        watch.holds_processor = false;
        s.enqueue(watch);
        assert_eq!(run_of(decide(&s, "etl", "etl")), Some(1));
        assert_eq!(run_of(decide(&s, "w", "stream")), Some(2));
        s.inner.lock().unwrap().jobs.push_back(QueuedJob {
            key: key("a"),
            payload: json!({}),
        });
        assert!(matches!(decide(&s, "hooks", "a"), WorkDecision::Job(_)));
        let snap = s.engines_snapshot();
        let by_id = |id: &str| snap.iter().find(|e| e.id == id).unwrap();
        assert!(by_id("etl").holds_processor);
        assert!(!by_id("w").holds_processor && by_id("w").status == "running");
        assert_eq!(
            crate::metrics::processors_busy_of(&snap),
            2,
            "etl's run and the job"
        );
        assert_eq!(s.processors_busy(), 2, "the supervisor agrees");
    }

    /// An earlier run whose module has a busy engine does not make an idle
    /// engine give up its warm slot: that would only start a second copy.
    #[test]
    fn an_engine_does_not_yield_to_a_module_that_has_one() {
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 2}));
        insert(&s, served("a", "a", 0));
        insert(&s, served("b", "b", 0));
        s.enqueue(queued(1, "a", 1));
        assert_eq!(run_of(decide(&s, "a", "a")), Some(1));
        s.enqueue(queued(2, "a", 2)); // a's engine is busy with run 1
        s.enqueue(queued(3, "b", 3));
        assert_eq!(
            run_of(decide(&s, "b", "b")),
            Some(3),
            "b runs its own, no yield"
        );
        assert_eq!(s.counters.exited(ExitReason::Yielded), 0);
    }

    /// With warm engines full, a duplicate is evicted before any module's only
    /// engine.
    #[test]
    fn eviction_takes_a_duplicate_before_a_modules_only_engine() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 3}));
        insert(&s, served("lonely", "b", 99)); // idle longest, but b's only engine
        insert(&s, served("c1", "c", 5));
        insert(&s, served("c2", "c", 1));
        let inner = s.inner.lock().unwrap();
        assert_eq!(inner.eviction_victim(&key("a")).as_deref(), Some("c1"));
    }

    /// Every module in line gets its first engine before any gets a second.
    #[test]
    fn every_module_gets_an_engine_before_any_gets_two() {
        if cpu_count() < 2 {
            return;
        }
        // Module a alone could use two engines (two processors), but three
        // warm engines go first to one each.
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 3}));
        for (i, m) in ["a", "a", "a", "b", "c"].iter().enumerate() {
            s.enqueue(queued(i as i64 + 1, m, i as i64));
        }
        let mut started = plan(&s);
        started.sort();
        assert_eq!(started, vec!["a", "b", "c"]);
    }

    /// Processors full but warm engines with room: a run that may go remote
    /// is offered to a worker, not kept for a local engine to warm up and wait.
    #[test]
    fn runs_spill_to_workers_when_processors_are_full() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 3}));
        s.sync_worker(7, "w7", 2, "online", [1i64].into_iter().collect());
        insert(&s, served("busy", "etl", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "busy", "etl")), Some(1));
        let mut remote = queued(2, "report", 2);
        remote.remote_ok = true;
        s.enqueue(remote);
        let (mut demand, _) = s.collect_demand();
        let mut inner = s.inner.lock().unwrap();
        let (_, spills) = s.plan_capacity(&mut inner, &mut demand);
        assert_eq!(
            spills
                .iter()
                .map(|(k, n, _)| (k.module.as_str(), *n))
                .collect::<Vec<_>>(),
            vec![("report", 1)]
        );
    }

    fn limited(run_id: i64, module: &str, order: i64, resource: &str) -> QueuedRun {
        let mut q = queued(run_id, module, order);
        q.needs = vec![(resource.to_string(), 1.0)];
        q
    }

    /// Demand counts queued runs against what their resources leave free
    /// together, in line order.
    #[test]
    fn demand_follows_resource_limits() {
        let pending = |s: &Supervisor| -> Vec<(String, usize)> {
            let (demand, _) = s.collect_demand();
            demand
                .into_iter()
                .map(|d| (d.key.module, d.pending))
                .collect()
        };
        // Three queued runs of a one-at-a-time flow: one engine's worth.
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 8}));
        s.set_total("flow:p/f", 1.0);
        for i in 1..=3 {
            s.enqueue(limited(i, "f", i, "flow:p/f"));
        }
        assert_eq!(pending(&s), vec![("f".to_string(), 1)]);
        // A resource shared by two modules: the two runs first in line.
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 8}));
        s.set_total("db", 2.0);
        for (i, m) in ["a", "b", "a", "b", "a"].iter().enumerate() {
            s.enqueue(limited(i as i64 + 1, m, i as i64, "db"));
        }
        assert_eq!(
            pending(&s),
            vec![("a".to_string(), 1), ("b".to_string(), 1)]
        );
        // In use already: nothing more fits.
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 8}));
        s.set_total("db", 1.0);
        s.try_acquire(99, &[("db".into(), 1.0)]).unwrap();
        s.enqueue(limited(1, "a", 1, "db"));
        assert!(pending(&s).is_empty(), "a blocked run creates no demand");
        // Runs without needs are counted as before.
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 8}));
        for i in 1..=4 {
            s.enqueue(queued(i, "etl", i));
        }
        assert_eq!(pending(&s), vec![("etl".to_string(), 4)]);
    }

    /// An engine whose run ended on the server is busy until it asks for
    /// work: not available to dispatch, not evictable, and its processor is
    /// held. Another engine is started for a queued run of its module.
    #[test]
    fn an_engine_is_busy_until_it_asks_for_work_again() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 4}));
        insert(&s, served("a", "etl", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(1));
        // Ended by the server (a cancel, say); the engine has not come back.
        s.run_finished(1);
        {
            let inner = s.inner.lock().unwrap();
            let e = &inner.engines["a"];
            assert!(e.finishing && e.is_busy() && e.status() == "running");
            assert_eq!(inner.processors_busy(), 1);
            assert!(!inner.idle_engine_keys().contains(&key("etl")));
            assert_eq!(inner.eviction_victim(&key("other")), None);
        }
        assert_eq!(
            s.engines_snapshot()[0].idle_secs,
            None,
            "not listed as idle"
        );
        s.enqueue(queued(2, "etl", 2));
        assert_eq!(
            plan(&s),
            vec!["etl"],
            "another engine, since this one is not back"
        );
        // It asks for work: idle again, and takes the run itself.
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(2));
        assert!(!s.inner.lock().unwrap().engines["a"].finishing);
    }

    /// The cancellation escalation leaves alone a process that no longer holds
    /// the run being cancelled: the engine has moved on, and may be executing
    /// another run. The run itself is ended.
    #[cfg(unix)]
    #[test]
    fn an_engine_that_let_go_is_not_terminated_for_the_old_run() {
        use crate::api::flows::list_flows_tests::state_with_flows;
        let dir = tempfile::TempDir::new().unwrap();
        let state = state_with_flows(&dir, &[("p", "etl", None, None)]);
        let flow = state.store.list_flows(None).unwrap().remove(0);
        let (id, _) = state
            .store
            .create_run_full(cereyan_store::CreateRun {
                flow_id: flow.id,
                name: "old".into(),
                parameters: "{}".into(),
                tags: "[]".into(),
                created_by: "test".into(),
                initial_state: Some(State::new(StateType::Scheduled)),
                ..Default::default()
            })
            .unwrap();
        for next in [
            StateType::Pending,
            StateType::Running,
            StateType::Cancelling,
        ] {
            state.transition_run(id, State::new(next), false).unwrap();
        }
        // The engine that ran it: alive, and no longer holding the run.
        let mut engine = Command::new("sleep").arg("60").spawn().unwrap();
        let pid = engine.id();
        state.index.update(id, |r| {
            r.engine_pid = Some(pid);
            r.cancel_requested = true;
            r.cancelling_since = Some(Instant::now() - state.supervisor.cancel_grace * 3);
        });
        assert!(state.supervisor.engine_for_run(id).is_none());
        supervise_once(&state);
        let run = state.store.get_run(id).unwrap().unwrap();
        assert_eq!(run.state.state_type, StateType::Cancelled);
        assert_ne!(run.state.message.as_deref(), Some("killed"));
        assert!(
            process::is_alive(pid),
            "the engine was signalled for a run it let go of"
        );
        assert!(matches!(engine.try_wait(), Ok(None)), "still running");
        let _ = engine.kill();
        let _ = engine.wait();
    }

    /// When the engine itself reports the run's end it is past the body: its
    /// processor is free at once, without waiting for its next poll.
    #[test]
    fn an_engine_that_reports_the_end_is_idle_at_once() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        insert(&s, served("a", "etl", 0));
        insert(&s, served("b", "report", 0));
        s.enqueue(queued(1, "etl", 1));
        s.enqueue(queued(2, "report", 2));
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(1));
        s.run_finished(1);
        assert!(
            matches!(decide(&s, "b", "report"), WorkDecision::Wait),
            "still a's"
        );
        s.engine_reported_end(1);
        assert!(!s.inner.lock().unwrap().engines["a"].is_busy());
        assert_eq!(run_of(decide(&s, "b", "report")), Some(2));
        // Reporting the end of some other run changes nothing.
        s.run_finished(2);
        s.engine_reported_end(99);
        assert!(s.inner.lock().unwrap().engines["b"].finishing);
    }

    /// The usual completion: the engine's own report ends the run, and its
    /// processor is free in that same step, with nothing left over.
    #[test]
    fn a_run_ended_by_its_own_engine_frees_the_processor_in_one_step() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        insert(&s, served("a", "etl", 0));
        insert(&s, served("b", "report", 0));
        s.enqueue(queued(1, "etl", 1));
        s.enqueue(queued(2, "report", 2));
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(1));
        s.engine_is_ending(1);
        s.run_finished(1);
        assert!(!s.inner.lock().unwrap().engines["a"].is_busy());
        assert_eq!(run_of(decide(&s, "b", "report")), Some(2));
        s.engine_reported_end(1);
        assert!(s.inner.lock().unwrap().engine_ending.is_empty());
    }

    /// A normal completion: the engine reports and polls; no extra engine.
    #[test]
    fn a_normal_completion_starts_no_extra_engine() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 4}));
        insert(&s, served("a", "etl", 0));
        s.enqueue(queued(1, "etl", 1));
        s.enqueue(queued(2, "etl", 2));
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(1));
        s.run_finished(1);
        assert!(
            plan(&s).is_empty(),
            "one processor: the engine on its way back is enough"
        );
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(2));
    }

    /// A run an engine holds, or is being handed, is held; one in line is not.
    #[test]
    fn a_run_is_held_from_the_moment_it_is_taken() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        insert(&s, served("a", "etl", 0));
        s.enqueue(queued(1, "etl", 1));
        s.enqueue(queued(2, "etl", 2));
        assert!(!s.run_is_held(1) && !s.run_is_held(2), "both in line");
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(1));
        assert!(s.run_is_held(1), "taken: in hand-off and on its engine");
        assert!(!s.dequeue(1), "no longer in line");
        assert!(s.dequeue(2), "still in line: a cancel takes it out");
        assert!(!s.run_is_held(2));
        s.handoff_done(1);
        assert!(s.run_is_held(1), "executing");
        s.run_finished(1);
        assert!(!s.run_is_held(1));
    }

    /// A run an engine has taken cannot be put in line again, so no second
    /// engine is given it: before the hand-off completes, or after.
    #[test]
    fn a_held_run_is_not_queued_again() {
        if cpu_count() < 2 {
            return;
        }
        let s = sup_with(json!({"max_engines": 2, "warm_engines": 4}));
        insert(&s, served("a", "etl", 0));
        insert(&s, served("b", "etl", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(1));
        // A due timer that read "Scheduled, no engine" queues it again.
        s.enqueue(queued(1, "etl", 1));
        assert!(!s.queued(1), "being handed to a");
        assert!(matches!(decide(&s, "b", "etl"), WorkDecision::Wait));
        s.handoff_done(1);
        s.enqueue_many(vec![queued(1, "etl", 1), queued(2, "etl", 2)]);
        assert!(!s.queued(1), "executing on a");
        assert_eq!(
            run_of(decide(&s, "b", "etl")),
            Some(2),
            "the other run is queued"
        );
        // Once it ended (or paused) it is not held, and can be queued.
        s.run_finished(1);
        s.enqueue(queued(1, "etl", 1));
        assert!(s.queued(1));
    }

    /// An engine that asks for work while the server still has a run on it
    /// has let go of that run; the work handler is told which, once.
    #[test]
    fn a_poll_reports_the_run_the_engine_let_go_of() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        insert(&s, served("a", "etl", 0));
        s.enqueue(queued(1, "etl", 1));
        assert_eq!(run_of(decide(&s, "a", "etl")), Some(1));
        s.handoff_done(1);
        assert!(s.take_returned().is_empty());
        // It comes back without the run having ended here.
        assert!(matches!(decide(&s, "a", "etl"), WorkDecision::Wait));
        assert_eq!(s.take_returned(), vec![(1, "a".to_string())]);
        assert!(s.take_returned().is_empty(), "reported once");
        assert!(!s.run_is_held(1));
    }

    #[test]
    fn fewer_processors_stop_no_engine() {
        if cpu_count() < 3 {
            return;
        }
        let s = sup_with(json!({"max_engines": 3}));
        for (i, id) in ["a", "b", "c"].iter().enumerate() {
            insert(&s, served(id, id, 0));
            s.enqueue(queued(i as i64 + 1, id, i as i64));
            assert!(
                matches!(decide(&s, id, id), WorkDecision::Run(_)),
                "{id} runs"
            );
        }
        s.set_max_engines(1);
        assert_eq!(
            s.warm_engines(),
            3,
            "warm engines are not lowered with processors"
        );
        {
            let inner = s.inner.lock().unwrap();
            assert!(inner
                .engines
                .values()
                .all(|e| !e.exit_requested && e.drained_at.is_none()));
        }
        for id in 1..=3 {
            s.run_finished(id);
        }
        // All three stay warm: asking again is a wait, not an exit.
        for id in ["a", "b", "c"] {
            assert!(
                matches!(decide(&s, id, id), WorkDecision::Wait),
                "{id} stays"
            );
        }
        assert_eq!(s.inner.lock().unwrap().engines.len(), 3);
    }

    #[test]
    fn fewer_warm_engines_ask_idle_engines_to_exit() {
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 5}));
        for id in ["a", "b", "c", "d", "e"] {
            insert(&s, served(id, id, 0));
        }
        {
            let mut inner = s.inner.lock().unwrap();
            for (id, run) in [("a", 1), ("b", 2), ("c", 3)] {
                let e = inner.engines.get_mut(id).unwrap();
                e.current_run = Some(run);
                e.holds_processor = false;
            }
        }
        s.set_warm_engines(3);
        let inner = s.inner.lock().unwrap();
        let mut exiting: Vec<_> = inner
            .engines
            .values()
            .filter(|e| e.exit_reason == Some(ExitReason::OverCapacity))
            .map(|e| e.id.as_str())
            .collect();
        exiting.sort();
        assert_eq!(exiting, vec!["d", "e"], "the idle ones");
    }

    #[test]
    fn processors_raise_warm_engines_but_warm_engines_cannot_go_below_them() {
        if cpu_count() < 4 {
            return;
        }
        let s = sup_with(json!({"max_engines": 1, "warm_engines": 2}));
        s.set_max_engines(4);
        assert_eq!((s.max_engines(), s.warm_engines()), (4, 4));
        s.set_warm_engines(2);
        assert_eq!(s.warm_engines(), 4, "never below the processors");
    }

    #[test]
    fn warm_engines_default_to_one_per_module_capped() {
        // The spec's scenarios: 9 modules on 4 CPUs with 2 processors; 2
        // modules with 1; a configured value below the processors.
        assert_eq!(resolve_warm_engines(None, 9, 2, 0, 4), 8);
        assert_eq!(resolve_warm_engines(None, 2, 1, 0, 4), 2);
        assert_eq!(resolve_warm_engines(Some(1), 5, 3, 0, 4), 3);
        assert_eq!(
            resolve_warm_engines(Some(20), 5, 3, 0, 4),
            20,
            "configured, used as given"
        );
        assert_eq!(
            resolve_warm_engines(None, 0, 1, 0, 4),
            1,
            "nothing served yet"
        );
        // A flow that holds an engine without a processor gets one of its own:
        // one project, one processor and a watcher make two warm engines.
        assert_eq!(resolve_warm_engines(None, 1, 1, 1, 4), 2);
        assert_eq!(resolve_warm_engines(None, 1, 4, 1, 4), 5);
        assert_eq!(
            resolve_warm_engines(Some(1), 1, 1, 1, 4),
            1,
            "configured, used as given"
        );
        // Through the supervisor, with the CPU clamp on processors.
        let s = sup_with(json!({"max_engines": 1, "module_count": 3}));
        assert_eq!(
            (s.max_engines(), s.warm_engines()),
            (1, 3.min(2 * cpu_count()).max(1))
        );
        let s = sup_with(json!({"max_engines": 1, "module_count": 3, "warm_engines": 5}));
        assert_eq!(s.warm_engines(), 5);
    }

    #[test]
    fn the_sizing_warning_compares_modules_with_warm_engines() {
        let w = sizing_warning(9, 8).expect("warned");
        assert!(w.contains("9 flow modules share 8 warm engine(s)"), "{w}");
        assert_eq!(sizing_warning(8, 8), None);
        assert!(warm_memory_warning(Some(9), 4)
            .unwrap()
            .contains("warm_engines 9"));
        assert_eq!(
            warm_memory_warning(Some(8), 4),
            None,
            "twice the CPUs is fine"
        );
        assert_eq!(
            warm_memory_warning(None, 4),
            None,
            "the default never exceeds it"
        );
    }

    #[test]
    fn an_engine_on_a_job_is_busy_until_it_asks_again() {
        let s = sup_with(json!({"max_engines": 2}));
        insert(&s, served("hooks", "a", 99));
        s.inner.lock().unwrap().jobs.push_back(QueuedJob {
            key: key("a"),
            payload: json!({"kind": "hooks"}),
        });
        assert!(matches!(decide(&s, "hooks", "a"), WorkDecision::Job(_)));
        {
            let inner = s.inner.lock().unwrap();
            let e = &inner.engines["hooks"];
            assert!(e.on_job && e.is_busy() && e.status() == "running");
            assert_eq!(
                inner.eviction_victim(&key("b")),
                None,
                "never evicted mid-job"
            );
            assert!(!inner.idle_engine_keys().contains(&key("a")), "not idle");
        }
        // Asking again ends the job.
        assert!(matches!(decide(&s, "hooks", "a"), WorkDecision::Wait));
        let inner = s.inner.lock().unwrap();
        assert!(!inner.engines["hooks"].on_job);
        assert_eq!(inner.eviction_victim(&key("b")).as_deref(), Some("hooks"));
    }
}

#[cfg(test)]
mod project_scope_tests {
    use super::*;

    fn sup(scope: &str) -> Supervisor {
        let config: ServeConfig = serde_json::from_value(json!({
            "home": std::env::temp_dir(),
            "max_engines": 1,
            "warm_engines": 4,
            "engine_scope": scope,
        }))
        .unwrap();
        Supervisor::new(&config)
    }

    fn key(dir: &str, module: &str) -> EngineKey {
        EngineKey {
            source_dir: dir.into(),
            module: module.into(),
            isolated: false,
            nice: 0,
        }
    }

    fn queued(run_id: i64, key: EngineKey) -> QueuedRun {
        QueuedRun {
            run_id,
            key,
            priority: 0,
            order: run_id,
            needs: Vec::new(),
            not_before: None,
            flow_id: run_id,
            remote_ok: false,
            prefer_worker: None,
            prefer_until: 0,
            holds_processor: true,
        }
    }

    fn engine(s: &Supervisor, id: &str, key: EngineKey) {
        let mut e = Engine::new(id.into(), key, None, None, false);
        e.polled = true;
        s.inner.lock().unwrap().engines.insert(id.into(), e);
    }

    fn taken(d: WorkDecision) -> Option<i64> {
        match d {
            WorkDecision::Run(id) => Some(id),
            _ => None,
        }
    }

    #[test]
    fn one_project_engine_takes_runs_of_every_module() {
        let s = sup("project");
        let project = key("/lane", EngineKey::PROJECT);
        engine(&s, "p", project.clone());
        s.enqueue(queued(1, key("/lane", "a")));
        s.enqueue(queued(2, key("/lane", "b")));
        assert_eq!(taken(s.take_work("p", 1, &project, "")), Some(1));
        s.run_finished(1);
        assert_eq!(taken(s.take_work("p", 1, &project, "")), Some(2));
    }

    #[test]
    fn in_module_scope_an_engine_takes_only_its_module() {
        let s = sup("module");
        let a = key("/lane", "a");
        engine(&s, "a", a.clone());
        s.enqueue(queued(1, key("/lane", "b")));
        s.enqueue(queued(2, a.clone()));
        // The run first in line is b's; a fresh engine takes its own instead.
        assert_eq!(taken(s.take_work("a", 1, &a, "")), Some(2));
        assert!(s.queued(1), "b's run waits for an engine of b");
    }

    #[test]
    fn isolated_runs_keep_their_module_key() {
        let s = sup("project");
        let mut k = key("/lane", "a");
        k.isolated = true;
        assert_eq!(s.scoped(k.clone()), k);
        assert_eq!(s.scoped(key("/lane", "a")).module, EngineKey::PROJECT);
    }

    #[test]
    fn an_edited_module_retires_the_project_engine() {
        let dir =
            std::env::temp_dir().join(format!("cereyan-project-stale-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("mod_a.py");
        std::fs::write(&path, "x = 1\n").unwrap();
        std::fs::write(dir.join("mod_b.py"), "y = 1\n").unwrap();
        let d = dir.display().to_string();
        let s = sup("project");
        let project = key(&d, EngineKey::PROJECT);
        s.enqueue(queued(1, key(&d, "mod_a")));
        s.enqueue(queued(2, key(&d, "mod_b")));
        engine(&s, "p", project.clone());
        // The first poll takes the baseline and a run.
        assert_eq!(taken(s.take_work("p", 1, &project, "")), Some(1));
        s.run_finished(1);
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(SystemTime::now())
            .unwrap();
        s.mtimes.lock().unwrap().clear();
        let decision = s.take_work("p", 1, &project, "");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(matches!(
            decision,
            WorkDecision::Exit(ExitReason::StaleModule)
        ));
    }

    /// Nine modules written one after another, then run in turn: each module
    /// seen for the first time is newer than the ones before it, and none of
    /// them is an edit.
    #[test]
    fn a_module_first_seen_after_the_engine_started_does_not_retire_it() {
        let dir =
            std::env::temp_dir().join(format!("cereyan-project-newer-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let before = SystemTime::now() - Duration::from_secs(10);
        for (i, name) in ["mod_a.py", "mod_b.py"].iter().enumerate() {
            let path = dir.join(name);
            std::fs::write(&path, "x = 1\n").unwrap();
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(before + Duration::from_secs(i as u64))
                .unwrap();
        }
        let d = dir.display().to_string();
        let s = sup("project");
        let project = key(&d, EngineKey::PROJECT);
        s.enqueue(queued(1, key(&d, "mod_a")));
        engine(&s, "p", project.clone());
        assert_eq!(taken(s.take_work("p", 1, &project, "")), Some(1));
        s.run_finished(1);
        // mod_b is seen only now, and is newer than mod_a.
        s.enqueue(queued(2, key(&d, "mod_b")));
        s.mtimes.lock().unwrap().clear();
        let decision = taken(s.take_work("p", 1, &project, ""));
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(decision, Some(2), "the engine kept serving");
    }

    #[test]
    fn a_module_dated_in_the_future_does_not_retire_the_engine() {
        let dir =
            std::env::temp_dir().join(format!("cereyan-project-future-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("mod_a.py");
        std::fs::write(&path, "x = 1\n").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(3600))
            .unwrap();
        let d = dir.display().to_string();
        let s = sup("project");
        let project = key(&d, EngineKey::PROJECT);
        s.enqueue(queued(1, key(&d, "mod_a")));
        s.enqueue(queued(2, key(&d, "mod_a")));
        engine(&s, "p", project.clone());
        assert_eq!(taken(s.take_work("p", 1, &project, "")), Some(1));
        s.run_finished(1);
        s.mtimes.lock().unwrap().clear();
        let decision = taken(s.take_work("p", 1, &project, ""));
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(decision, Some(2));
    }
}

#[cfg(test)]
mod processor_cap_tests {
    use super::*;

    fn sup(max: usize) -> Supervisor {
        let config: ServeConfig = serde_json::from_value(
            json!({"home": std::env::temp_dir(), "engine_scope": "module", "max_engines": max}),
        )
        .unwrap();
        Supervisor::new(&config)
    }

    #[test]
    fn processors_above_the_cpus_are_kept() {
        let above = cpu_count() + 3;
        let s = sup(above);
        assert_eq!(s.max_engines(), above);
        assert!(
            s.warm_engines() >= above,
            "warm engines never below processors"
        );
        s.set_max_engines(above + 1);
        assert_eq!(s.max_engines(), above + 1);
        s.set_max_engines(0);
        assert_eq!(s.max_engines(), 1);
    }

    #[test]
    fn the_warning_names_both_numbers_only_above_the_cpus() {
        assert_eq!(processors_warning(4, 4), None);
        let w = processors_warning(8, 4).unwrap();
        assert!(
            w.contains("max_engines 8")
                && w.contains("4 CPUs")
                && w.contains("holds_processor=False")
        );
    }
}
