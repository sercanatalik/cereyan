use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::id::Id;
use crate::state::{State, StateType};
use crate::time::Micros;

/// A registered flow. Identity is `(project, name)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Flow {
    pub id: i64,
    pub external_id: Id,
    pub project: String,
    pub name: String,
    pub module: String,
    pub source_dir: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    /// The group the flow is listed under, declared in Python with `group=`.
    /// Null means none was declared and the flow is grouped under its project;
    /// API responses carry the resolved value, so clients never apply that
    /// fallback themselves.
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub parameter_schema: Value,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub options: Map<String, Value>,
    #[serde(default)]
    pub error: Option<String>,
    pub created_at: Micros,
    pub last_seen_at: Micros,
    /// Whether the running server has this flow registered from code.
    #[serde(default)]
    pub live: bool,
}

impl Flow {
    /// The group this flow belongs to: the one it declared, else its project.
    /// Resolved on read so a flow with no group of its own follows its project.
    pub fn group_or_project(&self) -> &str {
        self.group.as_deref().unwrap_or(&self.project)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Run {
    pub id: i64,
    pub external_id: Id,
    pub flow_id: i64,
    pub flow_name: String,
    pub project: String,
    /// The flow's group, read through the flow: never stored on the run.
    #[serde(default)]
    pub group: String,
    pub name: String,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub parameters: Map<String, Value>,
    #[serde(default)]
    pub tags: Vec<String>,
    /// Searchable key-values the run set on itself with `set_attributes`.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub attributes: Map<String, Value>,
    pub state: State,
    pub failure_count: u32,
    pub crash_count: u32,
    pub created_at: Micros,
    #[serde(default)]
    pub start_time: Option<Micros>,
    #[serde(default)]
    pub end_time: Option<Micros>,
    #[serde(default)]
    pub total_run_time: Option<Micros>,
    #[serde(default)]
    pub engine_pid: Option<i64>,
    #[serde(default)]
    pub engine_id: Option<String>,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub report_seq: i64,
    #[serde(default)]
    pub schedule_id: Option<i64>,
    #[serde(default)]
    pub scheduled_time: Option<Micros>,
    #[serde(default)]
    pub priority: i64,
    #[serde(default)]
    pub parent_run_id: Option<i64>,
    #[serde(default)]
    pub attempt: i64,
    #[serde(default)]
    pub backfill_id: Option<i64>,
    /// Task runs of this run counted by state type; empty until tasks exist.
    #[serde(default)]
    pub task_counts: std::collections::BTreeMap<String, i64>,
    /// The admission key the run was created under, when the flow is unique
    /// or the request carried an idempotency key.
    #[serde(default)]
    pub unique_key: Option<String>,
    /// Where the run executed: `server`, or a worker's name.
    #[serde(default)]
    pub host: Option<String>,
    /// The processor slot on that host, from 1.
    #[serde(default)]
    pub processor: Option<i64>,
    /// Incremented on every hand-off to an engine; reports under an older lease are refused.
    #[serde(default)]
    pub lease: i64,
    /// Fingerprint of the module that executed the run.
    #[serde(default)]
    pub source_hash: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TaskRun {
    pub id: i64,
    pub external_id: Id,
    pub run_id: i64,
    pub name: String,
    pub task_key: String,
    pub dynamic_key: String,
    /// Which execution of the run's body created this task run: 0 for the
    /// first, the next for a resume or an in-process flow retry. Dynamic keys
    /// restart with each pass, so the pass tells repeated calls apart.
    #[serde(default)]
    pub pass: i64,
    pub state: State,
    pub failure_count: u32,
    pub crash_count: u32,
    pub created_at: Micros,
    #[serde(default)]
    pub start_time: Option<Micros>,
    #[serde(default)]
    pub end_time: Option<Micros>,
    #[serde(default)]
    pub total_run_time: Option<Micros>,
    #[serde(default)]
    pub run_name: String,
    #[serde(default)]
    pub flow_id: i64,
    #[serde(default)]
    pub flow_name: String,
    #[serde(default)]
    pub project: String,
    /// External ids of task runs this one waited on (futures and wait_for).
    #[serde(default)]
    pub parents: Vec<Id>,
    /// ResultStore key of the checkpointed result, when the task was checkpointed.
    #[serde(default)]
    pub result_ref: Option<String>,
    /// Hash of the bound arguments, compared on replay.
    #[serde(default)]
    pub input_hash: Option<String>,
    /// A `once` task: its effect must not repeat silently, so the engine
    /// reports it ahead and an interrupted call is in doubt.
    #[serde(default)]
    pub once: bool,
    /// The key an outside system can deduplicate this call's effect on, as the
    /// task saw it in `cereyan.runtime.task_run.effect_key`. Only the task run
    /// detail endpoint fills it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect_key: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Log {
    pub id: i64,
    pub run_id: i64,
    #[serde(default)]
    pub task_run_id: Option<i64>,
    pub level: i32,
    pub logger: String,
    pub timestamp: Micros,
    pub message: String,
}

/// Placeholders for later phases; defined now so the schema and API types
/// are stable from the start.
/// A registered remote worker: another machine with its own checkout that adds
/// processors to the server's queue.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Worker {
    pub id: i64,
    pub name: String,
    /// The cereyan version the worker runs.
    pub version: String,
    pub cpus: i64,
    /// Engines it may run at once, at most `cpus`.
    pub processors: i64,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub labels: Map<String, Value>,
    /// Paths the worker shares with the server (a mounted volume, for example).
    #[serde(default)]
    pub shared_paths: Vec<String>,
    /// Host metadata the worker reported: hostname, platform, memory, git state.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub meta: Map<String, Value>,
    /// `online`, `draining`, or `offline`.
    pub state: String,
    pub registered_at: Micros,
    pub last_seen_at: Micros,
}

/// A stored schedule row: the schedule itself plus policy and bookkeeping.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ScheduleRow {
    pub id: i64,
    pub external_id: Id,
    pub flow_id: i64,
    pub schedule: crate::schedule::Schedule,
    pub catchup: crate::schedule::CatchupPolicy,
    pub catchup_max: i64,
    /// Seconds: missed fires older than this are not caught up. None is off.
    #[serde(default)]
    pub catchup_window: Option<i64>,
    /// Seconds: each run becomes due up to this long after its fire time.
    #[serde(default)]
    pub jitter: i64,
    /// Seconds: a run that has not started this long after it was due is skipped.
    #[serde(default)]
    pub start_deadline: Option<i64>,
    pub active: bool,
    #[serde(default)]
    pub paused_reason: Option<String>,
    #[serde(default)]
    pub paused_until: Option<Micros>,
    /// `code` for schedules declared on the flow, `ui` for ones created in the
    /// interface, `mcp` for ones created by an agent. Startup reconciliation
    /// singles out `code` alone; every other value is left as it is.
    pub source: String,
    #[serde(default)]
    pub code_key: Option<String>,
    pub persist: bool,
    pub created_at: Micros,
    pub updated_at: Micros,
    /// Next fire that will run, computed by the scheduler (not stored).
    #[serde(default)]
    pub next_fire: Option<Micros>,
    /// Future fires skipped by a person, counted by the scheduler (not stored).
    #[serde(default)]
    pub skipped: i64,
    /// For a continuous schedule, where its loop is: `waiting`, `in_line`,
    /// `running`, or `paused` (not stored).
    #[serde(default)]
    pub loop_state: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Backfill {
    pub id: i64,
    pub external_id: Id,
    pub flow_id: i64,
    pub parameter: String,
    pub start_value: String,
    pub end_value: String,
    pub interval_secs: f64,
    pub concurrency: i64,
    pub total: i64,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub extra_parameters: Map<String, Value>,
    pub cancelled: bool,
    pub created_at: Micros,
}

/// Flow-level options declared in Python and stored as JSON on the flow row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct FlowOptions {
    pub isolated: bool,
    pub log_prints: bool,
    pub priority: i64,
    pub max_concurrent: Option<i64>,
    /// `enqueue`, `skip`, or `cancel_new`.
    pub on_overlap: String,
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub resources: Map<String, Value>,
    pub crash_retries: Option<i64>,
    pub timeout_seconds: Option<f64>,
    pub retries: i64,
    pub after: Option<AfterSpec>,
    /// (count, window_seconds, persist_seconds)
    /// `(count, window_seconds, persist_seconds)`; a window of `None` counts
    /// failures in a row, reset by a Completed run.
    pub disable_after: Option<(i64, Option<i64>, i64)>,
    pub schedules: Vec<ScheduleDecl>,
    pub has_bulk_complete: bool,
    pub has_crash_hooks: bool,
    /// Seconds a run may wait to start before it is skipped; a schedule's own value wins.
    pub start_deadline: Option<f64>,
    /// `any` (the default: the server or any matching worker) or `server`.
    pub runs_on: Option<String>,
    /// `Some(false)`: runs execute without taking a processor. Read through
    /// [`FlowOptions::holds_processor`], which defaults to true.
    pub holds_processor: Option<bool>,
    /// At most one run per key at a time; see `UniqueSpec`.
    pub unique: Option<UniqueSpec>,
    /// Seconds a Completed run may be old before the flow is stale.
    pub fresh_within: Option<f64>,
    /// Cron by which a run must have completed, in `expect_by_tz`.
    pub expect_by: Option<String>,
    pub expect_by_tz: Option<String>,
    /// Seconds a run is expected to take; longer is overdue.
    pub expected_duration: Option<f64>,
    /// Overdue past this many times the median of the last 20 Completed runs.
    pub overdue_factor: Option<f64>,
}

/// `@flow(unique=Unique(...))`: which runs count as the same run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct UniqueSpec {
    /// Template over the parameters, `{day}`; every parameter when absent.
    pub key: Option<String>,
    /// Fixed windows of this many seconds bucket the key.
    pub period: Option<f64>,
    /// State types in which an existing run counts; empty means every non-terminal one.
    pub states: Vec<String>,
    /// `skip` (answer with the existing run), `replace` (cancel it and create
    /// anew), `debounce` (move the waiting run along and take the new
    /// parameters), or `throttle` (keep the first run per sliding `period`).
    pub on_conflict: String,
    /// `debounce`: seconds a run waits after the last submission before it starts.
    pub debounce: Option<f64>,
    /// `debounce`: the longest a run may be pushed back from its creation.
    pub max_wait: Option<f64>,
}

impl Default for UniqueSpec {
    fn default() -> Self {
        UniqueSpec {
            key: None,
            period: None,
            states: Vec::new(),
            on_conflict: "skip".into(),
            debounce: None,
            max_wait: None,
        }
    }
}

impl UniqueSpec {
    /// The states an existing run must be in to count: the declared ones, or
    /// every non-terminal state type.
    pub fn counting_states(&self) -> Vec<String> {
        if self.states.is_empty() {
            StateType::ALL
                .into_iter()
                .filter(|t| !t.is_terminal())
                .map(|t| t.as_str().to_string())
                .collect()
        } else {
            self.states.clone()
        }
    }
}

impl FlowOptions {
    /// Whether runs of the flow may execute on a remote worker.
    pub fn may_run_remotely(&self) -> bool {
        self.runs_on.as_deref() != Some("server")
    }

    /// Whether a running run of the flow counts against the processors.
    pub fn holds_processor(&self) -> bool {
        self.holds_processor.unwrap_or(true)
    }

    pub fn from_map(map: &Map<String, Value>) -> FlowOptions {
        serde_json::from_value(Value::Object(map.clone())).unwrap_or_default()
    }

    pub fn resource_amounts(&self) -> Vec<(String, f64)> {
        self.resources
            .iter()
            .filter_map(|(k, v)| v.as_f64().map(|n| (k.clone(), n)))
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AfterSpec {
    /// The first upstream (kept for 1.0 payloads and the run details link).
    pub flow: String,
    /// Every upstream; empty for rows written before fan-in existed.
    #[serde(default)]
    pub flows: Vec<String>,
    /// Parameter that identifies a batch: the downstream runs once per value.
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub parameters: Map<String, Value>,
}

impl AfterSpec {
    /// The effective upstream list.
    pub fn upstreams(&self) -> Vec<String> {
        if self.flows.is_empty() {
            vec![self.flow.clone()]
        } else {
            self.flows.clone()
        }
    }

    pub fn depends_on(&self, flow_name: &str) -> bool {
        self.upstreams().iter().any(|f| f == flow_name)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ScheduleDecl {
    #[serde(flatten)]
    pub schedule: crate::schedule::Schedule,
    #[serde(default)]
    pub catchup: crate::schedule::CatchupPolicy,
    #[serde(default = "default_catchup_max")]
    pub catchup_max: i64,
    #[serde(default)]
    pub catchup_window: Option<i64>,
    #[serde(default)]
    pub jitter: i64,
    #[serde(default)]
    pub start_deadline: Option<i64>,
    #[serde(default)]
    pub key: Option<String>,
}

fn default_catchup_max() -> i64 {
    100
}

/// What an event is about.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Resource {
    /// `run`, `task_run`, `flow`, `schedule`, `rule`, or `custom`.
    pub kind: String,
    pub id: String,
    #[serde(default)]
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Event {
    pub id: i64,
    /// Sequence number: the writer assigns ids in commit order.
    pub seq: i64,
    pub external_id: Id,
    pub name: String,
    pub occurred: Micros,
    pub resource: Resource,
    #[serde(default)]
    pub related: Vec<Resource>,
    #[serde(default)]
    pub run_id: Option<i64>,
    #[serde(default)]
    pub flow_id: Option<i64>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub payload: Map<String, Value>,
}

/// A stored artifact attached to a run and optionally a task run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ArtifactRow {
    pub id: i64,
    pub external_id: Id,
    pub run_id: i64,
    #[serde(default)]
    pub task_run_id: Option<i64>,
    /// `markdown`, `table`, `progress`, `link`, or `image`.
    pub kind: String,
    #[serde(default)]
    pub key: Option<String>,
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub data: Value,
    pub created_at: Micros,
    pub updated_at: Micros,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct VariableRow {
    pub name: String,
    /// Plain JSON value, or `"********"` for secrets in API responses.
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub value: Value,
    #[serde(default)]
    pub tags: Vec<String>,
    pub secret: bool,
    pub created_at: Micros,
    pub updated_at: Micros,
}

/// Match clause of a rule.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct RuleMatch {
    /// Event names, or prefixes ending in `*`.
    pub events: Vec<String>,
    pub flows: Vec<String>,
    pub tags: Vec<String>,
    pub states: Vec<String>,
    pub project: Option<String>,
}

/// One rule action. `kind` selects the variant; other fields are optional.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct RuleAction {
    /// `run_flow`, `cancel_run`, `cancel_runs`, `set_state`, `pause_schedule`, `resume_schedule`, `webhook`, `email`, `call`.
    pub kind: String,
    pub flow: Option<String>,
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub parameters: Map<String, Value>,
    pub state_type: Option<String>,
    pub message: Option<String>,
    pub url: Option<String>,
    pub method: Option<String>,
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub headers: Map<String, Value>,
    pub body: Option<String>,
    pub to: Vec<String>,
    pub subject: Option<String>,
    /// Name of the Python callable for `call` actions (code rules).
    pub callable: Option<String>,
    /// Webhook body preset: `slack`, `teams`, `discord`, `ntfy`, `telegram`, or `pagerduty`.
    pub preset: Option<String>,
    /// Webhook signing secret (Standard Webhooks headers when set).
    pub secret: Option<String>,
    /// ntfy topic.
    pub topic: Option<String>,
    /// Telegram chat id.
    pub chat_id: Option<String>,
    /// PagerDuty Events API routing key.
    pub routing_key: Option<String>,
    /// `cancel_runs` selector: non-terminal state types; empty means all of them.
    pub states: Vec<String>,
    /// `run_flow`: seconds from the firing after which the run starts.
    pub delay: Option<f64>,
    /// `run_flow`: copy the triggering run's parameters by name into those the
    /// target declares, before templates apply, as `after=` does.
    pub copy_parameters: bool,
    /// `run_flow` into an agent: whether the runner appends the triggering
    /// run's result as a data block (unset means yes).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pass_result: Option<bool>,
}

/// Clock of a clock-armed proactive rule: a cron expression in a timezone.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct RuleClock {
    pub cron: String,
    pub tz: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct RuleSpec {
    #[serde(rename = "when")]
    pub when: RuleMatch,
    #[serde(rename = "do")]
    pub actions: Vec<RuleAction>,
    /// `per_run` or `never`.
    pub once: String,
    pub cooldown_seconds: f64,
    pub max_per_minute: i64,
    pub allow_self: bool,
    /// Fire only on an event whose `failures_in_a_row` is at least this; 0 is off.
    pub after_consecutive: i64,
    /// A Jinja expression over the template context, checked after the match
    /// and before the guards; undefined values are false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub condition: Option<String>,
    /// The most runs this rule may add to one chain; 0 is off.
    pub max_per_chain: i64,
    /// What to do instead when `max_per_chain` is reached.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_limit: Option<Box<RuleAction>>,
    /// Proactive rules: the expected event that disarms an expectation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unless: Option<RuleMatch>,
    /// Seconds after the arming event (or look-back before a clock tick).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub within: Option<f64>,
    /// Clock-armed rules: evaluate at each cron tick instead of on an event.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<RuleClock>,
}

impl Default for RuleSpec {
    fn default() -> Self {
        RuleSpec {
            when: RuleMatch::default(),
            actions: Vec::new(),
            once: "per_run".into(),
            cooldown_seconds: 0.0,
            max_per_minute: 60,
            allow_self: false,
            after_consecutive: 0,
            condition: None,
            max_per_chain: 0,
            on_limit: None,
            unless: None,
            within: None,
            at: None,
        }
    }
}

impl RuleSpec {
    /// Has an `unless` clause: fires on a missing event, not a present one.
    pub fn is_proactive(&self) -> bool {
        self.unless.is_some()
    }
    /// Evaluated on cron ticks rather than armed by an event.
    pub fn is_clock_armed(&self) -> bool {
        self.unless.is_some() && self.at.is_some()
    }
}

/// An armed expectation of a proactive rule.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Expectation {
    pub id: i64,
    pub rule_id: i64,
    /// `run:<id>` or `flow:<id>`.
    pub key: String,
    #[serde(default)]
    pub run_id: Option<i64>,
    #[serde(default)]
    pub flow_id: Option<i64>,
    pub armed_at: Micros,
    pub deadline: Micros,
    /// `open`, `met`, `lapsed`, or `cancelled`.
    pub status: String,
}

/// One artifact in the cross-run listing, with its run's identity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ArtifactListItem {
    #[serde(flatten)]
    pub artifact: ArtifactRow,
    pub run_name: String,
    pub flow_name: String,
    pub project: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RuleRow {
    pub id: i64,
    pub external_id: Id,
    pub name: String,
    pub enabled: bool,
    /// `ui` or `code`.
    pub source: String,
    #[serde(default)]
    pub module: Option<String>,
    #[serde(flatten)]
    pub spec: RuleSpec,
    pub fire_count: i64,
    #[serde(default)]
    pub last_fired: Option<Micros>,
    pub created_at: Micros,
    pub updated_at: Micros,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RuleFiring {
    pub id: i64,
    pub rule_id: i64,
    #[serde(default)]
    pub event_id: Option<i64>,
    #[serde(default)]
    pub run_id: Option<i64>,
    pub timestamp: Micros,
    #[cfg_attr(feature = "openapi", schema(value_type = Vec<Object>))]
    pub outcomes: Vec<Value>,
}

#[cfg(test)]
mod flow_options_tests {
    use super::*;

    #[test]
    fn a_flow_holds_a_processor_unless_it_says_otherwise() {
        assert!(FlowOptions::default().holds_processor(), "default");
        assert!(
            FlowOptions::from_map(&Map::new()).holds_processor(),
            "options without the key"
        );
        let mut map = Map::new();
        map.insert("holds_processor".into(), Value::Bool(false));
        assert!(!FlowOptions::from_map(&map).holds_processor());
        map.insert("holds_processor".into(), Value::Bool(true));
        assert!(FlowOptions::from_map(&map).holds_processor());
    }
}
