//! The rules engine: index rules by event name, apply guards, render
//! templates, execute actions sequentially with a timeout, and record firings.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use cereyan_core::schedule::{from_micros, to_micros, Schedule};
use cereyan_core::{
    now_micros, Event, EventName, Expectation, Flow, FlowOptions, RuleAction, RuleRow, Run, State,
    StateType,
};
use cereyan_rules::{GuardDecision, GuardState, RuleIndex, RunContext};
use cereyan_store::{ArmExpectation, CreateRun};

use crate::timer::TimerEvent;
use serde_json::{json, Value};

use crate::state::{AppState, TransitionResult};
use crate::supervisor::EngineKey;

/// Executes `call` actions of code rules (a Python callable under the GIL).
pub trait RuleDispatcher: Send + Sync {
    fn call(&self, callable: &str, event: &Value, run: &Value) -> Result<Value, String>;
}

#[derive(Default)]
pub struct RulesState {
    /// Two levels on purpose: the outer Arc is shared by every reader and only
    /// changes on reload, while each rule behind its own Arc can be replaced on
    /// a firing without copying the rest. A single-level `Arc<Vec<RuleRow>>`
    /// would force a deep clone of every rule's spec to change one counter.
    ///
    /// A `Vec` rather than a slice: `Arc<[T]>` has no `DerefMut`, so updating
    /// through it means converting to a `Vec`, which clones every inner `Arc`
    /// and would make the per-rule copy unconditional.
    rules: RwLock<Arc<Vec<Arc<RuleRow>>>>,
    index: RwLock<RuleIndex>,
    guards: Mutex<HashMap<i64, GuardState>>,
    /// Last evaluated tick of each clock-armed rule (microseconds).
    clock_last: Mutex<HashMap<i64, i64>>,
    /// The context last read for a run, with when: the task events of one run
    /// arrive together and all read the same run and flow. Only `task_run.*`
    /// events take it, and only for `CONTEXT_REUSE`; any other event reads the
    /// run again, so a rule that looks at a run's state sees the state.
    last_context: Mutex<Option<(i64, std::time::Instant, RunContext)>>,
    /// Where firings go to be carried out; the workers start with the first one.
    work: Mutex<Option<std::sync::mpsc::Sender<Firing>>>,
}

/// One event's firings, to run on a rule worker.
type Firing = Box<dyn FnOnce() + Send>;

/// Threads that carry out rule firings. A firing waits for one when all are
/// busy. Each event's firings used to get a thread of their own, so a backfill
/// failing under an on-failure rule started a thread for every run.
pub const RULE_WORKERS: usize = 4;

/// How long the task events of a run may share one read of the run.
const CONTEXT_REUSE: Duration = Duration::from_secs(1);

/// Whether a rule could match an event of this name at all: its `when`, or the
/// `unless` of an expectation, names the event or names none. Everything else
/// about a match needs the run, which is a read of the store; this needs only
/// the name.
fn names_event(rule: &RuleRow, name: &str) -> bool {
    let clause = |m: &cereyan_core::RuleMatch| {
        m.events.is_empty()
            || m.events
                .iter()
                .any(|p| cereyan_rules::name_matches(p, name))
    };
    clause(&rule.spec.when) || rule.spec.unless.as_ref().is_some_and(clause)
}

/// Cron of a clock-armed rule as a schedule.
fn clock_schedule(rule: &RuleRow) -> Option<Schedule> {
    let clock = rule.spec.at.as_ref()?;
    Some(Schedule::Cron {
        cron: clock.cron.clone(),
        timezone: clock.tz.clone(),
        day_or: true,
    })
}

const CLOCK_LAST_PREFIX: &str = "rules.clock_last:";

/// The whole rule set, serialised straight from the shared rows.
///
/// `GET /api/rules` and the MCP `list_rules` tool both want to *serialise* the
/// rules, and both were cloning every `RuleRow` to do it — a `RuleSpec` holds a
/// `RuleMatch`, a `Vec<RuleAction>` with its own parameter maps, and two optional
/// sub-structs, so a rule with a few actions costs dozens of allocations to copy.
/// The rules page polls that endpoint every five seconds per browser tab.
///
/// This wrapper exists because the copy was forced by the declared return type
/// `Json<Vec<RuleRow>>`, not by serde: `serde` only implements `Serialize` for
/// `Arc<T>` under its `rc` feature, which this workspace does not enable, and
/// enabling it workspace-wide for one call site is a worse trade than collecting
/// the slice through references.
///
/// The OpenAPI schema comes from the utoipa annotation `body = Vec<RuleRow>`,
/// not from the Rust return type, so the schema and the generated client types
/// are unchanged — and the serialised bytes are identical, which a test checks.
/// Owns the shared set so it can cross an async handler boundary: a handler's
/// future must own everything it returns. Holding the `Arc` is a refcount bump,
/// not a copy — the rows behind it are shared with the store.
pub struct RuleList(pub Arc<Vec<Arc<RuleRow>>>);

impl serde::Serialize for RuleList {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.0.iter().map(|r| r.as_ref()))
    }
}

impl RulesState {
    /// Queue one event's firings for the rule workers, in the order given.
    fn submit(&self, firing: Firing) {
        let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        let sender = work.get_or_insert_with(|| {
            let (tx, rx) = std::sync::mpsc::channel::<Firing>();
            let rx = Arc::new(Mutex::new(rx));
            for _ in 0..RULE_WORKERS {
                let rx = rx.clone();
                let _ = std::thread::Builder::new()
                    .name("cereyan-rules".into())
                    .spawn(move || loop {
                        // Held only to take the next firing, not while it runs.
                        let next = rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
                        match next {
                            Ok(firing) => {
                                // A firing that panics takes only itself down.
                                let _ =
                                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(firing));
                            }
                            Err(_) => return,
                        }
                    });
            }
            tx
        });
        let _ = sender.send(firing);
    }

    /// The whole rule set, shared. Callers read fields through `Deref`; the
    /// ones that need owned rows flatten it themselves.
    pub fn all(&self) -> Arc<Vec<Arc<RuleRow>>> {
        self.rules.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Set one rule's fire count and last-fired time.
    ///
    /// Costs at most one rule copy.
    ///
    /// `Arc::make_mut` on the outer `Vec` copies the *vector* — a pointer per
    /// rule, no deep copy — and only if a reader still holds the outer Arc.
    /// Because the elements are moved rather than cloned, the inner `Arc`s keep
    /// their refcounts, so the per-rule `make_mut` below is free unless that
    /// specific rule is the one being read. An unknown id changes nothing.
    pub fn update_counters(&self, id: i64, fire_count: i64, last_fired: Option<i64>) {
        let mut guard = self.rules.write().unwrap_or_else(|e| e.into_inner());
        let Some(index) = guard.iter().position(|r| r.id == id) else {
            return;
        };
        let rules = Arc::make_mut(&mut *guard);
        let row = Arc::make_mut(&mut rules[index]);
        row.fire_count = fire_count;
        row.last_fired = last_fired;
    }
    pub fn get(&self, id: i64) -> Option<RuleRow> {
        self.all()
            .iter()
            .find(|r| r.id == id)
            .map(|r| r.as_ref().clone())
    }
}

/// (Re)load rules from the store into memory. Clock-armed rules that are
/// enabled get their next tick pushed if none is pending.
pub fn load(state: &AppState) {
    let rules = state.store.list_rules().unwrap_or_default();
    *state.rules.index.write().unwrap_or_else(|e| e.into_inner()) = RuleIndex::build(&rules);
    *state.rules.rules.write().unwrap_or_else(|e| e.into_inner()) =
        Arc::new(rules.iter().cloned().map(Arc::new).collect::<Vec<_>>());
    for rule in rules
        .iter()
        .filter(|r| r.enabled && r.spec.is_clock_armed())
    {
        schedule_clock(state, rule);
    }
}

/// Push the next tick of a clock-armed rule unless one is already pending.
fn schedule_clock(state: &AppState, rule: &RuleRow) {
    let Some(schedule) = clock_schedule(rule) else {
        return;
    };
    if state.timer.has_rule_clock(rule.id) {
        return;
    }
    let now = now_micros();
    if let Ok(Some(next)) = schedule.next_after(from_micros(now)) {
        state
            .timer
            .push(to_micros(next), TimerEvent::RuleClock(rule.id));
    }
}

/// Reload open expectations and clock ticks on start. Expectations already
/// past their deadline fire once now; clock ticks missed while down are
/// skipped with a log line.
pub fn start(state: &Arc<AppState>) {
    let now = now_micros();
    if let Ok(open) = state.store.open_expectations() {
        for e in open {
            state
                .timer
                .push(e.deadline.max(now), TimerEvent::Expectation(e.id));
        }
    }
    for rule in state.rules.all().iter() {
        if !rule.enabled || !rule.spec.is_clock_armed() {
            continue;
        }
        let key = format!("{CLOCK_LAST_PREFIX}{}", rule.id);
        if let Ok(Some(last)) = state.store.kv_get(&key) {
            if let Ok(last) = last.parse::<i64>() {
                state
                    .rules
                    .clock_last
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(rule.id, last);
                if let Some(schedule) = clock_schedule(rule) {
                    if let Ok(Some(missed)) = schedule.next_after(from_micros(last)) {
                        if to_micros(missed) < now {
                            eprintln!(
                                "cereyan: rule {:?} skipped clock tick(s) since {} while the server was down",
                                rule.name,
                                missed.to_rfc3339()
                            );
                        }
                    }
                }
            }
        }
        // `load` already pushed the next tick.
    }
}

/// Cancel the open expectations of a rule (disable, delete, prune).
pub fn cancel_expectations(state: &AppState, rule_id: i64) {
    let _ = state.store.cancel_rule_expectations(rule_id);
    state.timer.remove_rule_clock(rule_id);
}

/// The expectation key of an event: its run, else its flow.
fn expectation_key(event: &Event, ctx: &RunContext) -> Option<(String, Option<i64>, Option<i64>)> {
    if let Some(run) = &ctx.run {
        return Some((format!("run:{}", run.id), Some(run.id), Some(run.flow_id)));
    }
    let flow_id = ctx.flow.as_ref().map(|f| f.id).or(event.flow_id)?;
    Some((format!("flow:{flow_id}"), None, Some(flow_id)))
}

/// Is `id` among the candidate rules for an event?
///
/// `candidates` comes from `RuleIndex::candidates`, which returns ids sorted and
/// deduplicated, so a binary search is valid and allocation-free. `contains`
/// would be a linear scan repeated for every rule, making this filter
/// O(rules × candidates) on the event path. The sortedness is pinned by a test
/// in the `cereyan-rules` crate, so removing it there fails there rather than
/// silently changing which rules are tracked here.
#[inline]
fn is_candidate(candidates: &[i64], id: i64) -> bool {
    candidates.binary_search(&id).is_ok()
}

/// Arm and disarm expectations for one event. Runs before the reactive path.
fn track_expectations(state: &Arc<AppState>, event: &Event, ctx: &RunContext, candidates: &[i64]) {
    let Some((key, run_id, flow_id)) = expectation_key(event, ctx) else {
        return;
    };
    for rule in state
        .rules
        .all()
        .iter()
        .filter(|r| is_candidate(candidates, r.id) && r.enabled && r.spec.is_proactive())
    {
        let Some(unless) = &rule.spec.unless else {
            continue;
        };
        if cereyan_rules::matches(unless, event, ctx) {
            if let Ok(met) = state
                .store
                .disarm_expectations(rule.id, &key, event.occurred)
            {
                for id in met {
                    state.stream.publish(
                        EventName::ExpectationMet.as_str(),
                        id.to_string(),
                        json!({"id": id, "rule_id": rule.id, "key": key}),
                    );
                }
            }
        }
        if rule.spec.at.is_some() {
            continue;
        }
        if cereyan_rules::matches(&rule.spec.when, event, ctx) {
            if let Some(run) = &ctx.run {
                if !rule.spec.allow_self && run.created_by == format!("rule:{}", rule.id) {
                    continue;
                }
            }
            let within = (rule.spec.within.unwrap_or(0.0) * 1e6) as i64;
            let deadline = event.occurred + within;
            if let Ok(id) = state.store.arm_expectation(ArmExpectation {
                rule_id: rule.id,
                key: key.clone(),
                run_id,
                flow_id,
                armed_at: event.occurred,
                deadline,
            }) {
                state.timer.push(deadline, TimerEvent::Expectation(id));
                state.stream.publish(
                    EventName::ExpectationArmed.as_str(),
                    id.to_string(),
                    json!({"id": id, "rule_id": rule.id, "key": key, "run_id": run_id, "deadline": deadline}),
                );
            }
        }
    }
}

/// An expectation's deadline arrived: fire the rule if it is still open.
pub fn expectation_due(state: &Arc<AppState>, id: i64) {
    let Some(exp) = state.store.get_expectation(id).ok().flatten() else {
        return;
    };
    if exp.status != "open" {
        return;
    }
    let Some(rule) = state.rules.get(exp.rule_id) else {
        let _ = state.store.settle_expectation(id, "cancelled");
        return;
    };
    if !rule.enabled {
        let _ = state.store.settle_expectation(id, "cancelled");
        return;
    }
    if !matches!(state.store.settle_expectation(id, "lapsed"), Ok(true)) {
        return;
    }
    let run: Option<Run> = exp
        .run_id
        .and_then(|r| state.store.get_run_bare(r).ok().flatten());
    let flow: Option<Flow> = run
        .as_ref()
        .map(|r| r.flow_id)
        .or(exp.flow_id)
        .and_then(|f| state.store.get_flow(f).ok().flatten());
    lapse(
        state,
        &rule,
        RunContext {
            run,
            flow,
            chain_root: None,
            result: None,
        },
        Some(&exp),
    );
}

/// A clock-armed rule's tick: fire when the window held no expected event.
pub fn clock_tick(state: &Arc<AppState>, rule_id: i64) {
    let Some(rule) = state.rules.get(rule_id) else {
        return;
    };
    let Some(schedule) = clock_schedule(&rule) else {
        return;
    };
    if !rule.enabled || !rule.spec.is_clock_armed() {
        return;
    }
    let now = now_micros();
    let previous = state
        .rules
        .clock_last
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&rule_id)
        .copied();
    let since = match rule.spec.within {
        Some(w) if w > 0.0 => now - (w * 1e6) as i64,
        _ => previous.unwrap_or_else(|| {
            // First tick: look back one interval.
            let next = schedule
                .next_after(from_micros(now))
                .ok()
                .flatten()
                .map(to_micros)
                .unwrap_or(now);
            now - (next - now).max(60_000_000)
        }),
    };
    {
        let mut last = state
            .rules
            .clock_last
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        last.insert(rule_id, now);
    }
    let _ = state
        .store
        .kv_set(&format!("{CLOCK_LAST_PREFIX}{rule_id}"), &now.to_string());
    if let Ok(Some(next)) = schedule.next_after(from_micros(now)) {
        state
            .timer
            .push(to_micros(next), TimerEvent::RuleClock(rule_id));
    }
    // A rule cannot report that something did not happen over a period it was not
    // watching. The window of an early tick reaches back before the rule existed,
    // where the store is empty because nothing could have been recorded yet, not
    // because the expected event was missed. Wait until the rule has been alive for
    // a whole window; the tick above keeps the schedule running meanwhile.
    if since < rule.created_at {
        return;
    }
    let unless = rule.spec.unless.clone().unwrap_or_default();
    let seen = state
        .store
        .events_between(&unless.events, since, now, 10_000)
        .unwrap_or_default()
        .into_iter()
        .any(|e| {
            let ctx = context_for(state, &e);
            cereyan_rules::matches(&unless, &e, &ctx)
        });
    if seen {
        return;
    }
    let flow: Option<Flow> = unless
        .flows
        .first()
        .and_then(|name| find_flow(state, name, unless.project.as_deref()).ok());
    lapse(
        state,
        &rule,
        RunContext {
            run: None,
            flow,
            chain_root: None,
            result: None,
        },
        None,
    );
}

/// Record an `expectation.lapsed` event and fire the rule against it.
fn lapse(state: &Arc<AppState>, rule: &RuleRow, ctx: RunContext, exp: Option<&Expectation>) {
    let now = now_micros();
    {
        let mut guards = state.rules.guards.lock().unwrap_or_else(|e| e.into_inner());
        let g = guards.entry(rule.id).or_default();
        // Guards need an event; the arming run is the guard key.
        let probe = Event {
            id: 0,
            seq: 0,
            external_id: cereyan_core::new_id(),
            name: EventName::ExpectationLapsed.as_str().into(),
            occurred: now,
            resource: cereyan_core::Resource {
                kind: "rule".into(),
                id: rule.id.to_string(),
                name: rule.name.clone(),
            },
            related: Vec::new(),
            run_id: ctx.run.as_ref().map(|r| r.id),
            flow_id: ctx.flow.as_ref().map(|f| f.id),
            payload: Default::default(),
        };
        match cereyan_rules::check_guards(rule, &probe, &ctx, g, now) {
            GuardDecision::Fire => g.record(ctx.guard_run(), now),
            GuardDecision::Skip(_) => return,
        }
    }
    let unless = rule.spec.unless.clone().unwrap_or_default();
    let mut related = Vec::new();
    if let Some(run) = &ctx.run {
        related.push(cereyan_core::Resource {
            kind: "run".into(),
            id: run.id.to_string(),
            name: run.name.clone(),
        });
    }
    if let Some(flow) = &ctx.flow {
        related.push(cereyan_core::Resource {
            kind: "flow".into(),
            id: format!("{}/{}", flow.project, flow.name),
            name: flow.name.clone(),
        });
    }
    let event = cereyan_store::NewEvent {
        name: EventName::ExpectationLapsed.as_str().into(),
        run_id: ctx.run.as_ref().map(|r| r.id),
        flow_id: ctx.flow.as_ref().map(|f| f.id),
        payload: json!({
            "rule_id": rule.id,
            "rule": rule.name,
            "flow": ctx.flow.as_ref().map(|f| f.name.clone()),
            "project": ctx.flow.as_ref().map(|f| f.project.clone()),
            "run": ctx.run.as_ref().map(|r| r.id),
            "run_name": ctx.run.as_ref().map(|r| r.name.clone()),
            "expected": unless.events,
            "deadline": exp.map(|e| e.deadline).unwrap_or(now),
            "armed_at": exp.map(|e| e.armed_at),
            "expectation_id": exp.map(|e| e.id),
        }),
        resource: cereyan_core::Resource {
            kind: "rule".into(),
            id: rule.id.to_string(),
            name: rule.name.clone(),
        },
        related,
    };
    // The write returns the stored event, so there is no need to read it back.
    let Ok((event, _)) = state.store.append_event(event) else {
        return;
    };
    let id = event.id;
    state.stream.publish(
        "event.created",
        id.to_string(),
        serde_json::to_value(&event).unwrap_or_default(),
    );
    if let Some(e) = exp {
        state.stream.publish(
            EventName::ExpectationLapsed.as_str(),
            e.id.to_string(),
            json!({"id": e.id, "rule_id": rule.id, "event_id": id}),
        );
    }
    let st = state.clone();
    let rule = rule.clone();
    state
        .rules
        .submit(Box::new(move || fire(&st, &rule, &event, &ctx)));
}

pub const ACTION_TIMEOUT: Duration = Duration::from_secs(10);

/// The run in the context carries no task counts: this runs for every event a
/// rule might match, and counting a run's task runs per event makes each event
/// cost more as the run grows. `template_context_for` adds them for templates.
fn context_for(state: &AppState, event: &Event) -> RunContext {
    let task_event = event.name.starts_with("task_run.");
    if let (true, Some(run_id)) = (task_event, event.run_id) {
        let last = state
            .rules
            .last_context
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((id, at, ctx)) = last.as_ref() {
            if *id == run_id && at.elapsed() < CONTEXT_REUSE {
                return ctx.clone();
            }
        }
    }
    let ctx = read_context(state, event);
    if let Some(run_id) = event.run_id {
        // Kept without the result: that belongs to a finished run's own event.
        let mut kept = ctx.clone();
        kept.result = None;
        *state
            .rules
            .last_context
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((run_id, std::time::Instant::now(), kept));
    }
    ctx
}

fn read_context(state: &AppState, event: &Event) -> RunContext {
    let run: Option<Run> = event
        .run_id
        .and_then(|id| state.store.get_run_bare(id).ok().flatten());
    let flow: Option<Flow> = run
        .as_ref()
        .map(|r| r.flow_id)
        .or(event.flow_id)
        .and_then(|id| state.store.get_flow(id).ok().flatten());
    // Only a crash rerun has a chain to walk, so most events pay nothing.
    let chain_root = run
        .as_ref()
        .filter(|r| r.created_by.starts_with("crash:"))
        .and_then(|r| state.store.crash_chain(r.id).ok())
        .and_then(|chain| chain.last().copied());
    // A result exists only once a run has ended, so only terminal run events
    // pay the read; it is what `condition` and `{{ result }}` see.
    let result = run
        .as_ref()
        .filter(|r| event.name.starts_with("run.") && r.state.is_terminal())
        .and_then(|r| {
            state
                .store
                .task_state_get(r.id, "", "result")
                .ok()
                .flatten()
        })
        .map(|text| serde_json::from_str(&text).unwrap_or(Value::String(text)));
    RunContext {
        run,
        flow,
        chain_root,
        result,
    }
}

/// How many runs `rule` already added above `run` in its chain: the rounds a
/// loop has taken. Zero for a run outside any chain.
fn loop_count(state: &AppState, rule: &RuleRow, run: &Run) -> i64 {
    let tag = format!("rule:{}", rule.id);
    state
        .store
        .run_ancestors(run.id)
        .map(|rows| rows.iter().filter(|(_, by)| *by == tag).count() as i64)
        .unwrap_or(0)
}

/// Evaluate every candidate rule against a freshly recorded event.
pub fn on_event(state: &Arc<AppState>, event: Event) {
    crate::waits::on_event(state, &event);
    if event.name.starts_with("rule.") {
        return;
    }
    let candidates = state
        .rules
        .index
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .candidates(&event.name);
    if candidates.is_empty() {
        return;
    }
    let rules = state.rules.all();
    // The index is keyed by the first part of the name, so a rule on
    // `run.failed` is a candidate for every `run.*` event. Look at the names
    // before reading the run: most events are named by no rule.
    if !rules
        .iter()
        .any(|r| is_candidate(&candidates, r.id) && names_event(r, &event.name))
    {
        return;
    }
    let ctx = context_for(state, &event);
    let now = now_micros();
    if !event.name.starts_with("expectation.") {
        track_expectations(state, &event, &ctx, &candidates);
    }
    let mut to_fire: Vec<(RuleRow, i64)> = Vec::new();
    let mut to_limit: Vec<(RuleRow, i64)> = Vec::new();
    {
        let mut guards = state.rules.guards.lock().unwrap_or_else(|e| e.into_inner());
        let mut template_ctx: Option<Value> = None;
        for rule in rules
            .iter()
            .filter(|r| candidates.contains(&r.id) && !r.spec.is_proactive())
        {
            if !cereyan_rules::matches(&rule.spec.when, &event, &ctx) {
                continue;
            }
            // The rounds this rule has already added to the run's chain: the
            // condition may read it, and the bound compares against it.
            let rounds = match (
                &ctx.run,
                rule.spec.max_per_chain > 0
                    || rule
                        .spec
                        .condition
                        .as_deref()
                        .is_some_and(|c| c.contains("loop")),
            ) {
                (Some(run), true) => loop_count(state, rule, run),
                _ => 0,
            };
            if let Some(expr) = &rule.spec.condition {
                let tctx = template_ctx.get_or_insert_with(|| {
                    let counts = rules.iter().any(|r| {
                        r.spec
                            .condition
                            .as_deref()
                            .is_some_and(|c| c.contains("task_counts"))
                    });
                    template_context_with(state, &event, &ctx, counts)
                });
                let mut with_loop = tctx.clone();
                with_loop["loop"] = json!({"count": rounds});
                match cereyan_rules::evaluate_condition(expr, &with_loop) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    // A condition that cannot evaluate is a quiet no; the dry run shows why.
                    Err(_) => continue,
                }
            }
            if rule.spec.max_per_chain > 0 && ctx.run.is_some() && rounds >= rule.spec.max_per_chain
            {
                to_limit.push((rule.as_ref().clone(), rounds));
                continue;
            }
            let g = guards.entry(rule.id).or_default();
            match cereyan_rules::check_guards(rule, &event, &ctx, g, now) {
                GuardDecision::Fire => {
                    g.record(ctx.guard_run(), now);
                    to_fire.push((rule.as_ref().clone(), rounds));
                }
                GuardDecision::Skip(_) => {}
            }
        }
    }
    if to_fire.is_empty() && to_limit.is_empty() {
        return;
    }
    // A maintenance window: the firing is recorded, nothing acts, no rule.* event.
    if state.pause().is_some_and(|p| p.suppress_rules) {
        for (rule, _) in to_fire.iter().chain(to_limit.iter()) {
            let outcomes: Vec<Value> = rule
                .spec
                .actions
                .iter()
                .enumerate()
                .map(|(i, a)| json!({"index": i, "kind": a.kind, "status": "suppressed"}))
                .collect();
            let _ = state.store.record_firing(
                rule.id,
                Some(event.id),
                ctx.run.as_ref().map(|r| r.id),
                &serde_json::to_string(&outcomes).unwrap_or_else(|_| "[]".into()),
            );
        }
        return;
    }
    let st = state.clone();
    state.rules.submit(Box::new(move || {
        for (rule, rounds) in to_fire {
            fire_with(&st, &rule, &event, &ctx, rounds);
        }
        for (rule, rounds) in to_limit {
            limit(&st, &rule, &event, &ctx, rounds);
        }
    }));
}

/// The template context for an event, with `run.url` filled in.
fn template_context_for(state: &AppState, event: &Event, ctx: &RunContext) -> Value {
    template_context_with(state, event, ctx, true)
}

/// The same, with the run's task counts read only when `with_counts`: a
/// condition is evaluated for every matching event, so it pays the count only
/// when its text names `task_counts`.
fn template_context_with(
    state: &AppState,
    event: &Event,
    ctx: &RunContext,
    with_counts: bool,
) -> Value {
    let mut template_ctx = cereyan_rules::template_context(event, ctx);
    if let Some(run) = &ctx.run {
        if let Some(obj) = template_ctx.get_mut("run").and_then(|r| r.as_object_mut()) {
            obj.insert("url".into(), json!(run_url(state, run.id)));
            if with_counts {
                let counts = state.store.run_task_counts(run.id).unwrap_or_default();
                obj.insert("task_counts".into(), json!(counts));
            }
        }
    }
    template_ctx
}

/// A bounded rule at its bound: record the firing as `limited`, say so with an
/// event, and run `on_limit` in its place when the rule has one.
fn limit(state: &Arc<AppState>, rule: &RuleRow, event: &Event, ctx: &RunContext, rounds: i64) {
    let mut outcomes: Vec<Value> = rule
        .spec
        .actions
        .iter()
        .enumerate()
        .map(|(i, a)| json!({"index": i, "kind": a.kind, "status": "limited"}))
        .collect();
    let chain_root = ctx
        .run
        .as_ref()
        .and_then(|r| state.store.run_ancestors(r.id).ok())
        .and_then(|rows| rows.last().map(|(id, _)| *id));
    let firing_id = state
        .store
        .record_firing(
            rule.id,
            Some(event.id),
            ctx.run.as_ref().map(|r| r.id),
            &serde_json::to_string(&outcomes).unwrap_or_else(|_| "[]".into()),
        )
        .ok();
    let _ = state.record_engine_event(
        EventName::RuleLoopLimited,
        ctx.run.as_ref().map(|r| r.id),
        ctx.flow.as_ref().map(|f| f.id),
        json!({"rule_id": rule.id, "rule": rule.name, "chain_root": chain_root, "rounds": rounds, "limit": rule.spec.max_per_chain}),
    );
    if let Some(action) = &rule.spec.on_limit {
        let env = cereyan_rules::environment();
        let mut template_ctx = template_context_for(state, event, ctx);
        template_ctx["loop"] = json!({"count": rounds});
        let index = outcomes.len();
        let outcome = match cereyan_rules::render_action(&env, action, &template_ctx) {
            Ok(rendered) => match run_with_timeout(
                state.clone(),
                rule.clone(),
                rendered,
                ctx.clone(),
                event.clone(),
            ) {
                Ok(detail) => {
                    json!({"index": index, "kind": action.kind, "status": "completed", "on_limit": true, "detail": detail})
                }
                Err(e) => {
                    json!({"index": index, "kind": action.kind, "status": "failed", "on_limit": true, "error": e})
                }
            },
            Err(e) => {
                json!({"index": index, "kind": action.kind, "status": "failed", "on_limit": true, "error": e.to_string()})
            }
        };
        outcomes.push(outcome);
        if let Some(id) = firing_id {
            let _ = state.store.update_firing(
                id,
                &serde_json::to_string(&outcomes).unwrap_or_else(|_| "[]".into()),
            );
        }
    }
    if let Ok(Some(updated)) = state.store.get_rule(rule.id) {
        state
            .rules
            .update_counters(rule.id, updated.fire_count, updated.last_fired);
        state.stream.publish(
            "rule.updated",
            rule.id.to_string(),
            serde_json::to_value(&updated).unwrap_or_default(),
        );
    }
}

/// Execute a rule's actions against an event and record the firing.
/// Where a run's page is: `public_url` when set, else the server's own address.
pub fn run_url(state: &AppState, run_id: i64) -> String {
    let base = state
        .config
        .public_url
        .clone()
        .unwrap_or_else(|| state.public_url());
    format!("{}/runs/{run_id}", base.trim_end_matches('/'))
}

pub fn fire(state: &Arc<AppState>, rule: &RuleRow, event: &Event, ctx: &RunContext) {
    fire_with(state, rule, event, ctx, 0)
}

/// `fire`, with the rounds the rule already added to the run's chain in scope
/// as `loop.count`.
fn fire_with(state: &Arc<AppState>, rule: &RuleRow, event: &Event, ctx: &RunContext, rounds: i64) {
    let env = cereyan_rules::environment();
    let mut template_ctx = template_context_for(state, event, ctx);
    template_ctx["loop"] = json!({"count": rounds});
    let mut outcomes: Vec<Value> = rule
        .spec
        .actions
        .iter()
        .enumerate()
        .map(|(i, a)| json!({"index": i, "kind": a.kind, "status": "pending"}))
        .collect();
    // Recorded before anything is sent, so an interrupted firing still shows
    // which actions went out; every outcome below replaces its pending slot.
    let firing_id = state
        .store
        .record_firing(
            rule.id,
            Some(event.id),
            ctx.run.as_ref().map(|r| r.id),
            &serde_json::to_string(&outcomes).unwrap_or_else(|_| "[]".into()),
        )
        .ok();
    let save = |outcomes: &Vec<Value>| {
        if let Some(id) = firing_id {
            let _ = state.store.update_firing(
                id,
                &serde_json::to_string(outcomes).unwrap_or_else(|_| "[]".into()),
            );
        }
    };
    let _ = state.record_engine_event(
        EventName::RuleFired,
        ctx.run.as_ref().map(|r| r.id),
        ctx.flow.as_ref().map(|f| f.id),
        json!({"rule_id": rule.id, "rule": rule.name, "event": event.name, "event_id": event.id}),
    );
    for (i, action) in rule.spec.actions.iter().enumerate() {
        let rendered = match cereyan_rules::render_action(&env, action, &template_ctx) {
            Ok(a) => a,
            Err(e) => {
                let msg = e.to_string();
                outcomes[i] =
                    json!({"index": i, "kind": action.kind, "status": "failed", "error": msg});
                save(&outcomes);
                let _ = state.record_engine_event(
                    EventName::RuleActionFailed,
                    ctx.run.as_ref().map(|r| r.id),
                    ctx.flow.as_ref().map(|f| f.id),
                    json!({"rule_id": rule.id, "action": action.kind, "index": i, "error": msg}),
                );
                continue;
            }
        };
        let result = run_with_timeout(
            state.clone(),
            rule.clone(),
            rendered.clone(),
            ctx.clone(),
            event.clone(),
        );
        match result {
            Ok(detail) => {
                outcomes[i] = json!({"index": i, "kind": action.kind, "status": "completed", "detail": detail});
                save(&outcomes);
                let _ = state.record_engine_event(
                    EventName::RuleActionCompleted,
                    ctx.run.as_ref().map(|r| r.id),
                    ctx.flow.as_ref().map(|f| f.id),
                    json!({"rule_id": rule.id, "action": action.kind, "index": i, "detail": detail}),
                );
            }
            Err(msg) => {
                outcomes[i] =
                    json!({"index": i, "kind": action.kind, "status": "failed", "error": msg});
                save(&outcomes);
                let _ = state.record_engine_event(
                    EventName::RuleActionFailed,
                    ctx.run.as_ref().map(|r| r.id),
                    ctx.flow.as_ref().map(|f| f.id),
                    json!({"rule_id": rule.id, "action": action.kind, "index": i, "error": msg}),
                );
            }
        }
    }
    if let Ok(Some(updated)) = state.store.get_rule(rule.id) {
        state
            .rules
            .update_counters(rule.id, updated.fire_count, updated.last_fired);
        state.stream.publish(
            "rule.updated",
            rule.id.to_string(),
            serde_json::to_value(&updated).unwrap_or_default(),
        );
    }
}

fn run_with_timeout(
    state: Arc<AppState>,
    rule: RuleRow,
    action: RuleAction,
    ctx: RunContext,
    event: Event,
) -> Result<Value, String> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("cereyan-rule-action".into())
        .spawn(move || {
            let result = execute(&state, &rule, &action, &ctx, &event);
            let _ = tx.send(result);
        })
        .map_err(|e| e.to_string())?;
    match rx.recv_timeout(ACTION_TIMEOUT) {
        Ok(r) => r,
        Err(_) => Err(format!(
            "action timed out after {} s",
            ACTION_TIMEOUT.as_secs()
        )),
    }
}

/// Execute one rendered action. Returns a JSON detail on success.
pub fn execute(
    state: &Arc<AppState>,
    rule: &RuleRow,
    action: &RuleAction,
    ctx: &RunContext,
    event: &Event,
) -> Result<Value, String> {
    match action.kind.as_str() {
        "run_flow" => {
            let name = action.flow.clone().unwrap_or_default();
            let project = ctx.flow.as_ref().map(|f| f.project.clone());
            let flow = find_flow(state, &name, project.as_deref())?;
            let options = FlowOptions::from_map(&flow.options);
            let mut params = serde_json::Map::new();
            if let Some(props) = flow
                .parameter_schema
                .get("properties")
                .and_then(|p| p.as_object())
            {
                for (k, prop) in props {
                    if let Some(d) = prop.get("default") {
                        params.insert(k.clone(), d.clone());
                    }
                }
            }
            if action.copy_parameters {
                if let Some(run) = &ctx.run {
                    for (k, v) in &run.parameters {
                        if params.contains_key(k)
                            || flow
                                .parameter_schema
                                .get("properties")
                                .and_then(|p| p.get(k))
                                .is_some()
                        {
                            params.insert(k.clone(), v.clone());
                        }
                    }
                }
            }
            for (k, v) in &action.parameters {
                params.insert(k.clone(), v.clone());
            }
            crate::validate::validate_parameters(&flow.parameter_schema, &params)?;
            let due = action
                .delay
                .filter(|d| *d > 0.0)
                .map(|d| now_micros() + (d * 1_000_000.0) as i64)
                .or_else(|| {
                    options
                        .unique
                        .as_ref()
                        .and_then(crate::api::runs::debounce_start)
                });
            let unique = crate::api::runs::unique_check_for(&flow, &params, None);
            let (run_id, _) = match state.store.create_run_full(CreateRun {
                flow_id: flow.id,
                name: format!("{}-rule-{}", flow.name, rule.id),
                parameters: serde_json::to_string(&params).unwrap_or_else(|_| "{}".into()),
                tags: serde_json::to_string(&flow.tags).unwrap_or_else(|_| "[]".into()),
                created_by: format!("rule:{}", rule.id),
                initial_state: Some(State::new(StateType::Scheduled)),
                priority: options.priority,
                scheduled_time: due,
                // The run it came from, so a chain of handoffs is walkable.
                parent_run_id: ctx.run.as_ref().map(|r| r.id),
                unique,
                ..Default::default()
            }) {
                Ok(created) => created,
                Err(cereyan_store::StoreError::UniqueConflict { existing }) => {
                    if let (Some(spec), Ok(Some(holder))) = (
                        options
                            .unique
                            .as_ref()
                            .filter(|u| u.on_conflict == "debounce"),
                        state.store.get_run(existing),
                    ) {
                        let moved =
                            crate::api::runs::debounce_holder(state, &holder, &params, spec);
                        return Ok(
                            json!({"conflict": true, "run_id": moved.id, "scheduled_time": moved.scheduled_time}),
                        );
                    }
                    return Ok(json!({"conflict": true, "run_id": existing}));
                }
                Err(e) => return Err(e.to_string()),
            };
            let run = state
                .store
                .get_run(run_id)
                .map_err(|e| e.to_string())?
                .ok_or("run vanished")?;
            state
                .index
                .insert_run(&run, EngineKey::from_flow(&flow), false);
            state.run_created(&run);
            match due {
                Some(at) => crate::scheduler::arm_run(state, run.id, at, false),
                None => crate::dispatch::enqueue_run(state, &run, &flow, None),
            }
            Ok(json!({"run_id": run.id, "name": run.name, "scheduled_time": due}))
        }
        "cancel_run" => {
            let run = ctx.run.as_ref().ok_or("event has no run to cancel")?;
            if run.state.is_terminal() {
                return Ok(json!({"run_id": run.id, "already": run.state.name}));
            }
            let immediate = state.supervisor.dequeue(run.id) || run.engine_pid.is_none();
            let next = if immediate {
                State::new(StateType::Cancelled)
                    .with_message(format!("cancelled by rule {}", rule.name))
            } else {
                State::new(StateType::Cancelling)
            };
            match state
                .transition_run(run.id, next, false)
                .map_err(|e| e.to_string())?
            {
                TransitionResult::Accepted(r) => Ok(json!({"run_id": r.id, "state": r.state.name})),
                TransitionResult::Rejected { reason, .. } => {
                    Err(format!("cancel rejected: {reason}"))
                }
            }
        }
        "cancel_runs" => {
            let project = ctx.flow.as_ref().map(|f| f.project.clone());
            let flow_id = match action.flow.as_deref().filter(|f| !f.trim().is_empty()) {
                Some(name) => Some(find_flow(state, name, project.as_deref())?.id),
                None => ctx.flow.as_ref().map(|f| f.id),
            };
            let states: Vec<StateType> = action
                .states
                .iter()
                .filter_map(|s| StateType::parse(s))
                .collect();
            let own = ctx.run.as_ref().map(|r| r.id);
            let mut cancelled = Vec::new();
            let mut skipped = Vec::new();
            // One query for the candidates, projecting only what this action
            // reads. Previously the whole active index was deep-cloned and then
            // each surviving run read in full — including a per-row task_counts
            // aggregate — to get these same two fields.
            for (run_id, parameters, engine_pid) in state
                .store
                .cancellable_runs(flow_id, &states)
                .map_err(|e| e.to_string())?
            {
                if Some(run_id) == own {
                    continue;
                }
                let run_params: serde_json::Map<String, serde_json::Value> =
                    serde_json::from_str(&parameters).unwrap_or_default();
                if !parameters_match(&action.parameters, &run_params) {
                    continue;
                }
                let immediate = state.supervisor.dequeue(run_id) || engine_pid.is_none();
                let next = if immediate {
                    State::new(StateType::Cancelled)
                        .with_message(format!("cancelled by rule {}", rule.name))
                } else {
                    State::new(StateType::Cancelling)
                };
                match state.transition_run(run_id, next, false) {
                    Ok(TransitionResult::Accepted(_)) => cancelled.push(run_id),
                    _ => skipped.push(run_id),
                }
            }
            Ok(json!({"cancelled": cancelled, "count": cancelled.len(), "skipped": skipped}))
        }
        "set_state" => {
            let run = ctx.run.as_ref().ok_or("event has no run")?;
            let t = StateType::parse(action.state_type.as_deref().unwrap_or(""))
                .ok_or_else(|| format!("unknown state type {:?}", action.state_type))?;
            let mut s = State::new(t);
            s.message = action.message.clone();
            match state
                .transition_run(run.id, s, true)
                .map_err(|e| e.to_string())?
            {
                TransitionResult::Accepted(r) => Ok(json!({"run_id": r.id, "state": r.state.name})),
                TransitionResult::Rejected { reason, .. } => {
                    Err(format!("set_state rejected: {reason}"))
                }
            }
        }
        "pause_schedule" | "resume_schedule" => {
            let flow = match &action.flow {
                Some(name) if !name.is_empty() => {
                    find_flow(state, name, ctx.flow.as_ref().map(|f| f.project.as_str()))?
                }
                _ => ctx.flow.clone().ok_or("event has no flow")?,
            };
            let rows = state.scheduler.for_flow(flow.id);
            for r in &rows {
                if action.kind == "pause_schedule" {
                    crate::scheduler::pause(
                        state,
                        r.id,
                        Some(&format!("rule:{}", rule.name)),
                        None,
                    );
                } else {
                    crate::scheduler::resume(state, r.id);
                }
            }
            Ok(json!({"flow": flow.name, "schedules": rows.len()}))
        }
        "webhook" => {
            let url = action
                .url
                .clone()
                .filter(|u| !u.trim().is_empty())
                .unwrap_or_else(|| cereyan_rules::PAGERDUTY_URL.to_string());
            let signature = action
                .secret
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|secret| sign_body(secret, action.body.as_deref().unwrap_or("")));
            let method = action
                .method
                .clone()
                .unwrap_or_else(|| "POST".into())
                .to_ascii_uppercase();
            let body = action.body.clone().unwrap_or_default();
            let agent: ureq::Agent = ureq::Agent::config_builder()
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(5)))
                .build()
                .into();
            let mut last = String::new();
            for attempt in 0..3 {
                if attempt > 0 {
                    std::thread::sleep(Duration::from_millis(200 * (1 << attempt)));
                }
                let mut req = match method.as_str() {
                    "GET" => agent.get(&url).force_send_body(),
                    "PUT" => agent.put(&url),
                    "PATCH" => agent.patch(&url),
                    "DELETE" => agent.delete(&url).force_send_body(),
                    _ => agent.post(&url),
                };
                let mut has_ct = false;
                for (k, v) in &action.headers {
                    let val = v
                        .as_str()
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| v.to_string());
                    if k.eq_ignore_ascii_case("content-type") {
                        has_ct = true;
                    }
                    req = req.header(k.as_str(), val.as_str());
                }
                if !has_ct {
                    req = req.header("content-type", "application/json");
                }
                if let Some((id, ts, sig)) = &signature {
                    req = req
                        .header("webhook-id", id.as_str())
                        .header("webhook-timestamp", ts.as_str())
                        .header("webhook-signature", sig.as_str());
                }
                match req.send(body.as_bytes()) {
                    Ok(resp) => {
                        let status = resp.status().as_u16();
                        if status < 300 {
                            return Ok(json!({"status": status, "attempts": attempt + 1}));
                        }
                        last = format!("status {status}");
                    }
                    Err(e) => last = e.to_string(),
                }
            }
            Err(format!("webhook failed after 3 attempts: {last}"))
        }
        "email" => {
            let cfg = state
                .config
                .email
                .clone()
                .ok_or("no [email] configuration in cereyan.toml")?;
            send_email(
                &cfg,
                &action.to,
                action.subject.as_deref().unwrap_or(""),
                action.body.as_deref().unwrap_or(""),
            )?;
            Ok(json!({"to": action.to, "subject": action.subject}))
        }
        "call" => {
            let callable = action.callable.clone().unwrap_or_default();
            let dispatcher = state
                .rule_dispatcher
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .ok_or("no code rule dispatcher registered")?;
            let ev = serde_json::to_value(event).unwrap_or(Value::Null);
            let run = ctx
                .run
                .as_ref()
                .map(|r| serde_json::to_value(r).unwrap_or(Value::Null))
                .unwrap_or(Value::Null);
            dispatcher.call(&callable, &ev, &run)
        }
        other => Err(format!("unknown action kind {other:?}")),
    }
}

/// Dry run of a proactive rule: render against a synthetic lapse built from
/// the most recent arming event (or now, for clock-armed rules).
fn test_proactive_rule(state: &Arc<AppState>, rule: &RuleRow) -> Result<Value, String> {
    let unless = rule.spec.unless.clone().unwrap_or_default();
    let now = now_micros();
    let mut ctx = RunContext {
        run: None,
        flow: None,
        chain_root: None,
        result: None,
    };
    let mut armed_at = now;
    if rule.spec.at.is_none() {
        let page = state
            .store
            .query_events(&cereyan_store::EventFilter {
                limit: Some(200),
                ..Default::default()
            })
            .map_err(|e| e.to_string())?;
        for e in page.items {
            let c = context_for(state, &e);
            if cereyan_rules::matches(&rule.spec.when, &e, &c) {
                armed_at = e.occurred;
                ctx = c;
                break;
            }
        }
    } else if let Some(name) = unless.flows.first() {
        ctx.flow = find_flow(state, name, unless.project.as_deref()).ok();
    }
    let deadline = armed_at + (rule.spec.within.unwrap_or(0.0) * 1e6) as i64;
    let event = Event {
        id: 0,
        seq: 0,
        external_id: cereyan_core::new_id(),
        name: EventName::ExpectationLapsed.as_str().into(),
        occurred: now,
        resource: cereyan_core::Resource {
            kind: "rule".into(),
            id: rule.id.to_string(),
            name: rule.name.clone(),
        },
        related: Vec::new(),
        run_id: ctx.run.as_ref().map(|r| r.id),
        flow_id: ctx.flow.as_ref().map(|f| f.id),
        payload: json!({
            "rule_id": rule.id, "rule": rule.name,
            "flow": ctx.flow.as_ref().map(|f| f.name.clone()),
            "project": ctx.flow.as_ref().map(|f| f.project.clone()),
            "run": ctx.run.as_ref().map(|r| r.id),
            "run_name": ctx.run.as_ref().map(|r| r.name.clone()),
            "expected": unless.events, "deadline": deadline, "armed_at": armed_at,
            "synthetic": true,
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
    };
    let env = cereyan_rules::environment();
    let template_ctx = cereyan_rules::template_context(&event, &ctx);
    let actions: Vec<Value> = rule
        .spec
        .actions
        .iter()
        .map(
            |a| match cereyan_rules::render_action(&env, a, &template_ctx) {
                Ok(r) => json!({"kind": a.kind, "rendered": r}),
                Err(e) => json!({"kind": a.kind, "error": e.to_string()}),
            },
        )
        .collect();
    Ok(json!({"event": event, "actions": actions, "note": "synthetic lapse; nothing was armed"}))
}

/// Every selector pair equals the run's parameter; a string selector also
/// matches a parameter of another type with the same JSON text, so a
/// `{{ payload.order_id }}` template matches whatever type the flow declared.
fn parameters_match(
    selector: &serde_json::Map<String, Value>,
    parameters: &serde_json::Map<String, Value>,
) -> bool {
    selector.iter().all(|(k, want)| match parameters.get(k) {
        Some(have) => {
            have == want
                || matches!(want, Value::String(s) if !have.is_string() && *have.to_string() == *s)
        }
        None => false,
    })
}

pub(crate) fn find_flow(
    state: &AppState,
    name: &str,
    project: Option<&str>,
) -> Result<Flow, String> {
    let (proj, flow_name) = match name.split_once('/') {
        Some((p, n)) => (Some(p.to_string()), n.to_string()),
        None => (project.map(|p| p.to_string()), name.to_string()),
    };
    if let Some(p) = &proj {
        if let Ok(Some(f)) = state.store.get_flow_by_key(p, &flow_name) {
            return Ok(f);
        }
    }
    // Bounded to flows with this name, rather than reading every flow and
    // filtering in Rust — this path runs on every firing of a rule that names a
    // flow from another project.
    let matches: Vec<Flow> = state
        .store
        .flows_by_name(&flow_name)
        .map_err(|e| e.to_string())?;
    match matches.len() {
        1 => Ok(matches.into_iter().next().unwrap()),
        0 => Err(format!("flow {name:?} is not registered")),
        _ => Err(format!(
            "flow {name:?} exists in several projects; use project/flow"
        )),
    }
}

/// Standard Webhooks signing: `webhook-id`, `webhook-timestamp` (Unix seconds),
/// and `webhook-signature` as `v1,` plus base64 HMAC-SHA256 over `id.ts.body`.
pub fn sign_body(secret: &str, body: &str) -> (String, String, String) {
    let id = cereyan_core::new_id().to_string();
    let ts = (now_micros() / 1_000_000).to_string();
    let mac = hmac_sha256(secret.as_bytes(), format!("{id}.{ts}.{body}").as_bytes());
    use base64::Engine as _;
    let sig = format!(
        "v1,{}",
        base64::engine::general_purpose::STANDARD.encode(mac)
    );
    (id, ts, sig)
}

/// HMAC-SHA256 (RFC 2104) over `sha2`, which the workspace already ships.
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(k.iter().map(|b| b ^ 0x36).collect::<Vec<u8>>());
    inner.update(message);
    let inner_hash = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(k.iter().map(|b| b ^ 0x5c).collect::<Vec<u8>>());
    outer.update(inner_hash);
    outer.finalize().into()
}

pub fn send_email(
    cfg: &crate::EmailConfig,
    to: &[String],
    subject: &str,
    body: &str,
) -> Result<(), String> {
    use lettre::message::header::ContentType;
    use lettre::transport::smtp::authentication::Credentials;
    use lettre::{Message, SmtpTransport, Transport};

    let mut builder = Message::builder()
        .from(
            cfg.from
                .parse()
                .map_err(|e| format!("bad from address: {e}"))?,
        )
        .subject(subject)
        .header(ContentType::TEXT_PLAIN);
    for addr in to {
        builder = builder.to(addr
            .parse()
            .map_err(|e| format!("bad recipient {addr}: {e}"))?);
    }
    let message = builder.body(body.to_string()).map_err(|e| e.to_string())?;
    let mut transport = match cfg.tls.as_str() {
        "tls" => SmtpTransport::relay(&cfg.host)
            .map_err(|e| e.to_string())?
            .port(cfg.port),
        "starttls" => SmtpTransport::starttls_relay(&cfg.host)
            .map_err(|e| e.to_string())?
            .port(cfg.port),
        _ => SmtpTransport::builder_dangerous(&cfg.host).port(cfg.port),
    };
    if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) {
        transport = transport.credentials(Credentials::new(u.clone(), p.clone()));
    }
    transport
        .timeout(Some(Duration::from_secs(8)))
        .build()
        .send(&message)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// Dry run: render every action of a rule against the latest matching event.
pub fn test_rule(state: &Arc<AppState>, rule: &RuleRow) -> Result<Value, String> {
    if rule.spec.is_proactive() {
        return test_proactive_rule(state, rule);
    }
    let page = state
        .store
        .query_events(&cereyan_store::EventFilter {
            limit: Some(200),
            ..Default::default()
        })
        .map_err(|e| e.to_string())?;
    let mut chosen: Option<(Event, RunContext)> = None;
    for e in page.items {
        let ctx = context_for(state, &e);
        if cereyan_rules::matches(&rule.spec.when, &e, &ctx) {
            chosen = Some((e, ctx));
            break;
        }
    }
    let Some((event, ctx)) = chosen else {
        return Ok(
            json!({"event": Value::Null, "actions": [], "note": "no recent event matches this rule"}),
        );
    };
    let env = cereyan_rules::environment();
    let mut template_ctx = template_context_for(state, &event, &ctx);
    let rounds = match &ctx.run {
        Some(run) if rule.spec.max_per_chain > 0 => loop_count(state, rule, run),
        _ => 0,
    };
    template_ctx["loop"] = json!({"count": rounds});
    let condition =
        rule.spec.condition.as_ref().map(|expr| {
            match cereyan_rules::evaluate_condition(expr, &template_ctx) {
                Ok(v) => json!({"expression": expr, "value": v}),
                Err(e) => json!({"expression": expr, "value": false, "error": e}),
            }
        });
    let actions: Vec<Value> = rule
        .spec
        .actions
        .iter()
        .map(
            |a| match cereyan_rules::render_action(&env, a, &template_ctx) {
                Ok(r) => json!({"kind": a.kind, "rendered": r}),
                Err(e) => json!({"kind": a.kind, "error": e.to_string()}),
            },
        )
        .collect();
    let mut out = json!({"event": event, "actions": actions, "loop": {"count": rounds}});
    if let Some(c) = condition {
        out["condition"] = c;
    }
    Ok(out)
}

#[cfg(test)]
mod signing_tests {
    use super::hmac_sha256;

    #[test]
    fn matches_rfc_4231_case_2() {
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }
}

#[cfg(test)]
mod arc_tests {
    use super::*;
    use cereyan_core::{RuleAction, RuleMatch, RuleSpec};
    use std::sync::Arc;

    fn rule(id: i64) -> RuleRow {
        RuleRow {
            id,
            external_id: cereyan_core::new_id(),
            name: format!("rule-{id}"),
            enabled: true,
            source: "ui".into(),
            module: None,
            spec: RuleSpec {
                when: RuleMatch {
                    events: vec!["run.failed".into(), "run.cancelled".into()],
                    states: vec!["Failed".into()],
                    ..Default::default()
                },
                actions: vec![RuleAction {
                    kind: "run_flow".into(),
                    flow: Some("notify".into()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            fire_count: 0,
            last_fired: None,
            created_at: 0,
            updated_at: 0,
        }
    }

    fn state_with(ids: &[i64]) -> RulesState {
        let st = RulesState::default();
        *st.rules.write().unwrap() = Arc::new(
            ids.iter()
                .copied()
                .map(|i| Arc::new(rule(i)))
                .collect::<Vec<_>>(),
        );
        st
    }

    /// The point of the two-level Arc: a counters update must not copy every
    /// rule. `Arc::ptr_eq` on the untouched rules is the direct assertion.
    #[test]
    fn an_update_copies_only_the_rule_it_changes() {
        let st = state_with(&[1, 2, 3, 4, 5]);
        let before: Vec<Arc<RuleRow>> = st.all().to_vec();

        st.update_counters(3, 42, Some(999));

        let after = st.all();
        assert_eq!(after.len(), 5, "a rule was lost");
        for (i, r) in after.iter().enumerate() {
            let id = r.id;
            if id == 3 {
                assert!(
                    !Arc::ptr_eq(r, &before[i]),
                    "the changed rule was not copied"
                );
            } else {
                assert!(
                    Arc::ptr_eq(r, &before[i]),
                    "rule {id} was copied even though it did not change"
                );
            }
        }
    }

    /// With no reader in between, the rule's `Arc` is uniquely held, so
    /// `make_mut` writes in place and its allocation is reused.
    ///
    /// Addresses are captured rather than the `Arc`s themselves: holding an `Arc`
    /// across the update would raise the refcount and make `make_mut` clone,
    /// which is the *other* test's point.
    #[test]
    fn a_quiet_update_copies_nothing() {
        let st = state_with(&[1, 2, 3]);
        let addrs: Vec<*const RuleRow> = st.all().iter().map(Arc::as_ptr).collect();
        st.update_counters(2, 7, Some(1));
        let after = st.all();
        for (i, a) in addrs.iter().enumerate() {
            assert_eq!(
                Arc::as_ptr(&after[i]),
                *a,
                "rule {} was copied although no reader held it",
                after[i].id
            );
        }
    }

    /// Holding a rule's `Arc` does force that one rule to be copied, and only it.
    #[test]
    fn holding_one_rule_copies_only_that_rule() {
        let st = state_with(&[1, 2, 3]);
        let held = st.all().iter().find(|r| r.id == 2).unwrap().clone();
        let others: Vec<*const RuleRow> = st
            .all()
            .iter()
            .filter(|r| r.id != 2)
            .map(Arc::as_ptr)
            .collect();
        st.update_counters(2, 9, Some(9));
        let after = st.all();
        let same: Vec<*const RuleRow> = after
            .iter()
            .filter(|r| r.id != 2)
            .map(Arc::as_ptr)
            .collect();
        assert_eq!(same, others, "an unheld rule was copied");
        // The held one is a distinct allocation, and the caller's copy is intact.
        let fresh = after.iter().find(|r| r.id == 2).unwrap();
        assert_eq!(fresh.fire_count, 9);
        assert_eq!(held.fire_count, 0, "the caller's snapshot was mutated");
    }

    #[test]
    fn the_updated_rule_carries_the_stored_counters() {
        let st = state_with(&[1, 2]);
        st.update_counters(1, 17, Some(1234));
        let all = st.all();
        let r = all.iter().find(|r| r.id == 1).unwrap();
        assert_eq!(r.fire_count, 17);
        assert_eq!(r.last_fired, Some(1234));
        // The other rule is untouched.
        let other = all.iter().find(|r| r.id == 2).unwrap();
        assert_eq!(other.fire_count, 0);
        assert_eq!(other.last_fired, None);
    }

    /// A reader holding the outer Arc keeps a coherent snapshot.
    #[test]
    fn a_reader_keeps_its_snapshot_across_an_update() {
        let st = state_with(&[1, 2]);
        let held = st.all();
        assert_eq!(held.iter().find(|r| r.id == 1).unwrap().fire_count, 0);
        st.update_counters(1, 5, Some(9));
        // The held snapshot is unchanged...
        assert_eq!(
            held.iter().find(|r| r.id == 1).unwrap().fire_count,
            0,
            "a held snapshot mutated underneath its reader"
        );
        // ...and a fresh read sees the update.
        assert_eq!(st.all().iter().find(|r| r.id == 1).unwrap().fire_count, 5);
    }

    #[test]
    fn an_unknown_id_changes_nothing() {
        let st = state_with(&[1, 2]);
        let before = st.all();
        st.update_counters(99, 3, Some(4));
        let after = st.all();
        assert_eq!(after.len(), 2);
        for (b, a) in before.iter().zip(after.iter()) {
            assert!(Arc::ptr_eq(b, a), "an unknown id disturbed the rules");
        }
    }

    /// The point of `RuleList`: it serialises the shared rows, and what it emits
    /// is byte-for-byte what cloning every rule first would have emitted. The two
    /// sides differ in only the thing under test, so this catches a missing
    /// `skip_serializing_if`, a nesting change from the `flatten`, or a field
    /// left out of the wrapper.
    ///
    /// The rule set deliberately spans the shapes that could differ: a rule with
    /// no module and no last-fired time, a rule carrying an action with
    /// parameters, a proactive rule with `unless` and `within`, and a clock rule
    /// with `at`.
    #[test]
    fn rule_list_serialises_exactly_what_cloning_would() {
        for shape in ["bare", "full", "proactive", "clock"] {
            let st = RulesState::default();
            let mut r = rule(1);
            r.name = format!("rule-{shape}");
            match shape {
                "proactive" => {
                    r.spec.unless = Some(RuleMatch {
                        events: vec!["run.completed".into()],
                        ..Default::default()
                    });
                    r.spec.within = Some(600.0);
                }
                "clock" => {
                    r.spec.at = Some(cereyan_core::RuleClock {
                        cron: "0 * * * *".into(),
                        tz: Some("UTC".into()),
                    });
                }
                "full" => {
                    r.module = Some("pipeline".into());
                    r.spec.actions = vec![
                        RuleAction {
                            kind: "run_flow".into(),
                            flow: Some("notify".into()),
                            parameters: [("channel".to_string(), serde_json::json!("#ops"))]
                                .into_iter()
                                .collect(),
                            ..Default::default()
                        },
                        RuleAction {
                            kind: "set_variable".into(),
                            ..Default::default()
                        },
                    ];
                    r.spec.within = Some(30.0);
                }
                _ => {}
            }
            *st.rules.write().unwrap() = Arc::new(vec![
                Arc::new(r.clone()),
                Arc::new(rule(2)),
                Arc::new(rule(3)),
            ]);
            st.update_counters(2, 11, Some(22));

            let rules = st.all();
            // The oracle: clone every row, then serialise the plain rows.
            let cloned: Vec<RuleRow> = rules.iter().map(|r| r.as_ref().clone()).collect();
            assert_eq!(
                serde_json::to_string(&RuleList(rules.clone())).unwrap(),
                serde_json::to_string(&cloned).unwrap(),
                "the {shape} rule set serialises differently through RuleList"
            );
            // And it really is a flat array of three rules, not a nested object.
            let v: serde_json::Value =
                serde_json::from_str(&serde_json::to_string(&RuleList(rules.clone())).unwrap())
                    .unwrap();
            assert_eq!(v.as_array().unwrap().len(), 3, "{shape}: not a flat array");
            let first = &v[0];
            assert_eq!(first["id"], 1, "{shape}: id");
            assert_eq!(first["name"], format!("rule-{shape}"), "{shape}: name");
            assert_eq!(first["enabled"], true, "{shape}: enabled");
            assert_eq!(first["source"], "ui", "{shape}: source");
            assert_eq!(first["fire_count"], 0, "{shape}: fire count");
            // The spec is flattened: its fields sit at the top level.
            assert_eq!(
                first["when"]["events"][0], "run.failed",
                "{shape}: flattened when"
            );
            // `RuleSpec.actions` renames itself to `do`, and the flatten puts it
            // at the top level. Both spellings are part of the wire shape.
            assert_eq!(
                first["do"][0]["kind"], "run_flow",
                "{shape}: flattened actions"
            );
            assert!(
                first.get("spec").is_none(),
                "{shape}: spec must not be nested"
            );
            assert!(
                first.get("actions").is_none(),
                "{shape}: actions must be spelled `do`"
            );
            // `RuleRow`'s own optionals are `#[serde(default)]` but not skipped,
            // so an absent one is emitted as null rather than omitted. Pinned,
            // because it is easy to assume otherwise.
            assert_eq!(
                first["last_fired"],
                serde_json::Value::Null,
                "{shape}: last_fired"
            );
            match shape {
                "full" => {
                    assert_eq!(first["module"], "pipeline", "{shape}: module");
                    assert_eq!(
                        first["do"][0]["parameters"]["channel"], "#ops",
                        "{shape}: nested action parameters"
                    );
                }
                "proactive" => {
                    // These *are* skipped when absent, and present when set.
                    assert_eq!(
                        first["unless"]["events"][0], "run.completed",
                        "{shape}: unless"
                    );
                    assert_eq!(first["within"], 600.0, "{shape}: within");
                }
                "clock" => {
                    assert_eq!(first["at"]["cron"], "0 * * * *", "{shape}: at");
                    assert_eq!(first["at"]["tz"], "UTC", "{shape}: at tz");
                }
                _ => {
                    assert_eq!(first["module"], serde_json::Value::Null, "{shape}: module");
                    // A rule with no proactive or clock fields omits them.
                    assert!(first.get("unless").is_none(), "{shape}: unless omitted");
                    assert!(first.get("within").is_none(), "{shape}: within omitted");
                    assert!(first.get("at").is_none(), "{shape}: at omitted");
                }
            }
            // The updated counters are what the store now holds.
            assert_eq!(v[1]["fire_count"], 11, "{shape}: updated fire count");
            assert_eq!(v[1]["last_fired"], 22, "{shape}: updated last fired");
        }
    }

    #[test]
    fn an_empty_rule_set_serialises_as_an_empty_array() {
        let st = RulesState::default();
        assert_eq!(serde_json::to_string(&RuleList(st.all())).unwrap(), "[]");
    }

    #[test]
    fn listing_rules_does_not_disturb_the_shared_rows() {
        // Serialising must not consume or mutate the shared set, so a second
        // list returns the same rules and the rows are still the same ones.
        let st = state_with(&[1, 2, 3]);
        let before = st.all();
        let one = serde_json::to_string(&RuleList(st.all())).unwrap();
        let two = serde_json::to_string(&RuleList(st.all())).unwrap();
        assert_eq!(one, two, "two listings differ");
        assert_eq!(st.all().len(), 3, "a rule was lost");
        for (a, b) in before.iter().zip(st.all().iter()) {
            assert!(Arc::ptr_eq(a, b), "listing replaced a shared row");
        }
    }

    /// Measures the clone against the serialisation on the real type. Opt-in:
    /// it is a measurement, not an assertion.
    #[test]
    fn report_rule_list_cost() {
        if std::env::var("CEREYAN_BENCH_REPORT").is_err() {
            return;
        }
        let n = 200i64;
        let st = RulesState::default();
        *st.rules.write().unwrap() = Arc::new(
            (0..n)
                .map(|i| {
                    let mut r = rule(i);
                    // Rules in practice carry several actions with parameters.
                    r.spec.actions = (0..4)
                        .map(|a| RuleAction {
                            kind: "run_flow".into(),
                            flow: Some(format!("flow-{a}")),
                            parameters: [
                                ("channel".to_string(), serde_json::json!("#ops")),
                                ("n".to_string(), serde_json::json!(a)),
                            ]
                            .into_iter()
                            .collect(),
                            ..Default::default()
                        })
                        .collect();
                    Arc::new(r)
                })
                .collect::<Vec<_>>(),
        );

        // Both arms must serialise. Measuring the clone without the serialisation
        // that follows it compares two different jobs, not two ways of doing one.
        let iters = 300i64;
        let t = std::time::Instant::now();
        for _ in 0..iters {
            let rows: Vec<RuleRow> = st.all().iter().map(|r| r.as_ref().clone()).collect();
            std::hint::black_box(serde_json::to_string(&rows).unwrap());
        }
        let with_clone = t.elapsed().as_secs_f64() / iters as f64 * 1e6;

        let t = std::time::Instant::now();
        for _ in 0..iters {
            let rules = st.all();
            std::hint::black_box(serde_json::to_string(&RuleList(rules)).unwrap());
        }
        let direct = t.elapsed().as_secs_f64() / iters as f64 * 1e6;

        // And the clone on its own, so the saving can be attributed.
        let t = std::time::Instant::now();
        for _ in 0..iters {
            let rows: Vec<RuleRow> = st.all().iter().map(|r| r.as_ref().clone()).collect();
            std::hint::black_box(&rows);
        }
        let clone_only = t.elapsed().as_secs_f64() / iters as f64 * 1e6;

        println!(
            "{n} rules per list: clone then serialise {with_clone:.0} us, \
             serialise directly {direct:.0} us ({:.1}x); the clone alone is \
             {clone_only:.0} us",
            with_clone / direct
        );
    }

    #[test]
    fn get_returns_a_plain_row() {
        let st = state_with(&[1, 2]);
        st.update_counters(1, 8, Some(80));
        let r: RuleRow = st.get(1).expect("rule 1");
        assert_eq!(r.id, 1);
        assert_eq!(r.fire_count, 8);
        assert_eq!(r.last_fired, Some(80));
        assert!(st.get(99).is_none());
    }

    #[test]
    fn an_empty_rule_set_handles_updates() {
        let st = RulesState::default();
        st.update_counters(1, 1, Some(1));
        assert!(st.all().is_empty());
    }
}

#[cfg(test)]
mod evaluation_tests {
    use super::*;
    use crate::api::flows::list_flows_tests::state_with_flows;
    use cereyan_core::{RuleAction, RuleMatch, RuleSpec};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::TempDir;

    fn rule(events: &[&str], unless: Option<&[&str]>) -> RuleRow {
        let clause = |names: &[&str]| RuleMatch {
            events: names.iter().map(|n| n.to_string()).collect(),
            ..Default::default()
        };
        RuleRow {
            id: 1,
            external_id: cereyan_core::new_id(),
            name: "r".into(),
            enabled: true,
            source: "ui".into(),
            module: None,
            spec: RuleSpec {
                when: clause(events),
                unless: unless.map(clause),
                actions: vec![RuleAction {
                    kind: "webhook".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            fire_count: 0,
            last_fired: None,
            created_at: 0,
            updated_at: 0,
        }
    }

    #[test]
    fn a_rule_is_asked_only_about_events_it_names() {
        let failed = rule(&["run.failed"], None);
        assert!(names_event(&failed, "run.failed"));
        // The index hands it every `run.*` event; its names rule the rest out.
        for other in [
            "run.completed",
            "run.running",
            "task_run.failed",
            "custom.thing",
        ] {
            assert!(!names_event(&failed, other), "{other}");
        }
        let prefix = rule(&["task_run.*"], None);
        assert!(names_event(&prefix, "task_run.completed"));
        assert!(!names_event(&prefix, "run.completed"));
        // A rule that names no event is asked about all of them.
        let all = rule(&[], None);
        assert!(names_event(&all, "run.completed") && names_event(&all, "task_run.running"));
        // An expectation is also settled by what its `unless` names.
        let expecting = rule(&["run.running"], Some(&["run.completed"]));
        assert!(names_event(&expecting, "run.completed"));
        assert!(!names_event(&expecting, "run.failed"));
    }

    fn event(name: &str, run_id: i64) -> Event {
        serde_json::from_value(json!({
            "id": 1, "seq": 1, "external_id": cereyan_core::new_id(), "name": name, "occurred": 0,
            "resource": {"kind": "run", "id": "", "name": ""}, "run_id": run_id,
        }))
        .unwrap()
    }

    #[test]
    fn task_events_of_a_run_share_one_read_and_run_events_read_again() {
        let dir = TempDir::new().unwrap();
        let state = state_with_flows(&dir, &[("p", "etl", None, None)]);
        let flow = state.store.list_flows(None).unwrap()[0].id;
        let (run, _) = state
            .store
            .create_run(flow, "first-name", "{}", "[]")
            .unwrap();

        let seen = |name: &str| {
            context_for(&state, &event(name, run))
                .run
                .map(|r| r.state.state_type)
        };
        assert_eq!(seen("task_run.running"), Some(StateType::Scheduled));
        // The run moves on in the store.
        state
            .store
            .transition_run(run, cereyan_core::State::new(StateType::Pending), false)
            .unwrap();
        // A task event of the same run, a moment later, reuses the read...
        assert_eq!(seen("task_run.completed"), Some(StateType::Scheduled));
        // ...and an event about the run itself reads it again, and is what the
        // task events after it then share.
        assert_eq!(seen("run.pending"), Some(StateType::Pending));
        assert_eq!(seen("task_run.completed"), Some(StateType::Pending));
        // Another run's task event does not take this run's context.
        let (other, _) = state.store.create_run(flow, "second", "{}", "[]").unwrap();
        let ctx = context_for(&state, &event("task_run.running", other));
        assert_eq!(ctx.run.map(|r| r.id), Some(other));
    }

    #[test]
    fn a_burst_of_firings_is_all_carried_out_by_a_few_workers() {
        let rules = RulesState::default();
        let running = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let order = Arc::new(Mutex::new(Vec::new()));
        let (done, finished) = std::sync::mpsc::channel();
        for job in 0..500usize {
            let (running, most, order, done) =
                (running.clone(), most.clone(), order.clone(), done.clone());
            rules.submit(Box::new(move || {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                // One event's firings, in the order they were evaluated.
                for step in 0..3 {
                    order.lock().unwrap().push((job, step));
                }
                std::thread::sleep(Duration::from_micros(200));
                running.fetch_sub(1, Ordering::SeqCst);
                let _ = done.send(());
            }));
        }
        for _ in 0..500 {
            finished
                .recv_timeout(Duration::from_secs(30))
                .expect("every firing is carried out");
        }
        let most = most.load(Ordering::SeqCst);
        assert!(most <= RULE_WORKERS, "{most} firings ran at once");
        assert!(most > 1, "the workers share the burst");
        let order = order.lock().unwrap();
        assert_eq!(order.len(), 1500);
        for job in 0..500 {
            let steps: Vec<usize> = order
                .iter()
                .filter(|(j, _)| *j == job)
                .map(|(_, s)| *s)
                .collect();
            assert_eq!(steps, vec![0, 1, 2], "job {job} kept its order");
        }
    }

    #[test]
    fn a_firing_that_panics_does_not_stop_the_workers() {
        let rules = RulesState::default();
        let (done, finished) = std::sync::mpsc::channel();
        for i in 0..20 {
            let done = done.clone();
            rules.submit(Box::new(move || {
                if i % 2 == 0 {
                    panic!("one firing fails");
                }
                let _ = done.send(i);
            }));
        }
        let mut got: Vec<i32> = (0..10)
            .map(|_| finished.recv_timeout(Duration::from_secs(30)).unwrap())
            .collect();
        got.sort_unstable();
        assert_eq!(got, vec![1, 3, 5, 7, 9, 11, 13, 15, 17, 19]);
    }
}
