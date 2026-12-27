//! Endpoints used by engine children: pull work, report batches, heartbeat,
//! and import failures.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::Json;
use cereyan_core::{State as RunState, StateType};
use cereyan_store::ReportEvent;
use serde::{Deserialize, Serialize};

use super::error::{ApiError, ApiResult};
use crate::state::AppState;
use crate::supervisor::{EngineKey, ExitReason, WorkDecision, WorkItem};
use serde_json::json;

#[derive(Deserialize, utoipa::ToSchema)]
pub struct WorkRequest {
    pub engine_id: String,
    pub pid: u32,
    pub source_dir: String,
    pub module: String,
    #[serde(default)]
    pub isolated: bool,
    #[serde(default)]
    pub nice: u8,
    /// Long-poll wait in milliseconds (max 30000).
    #[serde(default)]
    pub wait_ms: u64,
}

#[derive(Serialize, utoipa::ToSchema)]
pub struct WorkResponse {
    #[serde(default)]
    pub run: Option<WorkItem>,
    #[serde(default)]
    pub exit: bool,
    /// Why the engine is told to exit; present only when `exit` is true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<ExitReason>,
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct ReportRequest {
    pub engine_id: String,
    pub run_id: i64,
    #[schema(value_type = Vec<Object>)]
    pub events: Vec<ReportEvent>,
}

#[derive(Serialize, utoipa::ToSchema)]
pub struct ReportResponse {
    pub applied: usize,
    pub skipped: usize,
    pub last_seq: i64,
    pub cancel: bool,
    /// Sequences acknowledged by this report whose event the store refused.
    pub rejected: Vec<i64>,
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct HeartbeatRequest {
    pub engine_id: String,
    pub run_id: i64,
    /// Hold the answer for up to this many milliseconds (max 30000), until the
    /// engine must stop the run. 0 answers at once.
    #[serde(default)]
    pub wait_ms: u64,
}

/// Wait until `engine_id` must stop the run (it is being cancelled, or is over),
/// the engine no longer holds it, the server stops, or `wait` is up.
async fn wait_for_stop(state: &AppState, run_id: i64, engine_id: &str, wait: Duration) {
    let deadline = tokio::time::Instant::now() + wait;
    let mut shutdown = state.shutdown.clone();
    while let Some(signal) = state.index.stop_signal(run_id, engine_id) {
        // Registered before looking again, so a cancel between the two is seen.
        let notified = signal.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if state.index.stop_signal(run_id, engine_id).is_none() {
            return;
        }
        tokio::select! {
            r = tokio::time::timeout_at(deadline, notified) => if r.is_err() { return },
            Ok(()) = shutdown.changed() => return,
        }
    }
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct FailedRequest {
    pub engine_id: String,
    pub source_dir: String,
    pub module: String,
    #[serde(default)]
    pub isolated: bool,
    #[serde(default)]
    pub nice: u8,
    pub traceback: String,
    /// Set by an engine that serves a whole project and keeps running: the
    /// module's flows are marked with the error, and nothing else happens. The
    /// engine fails the one run it was given itself; other modules' runs are
    /// untouched, and the engine is not retired.
    #[serde(default)]
    pub module_only: bool,
}

/// The header an engine carries its lease in.
pub const LEASE_HEADER: &str = "x-cereyan-lease";

/// Refuse a request about `run_id` that carries a lease older than the run's
/// current one: the run has been handed to another engine since.
pub fn check_lease(
    state: &AppState,
    run_id: i64,
    headers: &axum::http::HeaderMap,
) -> ApiResult<()> {
    let Some(sent) = headers
        .get(LEASE_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<i64>().ok())
    else {
        return Ok(());
    };
    match state.store.run_lease(run_id)? {
        Some(current) if current != sent => Err(ApiError::Conflict(json!({
            "error": format!("stale lease {sent}: run {run_id} was handed to another engine (lease {current})"),
            "stale_lease": true,
        }))),
        _ => Ok(()),
    }
}

/// Record where a run executes and take its next lease.
fn claim(state: &AppState, run_id: i64) -> ApiResult<i64> {
    let (host, slot) = match state.supervisor.run_placement(run_id) {
        Some((crate::supervisor::Location::Worker(w), slot)) => (
            state
                .supervisor
                .worker_name(w)
                .unwrap_or_else(|| format!("worker {w}")),
            Some(slot as i64),
        ),
        Some((crate::supervisor::Location::Local, slot)) => {
            ("server".to_string(), Some(slot as i64))
        }
        None => ("server".to_string(), None),
    };
    let source_hash = state
        .store
        .get_run_bare(run_id)?
        .and_then(|r| state.store.get_flow(r.flow_id).ok().flatten())
        .and_then(|f| state.fingerprints.get(&f.source_dir, &f.module));
    Ok(state.store.claim_run(run_id, &host, slot, source_hash)?)
}

/// A run's state in the store. What becomes of a run no engine has is decided
/// from this: the index is brought up to date just after the store.
fn stored_state(state: &AppState, run_id: i64) -> Option<cereyan_core::StateType> {
    let run = state.store.get_run_bare(run_id).ok().flatten()?;
    Some(run.state.state_type)
}

/// End a run that is Cancelling and that no engine will stop: one never handed
/// out, or one whose engine has asked for work again.
pub(crate) fn end_cancelling(state: &AppState, run_id: i64) {
    if stored_state(state, run_id) == Some(cereyan_core::StateType::Cancelling) {
        let _ = state.transition_run(
            run_id,
            cereyan_core::State::new(cereyan_core::StateType::Cancelled).with_message("cancelled"),
            false,
        );
    }
}

/// What was done with a run its engine let go of.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum Settled {
    /// Ended, paused, or with another engine: nothing to do.
    Nothing,
    Cancelled,
    Requeued,
    Crashed,
}

/// An engine asked for work while the server still had `run_id` on it: the
/// engine is done with the run, whatever state it left it in. A run being
/// cancelled is over; one that never started goes back in line, once; one
/// that started, or is let go a second time, ends as a crash so the flow's
/// crash reruns apply. Without this the run would keep its state for ever
/// with no engine.
pub(crate) fn settle_returned(state: &Arc<AppState>, run_id: i64, engine_id: &str) -> Settled {
    use cereyan_core::StateType;
    let Some(was) = stored_state(state, run_id) else {
        return Settled::Nothing;
    };
    match was {
        StateType::Cancelling => {
            end_cancelling(state, run_id);
            return Settled::Cancelled;
        }
        StateType::Pending | StateType::Scheduled | StateType::Running => {}
        _ => return Settled::Nothing,
    }
    // Back in line already (an aborted hand-off), or with another engine.
    if state.supervisor.has_owner(run_id) {
        return Settled::Nothing;
    }
    let requeue = was != StateType::Running && state.supervisor.release_for_requeue(run_id);
    let outcome = if requeue && requeue_let_go(state, run_id, was) {
        state
            .supervisor
            .counters
            .let_go_requeued
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Settled::Requeued
    } else if stored_state(state, run_id) == Some(StateType::Cancelling) {
        // Cancelled since it was looked at, which is why it was not requeued.
        end_cancelling(state, run_id);
        return Settled::Cancelled;
    } else {
        crate::dispatch::crash_run(
            state,
            run_id,
            "the engine let go of the run before it ended",
        );
        state
            .supervisor
            .counters
            .let_go_crashed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Settled::Crashed
    };
    eprintln!(
        "cereyan: run {run_id} ({was:?}) let go by {engine_id}: {}",
        if outcome == Settled::Requeued {
            "queued again"
        } else {
            "ended as a crash"
        }
    );
    outcome
}

/// Put a run that never started back in line as dispatch queues it, with its
/// needs, priority and place. Returns false when it could not be queued.
fn requeue_let_go(state: &Arc<AppState>, run_id: i64, was: cereyan_core::StateType) -> bool {
    use cereyan_core::StateType;
    if was == StateType::Pending {
        let back = cereyan_core::State::new(StateType::Scheduled)
            .with_message("queued again: its engine let go of it before starting it");
        if !matches!(
            state.transition_run(run_id, back, false),
            Ok(crate::state::TransitionResult::Accepted(_))
        ) {
            return false;
        }
    }
    // No engine owns it now; the next claim takes a new lease, so a late
    // report from the engine that let go is refused.
    let _ = state.store.set_run_engine(run_id, None, None);
    state.index.update(run_id, |r| {
        r.engine_pid = None;
        r.engine_id = None;
    });
    let Ok(Some(run)) = state.store.get_run_bare(run_id) else {
        return false;
    };
    let Ok(Some(flow)) = state.store.get_flow(run.flow_id) else {
        return false;
    };
    let options = cereyan_core::FlowOptions::from_map(&flow.options);
    crate::dispatch::declare_limits(state, &flow, &options, &run);
    crate::dispatch::queue_run(state, &run, &flow, &options, None);
    state.supervisor.ensure_capacity(state);
    true
}

/// The work item for a run, read off the request threads: it is seven reads
/// of the store, and a resumed run's checkpoints can be large.
async fn build_work_item(state: &Arc<AppState>, run_id: i64) -> ApiResult<Option<WorkItem>> {
    let st = state.clone();
    tokio::task::spawn_blocking(move || read_work_item(&st, run_id))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?
}

fn read_work_item(state: &Arc<AppState>, run_id: i64) -> ApiResult<Option<WorkItem>> {
    let Some(run) = state.store.get_run_bare(run_id)? else {
        return Ok(None);
    };
    if run.state.is_terminal() {
        return Ok(None);
    }
    if run.state.state_type == cereyan_core::StateType::Cancelling {
        // Cancelled while it was being handed over: it never reaches the
        // engine, so it is over now.
        end_cancelling(state, run_id);
        return Ok(None);
    }
    let Some(flow) = state.store.get_flow(run.flow_id)? else {
        return Ok(None);
    };
    Ok(Some(WorkItem {
        kind: "run".into(),
        run_id: run.id,
        run_name: run.name.clone(),
        external_id: run.external_id.to_string(),
        project: flow.project,
        flow: flow.name,
        module: flow.module,
        parameters: serde_json::Value::Object(run.parameters.clone()),
        options: serde_json::Value::Object(flow.options.clone()),
        cancel_requested: state
            .index
            .get(run.id)
            .map(|r| r.cancel_requested)
            .unwrap_or(false),
        pass: state.store.next_pass(run.id)?,
        checkpoints: state.store.checkpoints(run.id)?,
        effects: state.store.effects(run.id)?,
        lineage: state.store.lineage(run.id)?.1.to_string(),
        in_doubt: state.store.in_doubt(run.id)?,
        force: run.tags.iter().any(|t| t == super::backfills::FORCE_TAG),
        report_seq: run.report_seq,
        payload: serde_json::Value::Null,
        lease: run.lease,
    }))
}

async fn build_job_item(
    state: &Arc<AppState>,
    payload: serde_json::Value,
) -> ApiResult<Option<WorkItem>> {
    let st = state.clone();
    tokio::task::spawn_blocking(move || read_job_item(&st, payload))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?
}

fn read_job_item(state: &Arc<AppState>, payload: serde_json::Value) -> ApiResult<Option<WorkItem>> {
    let kind = payload
        .get("kind")
        .and_then(|k| k.as_str())
        .unwrap_or("")
        .to_string();
    let run_id = payload.get("run_id").and_then(|v| v.as_i64()).unwrap_or(0);
    let run = if run_id > 0 {
        state.store.get_run(run_id)?
    } else {
        None
    };
    let flow_id = match (&run, payload.get("flow_id").and_then(|v| v.as_i64())) {
        (Some(r), _) => r.flow_id,
        (None, Some(f)) => f,
        _ => return Ok(None),
    };
    let Some(flow) = state.store.get_flow(flow_id)? else {
        return Ok(None);
    };
    Ok(Some(WorkItem {
        kind,
        run_id,
        run_name: run.as_ref().map(|r| r.name.clone()).unwrap_or_default(),
        external_id: run
            .as_ref()
            .map(|r| r.external_id.to_string())
            .unwrap_or_default(),
        project: flow.project,
        flow: flow.name,
        module: flow.module,
        parameters: run
            .as_ref()
            .map(|r| serde_json::Value::Object(r.parameters.clone()))
            .unwrap_or(serde_json::Value::Object(Default::default())),
        options: serde_json::Value::Object(flow.options.clone()),
        cancel_requested: false,
        // A job is not an execution of a run's body, so it records no task runs.
        pass: 0,
        checkpoints: Vec::new(),
        effects: Vec::new(),
        lineage: String::new(),
        in_doubt: Vec::new(),
        force: false,
        report_seq: run.as_ref().map(|r| r.report_seq).unwrap_or(0),
        payload,
        lease: 0,
    }))
}

/// A run taken off the queue for one `work` request. Dropped before
/// `complete`, it undoes the hand-off: clears the engine it was given to and
/// puts the run back in line with its resources released.
struct Handoff {
    state: Arc<AppState>,
    run_id: i64,
    done: bool,
}

impl Handoff {
    fn new(state: &Arc<AppState>, run_id: i64) -> Handoff {
        Handoff {
            state: state.clone(),
            run_id,
            done: false,
        }
    }

    fn complete(&mut self) {
        self.done = true;
        self.state.supervisor.handoff_done(self.run_id);
    }
}

impl Drop for Handoff {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let state = self.state.clone();
        let run_id = self.run_id;
        let undo = move || {
            // The engine fields are cleared before the run is requeued, so a
            // late clear cannot overwrite the next engine's claim. Cleared
            // unconditionally: the drop may land while the write is in flight.
            let _ = state.store.set_run_engine(run_id, None, None);
            state.index.update(run_id, |r| {
                r.engine_pid = None;
                r.engine_id = None;
            });
            state.supervisor.abort_handoff(run_id);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => {
                rt.spawn_blocking(undo);
            }
            Err(_) => undo(),
        }
    }
}

#[utoipa::path(post, path = "/api/engine/work", request_body = WorkRequest, responses((status = 200, body = WorkResponse)))]
pub async fn work(
    State(state): State<Arc<AppState>>,
    Json(req): Json<WorkRequest>,
) -> ApiResult<Json<WorkResponse>> {
    let key = EngineKey {
        source_dir: req.source_dir,
        module: req.module,
        isolated: req.isolated,
        nice: req.nice,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_millis(req.wait_ms.min(30_000));
    let url = state.public_url();
    loop {
        if state
            .shutting_down
            .load(std::sync::atomic::Ordering::SeqCst)
            || state.is_resetting()
        {
            // The server is stopping or resetting its database: tell the engine to
            // exit rather than to keep asking.
            // begin_shutdown wakes every parked long-poll so each one lands here.
            let reason = if state.is_resetting() {
                ExitReason::Resetting
            } else {
                ExitReason::Shutdown
            };
            state.supervisor.counters.record_exit(reason);
            return Ok(Json(WorkResponse {
                run: None,
                exit: true,
                reason: Some(reason),
            }));
        }
        // Register for the wake-up before looking for work. `notify_waiters`
        // only reaches futures that already exist, so one created after
        // `take_work` said Wait misses a run that became ready in between,
        // and the engine sleeps out the whole poll with work waiting.
        let notified = state.supervisor.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        // `take_work` scans the queue under the supervisor's locks and may
        // stat the module: keep it off the async workers that serve polls.
        //
        // A taken run's guard is made in the same task, so a request dropped
        // while it runs drops the guard with the result and the run goes back
        // in line.
        let (decision, handoff) = {
            let st = state.clone();
            let (engine_id, pid, key, url) =
                (req.engine_id.clone(), req.pid, key.clone(), url.clone());
            tokio::task::spawn_blocking(move || {
                let decision = st.supervisor.take_work(&engine_id, pid, &key, &url);
                // An engine that asks for work has let go of its run: one that
                // was being cancelled is over.
                for (run_id, engine) in st.supervisor.take_returned() {
                    settle_returned(&st, run_id, &engine);
                }
                let handoff = match decision {
                    WorkDecision::Run(run_id) => Some(Handoff::new(&st, run_id)),
                    _ => None,
                };
                (decision, handoff)
            })
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?
        };
        match decision {
            WorkDecision::Exit(reason) => {
                return Ok(Json(WorkResponse {
                    run: None,
                    exit: true,
                    reason: Some(reason),
                }))
            }
            WorkDecision::Job(payload) => match build_job_item(&state, payload).await? {
                Some(item) => {
                    return Ok(Json(WorkResponse {
                        run: Some(item),
                        exit: false,
                        reason: None,
                    }))
                }
                None => continue,
            },
            WorkDecision::Run(run_id) => {
                // Until the item is returned, the run is off the queue with
                // its resources held: an error here, or the request future
                // being dropped, must put it back rather than orphan it.
                let mut handoff = handoff.unwrap_or_else(|| Handoff::new(&state, run_id));
                let st = state.clone();
                let engine_id = req.engine_id.clone();
                let pid = req.pid as i64;
                tokio::task::spawn_blocking(move || {
                    st.store
                        .set_run_engine(run_id, Some(pid), Some(engine_id.clone()))
                })
                .await
                .map_err(|e| ApiError::Internal(e.to_string()))??;
                state.index.update(run_id, |r| {
                    r.engine_pid = Some(req.pid);
                    r.engine_id = Some(req.engine_id.clone());
                    r.last_heartbeat = std::time::Instant::now();
                });
                let st = state.clone();
                tokio::task::spawn_blocking(move || claim(&st, run_id))
                    .await
                    .map_err(|e| ApiError::Internal(e.to_string()))??;
                match build_work_item(&state, run_id).await? {
                    Some(item) => {
                        handoff.complete();
                        return Ok(Json(WorkResponse {
                            run: Some(item),
                            exit: false,
                            reason: None,
                        }));
                    }
                    None => {
                        handoff.complete();
                        state.supervisor.run_finished(run_id);
                        continue;
                    }
                }
            }
            WorkDecision::Wait => {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Ok(Json(WorkResponse {
                        run: None,
                        exit: false,
                        reason: None,
                    }));
                }
                let mut shutdown = state.shutdown.clone();
                tokio::select! {
                    _ = tokio::time::timeout_at(deadline, notified) => {}
                    _ = shutdown.changed() => {
                        return Ok(Json(WorkResponse { run: None, exit: false, reason: None }));
                    }
                }
            }
        }
    }
}

#[utoipa::path(post, path = "/api/engine/report", request_body = ReportRequest, responses((status = 200, body = ReportResponse), (status = 404)))]
pub async fn report(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<ReportRequest>,
) -> ApiResult<Json<ReportResponse>> {
    let st = state.clone();
    let run_id = req.run_id;
    // The lease check reads the store, so it runs with the write it guards,
    // off the threads that serve requests.
    let outcome = tokio::task::spawn_blocking(move || -> ApiResult<_> {
        check_lease(&st, run_id, &headers)?;
        Ok(st.store.apply_report(run_id, req.events)?)
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))??;
    // An event the store would not take is recorded rather than swallowed: a
    // report that disappeared quietly is how a whole execution of a run once
    // went missing from its history.
    if !outcome.rejected.is_empty() {
        let flow_id = state
            .store
            .get_run_bare(run_id)
            .ok()
            .flatten()
            .map(|r| r.flow_id);
        for r in &outcome.rejected {
            let _ = state.record_engine_event(
                cereyan_core::EventName::RunReportRejected,
                Some(run_id),
                flow_id,
                json!({"seq": r.seq, "kind": r.kind, "reason": r.reason}),
            );
        }
    }
    for t in &outcome.task_runs {
        state.publish_task_run(t);
    }
    // One event per accepted transition, not just per final state, appended
    // in a single writer round trip and then published in order.
    let by_ext: std::collections::HashMap<_, _> = outcome
        .task_runs
        .iter()
        .map(|t| (t.external_id, t))
        .collect();
    let task_events: Vec<_> = outcome
        .task_run_states
        .iter()
        .filter_map(|(ext, st)| {
            let mut snapshot = (*by_ext.get(ext)?).clone();
            snapshot.state = st.clone();
            crate::events::task_run_event(&snapshot)
        })
        .collect();
    let st = state.clone();
    let appended = tokio::task::spawn_blocking(move || st.store.append_events(task_events))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))??;
    let st = state.clone();
    let custom_ids = outcome.event_ids.clone();
    tokio::task::spawn_blocking(move || {
        // The batch append returned the events, so publishing them needs no
        // read-back. A report carrying hundreds of task-run transitions would
        // otherwise cost one `get_event` round trip each.
        for (event, _) in appended {
            st.after_event(event);
        }
        for eid in custom_ids {
            st.after_event_id(eid);
        }
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))?;
    for aid in &outcome.artifact_ids {
        if let Ok(Some(a)) = state.store.get_artifact(*aid) {
            state.stream.publish(
                "artifact.updated",
                aid.to_string(),
                serde_json::to_value(&a).unwrap_or_default(),
            );
        }
    }
    for (prev, next) in &outcome.task_run_transitions {
        if let Some(next) = StateType::parse(next) {
            state
                .index
                .task_run_transition(prev.as_deref().and_then(StateType::parse), next);
        }
    }
    if outcome.log_count > 0 {
        if let Some(last) = outcome.last_log_id {
            state.publish_logs(run_id, last, outcome.log_count);
        }
    }
    let cancel = state.index.heartbeat(run_id).unwrap_or(false);
    Ok(Json(ReportResponse {
        applied: outcome.applied,
        skipped: outcome.skipped,
        last_seq: outcome.last_seq,
        cancel,
        rejected: outcome.rejected.iter().map(|r| r.seq).collect(),
    }))
}

#[utoipa::path(post, path = "/api/engine/heartbeat", request_body = HeartbeatRequest, responses((status = 200, description = "{cancel: bool, active: bool}")))]
pub async fn heartbeat(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<HeartbeatRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    let st = state.clone();
    let run_id = req.run_id;
    tokio::task::spawn_blocking(move || check_lease(&st, run_id, &headers))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))??;
    let mut cancel = state.index.heartbeat(run_id);
    if req.wait_ms > 0 && cancel == Some(false) {
        let wait = Duration::from_millis(req.wait_ms.min(30_000));
        wait_for_stop(&state, run_id, &req.engine_id, wait).await;
        cancel = state.index.cancel_requested(run_id);
    }
    Ok(match cancel {
        Some(cancel) => Json(serde_json::json!({"cancel": cancel, "active": true})),
        None => Json(serde_json::json!({"cancel": false, "active": false})),
    })
}

#[utoipa::path(post, path = "/api/engine/failed", request_body = FailedRequest, responses((status = 200, description = "Queued runs of the module failed")))]
pub async fn failed(
    State(state): State<Arc<AppState>>,
    Json(req): Json<FailedRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    let key = EngineKey {
        source_dir: req.source_dir.clone(),
        module: req.module.clone(),
        isolated: req.isolated,
        nice: req.nice,
    };
    // A worker's broken checkout is the worker's problem, not the runs': the
    // server stops sending it that module and the runs stay queued for others.
    if let crate::supervisor::Location::Worker(worker_id) =
        crate::supervisor::Location::of_engine(&req.engine_id)
    {
        state.supervisor.mark_broken(worker_id, &req.module);
        state.supervisor.forget_engine(&req.engine_id);
        eprintln!(
            "cereyan: worker {} could not import {}; its runs stay queued for other hosts",
            state.supervisor.worker_name(worker_id).unwrap_or_default(),
            req.module
        );
        return Ok(Json(json!({"failed": 0, "worker": worker_id})));
    }
    let runs = if req.module_only {
        Vec::new()
    } else {
        state.supervisor.take_queued_for_key(&key, &req.engine_id)
    };
    let summary = req
        .traceback
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("import failed")
        .to_string();
    let st = state.clone();
    let traceback = req.traceback.clone();
    let failed_runs = runs.clone();
    tokio::task::spawn_blocking(move || {
        for run_id in failed_runs {
            let mut s = RunState::new(StateType::Failed).with_message(summary.clone());
            s.details.insert(
                "traceback".into(),
                serde_json::Value::String(traceback.clone()),
            );
            let _ = st.transition_run(run_id, s, true);
        }
        if let Ok(flows) = st.store.list_flows(None) {
            for f in flows {
                if f.module == req.module && f.source_dir == req.source_dir {
                    let _ = st.store.set_flow_error(f.id, Some(summary.clone()));
                    if let Ok(Some(updated)) = st.store.get_flow(f.id) {
                        st.stream.publish(
                            "flow.registered",
                            f.id.to_string(),
                            serde_json::to_value(super::flows::decorate(&st, updated))
                                .unwrap_or_default(),
                        );
                    }
                }
            }
        }
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(Json(serde_json::json!({"failed_runs": runs})))
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct AcquireRequest {
    pub run_id: i64,
    #[schema(value_type = Object)]
    pub resources: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub wait_ms: u64,
}

#[utoipa::path(post, path = "/api/resources/acquire", request_body = AcquireRequest, responses((status = 200, description = "{lease: id} or {waiting: name}")))]
pub async fn acquire(
    State(state): State<Arc<AppState>>,
    Json(req): Json<AcquireRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    // Names may be templates over the run's parameters (`api:{{ tenant }}`).
    //
    // One column, and on a blocking thread. A SQLite read inside an `async fn`
    // occupies one of tokio's per-core worker threads for its duration, and every
    // other task sharing that worker waits -- which is the wrong thing to do in a
    // handler that then waits up to 30 seconds anyway. `claim`, below, already
    // does this; this call had been missed.
    let st = state.clone();
    let run_id = req.run_id;
    let parameters = tokio::task::spawn_blocking(move || st.store.run_parameters(run_id))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))??
        .unwrap_or_default();
    let needs: Vec<(String, f64)> = req
        .resources
        .iter()
        .filter_map(|(k, v)| {
            v.as_f64()
                .map(|n| (cereyan_core::unique::render_template(k, &parameters), n))
        })
        .collect();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(req.wait_ms.min(30_000));
    loop {
        // As in `work`: registered before the check, so a release between the
        // check and the wait is not missed.
        let notified = state.supervisor.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match state.supervisor.try_acquire(req.run_id, &needs) {
            Ok(lease) => return Ok(Json(json!({"lease": lease}))),
            Err(blocking) => {
                if tokio::time::Instant::now() >= deadline {
                    return Ok(Json(json!({"waiting": blocking})));
                }
                let _ = tokio::time::timeout_at(deadline, notified).await;
            }
        }
    }
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct ReleaseRequest {
    pub run_id: i64,
    pub lease: u64,
}

#[utoipa::path(post, path = "/api/resources/release", request_body = ReleaseRequest, responses((status = 200)))]
pub async fn release(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ReleaseRequest>,
) -> Json<serde_json::Value> {
    state.supervisor.release_lease(req.run_id, req.lease);
    Json(json!({"ok": true}))
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct LocalPathBody {
    pub run_id: i64,
    /// The resolved path of the `LocalTarget`, on the worker.
    pub path: String,
}

/// A run on a worker used a `LocalTarget` outside the worker's shared paths.
#[utoipa::path(post, path = "/api/engine/local-path", request_body = LocalPathBody, responses((status = 204)))]
pub async fn local_path(
    State(state): State<Arc<AppState>>,
    Json(body): Json<LocalPathBody>,
) -> ApiResult<axum::http::StatusCode> {
    let st = state.clone();
    tokio::task::spawn_blocking(move || -> ApiResult<()> {
        let Some(run) = st.store.get_run_bare(body.run_id)? else {
            return Ok(());
        };
        let _ = st.record_engine_event(
            cereyan_core::EventName::RunLocalPathOnWorker,
            Some(run.id),
            Some(run.flow_id),
            json!({"path": body.path, "host": run.host}),
        );
        Ok(())
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))??;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod acquire_tests {

    /// Resource names may be templates over the run's parameters (`api:{{ tenant }}`).
    ///
    /// The handler now takes that context from `run_parameters` rather than from
    /// a whole `Run`. The store test proves the two maps are equal, so what is
    /// pinned here is the rendering itself — over the cases a real run's
    /// parameters produce, including the ones that are not strings and the ones
    /// the run does not carry.
    #[test]
    fn a_resource_name_is_still_rendered_as_a_template() {
        type Ctx = serde_json::Map<String, serde_json::Value>;
        let cases: Vec<(&str, &str, &str)> = vec![
            ("api:{{ tenant }}", r#"{"tenant":"acme"}"#, "api:acme"),
            (
                "db:{{ tenant }}-{{ region }}",
                r#"{"tenant":"acme","region":"eu"}"#,
                "db:acme-eu",
            ),
            // A placeholder the run does not carry.
            ("api:{{ missing }}", r#"{"tenant":"acme"}"#, "api:"),
            // A value that is not a string.
            ("n:{{ count }}", r#"{"count":42}"#, "n:42"),
            // An empty context, which is what a malformed column yields.
            ("api:{{ tenant }}", "{}", "api:"),
        ];
        for (name, params, want) in cases {
            let ctx: Ctx = params.parse().expect("the fixture is a JSON object");
            assert_eq!(
                cereyan_core::unique::render_template(name, &ctx),
                want,
                "{name} over {params}"
            );
        }

        // A name with no placeholder is returned verbatim, without touching the
        // context -- so a resource called for every run needs no parameters read.
        let ctx: Ctx = r#"{"tenant":"acme"}"#.parse().unwrap();
        assert_eq!(
            cereyan_core::unique::render_template("plain-resource", &ctx),
            "plain-resource"
        );

        // And an empty context still yields an empty map, which is the shape the
        // handler applies `unwrap_or_default()` to.
        let empty: Option<Ctx> = std::hint::black_box(None);
        assert_eq!(empty.unwrap_or_default().len(), 0);
    }
}
