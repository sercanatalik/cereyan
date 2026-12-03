//! Schedule CRUD, pause and resume, upcoming runs, and previews.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use cereyan_core::schedule::{CatchupPolicy, Schedule};
use cereyan_core::{now_micros, Flow, FlowOptions, Run, ScheduleRow};
use cereyan_store::{ListRunsFilter, SchedulePatch, ScheduleWrite, StoreError};
use serde::{Deserialize, Serialize};

use super::error::{ApiError, ApiResult};
use crate::scheduler;
use crate::state::AppState;

#[derive(Deserialize, utoipa::ToSchema)]
pub struct ScheduleBody {
    #[serde(flatten)]
    pub schedule: Schedule,
    #[serde(default)]
    pub catchup: Option<CatchupPolicy>,
    #[serde(default)]
    pub catchup_max: Option<i64>,
    /// Seconds; missed fires older than this are not caught up. 0 or absent is off.
    #[serde(default)]
    pub catchup_window: Option<i64>,
    /// Seconds; each run is due up to this long after its fire time.
    #[serde(default)]
    pub jitter: Option<i64>,
    /// Seconds; a run not started this long after it was due is skipped. 0 or absent is off.
    #[serde(default)]
    pub start_deadline: Option<i64>,
    #[serde(default)]
    pub active: Option<bool>,
    #[serde(default)]
    pub persist: Option<bool>,
}

/// Reject a negative policy value, and a jitter that reaches an interval's period.
fn check_policy(
    schedule: &Schedule,
    window: Option<i64>,
    jitter: Option<i64>,
    deadline: Option<i64>,
) -> ApiResult<()> {
    for (name, value) in [
        ("catchup_window", window),
        ("jitter", jitter),
        ("start_deadline", deadline),
    ] {
        if value.is_some_and(|v| v < 0) {
            return Err(ApiError::Unprocessable(format!(
                "{name} must be zero or more"
            )));
        }
    }
    if let (Some(j), Schedule::Interval { interval, .. }) = (jitter, schedule) {
        if j > 0 && (j as f64) >= *interval {
            return Err(ApiError::Unprocessable(format!(
                "jitter ({j} s) must be shorter than the interval ({interval} s)"
            )));
        }
    }
    Ok(())
}

/// Zero means off for the optional policies.
fn off_when_zero(value: Option<i64>) -> Option<i64> {
    value.filter(|v| *v > 0)
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct SchedulePatchBody {
    #[serde(default)]
    pub cron: Option<String>,
    #[serde(default)]
    pub timezone: Option<String>,
    #[serde(default)]
    pub day_or: Option<bool>,
    #[serde(default)]
    pub interval: Option<f64>,
    #[serde(default)]
    pub anchor: Option<i64>,
    #[serde(default)]
    pub rrule: Option<String>,
    /// Seconds a continuous schedule waits after each run ends.
    #[serde(default)]
    pub delay: Option<f64>,
    #[serde(default)]
    pub catchup: Option<CatchupPolicy>,
    #[serde(default)]
    pub catchup_max: Option<i64>,
    #[serde(default)]
    pub catchup_window: Option<i64>,
    #[serde(default)]
    pub jitter: Option<i64>,
    #[serde(default)]
    pub start_deadline: Option<i64>,
    #[serde(default)]
    pub persist: Option<bool>,
}

#[derive(Serialize, utoipa::ToSchema)]
pub struct PreviewResponse {
    pub next: Vec<i64>,
    pub timezone: String,
}

pub(crate) fn decorate(state: &AppState, row: ScheduleRow) -> ScheduleRow {
    let active = if row.schedule.is_continuous() && row.active {
        state
            .store
            .active_runs_of_schedule(row.id)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    decorate_with(state, row, active)
}

/// `decorate` for a list: the unfinished runs of every continuous schedule
/// come from one query rather than one per row.
pub(crate) fn decorate_all(state: &AppState, rows: Vec<ScheduleRow>) -> Vec<ScheduleRow> {
    let ids: Vec<i64> = rows
        .iter()
        .filter(|r| r.schedule.is_continuous() && r.active)
        .map(|r| r.id)
        .collect();
    let mut active = if ids.is_empty() {
        Default::default()
    } else {
        state
            .store
            .active_runs_of_schedules(&ids)
            .unwrap_or_default()
    };
    rows.into_iter()
        .map(|row| {
            let runs = active.remove(&row.id).unwrap_or_default();
            decorate_with(state, row, runs)
        })
        .collect()
}

/// Decorate a row given its schedule's unfinished runs, oldest first.
fn decorate_with(
    state: &AppState,
    mut row: ScheduleRow,
    active: Vec<cereyan_core::Run>,
) -> ScheduleRow {
    if let Some(cached) = state.scheduler.get(row.id) {
        row.next_fire = cached.next_fire;
    }
    if row.schedule.is_continuous() {
        let (loop_state, waiting) = loop_state(state, &row, active);
        row.loop_state = Some(loop_state.into());
        // The waiting run is the truth for when the loop goes next. The cache
        // is updated only after that run is created, so a read in between
        // would report a waiting loop with no next fire.
        //
        // Matching `seed_continuous`, a fire already passed is not a next
        // fire: the run's `Due` timer is about to queue it.
        if let Some(fire) = waiting.and_then(|r| r.scheduled_time) {
            let due = fire + crate::scheduler::jitter_offset(row.id, fire, row.jitter);
            row.next_fire = Some(due).filter(|d| *d > now_micros());
        }
    }
    row
}

/// Where a continuous schedule's loop is: its one unfinished run decides. The
/// run is returned when it is the one waiting out the delay.
fn loop_state(
    state: &AppState,
    row: &ScheduleRow,
    mut active: Vec<cereyan_core::Run>,
) -> (&'static str, Option<cereyan_core::Run>) {
    if !row.active {
        return ("paused", None);
    }
    let Some(run) = active.pop() else {
        return ("waiting", None);
    };
    if run.state.state_type != cereyan_core::StateType::Scheduled || run.engine_pid.is_some() {
        ("running", None)
    } else if state.supervisor.queued(run.id) {
        ("in_line", None)
    } else {
        ("waiting", Some(run))
    }
}

/// A continuous schedule has no fires to catch up.
fn check_continuous(
    schedule: &Schedule,
    catchup: Option<CatchupPolicy>,
    catchup_max: Option<i64>,
    catchup_window: Option<i64>,
) -> ApiResult<()> {
    if schedule.is_continuous()
        && (catchup.is_some_and(|c| c != CatchupPolicy::Skip)
            || catchup_max.is_some()
            || catchup_window.is_some_and(|w| w > 0))
    {
        return Err(ApiError::Unprocessable(
            "a continuous schedule has no fires to catch up; leave catchup, catchup_max and catchup_window unset"
                .into(),
        ));
    }
    Ok(())
}

#[utoipa::path(get, path = "/api/flows/{id}/schedules", params(("id" = i64, Path)), responses((status = 200, body = Vec<ScheduleRow>)))]
pub async fn list_schedules(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult<Json<Vec<ScheduleRow>>> {
    // Store reads: off the async workers that serve engine long-polls.
    let rows = tokio::task::spawn_blocking(move || {
        let rows = state.store.list_schedules(Some(id))?;
        Ok::<_, cereyan_store::StoreError>(decorate_all(&state, rows))
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))??;
    Ok(Json(rows))
}

#[utoipa::path(post, path = "/api/flows/{id}/schedules", params(("id" = i64, Path)), request_body = ScheduleBody, responses((status = 201, body = ScheduleRow), (status = 422)))]
pub async fn create_schedule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
    Json(body): Json<ScheduleBody>,
) -> ApiResult<(StatusCode, Json<ScheduleRow>)> {
    let row = create_schedule_inner(&state, id, body, "ui").await?;
    Ok((StatusCode::CREATED, Json(row)))
}

/// Store a new schedule for a flow. `source` records who made it: `ui` for the
/// interface, `mcp` for an agent. Reconciliation only ever singles out `code`,
/// so any other value is left alone when the flow re-registers.
pub async fn create_schedule_inner(
    state: &Arc<AppState>,
    flow_id: i64,
    body: ScheduleBody,
    source: &str,
) -> ApiResult<ScheduleRow> {
    state
        .store
        .get_flow(flow_id)?
        .ok_or_else(|| ApiError::NotFound("flow not found".into()))?;
    body.schedule
        .validate()
        .map_err(|e| ApiError::Unprocessable(e.to_string()))?;
    check_policy(
        &body.schedule,
        body.catchup_window,
        body.jitter,
        body.start_deadline,
    )?;
    check_continuous(
        &body.schedule,
        body.catchup,
        body.catchup_max,
        body.catchup_window,
    )?;
    let pinned = body.schedule.clone().with_anchor_if_missing(now_micros());
    let st = state.clone();
    let source = source.to_string();
    let schedule_id = tokio::task::spawn_blocking(move || {
        let sid = st.store.upsert_schedule(ScheduleWrite {
            id: None,
            flow_id,
            spec: serde_json::to_string(&pinned).unwrap_or_default(),
            catchup: body.catchup.unwrap_or_default().as_str().into(),
            catchup_max: body.catchup_max.unwrap_or(100),
            catchup_window: off_when_zero(body.catchup_window),
            jitter: body.jitter.unwrap_or(0),
            start_deadline: off_when_zero(body.start_deadline),
            active: body.active.unwrap_or(true),
            source,
            code_key: None,
            persist: body.persist.unwrap_or(true),
        })?;
        scheduler::rebuild(&st, sid);
        st.publish_schedule(sid);
        Ok::<i64, cereyan_store::StoreError>(sid)
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))??;
    let row = state
        .store
        .get_schedule(schedule_id)?
        .ok_or_else(|| ApiError::Internal("schedule vanished".into()))?;
    Ok(decorate(state, row))
}

fn apply_patch(current: &Schedule, body: &SchedulePatchBody) -> Schedule {
    match current.clone() {
        Schedule::Cron {
            cron,
            timezone,
            day_or,
        } => Schedule::Cron {
            cron: body.cron.clone().unwrap_or(cron),
            timezone: body.timezone.clone().or(timezone),
            day_or: body.day_or.unwrap_or(day_or),
        },
        Schedule::Interval {
            interval,
            anchor,
            timezone,
        } => Schedule::Interval {
            interval: body.interval.unwrap_or(interval),
            anchor: body.anchor.or(anchor),
            timezone: body.timezone.clone().or(timezone),
        },
        Schedule::RRule { rrule, timezone } => Schedule::RRule {
            rrule: body.rrule.clone().unwrap_or(rrule),
            timezone: body.timezone.clone().or(timezone),
        },
        Schedule::Continuous { delay } => Schedule::Continuous {
            delay: body.delay.unwrap_or(delay),
        },
    }
}

#[utoipa::path(patch, path = "/api/schedules/{sid}", params(("sid" = i64, Path)), request_body = SchedulePatchBody, responses((status = 200, body = ScheduleRow), (status = 422)))]
pub async fn patch_schedule(
    State(state): State<Arc<AppState>>,
    Path(sid): Path<i64>,
    Json(body): Json<SchedulePatchBody>,
) -> ApiResult<Json<ScheduleRow>> {
    Ok(Json(patch_schedule_inner(&state, sid, body).await?))
}

/// Retime a schedule. The row keeps its `persist` flag unless the body sets
/// it, so an edit to a code-declared schedule lasts until the next start, when
/// `sync_code_schedules` applies the declaration again; `persist: true` keeps
/// the edit and detaches the row from the declaration for good.
pub async fn patch_schedule_inner(
    state: &Arc<AppState>,
    sid: i64,
    body: SchedulePatchBody,
) -> ApiResult<ScheduleRow> {
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    let schedule = if let Some(cron) = &body.cron {
        Schedule::Cron {
            cron: cron.clone(),
            timezone: body.timezone.clone().or_else(|| match &row.schedule {
                Schedule::Cron { timezone, .. } => timezone.clone(),
                _ => None,
            }),
            day_or: body.day_or.unwrap_or(true),
        }
    } else if let Some(rrule) = &body.rrule {
        Schedule::RRule {
            rrule: rrule.clone(),
            timezone: body.timezone.clone(),
        }
    } else if body.delay.is_some() && !row.schedule.is_continuous() {
        Schedule::Continuous {
            delay: body.delay.unwrap_or(0.0),
        }
    } else if body.interval.is_some() && !matches!(row.schedule, Schedule::Interval { .. }) {
        Schedule::Interval {
            interval: body.interval.unwrap_or(3600.0),
            anchor: body.anchor.or(Some(now_micros())),
            timezone: body.timezone.clone(),
        }
    } else {
        apply_patch(&row.schedule, &body)
    };
    schedule
        .validate()
        .map_err(|e| ApiError::Unprocessable(e.to_string()))?;
    check_policy(
        &schedule,
        body.catchup_window,
        Some(body.jitter.unwrap_or(row.jitter)),
        body.start_deadline,
    )?;
    check_continuous(
        &schedule,
        body.catchup,
        body.catchup_max,
        body.catchup_window,
    )?;
    let schedule = schedule.with_anchor_if_missing(now_micros());
    let st = state.clone();
    tokio::task::spawn_blocking(move || {
        st.store.patch_schedule(
            sid,
            SchedulePatch {
                spec: Some(serde_json::to_string(&schedule).unwrap_or_default()),
                catchup: body.catchup.map(|c| c.as_str().to_string()),
                catchup_max: body.catchup_max,
                catchup_window: body.catchup_window.map(|v| off_when_zero(Some(v))),
                jitter: body.jitter,
                start_deadline: body.start_deadline.map(|v| off_when_zero(Some(v))),
                persist: body.persist,
                ..Default::default()
            },
        )?;
        scheduler::rebuild(&st, sid);
        st.publish_schedule(sid);
        Ok::<(), cereyan_store::StoreError>(())
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))??;
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    Ok(decorate(state, row))
}

#[utoipa::path(delete, path = "/api/schedules/{sid}", params(("sid" = i64, Path)), responses((status = 204), (status = 404)))]
pub async fn delete_schedule(
    State(state): State<Arc<AppState>>,
    Path(sid): Path<i64>,
) -> ApiResult<StatusCode> {
    let st = state.clone();
    let ok = tokio::task::spawn_blocking(move || scheduler::delete(&st, sid))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    if ok {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound("schedule not found".into()))
    }
}

#[utoipa::path(post, path = "/api/schedules/{sid}/pause", params(("sid" = i64, Path)), responses((status = 200, body = ScheduleRow)))]
pub async fn pause_schedule(
    State(state): State<Arc<AppState>>,
    Path(sid): Path<i64>,
) -> ApiResult<Json<ScheduleRow>> {
    state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    let st = state.clone();
    tokio::task::spawn_blocking(move || scheduler::pause(&st, sid, Some("paused"), None))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    Ok(Json(decorate(&state, row)))
}

#[utoipa::path(post, path = "/api/schedules/{sid}/resume", params(("sid" = i64, Path)), responses((status = 200, body = ScheduleRow)))]
pub async fn resume_schedule(
    State(state): State<Arc<AppState>>,
    Path(sid): Path<i64>,
) -> ApiResult<Json<ScheduleRow>> {
    state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    let st = state.clone();
    tokio::task::spawn_blocking(move || scheduler::resume(&st, sid))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    Ok(Json(decorate(&state, row)))
}

#[utoipa::path(post, path = "/api/schedules/{sid}/now", params(("sid" = i64, Path)), responses((status = 200, body = ScheduleRow), (status = 404), (status = 409, description = "Not continuous, paused, or no run is waiting")))]
/// Start a continuous schedule's waiting run now: it joins the line at once
/// instead of after the rest of its delay.
pub async fn join_now(
    State(state): State<Arc<AppState>>,
    Path(sid): Path<i64>,
) -> ApiResult<Json<ScheduleRow>> {
    Ok(Json(join_now_inner(&state, sid).await?))
}

pub(crate) async fn join_now_inner(state: &Arc<AppState>, sid: i64) -> ApiResult<ScheduleRow> {
    state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    let st = state.clone();
    tokio::task::spawn_blocking(move || scheduler::join_now(&st, sid))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?
        .map_err(|e| ApiError::Conflict(serde_json::json!({ "error": e })))?;
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    Ok(decorate(state, row))
}

#[derive(Deserialize, utoipa::IntoParams)]
pub struct UpcomingQuery {
    /// Also list this many fires of each active schedule past its
    /// materialized runs, computed without creating runs (at most 100).
    #[serde(default)]
    pub projected: Option<usize>,
}

/// A materialized run in the upcoming list.
#[derive(Serialize, utoipa::ToSchema)]
pub struct UpcomingRun {
    #[serde(flatten)]
    pub run: Run,
    /// A person skipped this fire: the run ends Skipped at its time instead of starting.
    pub skipped: bool,
    /// Who skipped it (`ui`, `api`), when `skipped`.
    pub skipped_by: Option<String>,
    /// When it was skipped, in microseconds, when `skipped`.
    pub skipped_at: Option<i64>,
    /// Always false: this fire has a run.
    pub projected: bool,
}

/// A fire past the look-ahead, computed from the schedule; no run exists for it yet.
#[derive(Serialize, utoipa::ToSchema)]
pub struct ProjectedFire {
    pub schedule_id: i64,
    pub scheduled_time: i64,
    pub skipped: bool,
    pub skipped_by: Option<String>,
    pub skipped_at: Option<i64>,
    /// Always true.
    pub projected: bool,
}

/// One entry of the upcoming list: a run, or with `projected=N` a fire without one.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(untagged)]
pub enum UpcomingItem {
    Run(Box<UpcomingRun>),
    Projected(ProjectedFire),
}

impl UpcomingItem {
    fn scheduled_time(&self) -> i64 {
        match self {
            UpcomingItem::Run(r) => r.run.scheduled_time.unwrap_or(r.run.created_at),
            UpcomingItem::Projected(p) => p.scheduled_time,
        }
    }
}

#[utoipa::path(get, path = "/api/flows/{id}/upcoming", params(("id" = i64, Path), UpcomingQuery), responses((status = 200, body = Vec<UpcomingItem>)))]
pub async fn upcoming_runs(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
    Query(q): Query<UpcomingQuery>,
) -> ApiResult<Json<Vec<UpcomingItem>>> {
    Ok(Json(upcoming_runs_inner(
        &state,
        id,
        q.projected.unwrap_or(0),
    )?))
}

/// A flow's runs created for later, and `projected` fires of each active
/// schedule past them, in time order.
pub(crate) fn upcoming_runs_inner(
    state: &Arc<AppState>,
    id: i64,
    projected: usize,
) -> ApiResult<Vec<UpcomingItem>> {
    let now = now_micros();
    let page = state.store.list_runs(&ListRunsFilter {
        flow_id: Some(id),
        state_type: Some("Scheduled".into()),
        scheduled_after: Some(now),
        sort: Some("scheduled_asc".into()),
        limit: Some(200),
        ..Default::default()
    })?;
    let schedules = state.scheduler.for_flow(id);
    // (schedule, fire) -> (when it was skipped, by whom)
    // One read for every schedule being listed, rather than one per schedule.
    let by_schedule = state
        .store
        .list_skip_rows_many(&schedules.iter().map(|s| s.id).collect::<Vec<_>>())?;
    let mut skips: HashMap<(i64, i64), (i64, String)> = HashMap::new();
    for (schedule_id, rows) in &by_schedule {
        for (fire, at, by) in rows {
            skips.insert((*schedule_id, *fire), (*at, by.clone()));
        }
    }
    let mut last: HashMap<i64, i64> = HashMap::new();
    let mut out: Vec<UpcomingItem> = Vec::with_capacity(page.items.len());
    for run in page.items {
        if let (Some(sid), Some(at)) = (run.schedule_id, run.scheduled_time) {
            let latest = last.entry(sid).or_insert(at);
            *latest = (*latest).max(at);
        }
        let skipped = scheduler::is_marked(&run);
        let made = run
            .schedule_id
            .zip(run.scheduled_time)
            .and_then(|key| skips.get(&key))
            .filter(|_| skipped);
        out.push(UpcomingItem::Run(Box::new(UpcomingRun {
            skipped_by: made.map(|(_, by)| by.clone()),
            skipped_at: made.map(|(at, _)| *at),
            run,
            skipped,
            projected: false,
        })));
    }
    let count = projected.min(scheduler::LOOKAHEAD_MAX);
    if count > 0 {
        for row in state
            .scheduler
            .for_flow(id)
            .into_iter()
            .filter(|r| r.active)
        {
            let from = last.get(&row.id).copied().unwrap_or(now).max(now);
            for fire in scheduler::fires_after(&row.schedule, from, count) {
                let made = skips.get(&(row.id, fire));
                out.push(UpcomingItem::Projected(ProjectedFire {
                    schedule_id: row.id,
                    scheduled_time: fire,
                    skipped: made.is_some(),
                    skipped_by: made.map(|(_, by)| by.clone()),
                    skipped_at: made.map(|(at, _)| *at),
                    projected: true,
                }));
            }
        }
        out.sort_by_key(UpcomingItem::scheduled_time);
    }
    Ok(out)
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct SkipBody {
    /// Fire times to skip, in microseconds, as the upcoming list gives them.
    #[serde(default)]
    pub fires: Vec<i64>,
    /// Skip the next N fires not already skipped instead.
    #[serde(default)]
    pub next: Option<usize>,
    /// Who asked: `ui` or `api` (the default).
    #[serde(default)]
    pub by: Option<String>,
}

/// A flow that runs after the skipped one, directly or further down its chain.
#[derive(Serialize, utoipa::ToSchema)]
pub struct DownstreamSkip {
    pub flow: String,
    pub project: String,
    /// The skipped fires whose runs of this flow will be created Skipped.
    pub fires: Vec<i64>,
}

#[derive(Serialize, utoipa::ToSchema)]
pub struct SkipResponse {
    pub schedule: ScheduleRow,
    /// The fires this request skipped.
    pub skipped: Vec<i64>,
    pub downstream: Vec<DownstreamSkip>,
}

/// Flows that run after `flow`, directly or further down, within its project.
fn downstream_of(state: &AppState, flow: &Flow) -> Result<Vec<Flow>, StoreError> {
    let flows = state.store.list_flows(Some(&flow.project))?;
    let mut out: Vec<Flow> = Vec::new();
    let mut frontier = vec![flow.name.clone()];
    while let Some(name) = frontier.pop() {
        for f in &flows {
            let after_it = FlowOptions::from_map(&f.options)
                .after
                .map(|a| a.depends_on(&name))
                .unwrap_or(false);
            if after_it && f.id != flow.id && !out.iter().any(|o| o.id == f.id) {
                frontier.push(f.name.clone());
                out.push(f.clone());
            }
        }
    }
    Ok(out)
}

#[utoipa::path(post, path = "/api/schedules/{sid}/skips", params(("sid" = i64, Path)), request_body = SkipBody, responses((status = 200, body = SkipResponse), (status = 404), (status = 409, description = "The schedule is continuous and has no fire times"), (status = 422)))]
pub async fn add_skips(
    State(state): State<Arc<AppState>>,
    Path(sid): Path<i64>,
    Json(body): Json<SkipBody>,
) -> ApiResult<Json<SkipResponse>> {
    Ok(Json(add_skips_inner(&state, sid, body).await?))
}

pub(crate) async fn add_skips_inner(
    state: &Arc<AppState>,
    sid: i64,
    body: SkipBody,
) -> ApiResult<SkipResponse> {
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    if row.schedule.is_continuous() {
        return Err(ApiError::Conflict(serde_json::json!({
            "error": "a continuous schedule has no fire times to skip; pause it instead"
        })));
    }
    let by = match body.by.as_deref() {
        None | Some("api") => "api",
        Some("ui") => "ui",
        Some(other) => {
            return Err(ApiError::Unprocessable(format!(
                "by must be ui or api, not {other}"
            )))
        }
    };
    let st = state.clone();
    let target = row.clone();
    let skipped = tokio::task::spawn_blocking(move || {
        scheduler::skip_fires(&st, &target, &body.fires, body.next, by)
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))?
    .map_err(ApiError::Unprocessable)?;
    let downstream = match state.store.get_flow(row.flow_id)? {
        Some(flow) => downstream_of(state, &flow)?
            .into_iter()
            .map(|f| DownstreamSkip {
                flow: f.name,
                project: f.project,
                fires: skipped.clone(),
            })
            .collect(),
        None => Vec::new(),
    };
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    Ok(SkipResponse {
        schedule: decorate(state, row),
        skipped,
        downstream,
    })
}

#[utoipa::path(delete, path = "/api/schedules/{sid}/skips/{fire}", params(("sid" = i64, Path), ("fire" = i64, Path, description = "The skipped fire time, in microseconds")), responses((status = 200, body = ScheduleRow), (status = 404), (status = 422)))]
pub async fn delete_skip(
    State(state): State<Arc<AppState>>,
    Path((sid, fire)): Path<(i64, i64)>,
) -> ApiResult<Json<ScheduleRow>> {
    Ok(Json(delete_skip_inner(&state, sid, fire).await?))
}

pub(crate) async fn delete_skip_inner(
    state: &Arc<AppState>,
    sid: i64,
    fire: i64,
) -> ApiResult<ScheduleRow> {
    state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    let st = state.clone();
    let found = tokio::task::spawn_blocking(move || scheduler::unskip_fire(&st, sid, fire))
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?
        .map_err(ApiError::Unprocessable)?;
    if !found {
        return Err(ApiError::NotFound("no skip at that time".into()));
    }
    let row = state
        .store
        .get_schedule(sid)?
        .ok_or_else(|| ApiError::NotFound("schedule not found".into()))?;
    Ok(decorate(state, row))
}

#[utoipa::path(post, path = "/api/flows/{id}/pause", params(("id" = i64, Path)), responses((status = 200, description = "All schedules paused")))]
pub async fn pause_flow(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult<Json<serde_json::Value>> {
    let st = state.clone();
    let n = tokio::task::spawn_blocking(move || {
        let rows = st.scheduler.for_flow(id);
        for r in &rows {
            scheduler::pause(&st, r.id, Some("paused"), None);
        }
        rows.len()
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(Json(serde_json::json!({"paused": n})))
}

#[utoipa::path(post, path = "/api/flows/{id}/resume", params(("id" = i64, Path)), responses((status = 200, description = "All schedules resumed")))]
pub async fn resume_flow(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult<Json<serde_json::Value>> {
    let st = state.clone();
    let n = tokio::task::spawn_blocking(move || {
        let rows = st.scheduler.for_flow(id);
        for r in &rows {
            scheduler::resume(&st, r.id);
        }
        rows.len()
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(Json(serde_json::json!({"resumed": n})))
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct PreviewBody {
    #[serde(flatten)]
    pub schedule: Schedule,
    #[serde(default)]
    pub count: Option<usize>,
}

#[utoipa::path(post, path = "/api/schedules/preview", request_body = PreviewBody, responses((status = 200, body = PreviewResponse), (status = 422)))]
pub async fn preview_schedule(Json(body): Json<PreviewBody>) -> ApiResult<Json<PreviewResponse>> {
    let next = scheduler::preview(&body.schedule, body.count.unwrap_or(3))
        .map_err(ApiError::Unprocessable)?;
    Ok(Json(PreviewResponse {
        next,
        timezone: body.schedule.timezone_name(),
    }))
}
