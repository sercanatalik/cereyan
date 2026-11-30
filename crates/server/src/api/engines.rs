//! The server's engine pool: every engine with its state, the engine
//! processes that left the pool and are not reaped yet, and the pool counters.

use std::sync::Arc;

use axum::extract::State;
use axum::Json;

use crate::state::AppState;
use crate::supervisor::EnginesReport;

/// Every engine, unreaped engine processes, and the pool counters.
#[utoipa::path(get, path = "/api/engines", responses((status = 200, body = EnginesReport)))]
pub async fn list_engines(State(state): State<Arc<AppState>>) -> Json<EnginesReport> {
    Json(state.supervisor.engines_report())
}
