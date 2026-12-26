//! `cereyan._core`: the pyo3 module. Store calls release the GIL; JSON strings
//! cross the boundary so Python never sees Rust structs.

mod client;
mod local;
mod server;

use std::sync::Arc;

use cereyan_core::{State, StateType};
use cereyan_store::{ListRunsFilter, NewLog, StoreError};
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

create_exception!(
    _core,
    StoreLocked,
    PyRuntimeError,
    "The store is locked by another process."
);
create_exception!(
    _core,
    TransitionRejected,
    PyRuntimeError,
    "A state transition was rejected by the rules."
);
create_exception!(
    _core,
    UniqueConflict,
    PyRuntimeError,
    "A run with the same unique key already exists; the message is its id."
);

pub(crate) fn to_py(e: StoreError) -> PyErr {
    match e {
        StoreError::Locked { .. } => StoreLocked::new_err(e.to_string()),
        StoreError::Rejected(reason) => TransitionRejected::new_err(reason),
        StoreError::RejectedWith { reason, .. } => TransitionRejected::new_err(reason),
        StoreError::UniqueConflict { existing } => UniqueConflict::new_err(existing.to_string()),
        StoreError::Invalid(_) => PyValueError::new_err(e.to_string()),
        other => PyRuntimeError::new_err(other.to_string()),
    }
}

fn parse_state(
    state_type: &str,
    name: Option<&str>,
    message: Option<String>,
    details: Option<&str>,
) -> PyResult<State> {
    let t = StateType::parse(state_type)
        .ok_or_else(|| PyValueError::new_err(format!("unknown state type {state_type:?}")))?;
    let details = match details {
        Some(d) if !d.is_empty() => serde_json::from_str(d)
            .map_err(|e| PyValueError::new_err(format!("details is not a JSON object: {e}")))?,
        _ => Default::default(),
    };
    Ok(State::from_parts(t, name, message, details))
}

fn json<T: serde::Serialize>(v: &T) -> PyResult<String> {
    serde_json::to_string(v).map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

#[pyclass(frozen)]
#[allow(clippy::too_many_arguments)]
pub struct Store {
    pub(crate) inner: Arc<cereyan_store::Store>,
}

#[pymethods]
#[allow(clippy::too_many_arguments)]
impl Store {
    /// Open the store. `home` of None resolves through CEREYAN_HOME then ~/.cereyan.
    #[staticmethod]
    #[pyo3(signature = (home=None))]
    fn open(py: Python<'_>, home: Option<String>) -> PyResult<Store> {
        let inner = py.detach(move || {
            let path = cereyan_store::resolve_home(home.as_deref().map(std::path::Path::new));
            cereyan_store::Store::open(&path).map(Arc::new)
        });
        Ok(Store {
            inner: inner.map_err(to_py)?,
        })
    }

    /// The resolved home directory.
    #[staticmethod]
    #[pyo3(signature = (home=None))]
    fn resolve_home(home: Option<String>) -> String {
        cereyan_store::resolve_home(home.as_deref().map(std::path::Path::new))
            .display()
            .to_string()
    }

    #[getter]
    fn home(&self) -> String {
        self.inner.home().display().to_string()
    }

    #[pyo3(signature = (project, name, module, source_dir, description=None, tags=String::from("[]"), parameter_schema=String::from("{}"), options=String::from("{}"), group=None))]
    #[allow(clippy::too_many_arguments)]
    fn upsert_flow(
        &self,
        py: Python<'_>,
        project: String,
        name: String,
        module: String,
        source_dir: String,
        description: Option<String>,
        tags: String,
        parameter_schema: String,
        options: String,
        group: Option<String>,
    ) -> PyResult<i64> {
        let store = self.inner.clone();
        py.detach(move || {
            store.upsert_flow_full(cereyan_store::UpsertFlow {
                project,
                name,
                module,
                source_dir,
                description,
                tags,
                parameter_schema,
                options,
                group,
            })
        })
        .map_err(to_py)
    }

    #[pyo3(signature = (flow_id))]
    fn get_flow(&self, py: Python<'_>, flow_id: i64) -> PyResult<Option<String>> {
        let store = self.inner.clone();
        let flow = py.detach(move || store.get_flow(flow_id)).map_err(to_py)?;
        flow.map(|f| json(&f)).transpose()
    }

    fn set_flow_error(&self, py: Python<'_>, flow_id: i64, error: Option<String>) -> PyResult<()> {
        let store = self.inner.clone();
        py.detach(move || store.set_flow_error(flow_id, error))
            .map_err(to_py)
    }

    /// Returns (run_id, external_id).
    #[pyo3(signature = (flow_id, name, parameters=String::from("{}"), tags=String::from("[]")))]
    fn create_run(
        &self,
        py: Python<'_>,
        flow_id: i64,
        name: String,
        parameters: String,
        tags: String,
    ) -> PyResult<(i64, String)> {
        let store = self.inner.clone();
        let (id, ext) = py
            .detach(move || store.create_run(flow_id, &name, &parameters, &tags))
            .map_err(to_py)?;
        Ok((id, ext.to_string()))
    }

    /// Create a run under a flow's `unique` declaration (JSON of the
    /// UniqueSpec). Returns (id, external_id, conflict): with `conflict` true
    /// the id is the run that already holds the key and nothing was created.
    fn create_run_unique(
        &self,
        py: Python<'_>,
        flow_id: i64,
        name: String,
        parameters: String,
        tags: String,
        unique: String,
    ) -> PyResult<(i64, String, bool)> {
        let spec: cereyan_core::UniqueSpec = serde_json::from_str(&unique)
            .map_err(|e| PyValueError::new_err(format!("bad unique spec: {e}")))?;
        let params: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&parameters).unwrap_or_default();
        let rendered = cereyan_core::unique::render_key(spec.key.as_deref(), &params);
        let key = cereyan_core::unique::unique_key(
            flow_id,
            &rendered,
            spec.period,
            cereyan_core::now_micros(),
        );
        let check = cereyan_store::UniqueCheck {
            key,
            states: spec.counting_states(),
            since: None,
        };
        let store = self.inner.clone();
        let result = py.detach(move || {
            store.create_run_full(cereyan_store::CreateRun {
                flow_id,
                name,
                parameters,
                tags,
                created_by: "script".into(),
                unique: Some(check),
                ..Default::default()
            })
        });
        match result {
            Ok((id, ext)) => Ok((id, ext.to_string(), false)),
            Err(StoreError::UniqueConflict { existing }) => Ok((existing, String::new(), true)),
            Err(e) => Err(to_py(e)),
        }
    }

    /// Propose a run state. Returns the accepted state as JSON or raises TransitionRejected.
    #[pyo3(signature = (run_id, state_type, name=None, message=None, details=None, force=false))]
    fn transition(
        &self,
        py: Python<'_>,
        run_id: i64,
        state_type: &str,
        name: Option<&str>,
        message: Option<String>,
        details: Option<&str>,
        force: bool,
    ) -> PyResult<String> {
        let state = parse_state(state_type, name, message, details)?;
        let store = self.inner.clone();
        let accepted = py
            .detach(move || store.transition_run(run_id, state, force))
            .map_err(to_py)?;
        json(&accepted)
    }

    /// Returns (task_run_id, external_id).
    #[pyo3(signature = (run_id, name, task_key, dynamic_key, parents=None, pass_=0, once=false))]
    #[allow(clippy::too_many_arguments)]
    fn create_task_run(
        &self,
        py: Python<'_>,
        run_id: i64,
        name: String,
        task_key: String,
        dynamic_key: String,
        parents: Option<Vec<String>>,
        pass_: i64,
        once: bool,
    ) -> PyResult<(i64, String)> {
        let store = self.inner.clone();
        let parents: Vec<cereyan_core::Id> = parents
            .unwrap_or_default()
            .iter()
            .filter_map(|p| cereyan_core::Id::parse(p))
            .collect();
        let (id, ext) = py
            .detach(move || {
                store.create_task_run_full(cereyan_store::CreateTaskRun {
                    run_id,
                    name,
                    task_key,
                    dynamic_key,
                    external_id: None,
                    parents,
                    pass: pass_,
                    once,
                })
            })
            .map_err(to_py)?;
        Ok((id, ext.to_string()))
    }

    #[pyo3(signature = (task_run_id, state_type, name=None, message=None, details=None, force=false))]
    fn transition_task_run(
        &self,
        py: Python<'_>,
        task_run_id: i64,
        state_type: &str,
        name: Option<&str>,
        message: Option<String>,
        details: Option<&str>,
        force: bool,
    ) -> PyResult<String> {
        let state = parse_state(state_type, name, message, details)?;
        let store = self.inner.clone();
        let accepted = py
            .detach(move || store.transition_task_run(task_run_id, state, force))
            .map_err(to_py)?;
        json(&accepted)
    }

    /// Append log records given as (run_id, task_run_id, level, logger, timestamp_micros, message).
    fn append_logs(
        &self,
        py: Python<'_>,
        logs: Vec<(i64, Option<i64>, i32, String, i64, String)>,
    ) -> PyResult<usize> {
        let logs: Vec<NewLog> = logs
            .into_iter()
            .map(
                |(run_id, task_run_id, level, logger, timestamp, message)| NewLog {
                    run_id,
                    task_run_id,
                    task_run_external_id: None,
                    level,
                    logger,
                    timestamp,
                    message,
                },
            )
            .collect();
        let store = self.inner.clone();
        py.detach(move || store.append_logs(logs)).map_err(to_py)
    }

    /// List runs. `filter` is a JSON object with optional project, flow, flow_id,
    /// state_type, state_name, name, limit, cursor. Returns {"items": [...], "next_cursor": ...}.
    #[pyo3(signature = (filter="{}"))]
    fn list_runs(&self, py: Python<'_>, filter: &str) -> PyResult<String> {
        let filter: ListRunsFilter = serde_json::from_str(filter)
            .map_err(|e| PyValueError::new_err(format!("bad filter: {e}")))?;
        let store = self.inner.clone();
        let page = py.detach(move || store.list_runs(&filter)).map_err(to_py)?;
        json(&page)
    }

    /// Get one run by integer id; returns JSON or None.
    fn get_run(&self, py: Python<'_>, run_id: i64) -> PyResult<Option<String>> {
        let store = self.inner.clone();
        let run = py.detach(move || store.get_run(run_id)).map_err(to_py)?;
        run.map(|r| json(&r)).transpose()
    }

    /// One task state value (JSON text) from the run or the runs it continues.
    fn task_state_get(
        &self,
        py: Python<'_>,
        run_id: i64,
        scope: String,
        key: String,
    ) -> PyResult<Option<String>> {
        let store = self.inner.clone();
        py.detach(move || store.task_state_get(run_id, &scope, &key))
            .map_err(to_py)
    }

    #[pyo3(signature = (run_id, scope, key, value, effect=None))]
    fn task_state_set(
        &self,
        py: Python<'_>,
        run_id: i64,
        scope: String,
        key: String,
        value: String,
        effect: Option<&str>,
    ) -> PyResult<bool> {
        let effect = effect_mark(effect)?;
        let store = self.inner.clone();
        py.detach(move || store.task_state_set(run_id, &scope, &key, &value, effect))
            .map_err(to_py)
    }

    fn task_state_delete(
        &self,
        py: Python<'_>,
        run_id: i64,
        scope: String,
        key: String,
    ) -> PyResult<bool> {
        let store = self.inner.clone();
        py.detach(move || store.task_state_delete(run_id, &scope, &key))
            .map_err(to_py)
    }

    /// Every task state entry of a run, as JSON.
    fn task_state_list(&self, py: Python<'_>, run_id: i64) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py
            .detach(move || store.task_state_list(run_id))
            .map_err(to_py)?;
        json(&rows)
    }

    /// The checkpoint map a new attempt of `run_id` replays from, as JSON.
    fn checkpoints(&self, py: Python<'_>, run_id: i64) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py
            .detach(move || store.checkpoints(run_id))
            .map_err(to_py)?;
        json(&rows)
    }

    fn task_runs(&self, py: Python<'_>, run_id: i64) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py
            .detach(move || store.task_runs_by_run(run_id, None))
            .map_err(to_py)?;
        json(&rows)
    }

    #[pyo3(signature = (run_id, after_id=0, limit=1000))]
    fn logs(&self, py: Python<'_>, run_id: i64, after_id: i64, limit: usize) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py
            .detach(move || store.logs_by_run(run_id, after_id, limit))
            .map_err(to_py)?;
        json(&rows)
    }

    /// Query logs with a JSON filter (run_id, task_run_id, after_id, min_level, search, limit).
    #[pyo3(signature = (filter="{}"))]
    fn query_logs(&self, py: Python<'_>, filter: &str) -> PyResult<String> {
        let filter: cereyan_store::LogFilter = serde_json::from_str(filter)
            .map_err(|e| PyValueError::new_err(format!("bad filter: {e}")))?;
        let store = self.inner.clone();
        let page = py.detach(move || store.logs(&filter)).map_err(to_py)?;
        json(&page)
    }

    #[pyo3(signature = (project=None))]
    fn list_flows(&self, py: Python<'_>, project: Option<String>) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py
            .detach(move || store.list_flows(project.as_deref()))
            .map_err(to_py)?;
        json(&rows)
    }

    /// The row id of a task run, by its external id; None when it is not stored.
    fn task_run_row_id(&self, py: Python<'_>, external_id: &str) -> PyResult<Option<i64>> {
        let ext = cereyan_core::Id::parse(external_id)
            .ok_or_else(|| PyValueError::new_err("bad external id"))?;
        let store = self.inner.clone();
        py.detach(move || store.task_run_row_id(&ext))
            .map_err(to_py)
    }

    /// Record an event. `resource` and `related` are JSON; the run's resource is
    /// filled in when `run_id` is given and `resource` is None.
    #[pyo3(signature = (name, payload="{}", run_id=None, flow_id=None, resource=None, task_run_external_id=None, effect=None))]
    #[allow(clippy::too_many_arguments)]
    fn append_event(
        &self,
        py: Python<'_>,
        name: String,
        payload: &str,
        run_id: Option<i64>,
        flow_id: Option<i64>,
        resource: Option<&str>,
        task_run_external_id: Option<String>,
        effect: Option<&str>,
    ) -> PyResult<i64> {
        let effect = effect_mark(effect)?;
        let payload: serde_json::Value = serde_json::from_str(payload)
            .map_err(|e| PyValueError::new_err(format!("payload is not JSON: {e}")))?;
        let explicit: Option<cereyan_core::Resource> = match resource {
            Some(r) => Some(
                serde_json::from_str(r)
                    .map_err(|e| PyValueError::new_err(format!("resource is not JSON: {e}")))?,
            ),
            None => None,
        };
        let store = self.inner.clone();
        py.detach(move || {
            let mut resource = explicit.unwrap_or(cereyan_core::Resource {
                kind: "custom".into(),
                id: String::new(),
                name: name.clone(),
            });
            let mut related = Vec::new();
            let mut flow_id = flow_id;
            if let Some(rid) = run_id {
                if let Ok(Some(run)) = store.get_run_bare(rid) {
                    if resource.kind == "custom" {
                        resource = cereyan_core::Resource {
                            kind: "run".into(),
                            id: run.external_id.to_string(),
                            name: run.name.clone(),
                        };
                    }
                    related.push(cereyan_core::Resource {
                        kind: "flow".into(),
                        id: format!("{}/{}", run.project, run.flow_name),
                        name: run.flow_name.clone(),
                    });
                    for t in &run.tags {
                        related.push(cereyan_core::Resource {
                            kind: "tag".into(),
                            id: t.clone(),
                            name: t.clone(),
                        });
                    }
                    flow_id = flow_id.or(Some(run.flow_id));
                }
            }
            if let Some(ext) = task_run_external_id {
                related.push(cereyan_core::Resource {
                    kind: "task_run".into(),
                    id: ext,
                    name: String::new(),
                });
            }
            store
                .append_event_with_effect(
                    cereyan_store::NewEvent {
                        name,
                        run_id,
                        flow_id,
                        payload,
                        resource,
                        related,
                    },
                    effect,
                )
                .map(|(event, _)| event.id)
        })
        .map_err(to_py)
    }

    /// Query events with a JSON filter (see EventFilter). Returns a page as JSON.
    #[pyo3(signature = (filter="{}"))]
    fn query_events(&self, py: Python<'_>, filter: &str) -> PyResult<String> {
        let filter: cereyan_store::EventFilter = serde_json::from_str(filter)
            .map_err(|e| PyValueError::new_err(format!("bad filter: {e}")))?;
        let store = self.inner.clone();
        let page = py
            .detach(move || store.query_events(&filter))
            .map_err(to_py)?;
        json(&page)
    }

    #[pyo3(signature = (run_id, kind, data, key=None, task_run_id=None, effect=None))]
    #[allow(clippy::too_many_arguments)]
    fn upsert_artifact(
        &self,
        py: Python<'_>,
        run_id: i64,
        kind: String,
        data: String,
        key: Option<String>,
        task_run_id: Option<i64>,
        effect: Option<&str>,
    ) -> PyResult<i64> {
        let effect = effect_mark(effect)?;
        let store = self.inner.clone();
        py.detach(move || {
            store.upsert_artifact(cereyan_store::UpsertArtifact {
                run_id,
                task_run_id,
                kind,
                key,
                data,
                external_id: None,
                effect,
            })
        })
        .map_err(to_py)
    }

    fn artifacts(&self, py: Python<'_>, run_id: i64) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py
            .detach(move || store.artifacts_by_run(run_id))
            .map_err(to_py)?;
        json(&rows)
    }

    /// Set a variable; secrets are encrypted with the home's key.
    #[pyo3(signature = (name, value, tags=String::from("[]"), secret=false))]
    fn set_variable(
        &self,
        py: Python<'_>,
        name: String,
        value: String,
        tags: String,
        secret: bool,
    ) -> PyResult<()> {
        let store = self.inner.clone();
        let home = store.home().to_path_buf();
        py.detach(move || {
            let stored = if secret {
                cereyan_store::secrets::encrypt(&home, &value)
                    .map_err(|e| cereyan_store::StoreError::Invalid(e.to_string()))?
            } else {
                value
            };
            store.set_variable(&name, &stored, &tags, secret)
        })
        .map_err(to_py)
    }

    /// Get a variable's plain JSON text (secrets decrypted) or None.
    fn get_variable(&self, py: Python<'_>, name: String) -> PyResult<Option<String>> {
        let store = self.inner.clone();
        let home = store.home().to_path_buf();
        let result: Result<Option<String>, String> =
            py.detach(
                move || match store.get_variable(&name).map_err(|e| e.to_string())? {
                    None => Ok(None),
                    Some((row, raw)) => {
                        if row.secret {
                            cereyan_store::secrets::decrypt(&home, &raw)
                                .map(Some)
                                .map_err(|e| e.to_string())
                        } else {
                            Ok(Some(raw))
                        }
                    }
                },
            );
        result.map_err(PyRuntimeError::new_err)
    }

    fn delete_variable(&self, py: Python<'_>, name: String) -> PyResult<bool> {
        let store = self.inner.clone();
        py.detach(move || store.delete_variable(&name))
            .map_err(to_py)
    }

    fn list_variables(&self, py: Python<'_>) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py.detach(move || store.list_variables()).map_err(to_py)?;
        json(&rows)
    }

    fn list_rules(&self, py: Python<'_>) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py.detach(move || store.list_rules()).map_err(to_py)?;
        json(&rows)
    }

    /// Insert or update a rule row; `spec` is the JSON RuleSpec.
    #[pyo3(signature = (name, spec, source="code", module=None, id=None, enabled=true))]
    fn upsert_rule(
        &self,
        py: Python<'_>,
        name: String,
        spec: String,
        source: &str,
        module: Option<String>,
        id: Option<i64>,
        enabled: bool,
    ) -> PyResult<i64> {
        let source = source.to_string();
        let store = self.inner.clone();
        py.detach(move || {
            store.upsert_rule(cereyan_store::RuleWrite {
                id,
                name,
                enabled,
                source,
                module,
                spec,
            })
        })
        .map_err(to_py)
    }

    fn prune_code_rules(&self, py: Python<'_>, keep: Vec<i64>) -> PyResult<usize> {
        let store = self.inner.clone();
        py.detach(move || store.prune_code_rules(keep))
            .map_err(to_py)
    }

    #[pyo3(signature = (rule_id, event_id=None, run_id=None, outcomes="[]"))]
    fn record_firing(
        &self,
        py: Python<'_>,
        rule_id: i64,
        event_id: Option<i64>,
        run_id: Option<i64>,
        outcomes: &str,
    ) -> PyResult<i64> {
        let outcomes = outcomes.to_string();
        let store = self.inner.clone();
        py.detach(move || store.record_firing(rule_id, event_id, run_id, &outcomes))
            .map_err(to_py)
    }

    fn run_name_exists(&self, py: Python<'_>, name: String) -> PyResult<bool> {
        let store = self.inner.clone();
        py.detach(move || store.run_name_exists(&name))
            .map_err(to_py)
    }

    /// A variable's value (decrypted for a secret) with whether it is a secret,
    /// so the offline reader knows what to register for log masking.
    fn get_variable_flagged(
        &self,
        py: Python<'_>,
        name: String,
    ) -> PyResult<Option<(String, bool)>> {
        let store = self.inner.clone();
        let home = store.home().to_path_buf();
        let result: Result<Option<(String, bool)>, String> =
            py.detach(
                move || match store.get_variable(&name).map_err(|e| e.to_string())? {
                    None => Ok(None),
                    Some((row, raw)) if row.secret => cereyan_store::secrets::decrypt(&home, &raw)
                        .map(|text| Some((text, true)))
                        .map_err(|e| e.to_string()),
                    Some((_, raw)) => Ok(Some((raw, false))),
                },
            );
        result.map_err(PyRuntimeError::new_err)
    }

    /// Write a consistent copy to `<home>/backups/` and return its path.
    fn backup(&self, py: Python<'_>) -> PyResult<String> {
        let store = self.inner.clone();
        py.detach(move || store.backup())
            .map(|p| p.display().to_string())
            .map_err(to_py)
    }

    /// Merge a JSON object into a run's searchable attributes.
    #[pyo3(signature = (run_id, patch, effect=None))]
    fn set_run_attributes(
        &self,
        py: Python<'_>,
        run_id: i64,
        patch: &str,
        effect: Option<&str>,
    ) -> PyResult<bool> {
        serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(patch)
            .map_err(|e| PyValueError::new_err(format!("attributes must be a JSON object: {e}")))?;
        let effect = effect_mark(effect)?;
        let store = self.inner.clone();
        let patch = patch.to_string();
        py.detach(move || store.merge_run_attributes(run_id, &patch, effect))
            .map_err(to_py)
    }

    /// The external id of `run_id`'s lineage root, from which effect keys derive.
    fn lineage(&self, py: Python<'_>, run_id: i64) -> PyResult<String> {
        let store = self.inner.clone();
        let (_, ext) = py.detach(move || store.lineage(run_id)).map_err(to_py)?;
        Ok(ext.to_string())
    }

    /// The `once` calls `run_id` must not execute silently, as a JSON list.
    fn in_doubt(&self, py: Python<'_>, run_id: i64) -> PyResult<String> {
        let store = self.inner.clone();
        let keys = py.detach(move || store.in_doubt(run_id)).map_err(to_py)?;
        json(&keys)
    }

    /// The effect journal a new attempt of `run_id` consults, as a JSON list.
    fn effects(&self, py: Python<'_>, run_id: i64) -> PyResult<String> {
        let store = self.inner.clone();
        let rows = py.detach(move || store.effects(run_id)).map_err(to_py)?;
        json(&rows)
    }

    fn delete_run(&self, py: Python<'_>, run_id: i64) -> PyResult<bool> {
        let store = self.inner.clone();
        py.detach(move || store.delete_run(run_id)).map_err(to_py)
    }

    /// Wait for every queued write to commit.
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let store = self.inner.clone();
        py.detach(move || store.flush()).map_err(to_py)
    }
}

/// Decrypt a secret ciphertext with the key in `home`.
#[pyfunction]
fn decrypt_secret(home: &str, text: &str) -> PyResult<String> {
    cereyan_store::secrets::decrypt(std::path::Path::new(home), text)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

/// A module's fingerprint under `source_dir`, the same hash the server computes,
/// or `None` when the module cannot be found.
#[pyfunction]
fn module_fingerprint(source_dir: &str, module: &str) -> Option<String> {
    cereyan_server::fingerprint::module_fingerprint(std::path::Path::new(source_dir), module)
}

/// An embedded UI file as `(bytes, mime type)`, or `None`: the worker serves
/// its status page from these.
#[pyfunction]
fn ui_asset<'py>(
    py: Python<'py>,
    path: &str,
) -> Option<(Bound<'py, pyo3::types::PyBytes>, String)> {
    cereyan_server::ui_asset(path).map(|(data, mime)| (pyo3::types::PyBytes::new(py, &data), mime))
}

/// Render a rule action's templates against a JSON context (offline rules).
#[pyfunction]
fn render_rule_action(action: &str, context: &str) -> PyResult<String> {
    let action: cereyan_core::RuleAction =
        serde_json::from_str(action).map_err(|e| PyValueError::new_err(format!("action: {e}")))?;
    let ctx: serde_json::Value = serde_json::from_str(context)
        .map_err(|e| PyValueError::new_err(format!("context: {e}")))?;
    let env = cereyan_rules::environment();
    let rendered = cereyan_rules::render_action(&env, &action, &ctx)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    json(&rendered)
}

/// Does a rule match clause accept an event? Both are JSON; `run` may be null.
#[pyfunction]
fn rule_matches(when: &str, event: &str, run: &str) -> PyResult<bool> {
    let m: cereyan_core::RuleMatch =
        serde_json::from_str(when).map_err(|e| PyValueError::new_err(format!("when: {e}")))?;
    let e: cereyan_core::Event =
        serde_json::from_str(event).map_err(|e| PyValueError::new_err(format!("event: {e}")))?;
    let run: Option<cereyan_core::Run> = serde_json::from_str(run).ok();
    let ctx = cereyan_rules::RunContext {
        run,
        flow: None,
        chain_root: None,
        result: None,
    };
    Ok(cereyan_rules::matches(&m, &e, &ctx))
}

/// The present on the clock `started_since` compares start times with.
#[pyfunction]
fn start_clock() -> i64 {
    cereyan_server::process::start_clock()
}

/// The running programs in this process's own group that started at or after
/// `since`, without this process. Empty when it leads no group of its own.
#[pyfunction]
fn started_since(since: i64) -> Vec<u32> {
    let own = std::process::id();
    if !cereyan_server::process::leads_own_group() {
        return Vec::new();
    }
    let mut pids = cereyan_server::process::started_since(own, since);
    pids.retain(|&pid| pid != own);
    pids
}

/// Current time in microseconds since the Unix epoch, UTC.
#[pyfunction]
fn now_micros() -> i64 {
    cereyan_core::now_micros()
}

/// Generate a UUIDv7 as a string.
#[pyfunction]
fn new_id() -> String {
    cereyan_core::new_id().to_string()
}

#[pyfunction]
fn state_types() -> Vec<&'static str> {
    StateType::ALL.iter().map(|t| t.as_str()).collect()
}

#[pyfunction]
fn state_names() -> Vec<(&'static str, &'static str)> {
    cereyan_core::StateName::ALL
        .iter()
        .map(|n| (n.as_str(), n.state_type().as_str()))
        .collect()
}

/// Every engine-emitted event as `(name, resource, when, payload_fields)`.
/// `cereyan.events` builds its namespaces from this, and the reference
/// generator its table, so neither restates the catalogue.
#[pyfunction]
fn event_names() -> Vec<(&'static str, &'static str, &'static str, Vec<&'static str>)> {
    cereyan_core::EventName::ALL
        .iter()
        .map(|e| {
            (
                e.as_str(),
                e.resource(),
                e.when(),
                e.payload_fields().to_vec(),
            )
        })
        .collect()
}

/// The prefixes the engine owns; a name under one of these must be a
/// catalogue entry, and anything else is a custom event.
#[pyfunction]
fn reserved_prefixes() -> Vec<&'static str> {
    cereyan_core::RESERVED_PREFIXES.to_vec()
}

/// Raise `ValueError` when a rule could never match this event name.
#[pyfunction]
fn check_event_name(name: &str) -> PyResult<()> {
    cereyan_core::check_event_name(name).map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Raise `ValueError` when `name` is neither a state type nor a sub-state.
#[pyfunction]
fn check_state_name(name: &str) -> PyResult<()> {
    cereyan_core::check_state_name(name).map_err(|e| PyValueError::new_err(e.to_string()))
}

#[pyfunction]
fn is_terminal(state_type: &str) -> PyResult<bool> {
    StateType::parse(state_type)
        .map(|t| t.is_terminal())
        .ok_or_else(|| PyValueError::new_err(format!("unknown state type {state_type:?}")))
}

/// The next `count` fires of a flow schedule (its JSON as `schedules.normalize`
/// produces it) strictly after `after_micros`, validating it first. `ValueError`
/// carries the core's message for a schedule it rejects.
#[pyfunction]
fn schedule_fires(spec_json: &str, after_micros: i64, count: usize) -> PyResult<Vec<i64>> {
    let schedule: cereyan_core::Schedule =
        serde_json::from_str(spec_json).map_err(|e| PyValueError::new_err(e.to_string()))?;
    schedule
        .next_fires(after_micros, count)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Raise `ValueError` when custom routes conflict with the built-in API or with
/// each other; the same check `cereyan serve` runs before it binds.
#[pyfunction]
fn check_routes(specs_json: &str) -> PyResult<()> {
    let specs: Vec<cereyan_server::RouteSpec> =
        serde_json::from_str(specs_json).map_err(|e| PyValueError::new_err(e.to_string()))?;
    cereyan_server::check_conflicts(&specs).map_err(|e| PyValueError::new_err(e.to_string()))
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Store>()?;
    m.add_class::<server::Server>()?;
    m.add_class::<client::Client>()?;
    m.add_class::<local::LocalReporter>()?;
    m.add_function(wrap_pyfunction!(now_micros, m)?)?;
    m.add_function(wrap_pyfunction!(start_clock, m)?)?;
    m.add_function(wrap_pyfunction!(started_since, m)?)?;
    m.add_function(wrap_pyfunction!(new_id, m)?)?;
    m.add_function(wrap_pyfunction!(state_types, m)?)?;
    m.add_function(wrap_pyfunction!(state_names, m)?)?;
    m.add_function(wrap_pyfunction!(event_names, m)?)?;
    m.add_function(wrap_pyfunction!(reserved_prefixes, m)?)?;
    m.add_function(wrap_pyfunction!(check_event_name, m)?)?;
    m.add_function(wrap_pyfunction!(check_state_name, m)?)?;
    m.add_function(wrap_pyfunction!(is_terminal, m)?)?;
    m.add_function(wrap_pyfunction!(decrypt_secret, m)?)?;
    m.add_function(wrap_pyfunction!(module_fingerprint, m)?)?;
    m.add_function(wrap_pyfunction!(ui_asset, m)?)?;
    m.add_function(wrap_pyfunction!(render_rule_action, m)?)?;
    m.add_function(wrap_pyfunction!(rule_matches, m)?)?;
    m.add_function(wrap_pyfunction!(schedule_fires, m)?)?;
    m.add_function(wrap_pyfunction!(check_routes, m)?)?;
    m.add("StoreLocked", m.py().get_type::<StoreLocked>())?;
    m.add("UniqueConflict", m.py().get_type::<UniqueConflict>())?;
    m.add(
        "TransitionRejected",
        m.py().get_type::<TransitionRejected>(),
    )?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}

/// An effect mark passed from Python as JSON (`{"slot", "hash", "pass"}`).
fn effect_mark(effect: Option<&str>) -> PyResult<Option<cereyan_store::EffectMark>> {
    effect
        .map(|text| {
            serde_json::from_str(text)
                .map_err(|e| PyValueError::new_err(format!("effect is not a mark: {e}")))
        })
        .transpose()
}
