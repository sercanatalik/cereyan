//! The offline counterpart of the engine client's report buffer.
//!
//! A flow run without a server writes to the store itself. Doing that one
//! event at a time is six commits per task; an engine instead buffers the same
//! events and the server applies them as one report. This holds one run's
//! buffer and applies it through the same `Store::apply_report`, so a task run
//! is written the same way whichever path it took.
//!
//! There is no timer thread: the buffer is flushed by the caller's thread, when
//! it reaches a size or when the backend asks, which it does before anything
//! that reads or writes the run's records directly.

use std::sync::{Arc, Mutex};

use cereyan_core::{EventName, Id, Resource, State, StateType};
use cereyan_store::{NewEvent, NewLog, ReportEvent};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use serde_json::json;

/// Buffered task-run events above which a call flushes before returning.
const FLUSH_EVENTS: usize = 512;
/// Buffered log lines above which a call flushes before returning.
const FLUSH_LOGS: usize = 2_000;

#[derive(Default)]
struct Buffer {
    next_seq: i64,
    pending: Vec<ReportEvent>,
    logs: Vec<NewLog>,
}

impl Buffer {
    /// Close the open run of log lines into an event, keeping its place in
    /// the order of the run's events.
    fn seal_logs(&mut self) {
        if !self.logs.is_empty() {
            self.next_seq += 1;
            self.pending.push(ReportEvent::Logs {
                seq: self.next_seq,
                logs: std::mem::take(&mut self.logs),
            });
        }
    }

    fn full(&self) -> bool {
        self.pending.len() >= FLUSH_EVENTS || self.logs.len() >= FLUSH_LOGS
    }
}

struct Inner {
    store: Arc<cereyan_store::Store>,
    run_id: i64,
    flow_id: Option<i64>,
    /// The run's flow and tags, as every event about the run carries them.
    related: Vec<Resource>,
    buffer: Mutex<Buffer>,
}

/// The stored event for a task-run state, as the offline path has always
/// named them; a state with no event of its own records none.
fn event_name(state: &State) -> Option<&'static str> {
    Some(match (state.state_type, state.name.as_str()) {
        (_, "Retrying") | (_, "AwaitingRetry") => return None,
        (StateType::Completed, "Skipped") => "task_run.skipped",
        (StateType::Completed, "Cached") => "task_run.cached",
        (StateType::Completed, "Replayed") => "task_run.replayed",
        (StateType::Completed, "Recovered") => "task_run.recovered",
        (StateType::Running, _) => "task_run.running",
        (StateType::Completed, _) => "task_run.completed",
        (StateType::Failed, _) => "task_run.failed",
        _ => return None,
    })
}

impl Inner {
    /// Apply everything buffered as one report, then record the events of the
    /// task-run states it accepted. Holds the buffer for the whole of it, so
    /// two threads cannot apply batches out of order.
    fn flush(&self) -> Result<(), String> {
        let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        buffer.seal_logs();
        if buffer.pending.is_empty() {
            return Ok(());
        }
        let events = std::mem::take(&mut buffer.pending);
        let outcome = self
            .store
            .apply_report(self.run_id, events)
            .map_err(|e| e.to_string())?;
        let mut recorded: Vec<NewEvent> = Vec::new();
        for (external_id, state) in &outcome.task_run_states {
            let Some(name) = event_name(state) else {
                continue;
            };
            let id = external_id.to_string();
            recorded.push(NewEvent {
                name: name.into(),
                run_id: Some(self.run_id),
                flow_id: self.flow_id,
                payload: json!({"state": state.name, "task_run": id}),
                resource: Resource {
                    kind: "task_run".into(),
                    id,
                    name: String::new(),
                },
                related: self.related.clone(),
            });
        }
        // What the store refused is said, not dropped: a report that vanished
        // quietly is how an execution of a run once went missing.
        for rejected in &outcome.rejected {
            recorded.push(NewEvent {
                name: EventName::RunReportRejected.as_str().into(),
                run_id: Some(self.run_id),
                flow_id: self.flow_id,
                payload: json!({
                    "seq": rejected.seq, "kind": rejected.kind, "reason": rejected.reason,
                }),
                resource: Resource {
                    kind: "custom".into(),
                    id: String::new(),
                    name: EventName::RunReportRejected.as_str().into(),
                },
                related: self.related.clone(),
            });
        }
        if !recorded.is_empty() {
            self.store
                .append_events(recorded)
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn flush_if_full(&self) -> Result<(), String> {
        let full = self.buffer.lock().unwrap_or_else(|p| p.into_inner()).full();
        if full {
            self.flush()
        } else {
            Ok(())
        }
    }
}

/// One offline run's buffer of task-run events and log lines.
#[pyclass(frozen)]
pub struct LocalReporter {
    inner: Arc<Inner>,
}

#[pymethods]
#[allow(clippy::too_many_arguments)]
impl LocalReporter {
    #[new]
    fn new(py: Python<'_>, store: &crate::Store, run_id: i64) -> PyResult<LocalReporter> {
        let store = store.inner.clone();
        let reader = store.clone();
        let run = py
            .detach(move || reader.get_run_bare(run_id))
            .map_err(crate::to_py)?
            .ok_or_else(|| PyValueError::new_err(format!("run {run_id} not found")))?;
        let mut related = vec![Resource {
            kind: "flow".into(),
            id: format!("{}/{}", run.project, run.flow_name),
            name: run.flow_name.clone(),
        }];
        for tag in &run.tags {
            related.push(Resource {
                kind: "tag".into(),
                id: tag.clone(),
                name: tag.clone(),
            });
        }
        Ok(LocalReporter {
            inner: Arc::new(Inner {
                store,
                run_id,
                flow_id: Some(run.flow_id),
                related,
                buffer: Mutex::new(Buffer {
                    // A report is applied past the run's last sequence number.
                    next_seq: run.report_seq,
                    ..Default::default()
                }),
            }),
        })
    }

    #[pyo3(signature = (external_id, name, task_key, dynamic_key, parents=None, pass_=0, once=false))]
    fn task_run_created(
        &self,
        py: Python<'_>,
        external_id: &str,
        name: String,
        task_key: String,
        dynamic_key: String,
        parents: Option<Vec<String>>,
        pass_: i64,
        once: bool,
    ) -> PyResult<()> {
        let ext = Id::parse(external_id).ok_or_else(|| PyValueError::new_err("bad external id"))?;
        let parents: Vec<Id> = parents
            .unwrap_or_default()
            .iter()
            .filter_map(|p| Id::parse(p))
            .collect();
        {
            let mut buffer = self.inner.buffer.lock().unwrap_or_else(|p| p.into_inner());
            buffer.seal_logs();
            buffer.next_seq += 1;
            let seq = buffer.next_seq;
            buffer.pending.push(ReportEvent::TaskRunCreated {
                seq,
                external_id: ext,
                name,
                task_key,
                dynamic_key,
                parents,
                pass: pass_,
                once,
            });
        }
        self.flush_if_full(py)
    }

    /// Buffer a transition and return the state as given, as JSON: the rules
    /// run when the report is applied, as they do for an engine.
    #[pyo3(signature = (external_id, state_type, name=None, message=None, details=None, force=false))]
    fn task_run_transition(
        &self,
        py: Python<'_>,
        external_id: &str,
        state_type: &str,
        name: Option<&str>,
        message: Option<String>,
        details: Option<&str>,
        force: bool,
    ) -> PyResult<String> {
        let ext = Id::parse(external_id).ok_or_else(|| PyValueError::new_err("bad external id"))?;
        let state = crate::client::parse_state(state_type, name, message, details)?;
        let text = serde_json::to_string(&state).unwrap_or_default();
        {
            let mut buffer = self.inner.buffer.lock().unwrap_or_else(|p| p.into_inner());
            buffer.seal_logs();
            buffer.next_seq += 1;
            let seq = buffer.next_seq;
            buffer.pending.push(ReportEvent::TaskRunTransition {
                seq,
                external_id: ext,
                state,
                force,
            });
        }
        self.flush_if_full(py)?;
        Ok(text)
    }

    #[pyo3(signature = (task_run_external_id, level, logger, timestamp, message))]
    fn log(
        &self,
        py: Python<'_>,
        task_run_external_id: Option<&str>,
        level: i32,
        logger: String,
        timestamp: i64,
        message: String,
    ) -> PyResult<()> {
        let ext = task_run_external_id.and_then(Id::parse);
        self.inner
            .buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .logs
            .push(NewLog {
                run_id: self.inner.run_id,
                task_run_id: None,
                task_run_external_id: ext,
                level,
                logger,
                timestamp,
                message,
            });
        self.flush_if_full(py)
    }

    /// Whether anything is buffered.
    fn pending(&self) -> bool {
        let buffer = self.inner.buffer.lock().unwrap_or_else(|p| p.into_inner());
        !buffer.pending.is_empty() || !buffer.logs.is_empty()
    }

    /// Write everything buffered to the store.
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || inner.flush())
            .map_err(PyRuntimeError::new_err)
    }
}

impl LocalReporter {
    fn flush_if_full(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || inner.flush_if_full())
            .map_err(PyRuntimeError::new_err)
    }
}
