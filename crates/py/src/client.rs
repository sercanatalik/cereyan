//! Engine-side HTTP client and batched reporter. Task transitions and logs
//! are buffered here and flushed every 100 ms or on demand over a keep-alive
//! connection; heartbeats ride the same thread. A custom event is sent at once.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cereyan_core::{Id, State, StateType};
use cereyan_store::{NewLog, ReportEvent};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use serde_json::{json, Value};

const FLUSH_INTERVAL: Duration = Duration::from_millis(100);
/// Least time between the end of one round of reports and a woken one. An event
/// on its own leaves at once; a flow emitting in a tight loop still batches.
const WAKE_GAP: Duration = Duration::from_millis(5);
/// Buffered events of one run above which the reporter is woken at once
/// instead of at its next interval, so a run that makes task runs faster than
/// the interval reports in steady batches and holds little unsent.
const FLUSH_EVENTS: usize = 2_000;
/// Buffered events of one run above which the thread that is making them
/// sends a batch itself before going on. A run can make task runs faster than
/// the reporter sends them; without this the backlog, and the engine's memory,
/// grow with the run.
const HIGH_WATER: usize = 10_000;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
/// How long the server may hold the request that waits for a cancel.
const CANCEL_WAIT: Duration = Duration::from_secs(25);
/// A run is watched for a cancel once it has executed this long, so a short run
/// costs no extra request. A cancel before then is answered by the first one.
const WATCH_AFTER: Duration = Duration::from_millis(250);
/// Least time between two of those requests, for a server that does not hold them.
const WATCH_GAP: Duration = Duration::from_secs(1);
/// The pause once the answer is known: until another run is watched.
const NOTHING_MORE: Duration = Duration::from_secs(24 * 3600);
const MAX_RETRY: Duration = Duration::from_secs(600);
/// An idle engine (no run in progress) stops waiting for a server sooner.
const IDLE_RETRY: Duration = Duration::from_secs(30);
/// How long a work long-poll may take before the client gives up on it.
///
/// This is the real bound on an idle engine's exit, not IDLE_RETRY. The elapsed
/// check runs in the error arm of the request loop, so it is only reached once a
/// request has returned: a request that hangs holds the loop for this long before
/// anything looks at the clock. The server holds a work request for `wait_ms`
/// (30 s), so this only has to outlast that with margin — a larger value buys
/// nothing and pushes the give-up out by the difference.
const LONG_POLL_TIMEOUT: Duration = Duration::from_secs(40);
const MAX_BUFFERED_LOGS: usize = 1_000_000;

/// Items (events, or log lines inside a Logs event) per report request.
const MAX_BATCH_ITEMS: usize = 5_000;

#[derive(Default)]
struct RunBuffer {
    next_seq: i64,
    pending: Vec<ReportEvent>,
    logs: Vec<NewLog>,
    last_contact: Option<Instant>,
    cancel: bool,
    /// This engine has reported the run's end, or is doing so: that the server
    /// no longer counts it as active is no reason to stop what is left to do
    /// (its hooks).
    over: bool,
    dropped_logs: usize,
    /// The highest sequence the server has acknowledged. Buffered events can
    /// also be dropped (the run was deleted or handed to another engine), so an
    /// empty buffer does not say an event was stored; this does.
    acked: i64,
    /// Acknowledged sequences the store would not take.
    refused: HashSet<i64>,
    /// Held while a report of this run is on its way: shared by ordinary
    /// reports, which may overlap (the server skips what it already has), and
    /// alone by one that must learn what became of its events. The server names
    /// a refused event only the first time, so that one waits for the answers
    /// of the reports before it.
    sending: Arc<RwLock<()>>,
}

impl RunBuffer {
    fn seal_logs(&mut self) {
        // Split long log runs into bounded events so a request stays small.
        while !self.logs.is_empty() {
            let take = self.logs.len().min(MAX_BATCH_ITEMS);
            let rest = self.logs.split_off(take);
            let logs = std::mem::replace(&mut self.logs, rest);
            self.next_seq += 1;
            self.pending.push(ReportEvent::Logs {
                seq: self.next_seq,
                logs,
            });
        }
    }

    /// Events for the next request: whole events until the item budget fills.
    fn next_chunk(&self) -> Vec<ReportEvent> {
        let mut items = 0usize;
        let mut count = 0usize;
        for e in &self.pending {
            let size = match e {
                ReportEvent::Logs { logs, .. } => logs.len().max(1),
                _ => 1,
            };
            if count > 0 && items + size > MAX_BATCH_ITEMS {
                break;
            }
            items += size;
            count += 1;
        }
        self.pending[..count].to_vec()
    }
}

/// What the server says about a run this engine executes.
struct Standing {
    cancel: bool,
    /// The server no longer has the run among its active ones.
    ended: bool,
}

/// The run whose cancel is waited for. `turn` changes with every start and
/// stop, so an answer about an earlier execution is told from a current one.
#[derive(Default)]
struct Watch {
    turn: u64,
    run_id: Option<i64>,
}

struct Inner {
    base: String,
    engine_id: String,
    /// Bearer token sent on every request when the server requires one.
    token: Option<String>,
    agent: ureq::Agent,
    long_agent: ureq::Agent,
    runs: Mutex<HashMap<i64, RunBuffer>>,
    /// The lease of each run this engine was handed, sent back as
    /// `X-Cereyan-Lease` on every request about that run.
    leases: Mutex<HashMap<i64, i64>>,
    stop: AtomicBool,
    last_failure_log: Mutex<Option<Instant>>,
    /// Set and signalled to wake the reporter before its interval is up.
    wake: (Mutex<bool>, std::sync::Condvar),
    watch: (Mutex<Watch>, std::sync::Condvar),
}

/// Root certificates from `SSL_CERT_FILE` and `SSL_CERT_DIR` when either is set
/// (the trust store the operator installed, as for curl and Python), else the
/// built-in bundle. Verification cannot be turned off.
fn tls_config() -> ureq::tls::TlsConfig {
    let mut certs = Vec::new();
    let mut read = |path: &std::path::Path| {
        if let Ok(bytes) = std::fs::read(path) {
            for item in ureq::tls::parse_pem(&bytes).flatten() {
                if let ureq::tls::PemItem::Certificate(c) = item {
                    certs.push(c);
                }
            }
        }
    };
    if let Some(file) = std::env::var_os("SSL_CERT_FILE") {
        read(std::path::Path::new(&file));
    }
    if let Some(dirs) = std::env::var_os("SSL_CERT_DIR") {
        for dir in std::env::split_paths(&dirs) {
            if let Ok(entries) = std::fs::read_dir(&dir) {
                for entry in entries.flatten() {
                    read(&entry.path());
                }
            }
        }
    }
    let builder = ureq::tls::TlsConfig::builder();
    if certs.is_empty() {
        builder.build()
    } else {
        builder
            .root_certs(ureq::tls::RootCerts::new_with_certs(&certs))
            .build()
    }
}

/// The run a request is about: a `run_id` in the body, or `/api/runs/<id>/...`.
fn run_of(path: &str, body: &Value) -> Option<i64> {
    body.get("run_id").and_then(Value::as_i64).or_else(|| {
        path.strip_prefix("/api/runs/")
            .and_then(|rest| rest.split('/').next())
            .and_then(|n| n.parse().ok())
    })
}

/// A 409 answer saying this engine's hand-off of the run is no longer current.
fn is_stale_lease(status: u16, value: &Value) -> bool {
    status == 409
        && value
            .get("stale_lease")
            .and_then(Value::as_bool)
            .unwrap_or(false)
}

impl Inner {
    /// Wait out the reporter's interval, or less when it is woken, but no less
    /// than `WAKE_GAP`. While reports are failing (`backoff` is not zero) only
    /// closing the client cuts the wait short, so a flow that keeps emitting
    /// does not hammer a server that is down.
    fn rest(&self, backoff: Duration) {
        let (lock, signal) = &self.wake;
        let closing = || self.stop.load(Ordering::SeqCst);
        let floor = if backoff.is_zero() {
            WAKE_GAP
        } else {
            FLUSH_INTERVAL + backoff
        };
        let woken = lock.lock().unwrap_or_else(|p| p.into_inner());
        let (woken, _) = signal
            .wait_timeout_while(woken, floor, |_| !closing())
            .unwrap_or_else(|p| p.into_inner());
        let rest = (FLUSH_INTERVAL + backoff).saturating_sub(floor);
        let (mut woken, _) = signal
            .wait_timeout_while(woken, rest, |woken| !*woken && !closing())
            .unwrap_or_else(|p| p.into_inner());
        *woken = false;
    }

    /// Wake the reporter now.
    fn wake(&self) {
        let (lock, signal) = &self.wake;
        *lock.lock().unwrap_or_else(|p| p.into_inner()) = true;
        signal.notify_one();
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base.trim_end_matches('/'), path)
    }

    fn post_json(
        &self,
        agent: &ureq::Agent,
        path: &str,
        body: &Value,
    ) -> Result<(u16, Value), String> {
        let mut req = agent.post(&self.url(path));
        if let Some(t) = &self.token {
            req = req.header("authorization", &format!("Bearer {t}"));
        }
        let lease = run_of(path, body).and_then(|run| {
            self.leases
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&run)
                .copied()
        });
        if let Some(lease) = lease {
            req = req.header("x-cereyan-lease", &lease.to_string());
        }
        let mut resp = req.send_json(body).map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let value: Value = resp.body_mut().read_json::<Value>().unwrap_or(Value::Null);
        Ok((status, value))
    }

    fn get_json(&self, path: &str) -> Result<(u16, Value), String> {
        let mut req = self.agent.get(&self.url(path));
        if let Some(t) = &self.token {
            req = req.header("authorization", &format!("Bearer {t}"));
        }
        let mut resp = req.call().map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let value: Value = resp.body_mut().read_json::<Value>().unwrap_or(Value::Null);
        Ok((status, value))
    }

    /// POST with reconnection backoff for the server-restart case.
    fn post_retry(
        &self,
        path: &str,
        body: &Value,
        max_wait: Duration,
    ) -> Result<(u16, Value), String> {
        let start = Instant::now();
        let mut delay = Duration::from_millis(200);
        loop {
            match self.post_json(&self.agent, path, body) {
                Ok(ok) => return Ok(ok),
                Err(e) => {
                    if self.stop.load(Ordering::SeqCst) || start.elapsed() > max_wait {
                        return Err(e);
                    }
                    self.log_failure(&e);
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(Duration::from_secs(5));
                }
            }
        }
    }

    fn log_failure(&self, e: &str) {
        let mut last = self
            .last_failure_log
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if last
            .map(|t| t.elapsed() > Duration::from_secs(10))
            .unwrap_or(true)
        {
            eprintln!("cereyan engine: server unreachable ({e}); retrying");
            *last = Some(Instant::now());
        }
    }

    /// Whether another thread is confirming events of the run, which keeps
    /// other reports of it waiting.
    fn is_confirming(&self, run_id: i64) -> bool {
        let runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
        runs.get(&run_id).is_some_and(|buf| {
            matches!(
                buf.sending.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            )
        })
    }

    /// Send what is buffered and say whether the event `seq` is in the store.
    /// Waits through outages, as `flush_run` does.
    fn confirm(&self, run_id: i64, seq: i64) -> Result<(), String> {
        while self.flush_chunk(run_id, true, true)?.0 {}
        let runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
        match runs.get(&run_id) {
            Some(buf) if buf.refused.contains(&seq) => Err("the store refused it".into()),
            Some(buf) if buf.acked >= seq => Ok(()),
            _ => Err("the server no longer takes reports of this run from this engine".into()),
        }
    }

    /// Send everything buffered for one run, in bounded chunks. Returns the
    /// server's cancel flag.
    fn flush_run(&self, run_id: i64, block: bool) -> Result<bool, String> {
        let mut cancel = false;
        loop {
            let (more, c) = self.flush_chunk(run_id, block, false)?;
            cancel |= c;
            if !more {
                return Ok(cancel);
            }
        }
    }

    /// Send one chunk, `alone` when no other report of the run may overlap it.
    /// Returns (more pending, cancel flag).
    fn flush_chunk(&self, run_id: i64, block: bool, alone: bool) -> Result<(bool, bool), String> {
        let sending = {
            let runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
            match runs.get(&run_id) {
                Some(buf) => buf.sending.clone(),
                None => return Ok((false, false)),
            }
        };
        let (_alone, _shared);
        if alone {
            _alone = sending.write().unwrap_or_else(|p| p.into_inner());
        } else {
            _shared = sending.read().unwrap_or_else(|p| p.into_inner());
        }
        let events = {
            let mut runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
            let Some(buf) = runs.get_mut(&run_id) else {
                return Ok((false, false));
            };
            buf.seal_logs();
            if buf.pending.is_empty() {
                return Ok((false, buf.cancel));
            }
            buf.next_chunk()
        };
        let body = json!({"engine_id": self.engine_id, "run_id": run_id, "events": events});
        let result = if block {
            self.post_retry("/api/engine/report", &body, MAX_RETRY)
        } else {
            self.post_json(&self.agent, "/api/engine/report", &body)
        };
        match result {
            Ok((status, value)) if status < 300 => {
                let last_seq = value.get("last_seq").and_then(|v| v.as_i64()).unwrap_or(0);
                let cancel = value
                    .get("cancel")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let mut runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
                let mut more = false;
                if let Some(buf) = runs.get_mut(&run_id) {
                    // Anything the server did not acknowledge stays for retry.
                    buf.pending.retain(|e| e.seq() > last_seq);
                    buf.acked = buf.acked.max(last_seq);
                    if let Some(refused) = value.get("rejected").and_then(Value::as_array) {
                        buf.refused.extend(refused.iter().filter_map(Value::as_i64));
                    }
                    buf.last_contact = Some(Instant::now());
                    buf.cancel = buf.cancel || cancel;
                    more = !buf.pending.is_empty() || !buf.logs.is_empty();
                }
                Ok((more, cancel))
            }
            Ok((404, _)) => {
                // Run is gone (deleted): drop its buffer.
                let mut runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(buf) = runs.get_mut(&run_id) {
                    buf.pending.clear();
                    buf.logs.clear();
                    buf.cancel = true;
                }
                Ok((false, true))
            }
            Ok((413, _)) => {
                // Still too large: shed the oldest log lines and report it.
                let mut runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(buf) = runs.get_mut(&run_id) {
                    if let Some(ReportEvent::Logs { logs, .. }) = buf.pending.first_mut() {
                        let keep = logs.len() / 2;
                        buf.dropped_logs += logs.len() - keep;
                        logs.truncate(keep);
                    }
                }
                Err("report rejected as too large; dropped oldest log lines".into())
            }
            Ok((status, value)) if is_stale_lease(status, &value) => {
                // Another engine holds the run now: what this one buffered is
                // not the run's history. Drop it and stop the run here.
                let mut runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(buf) = runs.get_mut(&run_id) {
                    buf.pending.clear();
                    buf.cancel = true;
                }
                Ok((false, true))
            }
            Ok((status, value)) => Err(format!("report rejected with {status}: {value}")),
            Err(e) => Err(e),
        }
    }

    /// Ask the server whether to go on with the run. With `wait`, it holds the
    /// answer until the run must stop or the time is up.
    fn standing(&self, run_id: i64, wait: Duration) -> Result<Standing, String> {
        let body = json!({
            "engine_id": self.engine_id, "run_id": run_id, "wait_ms": wait.as_millis() as u64,
        });
        let agent = if wait.is_zero() {
            &self.agent
        } else {
            &self.long_agent
        };
        let (status, value) = self.post_json(agent, "/api/engine/heartbeat", &body)?;
        if is_stale_lease(status, &value) {
            // The run was handed to another engine: stop it here.
            return Ok(Standing {
                cancel: true,
                ended: false,
            });
        }
        if status >= 300 {
            return Err(format!("heartbeat status {status}"));
        }
        let flag = |name| value.get(name).and_then(Value::as_bool);
        Ok(Standing {
            cancel: flag("cancel") == Some(true),
            // The run was ended on the server, or deleted. Executing it further
            // would run a body the server calls over, so it is stopped like a
            // cancel, unless its end came from here.
            ended: flag("active") == Some(false),
        })
    }

    fn heartbeat(&self, run_id: i64) -> Result<bool, String> {
        let answer = self.standing(run_id, Duration::ZERO)?;
        let mut runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
        let Some(buf) = runs.get_mut(&run_id) else {
            return Ok(answer.cancel || answer.ended);
        };
        buf.last_contact = Some(Instant::now());
        buf.heed(&answer);
        Ok(buf.cancel)
    }

    /// Note that this engine is reporting the run's end, or that the server
    /// would not have it.
    fn set_over(&self, run_id: i64, over: bool) {
        let mut runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(buf) = runs.get_mut(&run_id) {
            buf.over = over;
        }
    }

    fn set_watch(&self, run_id: Option<i64>) {
        let (lock, signal) = &self.watch;
        let mut watch = lock.lock().unwrap_or_else(|p| p.into_inner());
        watch.turn += 1;
        watch.run_id = run_id;
        signal.notify_all();
    }

    /// Wait up to `time` and say whether `turn` is still the current one.
    fn still_watching(&self, turn: u64, time: Duration) -> bool {
        let (lock, signal) = &self.watch;
        let watch = lock.lock().unwrap_or_else(|p| p.into_inner());
        let (watch, _) = signal
            .wait_timeout_while(watch, time, |w| w.turn == turn)
            .unwrap_or_else(|p| p.into_inner());
        watch.turn == turn
    }

    /// Wait for a run to watch; None once the client is closed.
    fn next_watch(&self) -> Option<(u64, i64)> {
        let (lock, signal) = &self.watch;
        let mut watch = lock.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if self.stop.load(Ordering::SeqCst) {
                return None;
            }
            if let Some(run_id) = watch.run_id {
                return Some((watch.turn, run_id));
            }
            watch = signal.wait(watch).unwrap_or_else(|p| p.into_inner());
        }
    }
}

impl RunBuffer {
    fn heed(&mut self, answer: &Standing) {
        self.cancel |= answer.cancel || (answer.ended && !self.over);
    }
}

/// Keeps one request about the running run open at the server, which answers it
/// the moment the run must stop. Without it a run that reports nothing hears of
/// a cancel at its next heartbeat. The heartbeats go on beside it: they are what
/// says the engine is alive, and they still carry a cancel if this cannot.
fn cancel_waiter(inner: Arc<Inner>) {
    while let Some((turn, run_id)) = inner.next_watch() {
        let mut backoff = WATCH_GAP;
        let mut pause = WATCH_AFTER;
        while inner.still_watching(turn, pause) {
            let asked = Instant::now();
            pause = match inner.standing(run_id, CANCEL_WAIT) {
                Ok(answer) => {
                    if !inner.still_watching(turn, Duration::ZERO) {
                        break;
                    }
                    let mut runs = inner.runs.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(buf) = runs.get_mut(&run_id) {
                        buf.heed(&answer);
                    }
                    backoff = WATCH_GAP;
                    if answer.cancel || answer.ended {
                        // Nothing more to learn about this execution.
                        NOTHING_MORE
                    } else {
                        WATCH_GAP.saturating_sub(asked.elapsed())
                    }
                }
                // The reporter logs an unreachable server.
                Err(_) => {
                    let pause = backoff;
                    backoff = (backoff * 2).min(HEARTBEAT_INTERVAL);
                    pause
                }
            };
        }
    }
}

fn flusher(inner: Arc<Inner>) {
    let mut backoff = Duration::from_millis(0);
    while !inner.stop.load(Ordering::SeqCst) {
        inner.rest(backoff);
        let run_ids: Vec<i64> = inner
            .runs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .copied()
            .collect();
        let mut failed = false;
        for run_id in run_ids {
            // A flow thread waiting out an outage for this run must not keep
            // the reporter from the engine's other runs.
            if inner.is_confirming(run_id) {
                continue;
            }
            let (has_pending, needs_heartbeat) = {
                let mut runs = inner.runs.lock().unwrap_or_else(|p| p.into_inner());
                match runs.get_mut(&run_id) {
                    Some(buf) => {
                        buf.seal_logs();
                        (
                            !buf.pending.is_empty(),
                            buf.last_contact
                                .map(|t| t.elapsed() >= HEARTBEAT_INTERVAL)
                                .unwrap_or(true),
                        )
                    }
                    None => (false, false),
                }
            };
            if has_pending {
                if let Err(e) = inner.flush_run(run_id, false) {
                    inner.log_failure(&e);
                    failed = true;
                }
            } else if needs_heartbeat {
                if let Err(e) = inner.heartbeat(run_id) {
                    inner.log_failure(&e);
                    failed = true;
                }
            }
        }
        backoff = if failed {
            (backoff * 2 + Duration::from_millis(200)).min(Duration::from_secs(5))
        } else {
            Duration::ZERO
        };
    }
}

pub(crate) fn parse_state(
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

/// HTTP client for engine children: work requests, run transitions, batched
/// task reports and logs, heartbeats.
#[pyclass(frozen)]
pub struct Client {
    inner: Arc<Inner>,
    thread: Mutex<Option<JoinHandle<()>>>,
    /// Whether the thread that waits for cancels runs; the first run starts it.
    waiter: Mutex<bool>,
}

#[pymethods]
#[allow(clippy::too_many_arguments)]
impl Client {
    #[new]
    #[pyo3(signature = (base_url, engine_id, token=None))]
    fn new(base_url: String, engine_id: String, token: Option<String>) -> PyResult<Client> {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(30)))
            .tls_config(tls_config())
            .build()
            .into();
        let long_agent: ureq::Agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(LONG_POLL_TIMEOUT))
            .tls_config(tls_config())
            .build()
            .into();
        let inner = Arc::new(Inner {
            base: base_url,
            engine_id,
            token,
            agent,
            long_agent,
            runs: Mutex::new(HashMap::new()),
            leases: Mutex::new(HashMap::new()),
            stop: AtomicBool::new(false),
            last_failure_log: Mutex::new(None),
            wake: (Mutex::new(false), std::sync::Condvar::new()),
            watch: Default::default(),
        });
        let thread_inner = inner.clone();
        let handle = std::thread::Builder::new()
            .name("cereyan-reporter".into())
            .spawn(move || flusher(thread_inner))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(Client {
            inner,
            thread: Mutex::new(Some(handle)),
            waiter: Mutex::new(false),
        })
    }

    #[getter]
    fn base_url(&self) -> String {
        self.inner.base.clone()
    }

    /// GET a JSON endpoint; returns (status, json text).
    fn get(&self, py: Python<'_>, path: String) -> PyResult<(u16, String)> {
        let inner = self.inner.clone();
        py.detach(move || inner.get_json(&path))
            .map(|(s, v)| (s, v.to_string()))
            .map_err(PyRuntimeError::new_err)
    }

    /// POST JSON; returns (status, json text). No retry.
    fn post(&self, py: Python<'_>, path: String, body: String) -> PyResult<(u16, String)> {
        let inner = self.inner.clone();
        let value: Value =
            serde_json::from_str(&body).map_err(|e| PyValueError::new_err(e.to_string()))?;
        py.detach(move || inner.post_json(&inner.agent, &path, &value))
            .map(|(s, v)| (s, v.to_string()))
            .map_err(PyRuntimeError::new_err)
    }

    /// Long-poll for work. Returns the JSON response text; on prolonged
    /// server absence returns {"exit": true}.
    #[pyo3(signature = (pid, source_dir, module, isolated=false, wait_ms=30000, nice=0))]
    fn get_work(
        &self,
        py: Python<'_>,
        pid: u32,
        source_dir: String,
        module: String,
        isolated: bool,
        wait_ms: u64,
        nice: u8,
    ) -> PyResult<String> {
        let inner = self.inner.clone();
        py.detach(move || {
            let body = json!({
                "engine_id": inner.engine_id, "pid": pid, "source_dir": source_dir,
                "module": module, "isolated": isolated, "wait_ms": wait_ms, "nice": nice,
            });
            let start = Instant::now();
            let mut delay = Duration::from_millis(200);
            loop {
                match inner.post_json(&inner.long_agent, "/api/engine/work", &body) {
                    Ok((status, value)) if status < 300 => {
                        let run = &value["run"];
                        if let (Some(run_id), Some(lease)) =
                            (run["run_id"].as_i64(), run["lease"].as_i64())
                        {
                            if run["kind"].as_str().unwrap_or("run") == "run" {
                                inner
                                    .leases
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .insert(run_id, lease);
                            }
                        }
                        return Ok(value.to_string());
                    }
                    Ok((status, value)) => {
                        return Err(PyRuntimeError::new_err(format!(
                            "work request failed with {status}: {value}"
                        )))
                    }
                    Err(e) => {
                        if inner.stop.load(Ordering::SeqCst) || start.elapsed() > IDLE_RETRY {
                            return Ok(json!({"exit": true}).to_string());
                        }
                        inner.log_failure(&e);
                        std::thread::sleep(delay);
                        delay = (delay * 2).min(Duration::from_secs(5));
                    }
                }
            }
        })
    }

    /// Start buffering for a run, continuing from the sequence the store has
    /// already recorded. A report at or below that number is treated as a
    /// redelivery and skipped, so an engine that began at zero for a run
    /// someone else reported on would have its whole report discarded.
    #[pyo3(signature = (run_id, start_seq=0))]
    fn begin_run(&self, run_id: i64, start_seq: i64) {
        let mut runs = self.inner.runs.lock().unwrap_or_else(|p| p.into_inner());
        let buf = runs.entry(run_id).or_default();
        buf.next_seq = buf.next_seq.max(start_seq);
        buf.acked = buf.acked.max(start_seq);
    }

    /// Flush and forget a run's buffer.
    fn end_run(&self, py: Python<'_>, run_id: i64) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || {
            let _ = inner.flush_run(run_id, true);
            inner
                .runs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&run_id);
        });
        Ok(())
    }

    /// Propose a run state through the server. Flushes buffered events first.
    /// Returns (accepted, json) where json is the run on success or the
    /// rejection body (with `current`) on 409.
    #[pyo3(signature = (run_id, state_type, name=None, message=None, details=None, force=false))]
    fn transition_run(
        &self,
        py: Python<'_>,
        run_id: i64,
        state_type: &str,
        name: Option<&str>,
        message: Option<String>,
        details: Option<&str>,
        force: bool,
    ) -> PyResult<(bool, String)> {
        let state = parse_state(state_type, name, message, details)?;
        let inner = self.inner.clone();
        py.detach(move || {
            let _ = inner.flush_run(run_id, true);
            let body = json!({
                "type": state.state_type, "name": state.name, "message": state.message,
                "details": state.details, "force": force,
            });
            let ends = state.is_terminal() || state.state_type == StateType::Paused;
            // Before it is sent: the server may say the run is no longer active
            // before its answer to this is here.
            if ends {
                inner.set_over(run_id, true);
            }
            let answer =
                inner.post_retry(&format!("/api/runs/{run_id}/transition"), &body, MAX_RETRY);
            if ends && !matches!(&answer, Ok((status, _)) if *status < 300) {
                inner.set_over(run_id, false);
            }
            match answer {
                Ok((status, value)) if status < 300 => Ok((true, value.to_string())),
                Ok((409, value)) => Ok((false, value.to_string())),
                Ok((status, value)) => Err(PyRuntimeError::new_err(format!(
                    "transition failed with {status}: {value}"
                ))),
                Err(e) => Err(PyRuntimeError::new_err(e)),
            }
        })
    }

    #[pyo3(signature = (run_id, external_id, name, task_key, dynamic_key, parents=None, pass_=0, once=false))]
    #[allow(clippy::too_many_arguments)]
    fn task_run_created(
        &self,
        run_id: i64,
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
        let mut runs = self.inner.runs.lock().unwrap_or_else(|p| p.into_inner());
        let buf = runs.entry(run_id).or_default();
        buf.seal_logs();
        buf.next_seq += 1;
        buf.pending.push(ReportEvent::TaskRunCreated {
            seq: buf.next_seq,
            external_id: ext,
            name,
            task_key,
            dynamic_key,
            parents,
            pass: pass_,
            once,
        });
        let wake = buf.pending.len().is_multiple_of(FLUSH_EVENTS);
        drop(runs);
        if wake {
            self.inner.wake();
        }
        Ok(())
    }

    #[pyo3(signature = (run_id, external_id, state_type, name=None, message=None, details=None, force=false))]
    fn task_run_transition(
        &self,
        py: Python<'_>,
        run_id: i64,
        external_id: &str,
        state_type: &str,
        name: Option<&str>,
        message: Option<String>,
        details: Option<&str>,
        force: bool,
    ) -> PyResult<String> {
        let ext = Id::parse(external_id).ok_or_else(|| PyValueError::new_err("bad external id"))?;
        let state = parse_state(state_type, name, message, details)?;
        let text = serde_json::to_string(&state).unwrap_or_default();
        let mut runs = self.inner.runs.lock().unwrap_or_else(|p| p.into_inner());
        let buf = runs.entry(run_id).or_default();
        buf.seal_logs();
        buf.next_seq += 1;
        buf.pending.push(ReportEvent::TaskRunTransition {
            seq: buf.next_seq,
            external_id: ext,
            state,
            force,
        });
        let backlog = buf.pending.len();
        drop(runs);
        if backlog >= HIGH_WATER {
            // Send one batch from here. A failure is the reporter's to retry
            // and to log; the events stay buffered.
            let inner = self.inner.clone();
            py.detach(move || {
                let _ = inner.flush_chunk(run_id, false, false);
            });
        } else if backlog.is_multiple_of(FLUSH_EVENTS) {
            self.inner.wake();
        }
        Ok(text)
    }

    /// Buffer a custom event for the run and wake the reporter to send it: a
    /// rule may be waiting on it, and the flow may run for hours yet.
    /// `effect` is the journal entry of a flow body's emit, as JSON. With
    /// `wait`, send it from here and return once it is stored; raises
    /// RuntimeError when that could not be established.
    #[pyo3(signature = (run_id, name, payload="{}", task_run_external_id=None, effect=None, wait=false))]
    #[allow(clippy::too_many_arguments)]
    fn emit_event(
        &self,
        py: Python<'_>,
        run_id: i64,
        name: String,
        payload: &str,
        task_run_external_id: Option<&str>,
        effect: Option<&str>,
        wait: bool,
    ) -> PyResult<()> {
        let effect = crate::effect_mark(effect)?;
        let payload: Value = serde_json::from_str(payload)
            .map_err(|e| PyValueError::new_err(format!("payload is not JSON: {e}")))?;
        let ext = task_run_external_id.and_then(Id::parse);
        let mut runs = self.inner.runs.lock().unwrap_or_else(|p| p.into_inner());
        let buf = runs.entry(run_id).or_default();
        buf.seal_logs();
        buf.next_seq += 1;
        buf.pending.push(ReportEvent::Custom {
            seq: buf.next_seq,
            name,
            payload,
            task_run_external_id: ext,
            effect,
        });
        let seq = buf.next_seq;
        drop(runs);
        if wait {
            let inner = self.inner.clone();
            return py
                .detach(move || inner.confirm(run_id, seq))
                .map_err(PyRuntimeError::new_err);
        }
        self.inner.wake();
        Ok(())
    }

    /// Buffer an artifact (JSON data) for the run; returns its external id.
    #[pyo3(signature = (run_id, kind, data, key=None, task_run_external_id=None, external_id=None, effect=None))]
    #[allow(clippy::too_many_arguments)]
    fn artifact(
        &self,
        run_id: i64,
        kind: String,
        data: &str,
        key: Option<String>,
        task_run_external_id: Option<&str>,
        external_id: Option<&str>,
        effect: Option<&str>,
    ) -> PyResult<String> {
        let effect = crate::effect_mark(effect)?;
        let data: Value = serde_json::from_str(data)
            .map_err(|e| PyValueError::new_err(format!("data is not JSON: {e}")))?;
        let ext = external_id
            .and_then(Id::parse)
            .unwrap_or_else(cereyan_core::new_id);
        let task_ext = task_run_external_id.and_then(Id::parse);
        let mut runs = self.inner.runs.lock().unwrap_or_else(|p| p.into_inner());
        let buf = runs.entry(run_id).or_default();
        buf.seal_logs();
        buf.next_seq += 1;
        buf.pending.push(ReportEvent::Artifact {
            seq: buf.next_seq,
            external_id: ext,
            task_run_external_id: task_ext,
            artifact_kind: kind,
            key,
            data,
            effect,
        });
        Ok(ext.to_string())
    }

    /// Buffer one log record. Never blocks on the network.
    #[pyo3(signature = (run_id, task_run_external_id, level, logger, timestamp, message))]
    fn log(
        &self,
        run_id: i64,
        task_run_external_id: Option<&str>,
        level: i32,
        logger: String,
        timestamp: i64,
        message: String,
    ) {
        let ext = task_run_external_id.and_then(Id::parse);
        let mut runs = self.inner.runs.lock().unwrap_or_else(|p| p.into_inner());
        let buf = runs.entry(run_id).or_default();
        let buffered: usize = buf.logs.len() + buf.pending.len();
        if buffered >= MAX_BUFFERED_LOGS {
            buf.dropped_logs += 1;
            return;
        }
        buf.logs.push(NewLog {
            run_id,
            task_run_id: None,
            task_run_external_id: ext,
            level,
            logger,
            timestamp,
            message,
        });
    }

    /// Send everything buffered for a run now, waiting through outages.
    fn flush(&self, py: Python<'_>, run_id: i64) -> PyResult<bool> {
        let inner = self.inner.clone();
        py.detach(move || inner.flush_run(run_id, true))
            .map_err(PyRuntimeError::new_err)
    }

    /// Send everything buffered for a run now, waiting through outages, and
    /// raise RuntimeError unless the server has taken all of it. `flush` returns
    /// normally when the run is no longer this engine's and its buffer is dropped.
    fn confirm(&self, py: Python<'_>, run_id: i64) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || {
            let seq = {
                let mut runs = inner.runs.lock().unwrap_or_else(|p| p.into_inner());
                let buf = runs.entry(run_id).or_default();
                buf.seal_logs();
                buf.next_seq
            };
            inner.confirm(run_id, seq)
        })
        .map_err(PyRuntimeError::new_err)
    }

    /// Hear of a cancel of this run as soon as it is asked for, until
    /// `unwatch_run`. One run at a time.
    fn watch_run(&self, run_id: i64) -> PyResult<()> {
        let mut started = self.waiter.lock().unwrap_or_else(|p| p.into_inner());
        if !*started {
            // Not joined on close: it may be in a request the server is holding.
            let inner = self.inner.clone();
            std::thread::Builder::new()
                .name("cereyan-cancel".into())
                .spawn(move || cancel_waiter(inner))
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            *started = true;
        }
        self.inner.set_watch(Some(run_id));
        Ok(())
    }

    fn unwatch_run(&self) {
        self.inner.set_watch(None);
    }

    fn cancel_requested(&self, run_id: i64) -> bool {
        self.inner
            .runs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&run_id)
            .map(|b| b.cancel)
            .unwrap_or(false)
    }

    fn heartbeat(&self, py: Python<'_>, run_id: i64) -> PyResult<bool> {
        let inner = self.inner.clone();
        py.detach(move || inner.heartbeat(run_id))
            .map_err(PyRuntimeError::new_err)
    }

    fn dropped_logs(&self, run_id: i64) -> usize {
        self.inner
            .runs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&run_id)
            .map(|b| b.dropped_logs)
            .unwrap_or(0)
    }

    #[pyo3(signature = (source_dir, module, isolated, traceback, nice=0))]
    fn report_failed(
        &self,
        py: Python<'_>,
        source_dir: String,
        module: String,
        isolated: bool,
        traceback: String,
        nice: u8,
    ) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || {
            let body = json!({
                "engine_id": inner.engine_id, "source_dir": source_dir, "module": module,
                "isolated": isolated, "traceback": traceback, "nice": nice,
            });
            inner
                .post_retry("/api/engine/failed", &body, Duration::from_secs(30))
                .map(|_| ())
        })
        .map_err(PyRuntimeError::new_err)
    }

    fn close(&self, py: Python<'_>) {
        self.inner.stop.store(true, Ordering::SeqCst);
        self.inner.set_watch(None);
        self.inner.wake();
        let handle = self.thread.lock().unwrap_or_else(|p| p.into_inner()).take();
        py.detach(move || {
            if let Some(h) = handle {
                let _ = h.join();
            }
        });
    }
}
