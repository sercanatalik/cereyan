//! The cereyan server: axum API, SSE stream, in-memory working set, engine
//! supervisor, custom route bridge, and embedded UI, all on one tokio runtime
//! running on a dedicated thread.

pub mod api;
pub mod auth;
mod base_path;
pub mod compare;
mod custom;
mod dispatch;
mod events;
pub mod fingerprint;
mod guard;
pub mod health;
mod index;
pub mod mcp;
pub mod metrics;
pub mod process;
mod retention;
pub mod rules;
mod scheduler;
mod state;
mod stream;
pub mod supervisor;
pub mod timer;
mod ui;
mod validate;
mod waits;

pub use auth::{AuthenticatedUser, Authenticator};
pub use custom::{check_conflicts, DispatchRequest, DispatchResponse, RouteDispatcher, RouteSpec};
pub use rules::RuleDispatcher;
pub use state::AppState;
pub use ui::asset as ui_asset;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cereyan_store::Store;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServeConfig {
    pub home: PathBuf,
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default)]
    pub served_dir: Option<PathBuf>,
    /// Python interpreter used for engine children.
    #[serde(default = "default_python")]
    pub python: String,
    #[serde(default = "default_max_engines")]
    pub max_engines: usize,
    #[serde(default = "default_engine_max_runs")]
    pub engine_max_runs: u32,
    /// Engine processes kept warm; `None` for the default, one per module
    /// (`module_count`), at most twice the CPU count.
    #[serde(default)]
    pub warm_engines: Option<usize>,
    /// Distinct modules among the served flows that keep an engine (not
    /// isolated): each needs its own engine, so more of them than `max_engines`
    /// is warned about at startup. 0 when unknown.
    #[serde(default)]
    pub module_count: usize,
    /// Served flows that hold an engine without a processor
    /// (`holds_processor=False`, not isolated): each adds a warm engine to the
    /// default, so its run does not take the engine the others need.
    #[serde(default)]
    pub unheld_flows: usize,
    /// What a warm engine serves: one module (the default) or every module of
    /// its source directory (`[server] engine_scope = "project"`).
    #[serde(default)]
    pub engine_scope: EngineScope,
    #[serde(default = "default_grace")]
    pub cancel_grace_secs: u64,
    #[serde(default = "default_heartbeat")]
    pub heartbeat_secs: u64,
    #[serde(default)]
    pub custom_routes: Vec<RouteSpec>,
    /// Flow ids registered from code by this server process.
    #[serde(default)]
    pub live_flows: Vec<i64>,
    #[serde(default)]
    pub version: String,
    /// Resource totals from cereyan.toml `[resources]`.
    #[serde(default)]
    pub resources: std::collections::HashMap<String, f64>,
    /// Default crash retry limit (flow decorators override it).
    #[serde(default = "default_crash_retries")]
    pub crash_retries_default: i64,
    /// Testing aid: rerun crashed runs after 200 ms instead of 5 to 15 s.
    #[serde(default)]
    pub fast_crash_rerun: bool,
    /// `[email]` from cereyan.toml.
    #[serde(default)]
    pub email: Option<EmailConfig>,
    /// Days to keep logs and events (default 30).
    #[serde(default = "default_retain_days")]
    pub retain_days: i64,
    /// Days to keep terminal runs; 0 keeps them forever.
    #[serde(default)]
    pub retain_runs_days: i64,
    /// Days to keep Failed and Crashed runs; 0 means `retain_runs_days`.
    #[serde(default)]
    pub retain_failed_runs_days: i64,
    /// Runs per flow that retention never deletes (default 10).
    #[serde(default = "default_keep_last_runs")]
    pub keep_last_runs_per_flow: i64,
    /// Hours between scheduled backups; 0 is off.
    #[serde(default)]
    pub backup_every: i64,
    /// Scheduled copies to keep (default 7).
    #[serde(default = "default_backup_keep")]
    pub backup_keep: i64,
    /// Days to keep task checkpoints after a run ends (default 7); 0 keeps them.
    #[serde(default = "default_retain_checkpoints")]
    pub retain_checkpoints_days: i64,
    /// Default catch-up policy name reported in settings.
    #[serde(default = "default_catchup")]
    pub catchup_default: String,
    /// `[ui] title` from cereyan.toml as written; see `ui::normalize_title`.
    #[serde(default)]
    pub title: Option<String>,
    /// Where each resolved setting came from, keyed `table.key`.
    #[serde(default)]
    pub sources: std::collections::HashMap<String, SettingSource>,
    #[serde(default)]
    pub python_version: Option<String>,
    /// Operating system and machine, e.g. `linux x86_64`.
    #[serde(default)]
    pub platform: Option<String>,
    /// Whether `cereyan serve` was set to open a browser.
    #[serde(default)]
    pub open_browser: Option<bool>,
    /// API token; when set every `/api/*` route except health requires it.
    #[serde(default)]
    pub token: Option<String>,
    /// Unix socket path served next to the TCP listener (Unix only).
    #[serde(default)]
    pub socket: Option<PathBuf>,
    /// URL path the TCP listener serves every route under: `""` for the root,
    /// otherwise `/segment[/segment…]` with no trailing slash. The Unix socket
    /// always serves at the root.
    #[serde(default)]
    pub base_path: String,
    /// Testing aid: run the retention pass every few seconds instead of hourly.
    #[serde(default)]
    pub retention_interval_secs: Option<u64>,
    /// Cookie the authenticator reads the credential from when there is no
    /// bearer header.
    #[serde(default)]
    pub auth_cookie: Option<String>,
    /// `api` checks `/api/*` and `/mcp`; `all` checks every path except
    /// `/api/health` and needs an authenticator.
    #[serde(default = "default_auth_scope")]
    pub auth_scope: String,
    /// Where a user who is not signed in goes to sign in; reported on 401s.
    #[serde(default)]
    pub login_url: Option<String>,
    /// Host names the TCP listener answers to and accepts browser pages from,
    /// beside IP addresses, `localhost`, and `host`.
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    /// Serve unauthenticated beyond loopback instead of generating a token.
    #[serde(default)]
    pub allow_unauthenticated: bool,
    /// Set by the server when it generated `token` at start: the file that
    /// holds it, `<home>/token`. Never set from configuration.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    /// Hide and refuse every MCP tool that changes state.
    #[serde(default)]
    pub mcp_read_only: bool,
    /// Serve `/api/metrics` without a credential, as `/api/health`.
    #[serde(default)]
    pub metrics_public: bool,
    /// The address people reach the UI at, for `{{ run.url }}` in rule templates.
    #[serde(default)]
    pub public_url: Option<String>,
    /// `[agents]` in cereyan.toml: what a UI-defined agent may start or reach.
    #[serde(default)]
    pub agents: api::agents::AgentsConfig,
    /// What agents may be given on this host, computed by Python: the whole
    /// catalogue, or `{"pending": true}` when it follows through
    /// `Server::set_agent_catalogue` a moment after start.
    #[serde(default)]
    pub agent_catalogue: serde_json::Value,
    /// What this host can run beyond flows, such as the Pydantic AI version.
    #[serde(default)]
    pub features: serde_json::Map<String, serde_json::Value>,
}

fn default_auth_scope() -> String {
    "api".into()
}

/// Where a setting's value came from.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettingSource {
    /// `flag`, `env`, `app`, `toml`, `settings`, or `default`.
    pub source: String,
    /// The flag, variable, `app.serve()` argument, or table and key.
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct EmailConfig {
    pub host: String,
    #[serde(default = "default_smtp_port")]
    pub port: u16,
    /// `none`, `starttls`, or `tls`.
    #[serde(default = "default_tls")]
    pub tls: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    pub from: String,
}

fn default_smtp_port() -> u16 {
    587
}
fn default_tls() -> String {
    "starttls".into()
}
fn default_retain_days() -> i64 {
    30
}
fn default_keep_last_runs() -> i64 {
    10
}
fn default_backup_keep() -> i64 {
    7
}
fn default_retain_checkpoints() -> i64 {
    7
}
fn default_catchup() -> String {
    "skip".into()
}

fn default_crash_retries() -> i64 {
    5
}

fn default_host() -> String {
    "127.0.0.1".into()
}
fn default_port() -> u16 {
    4200
}
fn default_python() -> String {
    "python3".into()
}
/// What a warm engine serves: `project`, the default, keys engines by source
/// directory, so one engine runs flows of every module there; `module` keys
/// them by module, for modules that must not share an interpreter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EngineScope {
    Module,
    #[default]
    Project,
}

fn default_max_engines() -> usize {
    1
}
fn default_engine_max_runs() -> u32 {
    100
}
fn default_grace() -> u64 {
    10
}
fn default_heartbeat() -> u64 {
    5
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("{0}")]
    Config(String),
    #[error("bind {addr}: {source}")]
    Bind {
        addr: String,
        source: std::io::Error,
    },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Store(#[from] cereyan_store::StoreError),
}

/// A running server. Dropping it does not stop it; call `stop`.
/// The TCP listener with Nagle's algorithm off on every accepted connection.
fn nodelay(
    listener: tokio::net::TcpListener,
) -> impl axum::serve::Listener<Io = tokio::net::TcpStream, Addr = SocketAddr> {
    use axum::serve::ListenerExt;
    listener.tap_io(|stream| {
        let _ = stream.set_nodelay(true);
    })
}

pub struct Server {
    addr: SocketAddr,
    state: Arc<AppState>,
    shutdown: watch::Sender<bool>,
    done: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
    finished: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl Server {
    /// Set what agents may be given on this host, for a server started with
    /// its catalogue marked pending. The first call wins.
    pub fn set_agent_catalogue(&self, catalogue: serde_json::Value) {
        let _ = self.state.agent_catalogue.set(catalogue);
    }

    /// Bind, reconcile, and start serving on a dedicated runtime thread.
    pub fn start(
        config: ServeConfig,
        store: Arc<Store>,
        dispatcher: Option<Arc<dyn RouteDispatcher>>,
    ) -> Result<Server, ServerError> {
        Server::start_with(config, store, dispatcher, None, None)
    }

    /// `authenticator` is set only when auth is enabled; with it and no
    /// configured token, engines get a token generated for this start.
    pub fn start_with(
        mut config: ServeConfig,
        store: Arc<Store>,
        dispatcher: Option<Arc<dyn RouteDispatcher>>,
        rule_dispatcher: Option<Arc<dyn RuleDispatcher>>,
        authenticator: Option<Arc<dyn Authenticator>>,
    ) -> Result<Server, ServerError> {
        custom::check_conflicts(&config.custom_routes)?;
        base_path::check(&config.base_path)?;
        auth::check(&config, authenticator.is_some())?;
        guard::check_config(&config)?;
        if authenticator.is_some() && config.token.is_none() {
            config.token = Some(auth::generate_token());
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            // At least four; more on a machine that has them. Engines, workers,
            // the UI and every open stream share these threads.
            .worker_threads(
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(4)
                    .clamp(4, 16),
            )
            .thread_name("cereyan-server")
            .enable_all()
            .build()?;
        let addr_text = format!("{}:{}", config.host, config.port);
        let listener = runtime.block_on(async {
            tokio::net::TcpListener::bind(&addr_text)
                .await
                .map_err(|e| ServerError::Bind {
                    addr: addr_text.clone(),
                    source: e,
                })
        })?;
        let addr = listener.local_addr()?;
        // Beyond loopback the port is reachable from the network, so a server
        // with nothing configured authenticates with a token it generates
        // unless the operator said otherwise. An enabled authenticator has
        // already set `token` above, so `token.is_none()` covers both.
        if !addr.ip().is_loopback() {
            if config.token.is_none() && !config.allow_unauthenticated {
                let (token, created) = auth::load_or_create_token_file(&config.home)?;
                let path = auth::token_file_path(&config.home);
                config.token = Some(token);
                config.sources.insert(
                    "server.token".into(),
                    SettingSource {
                        source: "generated".into(),
                        name: Some(path.display().to_string()),
                    },
                );
                eprintln!(
                    "cereyan: listening on {addr} beyond loopback with {} API token in {}; processes on this machine read it, other clients set CEREYAN_TOKEN (or start with --allow-unauthenticated)",
                    if created { "a newly generated" } else { "the generated" },
                    path.display()
                );
                config.token_file = Some(path);
            } else if config.token.is_none() {
                eprintln!(
                    "warning: cereyan is listening on {addr}; the API is unauthenticated and reachable from the network"
                );
            } else if config.allow_unauthenticated {
                eprintln!(
                    "note: allow_unauthenticated has no effect: a token is required on {addr}"
                );
            }
        }
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = Arc::new(AppState::new(
            config,
            store,
            dispatcher,
            authenticator,
            addr,
            shutdown_rx.clone(),
        )?);
        state.set_self();
        *state
            .rule_dispatcher
            .write()
            .unwrap_or_else(|e| e.into_inner()) = rule_dispatcher;
        rules::load(&state);
        api::agents::register_all(&state);
        for (key, slot) in [
            ("retain_days", &state.retain_days),
            ("retain_runs_days", &state.retain_runs_days),
            ("retain_failed_runs_days", &state.retain_failed_runs_days),
            ("keep_last_runs_per_flow", &state.keep_last_runs_per_flow),
            ("backup_every", &state.backup_every),
            ("backup_keep", &state.backup_keep),
            ("retain_checkpoints_days", &state.retain_checkpoints_days),
        ] {
            if let Ok(Some(v)) = state.store.kv_get(&format!("settings.{key}")) {
                if let Ok(d) = v.parse::<i64>() {
                    slot.store(d, std::sync::atomic::Ordering::Relaxed);
                    state.mark_edited(&format!("defaults.{key}"));
                }
            }
        }
        if let Ok(Some(v)) = state.store.kv_get("settings.crash_retries") {
            if let Ok(c) = v.parse::<i64>() {
                state
                    .crash_retries_default
                    .store(c, std::sync::atomic::Ordering::Relaxed);
                state.mark_edited("defaults.crash_retries");
            }
        }
        // A count set on the Queue page, for a server with no cereyan.toml to
        // hold it; a flag or a [server] value still wins.
        let engines_default = state
            .sources
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get("server.max_engines")
            .is_none_or(|s| s.source == "default");
        if engines_default {
            if let Ok(Some(v)) = state.store.kv_get("settings.max_engines") {
                if let Ok(n) = v.parse::<usize>() {
                    state.supervisor.set_max_engines(n);
                    state.mark_edited("server.max_engines");
                }
            }
        }
        // The same for warm engines, after the processors they may not go below.
        let warm_default = state
            .sources
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get("server.warm_engines")
            .is_none_or(|s| s.source == "default");
        if warm_default {
            if let Ok(Some(v)) = state.store.kv_get("settings.warm_engines") {
                if let Ok(n) = v.parse::<usize>() {
                    state.supervisor.set_warm_engines(n);
                    state.mark_edited("server.warm_engines");
                }
            }
        }
        // Workers reconnect on their next heartbeat; until then they are offline.
        // A drained worker stays drained.
        if let Ok(workers) = state.store.list_workers() {
            for w in workers.iter().filter(|w| w.state == "online") {
                let _ = state.store.set_worker_state(w.id, "offline");
            }
        }
        if let Ok(Some(saved)) = state.store.kv_get("settings.resources") {
            if let Ok(map) = serde_json::from_str::<std::collections::HashMap<String, f64>>(&saved)
            {
                state.supervisor.set_totals(&map);
                for name in map.keys() {
                    state.mark_edited(&format!("resources.{name}"));
                }
            }
        }
        state.reconcile()?;
        // Code-declared schedules of live flows.
        if let Ok(flows) = state.store.list_flows(None) {
            for flow in flows.iter().filter(|f| state.is_live(f.id)) {
                let options = cereyan_core::FlowOptions::from_map(&flow.options);
                match scheduler::sync_code_schedules(&state, flow, &options.schedules) {
                    // Runs materialized under a spec the code no longer
                    // declares: dropped, so look-ahead starts from now.
                    Ok(changed) => {
                        for id in changed {
                            scheduler::drop_unstarted(&state, id);
                        }
                    }
                    Err(e) => {
                        let _ = state
                            .store
                            .set_flow_error(flow.id, Some(format!("schedule: {e}")));
                    }
                }
            }
        }
        scheduler::start(&state);
        rules::start(&state);
        events::emit_registered_flows(&state);
        state.write_discovery_file()?;

        let router = api::router(state.clone());
        // TCP serves under the base path; the socket below always serves at the root.
        let tcp = base_path::service(router.clone(), &state.config.base_path);
        // Optional Unix socket: same routes, trusted by file mode (no token).
        let socket_listener = match state.config.socket.clone() {
            Some(path) => Some(runtime.block_on(bind_unix_socket(&path))?),
            None => None,
        };
        if let Some(path) = &state.config.socket {
            eprintln!(
                "cereyan: also listening on unix socket {} (clients there are trusted by file permission)",
                path.display()
            );
        }
        let finished = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let finished_inner = finished.clone();
        let state_inner = state.clone();
        let handle = std::thread::Builder::new()
            .name("cereyan-runtime".into())
            .spawn(move || {
                runtime.block_on(async move {
                    let monitor = tokio::spawn(supervisor::monitor_loop(
                        state_inner.clone(),
                        shutdown_rx.clone(),
                    ));
                    let sched = tokio::spawn(scheduler::run_loop(
                        state_inner.clone(),
                        shutdown_rx.clone(),
                    ));
                    let retention = tokio::spawn(retention::run_loop(
                        state_inner.clone(),
                        shutdown_rx.clone(),
                    ));
                    let _sampler = tokio::spawn(metrics::sample_loop(
                        state_inner.clone(),
                        shutdown_rx.clone(),
                    ));
                    let _health =
                        tokio::spawn(health::sweep_loop(state_inner.clone(), shutdown_rx.clone()));
                    let mut rx = shutdown_rx.clone();
                    // Unix only: `bind_unix_socket` refuses on other platforms, so
                    // `socket_listener` is always None there and this serve path would
                    // not typecheck against its `()` placeholder listener.
                    #[cfg(unix)]
                    let socket_task = socket_listener.map(|unix| {
                        let trusted = router
                            .clone()
                            .layer(axum::Extension(auth::TrustedTransport));
                        let mut rx = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let serve =
                                axum::serve(unix, trusted).with_graceful_shutdown(async move {
                                    let _ = rx.wait_for(|v| *v).await;
                                });
                            if let Err(e) = serve.await {
                                eprintln!("cereyan socket server error: {e}");
                            }
                        })
                    });
                    #[cfg(not(unix))]
                    let socket_task: Option<tokio::task::JoinHandle<()>> = {
                        let _ = &socket_listener;
                        None
                    };
                    let tcp = axum::ServiceExt::<axum::extract::Request>::into_make_service(tcp);
                    // Requests and replies here are small and come in pairs. With
                    // Nagle's algorithm on, a reply written in two pieces waits for
                    // the peer's delayed acknowledgement: tens of milliseconds on
                    // an engine's transition, and so between two short runs.
                    let serve =
                        axum::serve(nodelay(listener), tcp).with_graceful_shutdown(async move {
                            let _ = rx.wait_for(|v| *v).await;
                        });
                    if let Err(e) = serve.await {
                        eprintln!("cereyan server error: {e}");
                    }
                    if let Some(task) = socket_task {
                        let _ = task.await;
                    }
                    monitor.abort();
                    sched.abort();
                    retention.abort();
                    state_inner.shutdown_cleanup();
                });
                // Drop the runtime with a bounded wait so a stuck task cannot
                // hang shutdown.
                runtime.shutdown_timeout(Duration::from_secs(2));
                let (lock, cv) = &*finished_inner;
                *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                cv.notify_all();
            })?;
        Ok(Server {
            addr,
            state,
            shutdown: shutdown_tx,
            done: std::sync::Mutex::new(Some(handle)),
            finished,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

/// Bind the Unix socket: replace a stale file nothing accepts on, refuse a
/// live one, and restrict the new file to the owner.
#[cfg(unix)]
async fn bind_unix_socket(path: &std::path::Path) -> Result<tokio::net::UnixListener, ServerError> {
    if path.exists() {
        match tokio::net::UnixStream::connect(path).await {
            Ok(_) => {
                return Err(ServerError::Bind {
                    addr: path.display().to_string(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::AddrInUse,
                        "another server accepts connections on this socket",
                    ),
                });
            }
            Err(_) => {
                let _ = std::fs::remove_file(path);
            }
        }
    }
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let listener = tokio::net::UnixListener::bind(path).map_err(|e| ServerError::Bind {
        addr: path.display().to_string(),
        source: e,
    })?;
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    Ok(listener)
}

#[cfg(not(unix))]
async fn bind_unix_socket(path: &std::path::Path) -> Result<(), ServerError> {
    Err(ServerError::Bind {
        addr: path.display().to_string(),
        source: std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Unix sockets are not supported on this platform",
        ),
    })
}

impl Server {
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// The dialable URL including the base path; see `AppState::public_url`.
    pub fn url(&self) -> String {
        self.state.public_url()
    }

    pub fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    /// Request a graceful shutdown and wait for it to complete.
    pub fn stop(&self) {
        self.state.begin_shutdown();
        let _ = self.shutdown.send(true);
        if let Some(handle) = self.done.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
    }

    /// Wait up to `timeout` for the server to finish. Returns true once it has.
    pub fn wait(&self, timeout: Duration) -> bool {
        let (lock, cv) = &*self.finished;
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        if *guard {
            return true;
        }
        let (guard, _) = cv
            .wait_timeout(guard, timeout)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }
}
