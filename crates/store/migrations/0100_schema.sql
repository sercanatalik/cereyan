-- The cereyan 4 schema. Version 100: versions 1 to 26 are the 3.x line, which
-- this version does not open.

CREATE TABLE agent (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    external_id BLOB NOT NULL UNIQUE,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'ui',
    enabled INTEGER NOT NULL DEFAULT 1,
    definition TEXT NOT NULL,
    flow_id INTEGER REFERENCES flow(id) ON DELETE SET NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (project, name)
);
CREATE TABLE artifact (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL UNIQUE,
    run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
    task_run_id INTEGER,
    kind TEXT NOT NULL,
    key TEXT,
    data TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE backfill (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL UNIQUE,
    flow_id INTEGER NOT NULL REFERENCES flow(id) ON DELETE CASCADE,
    parameter TEXT NOT NULL,
    start_value TEXT NOT NULL,
    end_value TEXT NOT NULL,
    interval_secs REAL NOT NULL,
    concurrency INTEGER NOT NULL,
    total INTEGER NOT NULL,
    extra_parameters TEXT NOT NULL DEFAULT '{}',
    cancelled INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);
CREATE TABLE effect (
    run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
    pass INTEGER NOT NULL,
    slot TEXT NOT NULL,
    hash TEXT NOT NULL,
    ref TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, slot)
);
CREATE TABLE event (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL,
    kind TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    run_id INTEGER,
    flow_id INTEGER,
    payload TEXT NOT NULL DEFAULT '{}',
    resource_kind TEXT NOT NULL DEFAULT 'custom',
    resource_id TEXT NOT NULL DEFAULT '',
    resource_name TEXT NOT NULL DEFAULT '',
    related TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE expectation (
    id INTEGER PRIMARY KEY,
    rule_id INTEGER NOT NULL REFERENCES rule(id) ON DELETE CASCADE,
    key TEXT NOT NULL,
    run_id INTEGER,
    flow_id INTEGER,
    armed_at INTEGER NOT NULL,
    deadline INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'open'
);
CREATE TABLE flow (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL UNIQUE,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    module TEXT NOT NULL,
    source_dir TEXT NOT NULL,
    description TEXT,
    tags TEXT NOT NULL DEFAULT '[]',
    parameter_schema TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    error TEXT,
    options TEXT NOT NULL DEFAULT '{}',
    flow_group TEXT,
    UNIQUE (project, name)
);
CREATE TABLE kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE log (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
    task_run_id INTEGER,
    level INTEGER NOT NULL,
    logger TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    message TEXT NOT NULL
);
CREATE TABLE remembered_approval (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id INTEGER NOT NULL REFERENCES agent(id) ON DELETE CASCADE,
    tool TEXT NOT NULL,
    args_hash TEXT NOT NULL,
    args TEXT NOT NULL,
    first_run_id INTEGER,
    created_at INTEGER NOT NULL,
    UNIQUE (agent_id, tool, args_hash)
);
CREATE TABLE rule (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL UNIQUE,
    name TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    source TEXT NOT NULL DEFAULT 'ui',
    module TEXT,
    spec TEXT NOT NULL,
    fire_count INTEGER NOT NULL DEFAULT 0,
    last_fired INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE rule_firing (
    id INTEGER PRIMARY KEY,
    rule_id INTEGER NOT NULL REFERENCES rule(id) ON DELETE CASCADE,
    event_id INTEGER,
    run_id INTEGER,
    timestamp INTEGER NOT NULL,
    outcomes TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE run (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL UNIQUE,
    flow_id INTEGER NOT NULL REFERENCES flow(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    parameters TEXT NOT NULL DEFAULT '{}',
    tags TEXT NOT NULL DEFAULT '[]',
    state_type TEXT,
    state_name TEXT,
    state_message TEXT,
    state_details TEXT NOT NULL DEFAULT '{}',
    state_timestamp INTEGER,
    failure_count INTEGER NOT NULL DEFAULT 0,
    crash_count INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    start_time INTEGER,
    end_time INTEGER,
    total_run_time INTEGER,
    engine_pid INTEGER,
    engine_id TEXT,
    exit_code INTEGER,
    report_seq INTEGER NOT NULL DEFAULT 0,
    created_by TEXT NOT NULL DEFAULT 'script',
    schedule_id INTEGER,
    scheduled_time INTEGER,
    priority INTEGER NOT NULL DEFAULT 0,
    parent_run_id INTEGER,
    attempt INTEGER NOT NULL DEFAULT 0,
    backfill_id INTEGER,
    attributes TEXT NOT NULL DEFAULT '{}',
    unique_key TEXT,
    host TEXT,
    processor INTEGER,
    lease INTEGER NOT NULL DEFAULT 0,
    source_hash TEXT
);
CREATE TABLE run_message (
    run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
    topic TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
    consumed_at INTEGER
);
CREATE TABLE run_state (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
    type TEXT NOT NULL,
    name TEXT NOT NULL,
    message TEXT,
    details TEXT NOT NULL DEFAULT '{}',
    timestamp INTEGER NOT NULL
);
CREATE TABLE schedule (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL UNIQUE,
    flow_id INTEGER NOT NULL REFERENCES flow(id) ON DELETE CASCADE,
    spec TEXT NOT NULL,
    catchup TEXT NOT NULL DEFAULT 'skip',
    catchup_max INTEGER NOT NULL DEFAULT 100,
    active INTEGER NOT NULL DEFAULT 1,
    paused_reason TEXT,
    paused_until INTEGER,
    source TEXT NOT NULL DEFAULT 'ui',
    code_key TEXT,
    persist INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    catchup_window INTEGER,
    jitter INTEGER NOT NULL DEFAULT 0,
    start_deadline INTEGER
);
CREATE TABLE schedule_skip (
    schedule_id INTEGER NOT NULL REFERENCES schedule(id) ON DELETE CASCADE,
    fire_time   INTEGER NOT NULL,
    created_at  INTEGER NOT NULL,
    created_by  TEXT NOT NULL,
    PRIMARY KEY (schedule_id, fire_time)
) WITHOUT ROWID;
CREATE TABLE task_run (
    id INTEGER PRIMARY KEY,
    external_id BLOB NOT NULL UNIQUE,
    run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    task_key TEXT NOT NULL,
    dynamic_key TEXT NOT NULL,
    pass INTEGER NOT NULL DEFAULT 0,
    state_type TEXT,
    state_name TEXT,
    state_message TEXT,
    state_details TEXT NOT NULL DEFAULT '{}',
    state_timestamp INTEGER,
    failure_count INTEGER NOT NULL DEFAULT 0,
    crash_count INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    start_time INTEGER,
    end_time INTEGER,
    total_run_time INTEGER,
    parents TEXT NOT NULL DEFAULT '[]',
    result_ref TEXT,
    input_hash TEXT,
    UNIQUE (run_id, pass, dynamic_key)
);
CREATE TABLE task_run_once (
    task_run_id INTEGER PRIMARY KEY REFERENCES task_run(id) ON DELETE CASCADE
);
CREATE TABLE task_run_state (
    id INTEGER PRIMARY KEY,
    task_run_id INTEGER NOT NULL REFERENCES task_run(id) ON DELETE CASCADE,
    type TEXT NOT NULL,
    name TEXT NOT NULL,
    message TEXT,
    details TEXT NOT NULL DEFAULT '{}',
    timestamp INTEGER NOT NULL
);
CREATE TABLE task_state (
    run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
    scope TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, scope, key)
);
CREATE TABLE variable (
    name TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    tags TEXT NOT NULL DEFAULT '[]',
    secret INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE worker (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    version TEXT NOT NULL,
    cpus INTEGER NOT NULL,
    processors INTEGER NOT NULL,
    labels TEXT NOT NULL DEFAULT '{}',
    shared_paths TEXT NOT NULL DEFAULT '[]',
    meta TEXT NOT NULL DEFAULT '{}',
    -- online, draining, offline
    state TEXT NOT NULL DEFAULT 'online',
    registered_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL
);
CREATE TABLE worker_flow (
    worker_id INTEGER NOT NULL REFERENCES worker(id) ON DELETE CASCADE,
    flow_id INTEGER NOT NULL,
    module_hash TEXT NOT NULL,
    PRIMARY KEY (worker_id, flow_id)
);

CREATE INDEX artifact_by_key ON artifact (key, id);
CREATE UNIQUE INDEX artifact_key ON artifact (run_id, COALESCE(task_run_id, 0), key) WHERE key IS NOT NULL;
CREATE INDEX artifact_run ON artifact (run_id, id);
CREATE INDEX artifact_task ON artifact (task_run_id, id);
CREATE INDEX event_flow ON event (flow_id) WHERE flow_id IS NOT NULL;
CREATE INDEX event_kind ON event (kind, id);
CREATE INDEX event_resource ON event (resource_kind, resource_id, id);
CREATE INDEX event_run_id ON event (run_id, id) WHERE run_id IS NOT NULL;
CREATE INDEX event_time ON event (timestamp, id);
CREATE INDEX expectation_open ON expectation (status, deadline);
CREATE INDEX expectation_rule_key ON expectation (rule_id, key, status);
CREATE INDEX log_run ON log (run_id, id);
CREATE INDEX log_task_run ON log (task_run_id, id) WHERE task_run_id IS NOT NULL;
CREATE INDEX rule_firing_rule ON rule_firing (rule_id, id);
CREATE INDEX run_backfill ON run (backfill_id, id) WHERE backfill_id IS NOT NULL;
CREATE INDEX run_flow_id ON run (flow_id, id);
CREATE INDEX run_flow_start ON run (flow_id, start_time);
CREATE INDEX run_flow_state ON run (flow_id, state_type);
CREATE INDEX run_host_start ON run (host, start_time) WHERE host IS NOT NULL;
CREATE INDEX run_name ON run (name);
CREATE INDEX run_parent_run_id ON run (parent_run_id) WHERE parent_run_id IS NOT NULL;
CREATE UNIQUE INDEX run_schedule ON run (schedule_id, scheduled_time)
    WHERE schedule_id IS NOT NULL AND scheduled_time IS NOT NULL;
CREATE INDEX run_schedule_id ON run (schedule_id) WHERE schedule_id IS NOT NULL;
CREATE INDEX run_state_id ON run (state_type, id);
CREATE INDEX run_state_scheduled ON run (state_type, scheduled_time) WHERE state_type = 'Scheduled';
CREATE INDEX run_unique_key ON run (unique_key) WHERE unique_key IS NOT NULL;
CREATE INDEX run_message_run_topic ON run_message(run_id, topic, consumed_at);
CREATE INDEX run_state_run ON run_state (run_id, id);
CREATE INDEX schedule_flow ON schedule (flow_id);
CREATE INDEX task_run_run_state ON task_run (run_id, state_type);
CREATE INDEX task_run_state_id ON task_run (state_type, id);
CREATE INDEX task_run_state_task ON task_run_state (task_run_id, id);
CREATE INDEX task_run_checkpoint ON task_run (run_id) WHERE result_ref IS NOT NULL;

-- Task runs by state name, kept with the writes that change them so a server
-- start reads these rows instead of counting task_run. Creates and transitions
-- are applied by the writer; deletes arrive through cascades from several
-- places, so a trigger takes them.
CREATE TABLE task_run_total (
    state_name TEXT PRIMARY KEY,
    n INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TRIGGER task_run_total_delete AFTER DELETE ON task_run
BEGIN
    UPDATE task_run_total SET n = n - 1 WHERE state_name = COALESCE(OLD.state_name, 'Pending');
END;
