//! Rule matching, guards, and sandboxed templating. No I/O: the server and
//! the offline path decide how to execute the rendered actions.

use std::collections::HashMap;

use cereyan_core::{
    check_event_name, check_state_name, Event, Flow, RuleAction, RuleMatch, RuleRow, RuleSpec, Run,
    StateName, StateType,
};
use minijinja::{Environment, UndefinedBehavior};
use serde_json::{json, Map, Value};

#[derive(Debug, thiserror::Error)]
pub enum RenderError {
    #[error("template error in {field}: {message}")]
    Template { field: String, message: String },
}

/// Does `pattern` (a name or a `prefix*`) match `name`?
pub fn name_matches(pattern: &str, name: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => pattern == name,
    }
}

/// Everything the matcher needs to know about the event's run, if any.
#[derive(Clone, Debug, Default)]
pub struct RunContext {
    pub run: Option<Run>,
    pub flow: Option<Flow>,
    /// The first run of the crash chain `run` continues, when it is a crash
    /// rerun. `once = per_run` counts the whole chain as one run.
    pub chain_root: Option<i64>,
    /// The run's `result` note, loaded for terminal `run.*` events only.
    pub result: Option<Value>,
}

impl RunContext {
    /// The run `once = per_run` keys on: the chain's first run, or the run.
    pub fn guard_run(&self) -> Option<i64> {
        self.run.as_ref().map(|r| self.chain_root.unwrap_or(r.id))
    }
}

fn payload_str(event: &Event, key: &str) -> Option<String> {
    event
        .payload
        .get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

/// Does the rule's match clause accept this event?
pub fn matches(m: &RuleMatch, event: &Event, ctx: &RunContext) -> bool {
    if !m.events.is_empty() && !m.events.iter().any(|p| name_matches(p, &event.name)) {
        return false;
    }
    let flow_name = ctx
        .flow
        .as_ref()
        .map(|f| f.name.as_str())
        .or_else(|| ctx.run.as_ref().map(|r| r.flow_name.as_str()))
        .or_else(|| {
            event
                .related
                .iter()
                .find(|r| r.kind == "flow")
                .map(|r| r.name.as_str())
        });
    if !m.flows.is_empty() {
        match flow_name {
            Some(name) if m.flows.iter().any(|f| f == name) => {}
            _ => return false,
        }
    }
    if let Some(project) = &m.project {
        let event_project = ctx
            .flow
            .as_ref()
            .map(|f| f.project.clone())
            .or_else(|| ctx.run.as_ref().map(|r| r.project.clone()))
            .or_else(|| {
                event
                    .payload
                    .get("project")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            });
        if event_project.as_deref() != Some(project.as_str()) {
            return false;
        }
    }
    if !m.tags.is_empty() {
        let tags: Vec<String> = ctx.run.as_ref().map(|r| r.tags.clone()).unwrap_or_else(|| {
            event
                .related
                .iter()
                .filter(|r| r.kind == "tag")
                .map(|r| r.name.clone())
                .collect()
        });
        if !m.tags.iter().any(|t| tags.contains(t)) {
            return false;
        }
    }
    if !m.states.is_empty() {
        // A value matches the state's type or its name. Naming a type therefore
        // also catches that type's sub-states — a run in Scheduled/Late is a
        // scheduled run — while naming the sub-state still narrows to it, since
        // no type and sub-state name collide.
        let (name, mut type_name) = match ctx.run.as_ref() {
            Some(r) => (
                Some(r.state.name.clone()),
                Some(r.state.state_type.as_str().to_string()),
            ),
            None => (
                payload_str(event, "state"),
                payload_str(event, "state_type"),
            ),
        };
        // Offline events carry the state name and no type; recover the type
        // from the name so those events match a rule naming a type too.
        if type_name.is_none() {
            type_name = name.as_deref().and_then(|n| {
                StateName::parse(n)
                    .map(|sub| sub.state_type())
                    .or_else(|| StateType::parse(n))
                    .map(|t| t.as_str().to_string())
            });
        }
        let matched = [name.as_deref(), type_name.as_deref()]
            .into_iter()
            .flatten()
            .any(|s| m.states.iter().any(|x| x.eq_ignore_ascii_case(s)));
        if !matched {
            return false;
        }
    }
    true
}

/// Guard state kept per rule between firings.
#[derive(Clone, Debug, Default)]
pub struct GuardState {
    pub last_fired: Option<i64>,
    /// Firing timestamps within the last minute (microseconds).
    pub recent: Vec<i64>,
    /// Runs this rule already fired for (once = per_run).
    pub fired_runs: Vec<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum GuardDecision {
    Fire,
    Skip(&'static str),
}

/// Apply the guards: enabled, once-per-run, cooldown, rate cap, self-trigger.
pub fn check_guards(
    rule: &RuleRow,
    event: &Event,
    ctx: &RunContext,
    state: &GuardState,
    now: i64,
) -> GuardDecision {
    if !rule.enabled {
        return GuardDecision::Skip("disabled");
    }
    if let Some(run) = &ctx.run {
        if !rule.spec.allow_self && run.created_by == format!("rule:{}", rule.id) {
            return GuardDecision::Skip("self-trigger");
        }
        if rule.spec.once == "per_run"
            && state.fired_runs.contains(&ctx.chain_root.unwrap_or(run.id))
        {
            return GuardDecision::Skip("once per run");
        }
    }
    if rule.spec.cooldown_seconds > 0.0 {
        if let Some(last) = state.last_fired {
            if (now - last) as f64 / 1e6 < rule.spec.cooldown_seconds {
                return GuardDecision::Skip("cooldown");
            }
        }
    }
    let minute_ago = now - 60_000_000;
    let recent = state.recent.iter().filter(|t| **t > minute_ago).count() as i64;
    if rule.spec.max_per_minute > 0 && recent >= rule.spec.max_per_minute {
        return GuardDecision::Skip("rate cap");
    }
    if rule.spec.after_consecutive > 0 {
        let streak = event
            .payload
            .get("failures_in_a_row")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if streak < rule.spec.after_consecutive {
            return GuardDecision::Skip("consecutive");
        }
    }
    GuardDecision::Fire
}

impl GuardState {
    pub fn record(&mut self, run_id: Option<i64>, now: i64) {
        self.last_fired = Some(now);
        self.recent.push(now);
        let minute_ago = now - 60_000_000;
        self.recent.retain(|t| *t > minute_ago);
        if let Some(r) = run_id {
            if !self.fired_runs.contains(&r) {
                self.fired_runs.push(r);
                if self.fired_runs.len() > 10_000 {
                    self.fired_runs.drain(..5_000);
                }
            }
        }
    }
}

/// A sandboxed template environment: no loaders, strict undefined.
pub fn environment() -> Environment<'static> {
    let mut env = Environment::new();
    env.set_undefined_behavior(UndefinedBehavior::Strict);
    env
}

/// The fixed template context.
pub fn template_context(event: &Event, ctx: &RunContext) -> Value {
    let run = ctx
        .run
        .as_ref()
        .map(|r| serde_json::to_value(r).unwrap_or(Value::Null))
        .unwrap_or(Value::Null);
    let flow = ctx
        .flow
        .as_ref()
        .map(|f| serde_json::to_value(f).unwrap_or(Value::Null))
        .unwrap_or(Value::Null);
    let state = ctx
        .run
        .as_ref()
        .map(|r| serde_json::to_value(&r.state).unwrap_or(Value::Null))
        .unwrap_or(Value::Null);
    let parameters = ctx
        .run
        .as_ref()
        .map(|r| Value::Object(r.parameters.clone()))
        .unwrap_or(Value::Object(Map::new()));
    json!({
        "event": serde_json::to_value(event).unwrap_or(Value::Null),
        "run": run,
        "flow": flow,
        "state": state,
        "payload": Value::Object(event.payload.clone()),
        "parameters": parameters,
        "result": ctx.result.clone().unwrap_or(Value::Null),
        "loop": {"count": 0},
    })
}

/// Evaluate a rule's `condition` against a template context. Undefined values
/// are false rather than errors, so `result.approved` on a run without a
/// result is a quiet no.
/// Conditions compiled so far, by their text. A condition is evaluated for
/// every event its rule matches, and compiling it each time was most of the
/// cost. A compiled expression borrows its environment, so each is kept as a
/// template of the environment that answers `1` when the expression is true:
/// an `if` tests a value the way `Value::is_true` does.
struct Conditions {
    env: Environment<'static>,
    /// The template's name, or why the expression does not compile.
    known: HashMap<String, Result<String, String>>,
}

/// More distinct conditions than any rule set has; past it the cache starts over.
const CONDITIONS_KEPT: usize = 1024;

static CONDITIONS: std::sync::LazyLock<std::sync::Mutex<Conditions>> =
    std::sync::LazyLock::new(|| {
        let mut env = Environment::new();
        env.set_undefined_behavior(UndefinedBehavior::Lenient);
        std::sync::Mutex::new(Conditions {
            env,
            known: HashMap::new(),
        })
    });

pub fn evaluate_condition(expression: &str, context: &Value) -> Result<bool, String> {
    let mut conditions = CONDITIONS.lock().unwrap_or_else(|e| e.into_inner());
    if !conditions.known.contains_key(expression) {
        if conditions.known.len() >= CONDITIONS_KEPT {
            let mut env = Environment::new();
            env.set_undefined_behavior(UndefinedBehavior::Lenient);
            conditions.env = env;
            conditions.known.clear();
        }
        // Compiled as an expression first, so a mistake reads as it always has.
        let compiled = match conditions.env.compile_expression(expression) {
            Err(e) => Err(format!("condition: {e}")),
            Ok(_) => {
                let name = format!("condition-{}", conditions.known.len());
                let source = format!("{{% if ({expression}) %}}1{{% endif %}}");
                conditions
                    .env
                    .add_template_owned(name.clone(), source)
                    .map(|_| name)
                    .map_err(|e| format!("condition: {e}"))
            }
        };
        conditions.known.insert(expression.to_string(), compiled);
    }
    let name = match &conditions.known[expression] {
        Ok(name) => name.clone(),
        Err(why) => return Err(why.clone()),
    };
    let rendered = conditions
        .env
        .get_template(&name)
        .and_then(|t| t.render(context))
        .map_err(|e| format!("condition: {e}"))?;
    Ok(rendered == "1")
}

/// `evaluate_condition` as it was before conditions were kept: compiled and
/// evaluated as an expression, every time. The reference the kept form is
/// tested against.
#[cfg(test)]
fn evaluate_condition_uncached(expression: &str, context: &Value) -> Result<bool, String> {
    let mut env = Environment::new();
    env.set_undefined_behavior(UndefinedBehavior::Lenient);
    let expr = env
        .compile_expression(expression)
        .map_err(|e| format!("condition: {e}"))?;
    let value = expr.eval(context).map_err(|e| format!("condition: {e}"))?;
    Ok(value.is_true())
}

pub fn render(
    env: &Environment<'_>,
    field: &str,
    template: &str,
    context: &Value,
) -> Result<String, RenderError> {
    if !template.contains("{{") && !template.contains("{%") {
        return Ok(template.to_string());
    }
    env.render_str(template, context)
        .map_err(|e| RenderError::Template {
            field: field.to_string(),
            message: e.to_string(),
        })
}

fn render_value(
    env: &Environment<'_>,
    field: &str,
    value: &Value,
    context: &Value,
) -> Result<Value, RenderError> {
    match value {
        Value::String(s) => {
            let rendered = render(env, field, s, context)?;
            Ok(Value::String(rendered))
        }
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                out.insert(
                    k.clone(),
                    render_value(env, &format!("{field}.{k}"), v, context)?,
                );
            }
            Ok(Value::Object(out))
        }
        Value::Array(items) => Ok(Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, v)| render_value(env, &format!("{field}[{i}]"), v, context))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        other => Ok(other.clone()),
    }
}

/// The default failure email body, in the spirit of Luigi's failure email.
pub const DEFAULT_EMAIL_BODY: &str =
    "Run {{ run.name }} of flow {{ run.project }}/{{ run.flow_name }} ended {{ state.name }}.\n\n\
Parameters:\n{% for k, v in parameters | dictsort %}  {{ k }} = {{ v }}\n{% endfor %}\n\
Message: {{ state.message }}\n\n{{ state.details.traceback | default('') }}";

pub const DEFAULT_EMAIL_SUBJECT: &str =
    "[cereyan] {{ run.flow_name }} {{ state.name }}: {{ run.name }}";

/// Render every template field of an action against the context.
/// The webhook presets and the receivers they speak to.
pub const PRESETS: [&str; 6] = ["slack", "teams", "discord", "ntfy", "telegram", "pagerduty"];

/// PagerDuty's Events API v2 endpoint, the default url for that preset.
pub const PAGERDUTY_URL: &str = "https://events.pagerduty.com/v2/enqueue";

/// One line that every preset renders: flow, event, message, and the run's page.
const PRESET_LINE: &str = "{% set line = (flow.name if flow.name else \"cereyan\") ~ \": \" ~ event.name ~ (\" — \" ~ state.message if state.message else \"\") ~ (\" \" ~ run.url if run.url else \"\") %}";

/// The body template a preset stands for, with the action's own fields inlined
/// as JSON literals. `None` for a webhook without a preset.
pub fn preset_body(action: &RuleAction) -> Option<String> {
    let literal = |v: Option<&String>| {
        serde_json::to_string(v.map(|s| s.as_str()).unwrap_or("")).unwrap_or_default()
    };
    let body = match action.preset.as_deref()? {
        "slack" => format!("{PRESET_LINE}{{\"text\": {{{{ line | tojson }}}}}}"),
        "discord" => format!("{PRESET_LINE}{{\"content\": {{{{ line | tojson }}}}}}"),
        "teams" => format!(
            "{PRESET_LINE}{{\"type\": \"message\", \"attachments\": [{{\"contentType\": \"application/vnd.microsoft.card.adaptive\", \"content\": {{\"type\": \"AdaptiveCard\", \"version\": \"1.4\", \"body\": [{{\"type\": \"TextBlock\", \"wrap\": true, \"text\": {{{{ line | tojson }}}}}}]}}}}]}}"
        ),
        "ntfy" => format!(
            "{PRESET_LINE}{{\"topic\": {}, \"title\": {{{{ ((flow.name if flow.name else \"cereyan\") ~ \": \" ~ event.name) | tojson }}}}, \"message\": {{{{ line | tojson }}}}, \"click\": {{{{ (run.url if run.url else \"\") | tojson }}}}}}",
            literal(action.topic.as_ref())
        ),
        "telegram" => format!(
            "{PRESET_LINE}{{\"chat_id\": {}, \"text\": {{{{ line | tojson }}}}}}",
            literal(action.chat_id.as_ref())
        ),
        "pagerduty" => format!(
            "{PRESET_LINE}{{\"routing_key\": {}, \"event_action\": \"{{% if event.name == 'flow.recovered' %}}resolve{{% else %}}trigger{{% endif %}}\", \"dedup_key\": {{{{ (\"cereyan-\" ~ (flow.project if flow.project else \"\") ~ \"-\" ~ (flow.name if flow.name else \"\")) | tojson }}}}, \"payload\": {{\"summary\": {{{{ line | tojson }}}}, \"severity\": \"error\", \"source\": \"cereyan\", \"custom_details\": {{\"run_url\": {{{{ (run.url if run.url else \"\") | tojson }}}}, \"event\": {{{{ event.name | tojson }}}}}}}}}}",
            literal(action.routing_key.as_ref())
        ),
        _ => return None,
    };
    Some(body)
}

pub fn render_action(
    env: &Environment<'_>,
    action: &RuleAction,
    context: &Value,
) -> Result<RuleAction, RenderError> {
    let mut out = action.clone();
    if let Value::Object(map) = render_value(
        env,
        "parameters",
        &Value::Object(action.parameters.clone()),
        context,
    )? {
        out.parameters = map;
    }
    if let Some(m) = &action.message {
        out.message = Some(render(env, "message", m, context)?);
    }
    if let Some(u) = &action.url {
        out.url = Some(render(env, "url", u, context)?);
    }
    if action.kind == "cancel_runs" {
        if let Some(f) = &action.flow {
            out.flow = Some(render(env, "flow", f, context)?);
        }
    }
    if let Value::Object(map) = render_value(
        env,
        "headers",
        &Value::Object(action.headers.clone()),
        context,
    )? {
        out.headers = map;
    }
    if action.kind == "webhook" {
        let body = action
            .body
            .clone()
            .filter(|b| !b.trim().is_empty())
            .or_else(|| preset_body(action))
            .unwrap_or_else(|| "{{ event | tojson }}".into());
        out.body = Some(render(env, "body", &body, context)?);
    } else if action.kind == "email" {
        let subject = action
            .subject
            .clone()
            .unwrap_or_else(|| DEFAULT_EMAIL_SUBJECT.into());
        let body = action
            .body
            .clone()
            .unwrap_or_else(|| DEFAULT_EMAIL_BODY.into());
        out.subject = Some(render(env, "subject", &subject, context)?);
        out.body = Some(render(env, "body", &body, context)?);
    } else if let Some(b) = &action.body {
        out.body = Some(render(env, "body", b, context)?);
    }
    Ok(out)
}

/// An index of rules by the first segment of their event patterns, so an
/// event only visits rules that can match it.
#[derive(Default, Debug)]
pub struct RuleIndex {
    by_prefix: HashMap<String, Vec<i64>>,
    all: Vec<i64>,
}

impl RuleIndex {
    pub fn build(rules: &[RuleRow]) -> RuleIndex {
        let mut idx = RuleIndex::default();
        for r in rules {
            // Clock-armed rules never match events by `when`; index their
            // `unless` events so the disarm path sees them. Event-armed
            // proactive rules index both clauses.
            if let Some(unless) = &r.spec.unless {
                for p in &unless.events {
                    let key = p
                        .split('.')
                        .next()
                        .unwrap_or("")
                        .trim_end_matches('*')
                        .to_string();
                    if key.is_empty() {
                        idx.all.push(r.id);
                    } else {
                        idx.by_prefix.entry(key).or_default().push(r.id);
                    }
                }
                if r.spec.at.is_some() {
                    continue;
                }
            }
            if r.spec.when.events.is_empty() {
                idx.all.push(r.id);
                continue;
            }
            for p in &r.spec.when.events {
                let key = p
                    .split('.')
                    .next()
                    .unwrap_or("")
                    .trim_end_matches('*')
                    .to_string();
                if key.is_empty() {
                    idx.all.push(r.id);
                } else {
                    idx.by_prefix.entry(key).or_default().push(r.id);
                }
            }
        }
        idx
    }

    pub fn candidates(&self, event_name: &str) -> Vec<i64> {
        let key = event_name.split('.').next().unwrap_or("");
        let mut out = self.all.clone();
        if let Some(v) = self.by_prefix.get(key) {
            out.extend(v.iter().copied());
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// Check the event and state names in one match clause.
///
/// `where` names the clause so a rejected proactive rule says which half of it
/// is wrong.
fn validate_match(m: &RuleMatch, clause: &str) -> Result<(), String> {
    for name in &m.events {
        check_event_name(name).map_err(|e| format!("{clause}: {e}"))?;
    }
    for name in &m.states {
        check_state_name(name).map_err(|e| format!("{clause}: {e}"))?;
    }
    Ok(())
}

/// Validate a spec before storing it.
/// State types a `cancel_runs` selector may name: the ones a cancel can still reach.
pub const CANCELLABLE_STATES: [&str; 4] = ["Scheduled", "Pending", "Running", "Paused"];

pub fn validate_spec(spec: &RuleSpec) -> Result<(), String> {
    if spec.actions.is_empty() {
        return Err("a rule needs at least one action".into());
    }
    validate_match(&spec.when, "when")?;
    if let Some(unless) = &spec.unless {
        validate_match(unless, "unless")?;
    }
    if !matches!(spec.once.as_str(), "per_run" | "never") {
        return Err("once must be per_run or never".into());
    }
    if let Some(unless) = &spec.unless {
        if unless.events.is_empty() {
            return Err("unless needs at least one expected event".into());
        }
        match (&spec.at, spec.within) {
            (Some(clock), within) => {
                if !spec.when.events.is_empty() {
                    return Err("a clock-armed rule (at) cannot also have when events".into());
                }
                if let Some(w) = within {
                    if w <= 0.0 {
                        return Err("within must be positive".into());
                    }
                }
                let schedule = cereyan_core::Schedule::Cron {
                    cron: clock.cron.clone(),
                    timezone: clock.tz.clone(),
                    day_or: true,
                };
                schedule.validate().map_err(|e| format!("at: {e}"))?;
            }
            (None, Some(w)) => {
                if w <= 0.0 {
                    return Err("within must be positive".into());
                }
                if spec.when.events.is_empty() {
                    return Err("unless needs when events to arm on, or an at clock".into());
                }
            }
            (None, None) => {
                return Err("unless needs within (event-armed) or at (clock-armed)".into());
            }
        }
    } else if spec.at.is_some() {
        return Err("at is only valid together with unless".into());
    }
    if let Some(expr) = &spec.condition {
        if expr.trim().is_empty() {
            return Err("condition must not be empty; leave it out instead".into());
        }
        let mut env = Environment::new();
        env.set_undefined_behavior(UndefinedBehavior::Lenient);
        env.compile_expression(expr)
            .map_err(|e| format!("condition: {e}"))?;
    }
    if spec.max_per_chain < 0 {
        return Err("max_per_chain must be zero or more".into());
    }
    if let Some(a) = &spec.on_limit {
        if spec.max_per_chain == 0 {
            return Err("on_limit needs max_per_chain".into());
        }
        validate_action(usize::MAX, a)
            .map_err(|e| e.replace(&format!("action {} ", usize::MAX), "on_limit "))?;
    }
    for (i, a) in spec.actions.iter().enumerate() {
        validate_action(i, a)?;
    }
    let env = environment();
    for (i, a) in spec.actions.iter().enumerate() {
        for (field, text) in [
            ("body", &a.body),
            ("subject", &a.subject),
            ("message", &a.message),
            ("url", &a.url),
        ] {
            if let Some(t) = text {
                if let Err(e) = env.template_from_str(t) {
                    return Err(format!("action {i}: {field} template: {e}"));
                }
            }
        }
    }
    Ok(())
}

/// One action's shape, by kind.
fn validate_action(i: usize, a: &RuleAction) -> Result<(), String> {
    {
        match a.kind.as_str() {
            "run_flow" => {
                if a.flow.as_deref().unwrap_or("").is_empty() {
                    return Err(format!("action {i}: run_flow needs a flow"));
                }
                if a.delay.is_some_and(|d| d < 0.0 || !d.is_finite()) {
                    return Err(format!(
                        "action {i}: run_flow delay must be zero or more seconds"
                    ));
                }
            }
            "cancel_run" | "pause_schedule" | "resume_schedule" => {}
            "cancel_runs" => {
                for st in &a.states {
                    if !CANCELLABLE_STATES.contains(&st.as_str()) {
                        return Err(format!(
                            "action {i}: cancel_runs states must be one of {}; got {st:?}",
                            CANCELLABLE_STATES.join(", ")
                        ));
                    }
                }
            }
            "set_state" => {
                if a.state_type.as_deref().unwrap_or("").is_empty() {
                    return Err(format!("action {i}: set_state needs a state_type"));
                }
            }
            "webhook" => {
                let preset = a.preset.as_deref().unwrap_or("");
                if !PRESETS.contains(&preset) && !preset.is_empty() {
                    return Err(format!(
                        "action {i}: unknown webhook preset {preset:?}; one of {}",
                        PRESETS.join(", ")
                    ));
                }
                if a.url.as_deref().unwrap_or("").is_empty() && preset != "pagerduty" {
                    return Err(format!("action {i}: webhook needs a url"));
                }
                let needs = match preset {
                    "ntfy" => Some(("topic", a.topic.as_deref())),
                    "telegram" => Some(("chat_id", a.chat_id.as_deref())),
                    "pagerduty" => Some(("routing_key", a.routing_key.as_deref())),
                    _ => None,
                };
                if let Some((field, value)) = needs {
                    if value.unwrap_or("").trim().is_empty() {
                        return Err(format!("action {i}: the {preset} preset needs {field}"));
                    }
                }
            }
            "email" => {
                if a.to.is_empty() {
                    return Err(format!("action {i}: email needs recipients"));
                }
            }
            "call" => {
                if a.callable.as_deref().unwrap_or("").is_empty() {
                    return Err(format!("action {i}: call needs a callable"));
                }
            }
            other => return Err(format!("action {i}: unknown kind {other:?}")),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cereyan_core::{new_id, Resource, State, StateType};

    fn event(name: &str) -> Event {
        Event {
            id: 1,
            seq: 1,
            external_id: new_id(),
            name: name.into(),
            occurred: 0,
            resource: Resource {
                kind: "run".into(),
                id: "x".into(),
                name: "run-1".into(),
            },
            related: vec![Resource {
                kind: "flow".into(),
                id: "p/etl".into(),
                name: "etl".into(),
            }],
            run_id: Some(1),
            flow_id: Some(1),
            payload: Map::new(),
        }
    }

    fn run(created_by: &str) -> Run {
        Run {
            id: 1,
            external_id: new_id(),
            flow_id: 1,
            flow_name: "etl".into(),
            project: "p".into(),
            group: "p".into(),
            name: "run-1".into(),
            parameters: serde_json::from_value(json!({"day": "2026-09-06"})).unwrap(),
            tags: vec!["prod".into()],
            attributes: Default::default(),
            state: State::new(StateType::Failed).with_message("boom"),
            failure_count: 1,
            crash_count: 0,
            created_at: 0,
            start_time: None,
            end_time: None,
            total_run_time: None,
            engine_pid: None,
            engine_id: None,
            created_by: created_by.into(),
            report_seq: 0,
            schedule_id: None,
            scheduled_time: None,
            priority: 0,
            parent_run_id: None,
            attempt: 0,
            backfill_id: None,
            task_counts: Default::default(),
            unique_key: None,
            host: None,
            processor: None,
            lease: 0,
            source_hash: None,
        }
    }

    /// A rule matching `events`, with a distinct id so several can be indexed.
    fn rule_for(id: i64, events: &[&str]) -> RuleRow {
        let mut r = rule(RuleSpec {
            when: RuleMatch {
                events: events.iter().map(|e| e.to_string()).collect(),
                ..Default::default()
            },
            ..Default::default()
        });
        r.id = id;
        r
    }

    /// `candidates` must return ids in ascending order and without duplicates:
    /// the server's event path binary-searches this list to decide whether a rule
    /// applies, so losing the sort would silently stop rules from being tracked.
    #[test]
    fn candidates_are_sorted_and_deduplicated() {
        let rules = vec![
            rule_for(9, &["run.failed"]),
            rule_for(3, &["run.*"]),
            rule_for(7, &["run.*"]),
            rule_for(1, &["task_run.completed"]),
            rule_for(5, &["run.*"]),
        ];
        let idx = RuleIndex::build(&rules);

        let c = idx.candidates("run.failed");
        assert_eq!(c, vec![3, 5, 7, 9], "exact and prefix matches, ascending");
        let mut sorted = c.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(c, sorted, "candidates must be sorted and deduplicated");

        // A name nothing matches yields an empty list, which is also sorted.
        assert!(idx.candidates("nothing.here").is_empty());
    }

    /// The server filters candidates with `binary_search`; this pins that the
    /// search agrees with a linear scan on the same list.
    #[test]
    fn binary_search_over_candidates_agrees_with_a_scan() {
        let rules = vec![
            rule_for(9, &["run.failed"]),
            rule_for(3, &["run.*"]),
            rule_for(7, &["run.*"]),
            rule_for(5, &["orders.cancelled"]),
        ];
        let idx = RuleIndex::build(&rules);
        let c = idx.candidates("run.failed");
        for id in 0..12i64 {
            assert_eq!(
                c.binary_search(&id).is_ok(),
                c.contains(&id),
                "binary search and scan disagree for {id}"
            );
        }
    }

    fn rule(spec: RuleSpec) -> RuleRow {
        RuleRow {
            id: 7,
            external_id: new_id(),
            name: "r".into(),
            enabled: true,
            source: "ui".into(),
            module: None,
            spec,
            fire_count: 0,
            last_fired: None,
            created_at: 0,
            updated_at: 0,
        }
    }

    /// A run in `state_type` named `name`, e.g. Scheduled/Late.
    fn run_in(state_type: StateType, name: &str) -> Run {
        let mut r = run("api");
        r.state = State::from_parts(state_type, Some(name), None, Map::new());
        r
    }

    fn states_match(states: &[&str], run: Run) -> bool {
        let m = RuleMatch {
            states: states.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        };
        matches(
            &m,
            &event("run.scheduled"),
            &RunContext {
                run: Some(run),
                flow: None,
                chain_root: None,
                result: None,
            },
        )
    }

    #[test]
    fn state_type_matches_its_sub_states() {
        assert!(states_match(
            &["Scheduled"],
            run_in(StateType::Scheduled, "Late")
        ));
        assert!(states_match(
            &["Scheduled"],
            run_in(StateType::Scheduled, "AwaitingRetry")
        ));
        assert!(states_match(
            &["Scheduled"],
            run_in(StateType::Scheduled, "AwaitingResource")
        ));
        assert!(states_match(
            &["Scheduled"],
            run_in(StateType::Scheduled, "Scheduled")
        ));
    }

    #[test]
    fn sub_state_still_narrows() {
        assert!(states_match(
            &["Late"],
            run_in(StateType::Scheduled, "Late")
        ));
        assert!(!states_match(
            &["Late"],
            run_in(StateType::Scheduled, "AwaitingRetry")
        ));
    }

    #[test]
    fn unrelated_type_does_not_match() {
        // Completed/Skipped is not a failure, however the sub-state reads.
        assert!(!states_match(
            &["Failed"],
            run_in(StateType::Completed, "Skipped")
        ));
        assert!(states_match(
            &["Completed"],
            run_in(StateType::Completed, "Skipped")
        ));
    }

    /// Offline events carry the state name and no `state_type`, so the type has
    /// to be recovered from the name for those to match a rule naming a type.
    #[test]
    fn state_type_recovered_from_an_event_payload() {
        let m = RuleMatch {
            states: vec!["Scheduled".into()],
            ..Default::default()
        };
        let mut e = event("run.late");
        e.payload.insert("state".into(), json!("Late"));
        let ctx = RunContext {
            run: None,
            flow: None,
            chain_root: None,
            result: None,
        };
        assert!(matches(&m, &e, &ctx));

        let mut unrelated = event("run.completed");
        unrelated.payload.insert("state".into(), json!("Completed"));
        assert!(!matches(&m, &unrelated, &ctx));
    }

    #[test]
    fn cancel_runs_validates_states_and_renders_flow() {
        let mut spec = RuleSpec {
            when: RuleMatch {
                events: vec!["orders.cancelled".into()],
                ..Default::default()
            },
            actions: vec![RuleAction {
                kind: "cancel_runs".into(),
                flow: Some("fulfil-{{ payload.region }}".into()),
                states: vec!["Completed".into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        let err = validate_spec(&spec).unwrap_err();
        assert!(err.contains("cancel_runs states"), "{err}");
        spec.actions[0].states = vec!["Running".into()];
        validate_spec(&spec).unwrap();
        let env = environment();
        let ctx = serde_json::json!({"payload": {"region": "eu"}});
        let rendered = render_action(&env, &spec.actions[0], &ctx).unwrap();
        assert_eq!(rendered.flow.as_deref(), Some("fulfil-eu"));
    }

    #[test]
    fn validate_spec_rejects_unknown_names() {
        let bad_event = RuleSpec {
            when: RuleMatch {
                events: vec!["run.failure".into()],
                ..Default::default()
            },
            actions: vec![RuleAction {
                kind: "cancel_run".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let err = validate_spec(&bad_event).unwrap_err();
        assert!(err.starts_with("when:"), "{err}");
        assert!(err.contains("run.failed"), "{err}");

        let bad_state = RuleSpec {
            when: RuleMatch {
                events: vec!["run.failed".into()],
                states: vec!["Faild".into()],
                ..Default::default()
            },
            actions: vec![RuleAction {
                kind: "cancel_run".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let err = validate_spec(&bad_state).unwrap_err();
        assert!(err.contains("Failed"), "{err}");
    }

    #[test]
    fn validate_spec_accepts_custom_and_wildcard_names() {
        let spec = RuleSpec {
            when: RuleMatch {
                events: vec![
                    "orders.table_empty".into(),
                    "run.*".into(),
                    "run.failed".into(),
                ],
                states: vec!["Failed".into(), "TimedOut".into()],
                ..Default::default()
            },
            actions: vec![RuleAction {
                kind: "cancel_run".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(validate_spec(&spec).is_ok());
    }

    #[test]
    fn wildcard_and_flow_match() {
        let m = RuleMatch {
            events: vec!["run.*".into()],
            flows: vec!["etl".into()],
            ..Default::default()
        };
        let ctx = RunContext {
            run: Some(run("api")),
            flow: None,
            chain_root: None,
            result: None,
        };
        assert!(matches(&m, &event("run.failed"), &ctx));
        assert!(!matches(&m, &event("task_run.failed"), &ctx));
        let other = RuleMatch {
            events: vec!["run.failed".into()],
            flows: vec!["other".into()],
            ..Default::default()
        };
        assert!(!matches(&other, &event("run.failed"), &ctx));
        let tagged = RuleMatch {
            tags: vec!["prod".into()],
            states: vec!["Failed".into()],
            ..Default::default()
        };
        assert!(matches(&tagged, &event("run.failed"), &ctx));
        let project = RuleMatch {
            project: Some("q".into()),
            ..Default::default()
        };
        assert!(!matches(&project, &event("run.failed"), &ctx));
    }

    #[test]
    fn guards() {
        let spec = RuleSpec {
            cooldown_seconds: 10.0,
            max_per_minute: 2,
            ..Default::default()
        };
        let r = rule(spec);
        let mut st = GuardState::default();
        let ctx = RunContext {
            run: Some(run("api")),
            flow: None,
            chain_root: None,
            result: None,
        };
        assert_eq!(
            check_guards(&r, &event("run.failed"), &ctx, &st, 0),
            GuardDecision::Fire
        );
        st.record(Some(1), 0);
        assert_eq!(
            check_guards(&r, &event("run.failed"), &ctx, &st, 1_000_000),
            GuardDecision::Skip("once per run")
        );
        let ctx2 = RunContext {
            run: Some(Run {
                id: 2,
                ..run("api")
            }),
            flow: None,
            chain_root: None,
            result: None,
        };
        assert_eq!(
            check_guards(&r, &event("run.failed"), &ctx2, &st, 1_000_000),
            GuardDecision::Skip("cooldown")
        );
        assert_eq!(
            check_guards(&r, &event("run.failed"), &ctx2, &st, 11_000_000),
            GuardDecision::Fire
        );
        st.record(Some(2), 11_000_000);
        let ctx3 = RunContext {
            run: Some(Run {
                id: 3,
                ..run("api")
            }),
            flow: None,
            chain_root: None,
            result: None,
        };
        assert_eq!(
            check_guards(&r, &event("run.failed"), &ctx3, &st, 22_000_000),
            GuardDecision::Skip("rate cap")
        );
        let self_ctx = RunContext {
            run: Some(Run {
                id: 9,
                ..run("rule:7")
            }),
            flow: None,
            chain_root: None,
            result: None,
        };
        assert_eq!(
            check_guards(
                &r,
                &event("run.completed"),
                &self_ctx,
                &GuardState::default(),
                0
            ),
            GuardDecision::Skip("self-trigger")
        );
        let mut disabled = rule(RuleSpec::default());
        disabled.enabled = false;
        assert_eq!(
            check_guards(
                &disabled,
                &event("run.failed"),
                &ctx,
                &GuardState::default(),
                0
            ),
            GuardDecision::Skip("disabled")
        );
    }

    #[test]
    fn templates_render_and_fail_strictly() {
        let env = environment();
        let ctx = RunContext {
            run: Some(run("api")),
            flow: None,
            chain_root: None,
            result: None,
        };
        let context = template_context(&event("run.failed"), &ctx);
        let action = RuleAction {
            kind: "run_flow".into(),
            flow: Some("cleanup".into()),
            parameters: serde_json::from_value(json!({"day": "{{ run.parameters.day }}"})).unwrap(),
            ..Default::default()
        };
        let rendered = render_action(&env, &action, &context).unwrap();
        assert_eq!(rendered.parameters.get("day").unwrap(), "2026-09-06");
        let email = RuleAction {
            kind: "email".into(),
            to: vec!["a@b".into()],
            ..Default::default()
        };
        let rendered = render_action(&env, &email, &context).unwrap();
        assert!(rendered.subject.unwrap().contains("etl Failed"));
        assert!(rendered.body.unwrap().contains("day = 2026-09-06"));
        let bad = RuleAction {
            kind: "webhook".into(),
            url: Some("http://x".into()),
            body: Some("{{ nope.missing }}".into()),
            ..Default::default()
        };
        assert!(render_action(&env, &bad, &context).is_err());
    }

    #[test]
    fn index_and_validation() {
        let rules = vec![
            rule(RuleSpec {
                when: RuleMatch {
                    events: vec!["run.*".into()],
                    ..Default::default()
                },
                actions: vec![RuleAction {
                    kind: "cancel_run".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            RuleRow {
                id: 8,
                ..rule(RuleSpec {
                    when: RuleMatch {
                        events: vec!["task_run.failed".into()],
                        ..Default::default()
                    },
                    ..Default::default()
                })
            },
        ];
        let idx = RuleIndex::build(&rules);
        assert_eq!(idx.candidates("run.failed"), vec![7]);
        assert_eq!(idx.candidates("task_run.failed"), vec![8]);
        assert!(validate_spec(&RuleSpec::default()).is_err());
        assert!(validate_spec(&RuleSpec {
            actions: vec![RuleAction {
                kind: "webhook".into(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .is_err());
        assert!(validate_spec(&RuleSpec {
            actions: vec![RuleAction {
                kind: "webhook".into(),
                url: Some("http://x".into()),
                body: Some("{% if %}".into()),
                ..Default::default()
            }],
            ..Default::default()
        })
        .is_err());
    }

    #[test]
    fn once_per_run_counts_a_crash_chain_as_one_run() {
        let r = rule(RuleSpec {
            once: "per_run".into(),
            ..Default::default()
        });
        let mut st = GuardState::default();
        let first = RunContext {
            run: Some(run("api")),
            flow: None,
            chain_root: None,
            result: None,
        };
        assert_eq!(
            check_guards(&r, &event("run.crashed"), &first, &st, 0),
            GuardDecision::Fire
        );
        st.record(first.guard_run(), 0);
        // The crash rerun of run 1 is run 2: the same chain, so no second alert.
        let rerun = RunContext {
            run: Some(Run {
                id: 2,
                ..run("crash:1")
            }),
            flow: None,
            chain_root: Some(1),
            result: None,
        };
        assert_eq!(
            check_guards(&r, &event("run.crashed"), &rerun, &st, 1),
            GuardDecision::Skip("once per run")
        );
        let never = rule(RuleSpec {
            once: "never".into(),
            ..Default::default()
        });
        assert_eq!(
            check_guards(&never, &event("run.crashed"), &rerun, &st, 1),
            GuardDecision::Fire
        );
    }

    /// A kept condition answers as the same text compiled afresh does: over
    /// the conditions the guides and tests use, values that are present, absent
    /// and of each kind, and expressions that do not compile or do not evaluate.
    #[test]
    fn a_kept_condition_answers_as_a_fresh_one_does() {
        let contexts = [
            json!({}),
            json!({"result": {"approved": true, "rows": 5, "status": "ok", "items": [1, 2]}}),
            json!({"result": {"approved": false, "rows": 1, "status": "", "items": []}}),
            json!({"result": null, "loop": {"count": 3}, "run": {"task_counts": {"Failed": 2}}}),
            json!({"result": "text", "loop": {"count": 0}, "event": {"name": "run.failed"}}),
        ];
        let conditions = [
            "not result.approved",
            "result.rows > 2",
            "result.approved",
            "result.status == 'ok' and result.rows >= 5",
            "result.items | length > 1",
            "loop.count < 3",
            "run.task_counts.Failed > 1",
            "event.name == 'run.failed' or result.rows",
            "false",
            "true",
            "result",
            "missing.deeper.still",
            "1 if result.approved else 0",
            "result.(",
            "result.rows >",
            "result.rows / 0 > 1",
        ];
        for condition in conditions {
            for context in &contexts {
                // Twice: the first call compiles it, the second finds it kept.
                for _ in 0..2 {
                    let kept = evaluate_condition(condition, context);
                    let fresh = evaluate_condition_uncached(condition, context);
                    assert_eq!(
                        kept.is_ok(),
                        fresh.is_ok(),
                        "`{condition}` on {context}: {kept:?} against {fresh:?}"
                    );
                    if let (Ok(kept), Ok(fresh)) = (&kept, &fresh) {
                        assert_eq!(kept, fresh, "`{condition}` on {context}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_condition_that_does_not_compile_says_so_each_time() {
        let first = evaluate_condition("result.(", &json!({})).unwrap_err();
        let second = evaluate_condition("result.(", &json!({})).unwrap_err();
        assert!(first.starts_with("condition: "), "{first}");
        assert_eq!(first, second);
        assert_eq!(
            first,
            evaluate_condition_uncached("result.(", &json!({})).unwrap_err()
        );
    }
}
