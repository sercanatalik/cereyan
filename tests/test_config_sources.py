"""Where each setting comes from, as serve.py records it for the Environment tab."""

from __future__ import annotations

import pytest

from cereyan import serve as serve_mod

ENV = (
    "CEREYAN_HOST", "CEREYAN_PORT", "CEREYAN_TOKEN", "CEREYAN_SOCKET", "CEREYAN_BASE_PATH",
    "CEREYAN_ENABLE_AUTH", "CEREYAN_AUTH_COOKIE", "CEREYAN_AUTH_SCOPE", "CEREYAN_LOGIN_URL",
    "CEREYAN_ALLOWED_HOSTS",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ENV:
        monkeypatch.delenv(name, raising=False)


def project(tmp_path, name: str, toml: str | None = None) -> str:
    # Every case gets its own directory: cereyan.toml is cached per directory.
    directory = tmp_path / name
    directory.mkdir()
    if toml is not None:
        (directory / "cereyan.toml").write_text(toml)
    return str(directory)


def src(kind: str, name: str | None = None) -> dict:
    return {"source": kind, "name": name}


def test_port_from_each_source(tmp_path, monkeypatch):
    bare = project(tmp_path, "bare")
    host, port, host_source, port_source = serve_mod._host_port(bare, None, None)
    assert (host, port, host_source, port_source) == ("127.0.0.1", 4200, src("default"), src("default"))

    filed = project(tmp_path, "filed", "[server]\nport = 4300\n")
    assert serve_mod._host_port(filed, None, None)[1::2] == (4300, src("toml", "[server] port"))
    assert serve_mod._host_port(filed, None, None, app_port=4400)[1::2] == (4400, src("app", "app.serve(port=)"))
    monkeypatch.setenv("CEREYAN_PORT", "4500")
    assert serve_mod._host_port(filed, None, None, app_port=4400)[1::2] == (4500, src("env", "CEREYAN_PORT"))
    assert serve_mod._host_port(filed, None, 4600, app_port=4400)[1::2] == (4600, src("flag", "--port"))


def test_token_source_without_the_value(tmp_path, monkeypatch):
    monkeypatch.setenv("CEREYAN_TOKEN", "s3cret")
    assert serve_mod._token(project(tmp_path, "p")) == ("s3cret", src("env", "CEREYAN_TOKEN"))
    monkeypatch.delenv("CEREYAN_TOKEN")
    assert serve_mod._token(project(tmp_path, "q")) == (None, src("default"))


def test_string_settings_name_their_source(tmp_path):
    directory = project(tmp_path, "p", '[server]\nauth_scope = "api"\nlogin_url = "/login"\n')
    assert serve_mod._auth_scope(directory) == ("api", src("toml", "[server] auth_scope"))
    assert serve_mod._login_url(directory, "/signin") == ("/signin", src("flag", "--login-url"))
    assert serve_mod._auth_cookie(directory) == (None, src("default"))


def test_error_messages_still_name_the_file(tmp_path):
    directory = project(tmp_path, "p", "[server]\nbase_path = 5\n")
    with pytest.raises(serve_mod.CereyanError, match=r"from \[server\] base_path in cereyan.toml"):
        serve_mod.resolve_base_path(directory)


def test_enable_auth_sources(tmp_path, monkeypatch):
    bare = project(tmp_path, "bare")
    assert serve_mod._enable_auth(bare) == (False, src("default"))
    assert serve_mod._enable_auth(bare, app_enable_auth=True) == (True, src("app", "app.serve(enable_auth=)"))
    monkeypatch.setenv("CEREYAN_ENABLE_AUTH", "no")
    assert serve_mod._enable_auth(bare, app_enable_auth=True) == (False, src("env", "CEREYAN_ENABLE_AUTH"))
    assert serve_mod._enable_auth(bare, True) == (True, src("flag", "--enable-auth"))


def test_file_only_settings(tmp_path):
    directory = project(
        tmp_path, "p",
        '[defaults]\nretain_days = 7\n[ui]\ntitle = "Ops"\n[resources]\ngpu = 1\n'
        '[email]\nhost = "smtp"\nfrom = "a@b"\n',
    )
    sources = serve_mod._file_sources(directory, {}, {"retain_days": 7})
    assert sources["defaults.retain_days"] == src("toml", "[defaults] retain_days")
    assert sources["defaults.catchup"] == src("default")
    assert sources["server.cancel_grace_secs"] == src("default")
    assert sources["ui.title"] == src("toml", "[ui] title")
    assert sources["resources.gpu"] == src("toml", "[resources] gpu")
    assert sources["email.host"] == src("toml", "[email] host")


def test_allowed_hosts_sources(tmp_path, monkeypatch):
    bare = project(tmp_path, "bare")
    assert serve_mod._allowed_hosts(bare) == ([], src("default"))

    filed = project(tmp_path, "filed", '[server]\nallowed_hosts = ["A.example"]\n')
    assert serve_mod._allowed_hosts(filed) == (["a.example"], src("toml", "[server] allowed_hosts"))
    assert serve_mod._allowed_hosts(filed, app_allowed_hosts=("b.example",)) == (
        ["b.example"], src("app", "app.serve(allowed_hosts=)"))
    # The first source wins whole: lists are never merged.
    monkeypatch.setenv("CEREYAN_ALLOWED_HOSTS", " b.example, ,C.example ")
    assert serve_mod._allowed_hosts(filed, app_allowed_hosts=["d.example"]) == (
        ["b.example", "c.example"], src("env", "CEREYAN_ALLOWED_HOSTS"))
    assert serve_mod._allowed_hosts(filed, ["e.example", "10.0.0.1", "[fd00::1]"]) == (
        ["e.example", "10.0.0.1", "[fd00::1]"], src("flag", "--allowed-host"))
    # Only commas: nothing set there, so the next source applies.
    monkeypatch.setenv("CEREYAN_ALLOWED_HOSTS", " , ")
    assert serve_mod._allowed_hosts(filed)[1] == src("toml", "[server] allowed_hosts")


@pytest.mark.parametrize("toml", [
    '["cereyan.example.com:443"]',
    '["https://cereyan.example.com"]',
    '["*"]',
    '[".example.com"]',
    '["a b"]',
    '"cereyan.example.com"',
    "[5]",
])
def test_allowed_hosts_entries_are_checked(tmp_path, toml):
    directory = project(tmp_path, "p", f"[server]\nallowed_hosts = {toml}\n")
    with pytest.raises(serve_mod.CereyanError, match=r"allowed_hosts.*from \[server\] allowed_hosts in cereyan.toml"):
        serve_mod.resolve_allowed_hosts(directory)


def test_allowed_hosts_flag_repeats():
    from cereyan.cli import build_parser

    args = build_parser().parse_args(["serve", "--allowed-host", "a.example", "--allowed-host", "b.example"])
    assert args.allowed_hosts == ["a.example", "b.example"]
    assert build_parser().parse_args(["serve"]).allowed_hosts is None


def test_allow_unauthenticated_sources(tmp_path, monkeypatch):
    bare = project(tmp_path, "bare")
    monkeypatch.delenv("CEREYAN_ALLOW_UNAUTHENTICATED", raising=False)
    assert serve_mod._allow_unauthenticated(bare) == (False, src("default"))
    assert serve_mod._allow_unauthenticated(bare, app_allow_unauthenticated=True) == (
        True, src("app", "app.serve(allow_unauthenticated=)"))
    filed = project(tmp_path, "filed", "[server]\nallow_unauthenticated = true\n")
    assert serve_mod._allow_unauthenticated(filed) == (True, src("toml", "[server] allow_unauthenticated"))
    monkeypatch.setenv("CEREYAN_ALLOW_UNAUTHENTICATED", "no")
    assert serve_mod._allow_unauthenticated(filed, app_allow_unauthenticated=True) == (
        False, src("env", "CEREYAN_ALLOW_UNAUTHENTICATED"))
    assert serve_mod._allow_unauthenticated(filed, True) == (True, src("flag", "--allow-unauthenticated"))
    monkeypatch.setenv("CEREYAN_ALLOW_UNAUTHENTICATED", "maybe")
    with pytest.raises(serve_mod.CereyanError, match="CEREYAN_ALLOW_UNAUTHENTICATED"):
        serve_mod._allow_unauthenticated(bare)
    monkeypatch.delenv("CEREYAN_ALLOW_UNAUTHENTICATED")
    broken = project(tmp_path, "broken", "[server]\nallow_unauthenticated = 'yes'\n")
    with pytest.raises(serve_mod.CereyanError, match=r"\[server\] allow_unauthenticated"):
        serve_mod._allow_unauthenticated(broken)


def test_mcp_read_only_sources(tmp_path, monkeypatch):
    bare = project(tmp_path, "bare")
    monkeypatch.delenv("CEREYAN_MCP_READ_ONLY", raising=False)
    assert serve_mod._mcp_read_only(bare) == (False, src("default"))
    assert serve_mod._mcp_read_only(bare, app_mcp_read_only=True) == (True, src("app", "app.serve(mcp_read_only=)"))
    filed = project(tmp_path, "filed", "[server]\nmcp_read_only = true\n")
    assert serve_mod._mcp_read_only(filed) == (True, src("toml", "[server] mcp_read_only"))
    monkeypatch.setenv("CEREYAN_MCP_READ_ONLY", "0")
    assert serve_mod._mcp_read_only(filed, True) == (True, src("flag", "--mcp-read-only"))
    assert serve_mod._mcp_read_only(filed) == (False, src("env", "CEREYAN_MCP_READ_ONLY"))
    monkeypatch.setenv("CEREYAN_MCP_READ_ONLY", "sometimes")
    with pytest.raises(serve_mod.CereyanError, match="CEREYAN_MCP_READ_ONLY"):
        serve_mod._mcp_read_only(bare)


def test_metrics_public_sources(tmp_path, monkeypatch):
    bare = project(tmp_path, "bare")
    monkeypatch.delenv("CEREYAN_METRICS_PUBLIC", raising=False)
    assert serve_mod._metrics_public(bare) == (False, src("default"))
    assert serve_mod._metrics_public(bare, app_metrics_public=True) == (True, src("app", "app.serve(metrics_public=)"))
    filed = project(tmp_path, "filed", "[server]\nmetrics_public = true\n")
    assert serve_mod._metrics_public(filed) == (True, src("toml", "[server] metrics_public"))
    monkeypatch.setenv("CEREYAN_METRICS_PUBLIC", "0")
    assert serve_mod._metrics_public(filed, True) == (True, src("flag", "--metrics-public"))
    assert serve_mod._metrics_public(filed) == (False, src("env", "CEREYAN_METRICS_PUBLIC"))
    monkeypatch.setenv("CEREYAN_METRICS_PUBLIC", "maybe")
    with pytest.raises(serve_mod.CereyanError, match="CEREYAN_METRICS_PUBLIC"):
        serve_mod._metrics_public(bare)


def test_every_server_key_serve_reads_is_a_known_key(tmp_path, capsys):
    """A key `serve.py` reads from `[server]` must never be reported as unknown."""
    import inspect
    import re

    from cereyan import config

    source = inspect.getsource(serve_mod)
    read = set(re.findall(r'settings\.get\("([a-z_]+)"', source))
    read |= set(re.findall(r'from_file\("server", "([a-z_]+)"', source))
    assert {"max_engines", "warm_engines", "engine_max_runs"} <= read, "the scan found too little"
    assert read <= config.KNOWN_KEYS["server"], sorted(read - config.KNOWN_KEYS["server"])

    (tmp_path / "cereyan.toml").write_text("[server]\nwarm_engines = 12\nwarm_engnes = 3\n")
    assert config.server_settings(str(tmp_path))["warm_engines"] == 12
    err = capsys.readouterr().err
    assert "unknown key 'warm_engines'" not in err
    assert "unknown key 'warm_engnes' in [server]" in err
