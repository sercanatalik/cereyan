"""`cereyan skill`: the operating guide shipped in the package, printed and installed."""

import os

from cereyan.cli import SKILL_NAME, skill_text


def test_show_prints_the_shipped_skill(run_cli):
    out = run_cli("skill", "show")
    assert out.returncode == 0 and out.stdout == skill_text()
    assert out.stdout.startswith(f"---\nname: {SKILL_NAME}\ndescription: ")
    head, _, body = out.stdout[4:].partition("\n---\n")
    assert head.count("\n") == 1, "front matter is exactly name and description"
    assert body.lstrip().startswith("# Operate cereyan")
    assert len(out.stdout.splitlines()) < 200


def test_install_into_the_default_directory(run_cli, tmp_path):
    out = run_cli("skill", "install", cwd=tmp_path)
    target = tmp_path / ".claude" / "skills" / SKILL_NAME / "SKILL.md"
    assert out.returncode == 0 and target.read_text() == skill_text()
    assert os.path.join(".claude", "skills", SKILL_NAME, "SKILL.md") in out.stdout


def test_install_into_another_directory(run_cli, tmp_path):
    out = run_cli("skill", "install", "--dir", str(tmp_path / "skills"), cwd=tmp_path)
    assert out.returncode == 0
    assert (tmp_path / "skills" / SKILL_NAME / "SKILL.md").read_text() == skill_text()
    assert not (tmp_path / ".claude").exists()


def test_install_keeps_an_edited_skill_unless_forced(run_cli, tmp_path):
    target = tmp_path / ".claude" / "skills" / SKILL_NAME / "SKILL.md"
    assert run_cli("skill", "install", cwd=tmp_path).returncode == 0
    # The same content again changes nothing and is not an error.
    stamp = target.stat().st_mtime_ns
    again = run_cli("skill", "install", cwd=tmp_path)
    assert again.returncode == 0 and "up to date" in again.stdout and target.stat().st_mtime_ns == stamp

    target.write_text("my own notes\n")
    refused = run_cli("skill", "install", cwd=tmp_path)
    assert refused.returncode != 0 and "--force" in refused.stderr
    assert target.read_text() == "my own notes\n"
    forced = run_cli("skill", "install", "--force", cwd=tmp_path)
    assert forced.returncode == 0 and target.read_text() == skill_text()
