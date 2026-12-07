"""Increment 4: configuration is external, secrets come from files and never from the repository."""
import subprocess
from pathlib import Path

import pytest

from pad.common import config

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def clean_env(monkeypatch):
    for k in ("DATABASE_URL", "AMQP_URL", "DB_PASSWORD", "DB_PASSWORD_FILE", "AMQP_PASSWORD", "AMQP_PASSWORD_FILE"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("DB_HOST", "postgres")
    monkeypatch.setenv("DB_NAME", "pad")
    monkeypatch.setenv("DB_USER", "pad")
    monkeypatch.setenv("AMQP_HOST", "rabbitmq")
    monkeypatch.setenv("AMQP_USER", "pad")
    return monkeypatch


def test_password_is_read_from_secret_file_and_url_encoded(clean_env, tmp_path):
    f = tmp_path / "pw"
    f.write_text("p@ss/w:rd\n")
    clean_env.setenv("DB_PASSWORD_FILE", str(f))
    assert config.database_url() == "postgresql://pad:p%40ss%2Fw%3Ard@postgres:5432/pad"


def test_amqp_url_from_secret_file(clean_env, tmp_path):
    f = tmp_path / "mq"
    f.write_text("s3cret")
    clean_env.setenv("AMQP_PASSWORD_FILE", str(f))
    assert config.amqp_url() == "amqp://pad:s3cret@rabbitmq:5672/"


def test_missing_secret_fails_fast_without_leaking_values(clean_env):
    clean_env.setenv("DB_PASSWORD_FILE", "/nonexistent/secret")
    with pytest.raises(RuntimeError) as e:
        config.database_url()
    assert "DB_PASSWORD" in str(e.value)


def test_explicit_url_wins(clean_env):
    clean_env.setenv("DATABASE_URL", "postgresql://u:p@h:1/d")
    assert config.database_url() == "postgresql://u:p@h:1/d"


def test_env_example_contains_no_secret_values():
    text = (ROOT / ".env.example").read_text()
    keys = [line.split("=", 1)[0] for line in text.splitlines() if "=" in line and not line.startswith("#")]
    assert not [k for k in keys if any(w in k for w in ("PASSWORD", "PASS", "SECRET", "TOKEN"))]
    assert "://" not in text  # no connection strings with embedded credentials


def test_secrets_and_env_are_git_ignored():
    for path in (".env", "secrets/postgres_password", "secrets/rabbitmq.conf"):
        r = subprocess.run(["git", "check-ignore", "-q", path], cwd=ROOT)
        assert r.returncode == 0, f"{path} is not git-ignored"


def test_docker_build_context_excludes_secrets():
    ignored = (ROOT / ".dockerignore").read_text().split()
    assert {".env", "secrets", ".git"} <= set(ignored)
