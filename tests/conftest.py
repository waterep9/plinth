"""测试夹具：每个用例独立控制面库、独立目标库目录、手动时钟与放开限流的应用实例。"""

from __future__ import annotations

import contextlib
from typing import Any, Iterator

import pytest
from fastapi.testclient import TestClient

from plinth.api import create_app
from plinth.clock import ManualClock
from plinth.config import Settings


class Env:
    def __init__(self, tmp_path: Any, overrides: dict[str, Any]) -> None:
        params: dict[str, Any] = dict(
            db_path=str(tmp_path / "t.db"),
            token_file=str(tmp_path / "t.token"),
            targets_dir=str(tmp_path / "targets"),
            start_worker=False,
            rate_capacity=1_000_000.0,
            rate_refill=1_000_000.0,
            lease_ttl=30.0,
            max_attempts=4,
            backoff_base=0.5,
            target_timeout=0.5,
            max_body_bytes=1024 * 1024,
        )
        params.update(overrides)
        self.tmp_path = tmp_path
        self.settings = Settings(**params)
        self.clock = ManualClock(1_800_000_000.0)
        # create_app 会为全新库引导管理员 Key 并写令牌文件
        self.app = create_app(self.settings, self.clock)
        self.engine = self.app.state.engine
        self.db = self.app.state.db
        self.token = (tmp_path / "t.token").read_text(encoding="utf-8").strip()
        self.headers = {"X-API-Key": self.token}
        self.client = TestClient(self.app)

    def actor(self, name: str, scopes: list[str]) -> dict[str, Any]:
        r = self.client.post("/api/v1/keys", json={"name": name, "scopes": scopes}, headers=self.headers)
        assert r.status_code == 201, r.text
        data = r.json()
        return {
            "id": data["key"]["id"],
            "name": name,
            "token": data["token"],
            "headers": {"X-API-Key": data["token"]},
        }

    def close(self) -> None:
        try:
            self.client.close()
        finally:
            self.db.close()


@contextlib.contextmanager
def make_env(tmp_path: Any, **overrides: Any) -> Iterator[Env]:
    env = Env(tmp_path, overrides)
    try:
        with env.client:
            yield env
    finally:
        env.close()


@pytest.fixture
def env(tmp_path: Any) -> Iterator[Env]:
    with make_env(tmp_path) as e:
        yield e


@pytest.fixture
def env_factory(tmp_path: Any):
    def factory(**overrides: Any) -> Env:
        return Env(tmp_path, overrides)
    return factory
