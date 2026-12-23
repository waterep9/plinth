"""运行配置（全部可用 PLINTH_* 环境变量覆盖）。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    try:
        return float(raw) if raw is not None else default
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    try:
        return int(raw) if raw is not None else default
    except ValueError:
        return default


@dataclass
class Settings:
    db_path: str = "data/plinth.db"
    token_file: str = ""
    targets_dir: str = ""
    start_worker: bool = True
    worker_interval: float = 0.1
    lease_ttl: float = 30.0
    max_attempts: int = 4
    backoff_base: float = 0.5
    target_timeout: float = 5.0
    max_body_bytes: int = 1024 * 1024
    rate_capacity: float = 1200.0
    rate_refill: float = 600.0
    admin_token: str = ""
    static_dir: str = field(default_factory=lambda: str(Path(__file__).resolve().parent / "static"))

    @property
    def resolved_token_file(self) -> str:
        if self.token_file:
            return self.token_file
        return str(Path(self.db_path).with_suffix(".token"))

    @property
    def resolved_targets_dir(self) -> str:
        if self.targets_dir:
            return self.targets_dir
        return str(Path(self.db_path).expanduser().resolve().parent / "targets")

    @classmethod
    def from_env(cls) -> "Settings":
        static = str(Path(__file__).resolve().parent / "static")
        return cls(
            db_path=os.environ.get("PLINTH_DB", "data/plinth.db"),
            token_file=os.environ.get("PLINTH_TOKEN_FILE", ""),
            targets_dir=os.environ.get("PLINTH_TARGETS_DIR", ""),
            start_worker=_env_bool("PLINTH_WORKERS", True),
            worker_interval=max(0.01, _env_float("PLINTH_WORKER_INTERVAL", 0.1)),
            lease_ttl=max(0.05, _env_float("PLINTH_LEASE_TTL", 30.0)),
            max_attempts=max(1, _env_int("PLINTH_MAX_ATTEMPTS", 4)),
            backoff_base=max(0.0, _env_float("PLINTH_BACKOFF_BASE", 0.5)),
            target_timeout=max(0.01, _env_float("PLINTH_TARGET_TIMEOUT", 5.0)),
            max_body_bytes=max(1, _env_int("PLINTH_MAX_BODY_BYTES", 1024 * 1024)),
            rate_capacity=_env_float("PLINTH_RATE_CAPACITY", 1200.0),
            rate_refill=_env_float("PLINTH_RATE_REFILL", 600.0),
            admin_token=os.environ.get("PLINTH_ADMIN_TOKEN", ""),
            static_dir=os.environ.get("PLINTH_STATIC_DIR", static),
        )
