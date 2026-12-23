"""API Key 生成与校验、作用域、Principal 与每 Key 令牌桶限流。"""

from __future__ import annotations

import hashlib
import hmac
import math
import secrets
import threading
from dataclasses import dataclass

SCOPES = ("*", "read", "write", "approve", "audit", "metrics", "admin")
MAX_KEY_NAME = 64


def hash_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()


def generate_key() -> tuple[str, str, str, str, str]:
    """返回 (key_id, prefix, digest, token, secret)。"""
    key_id = "k_" + secrets.token_hex(6)
    prefix = secrets.token_hex(4)
    secret = secrets.token_urlsafe(24)
    token = f"pl_{prefix}.{secret}"
    return key_id, prefix, hash_secret(secret), token, secret


def parse_token(token: str) -> tuple[str, str] | None:
    if not token or not token.startswith("pl_") or "." not in token:
        return None
    body = token[3:]
    prefix, _, secret = body.partition(".")
    if len(prefix) != 8 or not prefix or not secret:
        return None
    try:
        int(prefix, 16)
    except ValueError:
        return None
    return prefix, secret


def normalize_scopes(scopes: list[str] | tuple[str, ...]) -> list[str]:
    if not isinstance(scopes, (list, tuple)):
        raise ValueError("scopes 必须是数组")
    seen: list[str] = []
    for scope in scopes:
        if not isinstance(scope, str) or scope not in SCOPES:
            raise ValueError(f"未知作用域: {scope!r}")
        if scope not in seen:
            seen.append(scope)
    if not seen:
        raise ValueError("至少需要一个作用域")
    if "*" in seen:
        return ["*"]
    return sorted(seen)


@dataclass(frozen=True)
class Principal:
    id: str
    prefix: str
    name: str
    scopes: frozenset[str]

    @property
    def actor(self) -> str:
        return f"key:{self.prefix}"

    def allows(self, *required: str) -> bool:
        if not required:
            return True
        if "*" in self.scopes:
            return True
        return any(scope in self.scopes for scope in required)


class TokenBucket:
    def __init__(self, capacity: float, refill_per_sec: float) -> None:
        self.capacity = float(capacity)
        self.refill = float(refill_per_sec)
        self._tokens = float(capacity)
        self._last: float | None = None
        self._lock = threading.Lock()

    def _refill(self, now: float) -> None:
        if self._last is None:
            self._last = now
            return
        if self.refill > 0 and now > self._last:
            self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.refill)
        self._last = now

    def take(self, now: float) -> tuple[bool, float]:
        with self._lock:
            self._refill(now)
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return True, 0.0
            if self.refill <= 0:
                return False, 1.0
            wait = (1.0 - self._tokens) / self.refill
            return False, max(0.001, math.ceil(wait * 1000.0) / 1000.0)


class RateLimiter:
    def __init__(self, capacity: float, refill_per_sec: float) -> None:
        self.capacity = float(capacity)
        self.refill = float(refill_per_sec)
        self._buckets: dict[str, TokenBucket] = {}
        self._lock = threading.Lock()

    def check(self, key: str, now: float) -> tuple[bool, float]:
        with self._lock:
            bucket = self._buckets.get(key)
            if bucket is None:
                bucket = TokenBucket(self.capacity, self.refill)
                self._buckets[key] = bucket
        return bucket.take(now)


def digest_matches(expected_hex: str, secret: str) -> bool:
    return hmac.compare_digest(expected_hex, hash_secret(secret))
