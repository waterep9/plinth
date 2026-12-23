"""自实现 Prometheus 文本指标：线程安全计数器 + 渲染时注入数据库 gauge。"""

from __future__ import annotations

import threading
from typing import Any


def _escape(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(labels: dict[str, Any] | None) -> str:
    if not labels:
        return ""
    parts = [f'{k}="{_escape(v)}"' for k, v in sorted(labels.items())]
    return "{" + ",".join(parts) + "}"


def _num(value: float) -> str:
    value = float(value)
    if value.is_integer():
        return str(int(value))
    return f"{value:.6f}".rstrip("0").rstrip(".")


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}

    def inc(self, name: str, labels: dict[str, Any] | None = None, value: float = 1.0) -> None:
        key = (name, tuple(sorted((str(k), str(v)) for k, v in (labels or {}).items())))
        with self._lock:
            self._counters[key] = self._counters.get(key, 0.0) + float(value)

    def get(self, name: str, labels: dict[str, Any] | None = None) -> float:
        key = (name, tuple(sorted((str(k), str(v)) for k, v in (labels or {}).items())))
        with self._lock:
            return self._counters.get(key, 0.0)

    def snapshot(self) -> list[tuple[str, dict[str, str], float]]:
        with self._lock:
            items = list(self._counters.items())
        return [(name, dict(labels), value) for (name, labels), value in items]

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()


class MetricsRenderer:
    def __init__(self) -> None:
        self._families: dict[str, tuple[str, list[str]]] = {}

    def gauge(self, name: str, help_text: str, samples: list[tuple[dict[str, Any] | None, float]]) -> None:
        self._add(name, "gauge", help_text, samples)

    def counter_family(self, name: str, help_text: str,
                       samples: list[tuple[dict[str, Any] | None, float]]) -> None:
        self._add(name, "counter", help_text, samples)

    def _add(self, name: str, kind: str, help_text: str,
             samples: list[tuple[dict[str, Any] | None, float]]) -> None:
        if not samples:
            return
        lines: list[str] = []
        for labels, value in sorted(samples, key=lambda item: tuple(sorted((item[0] or {}).items()))):
            lines.append(f"{name}{_labels(labels)} {_num(value)}")
        self._families[name] = (kind, [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}"] + lines)

    def render(self) -> str:
        out: list[str] = []
        for name in sorted(self._families):
            out.extend(self._families[name][1])
        text = "\n".join(out)
        return text + ("\n" if text else "")
