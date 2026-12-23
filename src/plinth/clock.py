"""可注入时钟：生产用墙上时间，测试用可推进的手动时钟。"""

from __future__ import annotations

import time


class Clock:
    def now(self) -> float:
        return time.time()


class ManualClock(Clock):
    """测试用时钟：只在你调用 advance/now 时前进。"""

    def __init__(self, start: float = 1_800_000_000.0) -> None:
        self._now = float(start)

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> float:
        self._now += float(seconds)
        return self._now

    def set(self, ts: float) -> float:
        self._now = float(ts)
        return self._now
