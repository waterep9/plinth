"""统一领域异常：API 层映射为结构化 JSON 错误。"""

from __future__ import annotations

from typing import Any


class ApiError(Exception):
    def __init__(self, status_code: int, code: str, message: str = "",
                 extra: dict[str, Any] | None = None) -> None:
        self.status_code = int(status_code)
        self.code = code
        self.message = message or code
        self.extra = extra or {}
        super().__init__(self.message)

    def as_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {"error": self.code, "message": self.message}
        body.update(self.extra)
        return body


class DomainFailure(Exception):
    """执行期确定性失败：不重试，直接把发布单标记为 failed。"""

    def __init__(self, code: str, message: str = "",
                 detail: dict[str, Any] | None = None) -> None:
        self.code = code
        self.message = message or code
        self.detail = detail or {}
        super().__init__(self.message)


class RetryableFailure(Exception):
    """执行期暂时性失败：作业退避重排，由下一次认领继续。"""

    def __init__(self, message: str = "transient failure") -> None:
        self.message = message
        super().__init__(self.message)


class LeaseLost(Exception):
    """作业租约已被其他 worker 抢占（或已归还）：当前持有者必须立即停手。"""


class CancelledDuringStep(Exception):
    """回填步骤在批次边界观察到取消请求。"""

    def __init__(self, detail: dict[str, Any] | None = None) -> None:
        self.detail = detail or {}
        super().__init__("cancelled")
