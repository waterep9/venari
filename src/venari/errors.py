"""统一的 API 错误模型。"""

from __future__ import annotations

from typing import Any


class ApiError(Exception):
    """可直接序列化为 HTTP 响应的业务异常。"""

    status_code = 400
    code = "bad_request"

    def __init__(self, message: str, *, status_code: int | None = None,
                 code: str | None = None, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        if status_code is not None:
            self.status_code = status_code
        if code is not None:
            self.code = code
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details:
            payload["details"] = self.details
        return {"error": payload}


class NotFound(ApiError):
    status_code = 404
    code = "not_found"


class Conflict(ApiError):
    status_code = 409
    code = "conflict"


class Unauthorized(ApiError):
    status_code = 401
    code = "unauthorized"


class Forbidden(ApiError):
    status_code = 403
    code = "forbidden"


class TooManyRequests(ApiError):
    status_code = 429
    code = "rate_limited"


class BadRequest(ApiError):
    status_code = 400
    code = "bad_request"


class QueryTimeout(ApiError):
    """查询预算耗尽；上层捕获后返回部分结果。"""

    status_code = 408
    code = "query_timeout"


class Unavailable(ApiError):
    status_code = 503
    code = "unavailable"
