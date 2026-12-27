"""Request-scoped correlation and token counts, without retaining prompt text."""
from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass


@dataclass
class RequestTelemetry:
    correlation_id: str
    input_tokens: int | None = None
    output_tokens: int | None = None

    def record_tokens(self, input_tokens: int | None, output_tokens: int | None) -> None:
        if input_tokens is not None:
            self.input_tokens = (self.input_tokens or 0) + int(input_tokens)
        if output_tokens is not None:
            self.output_tokens = (self.output_tokens or 0) + int(output_tokens)


_CURRENT: ContextVar[RequestTelemetry | None] = ContextVar("lumen_request_telemetry", default=None)


def current_request() -> RequestTelemetry | None:
    return _CURRENT.get()


def set_current_request(request: RequestTelemetry):
    return _CURRENT.set(request)


def reset_current_request(token) -> None:
    _CURRENT.reset(token)
