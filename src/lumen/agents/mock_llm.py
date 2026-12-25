"""Deterministic scripted chat model for tests and offline demos (no endpoint calls)."""
from __future__ import annotations


class _Raw:
    usage_metadata = {"input_tokens": 100, "output_tokens": 50}


class MockChatModel:
    def __init__(self, role: str):
        self.role = role
        self._schema = None

    def with_structured_output(self, schema, include_raw: bool = False):
        m = MockChatModel(self.role)
        m._schema = schema
        return m

    def invoke(self, messages):
        from lumen.agents.mock_responses import respond
        parsed = respond(self._schema, messages)
        return {"raw": _Raw(), "parsed": parsed, "parsing_error": None}
