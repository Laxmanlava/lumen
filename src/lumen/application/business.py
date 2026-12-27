"""Application use case shared by the Streamlit consumer and service integrations."""
from __future__ import annotations

import logging
import time
import uuid

from lumen.application.contracts import AssistantResult, RetrievalResult
from lumen.application.intent import IntentSafetyPolicy
from lumen.application.telemetry import RequestTelemetry, reset_current_request, set_current_request

log = logging.getLogger(__name__)


class BusinessAssistant:
    def __init__(self, *, safety, retrieval, diagnostics, answer, policy=None):
        self.safety, self.retrieval, self.diagnostics, self.answer = safety, retrieval, diagnostics, answer
        self.policy = policy or IntentSafetyPolicy(safety, diagnostics)

    def ask(self, question: str, *, page: int = 1, page_size: int = 100) -> AssistantResult:
        telemetry = RequestTelemetry(uuid.uuid4().hex)
        context_token = set_current_request(telemetry)
        started = time.monotonic()
        status = "ok"
        try:
            assessment = self.policy.assess(question)
            if assessment.blocked:
                result = AssistantResult(self.safety.refuse_blocked(), RetrievalResult(),
                                         correlation_id=telemetry.correlation_id)
            elif assessment.intent == "out_of_scope":
                result = AssistantResult(self.safety.refuse_out_of_scope(), RetrievalResult(),
                                         correlation_id=telemetry.correlation_id)
            else:
                retrieval = (
                    self.retrieval.retrieve(assessment.question)
                    if assessment.intent in {"docs", "both"} else RetrievalResult()
                )
                diagnostic = (
                    self.diagnostics.for_question(assessment.question, page=page, page_size=page_size)
                    if assessment.intent in {"status", "both"} else None
                )
                response = self.answer.answer(
                    assessment.question, retrieval, diagnostic, write_intent=assessment.write_intent
                )
                result = AssistantResult(response, retrieval, diagnostic, telemetry.correlation_id)
            return result
        except Exception:
            status = "error"
            raise
        finally:
            log.info("assistant_request", extra={
                "correlation_id": telemetry.correlation_id,
                "status": status,
                "latency_ms": round((time.monotonic() - started) * 1000, 2),
                "input_tokens": telemetry.input_tokens,
                "output_tokens": telemetry.output_tokens,
            })
            reset_current_request(context_token)

