"""Stable data contracts between assistant services and their consumers."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class InputAssessment:
    question: str
    blocked: bool = False
    write_intent: bool = False
    intent: str = "docs"


@dataclass(frozen=True)
class RetrievalResult:
    chunks: list[dict] = field(default_factory=list)
    context: str = ""
    allowed_citations: frozenset[str] = frozenset()


@dataclass(frozen=True)
class DiagnosticResult:
    kind: str
    rows: list[dict] = field(default_factory=list)
    root_cause_counts: dict[str, int] = field(default_factory=dict)
    total_count: int | None = None
    page: int = 1
    page_size: int | None = None

    @property
    def count(self) -> int:
        return len(self.rows) if self.total_count is None else self.total_count

    def evidence(self) -> dict:
        return {
            "kind": self.kind,
            "count": self.count,
            "page": self.page,
            "page_size": self.page_size,
            "root_cause_counts": self.root_cause_counts,
            "rows": self.rows,
        }


@dataclass(frozen=True)
class AnswerResponse:
    answer: str
    citations: list[str] = field(default_factory=list)
    confidence: float = 0.0
    invalid_citations: list[str] = field(default_factory=list)
    uncited_ratio: float = 0.0


@dataclass(frozen=True)
class AssistantResult:
    response: AnswerResponse
    retrieval: RetrievalResult
    diagnostics: DiagnosticResult | None = None
    correlation_id: str = ""
