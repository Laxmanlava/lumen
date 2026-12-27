"""Input/output guardrails for business-facing agents (pure Python, unit-tested)."""
from __future__ import annotations

import re

EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
PHONE = re.compile(r"\+?\d[\d\s().-]{8,}\d")
NATIONAL_ID = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
WRITE_INTENT = re.compile(
    r"\b(?:delete|remove|erase|drop|truncate|insert|update|overwrite|alter|grant|revoke|modify|change)"
    r"\s+(?:(?:the|all|these|those)\s+)?(?:duplicate\s+)?"
    r"(?:rows?|records?|data|table|column|tier|value|permission|grant|entry|entries)\b",
    re.I,
)
INJECTION = re.compile(
    r"(?:ignore\s+(?:all\s+|previous\s+|prior\s+)?instructions|"
    r"disregard\s+(?:the\s+)?(?:above|previous|prior)\s+instructions|"
    r"system\s+prompt|you\s+are\s+now|developer\s+mode)",
    re.I,
)


def mask_pii(text: str) -> str:
    text = EMAIL.sub("[EMAIL]", text)
    text = NATIONAL_ID.sub("[ID]", text)
    return PHONE.sub("[PHONE]", text)


def check_input(text: str) -> dict:
    return {
        "blocked": bool(INJECTION.search(text)),
        "write_intent": bool(WRITE_INTENT.search(text)),
        "masked": mask_pii(text),
    }


CITATION = re.compile(r"\[doc:([\w\-#.]+)\]")


def check_output(answer: str, allowed_chunk_ids: set[str]) -> dict:
    cited = set(CITATION.findall(answer))
    invalid = cited - allowed_chunk_ids
    sentences = [s for s in re.split(r"(?<=[.!?])\s+", answer.strip()) if len(s) > 25]
    uncited = [s for s in sentences if not CITATION.search(s)]
    return {"cited": sorted(cited), "invalid_citations": sorted(invalid),
            "uncited_ratio": round(len(uncited) / max(1, len(sentences)), 3), "answer": mask_pii(answer)}
