"""Typed contracts between RCA agents (Pydantic, validated on every LLM output)."""
from __future__ import annotations

import operator
from typing import Annotated, Literal, TypedDict

from pydantic import BaseModel, Field

SPECIALISTS = ["data_profiler", "lineage_analyst", "rules_analyst", "code_analyst", "change_history_analyst"]


class Evidence(BaseModel):
    agent: str
    source: str = Field(description="table, file or tool that produced the observation")
    query_or_path: str
    observation: str
    row_count: int | None = None


class Hypothesis(BaseModel):
    root_cause_id: str = Field(description="short id, for example RC-1")
    statement: str
    layer: Literal["source", "bronze", "silver", "gold", "quality", "stewardship", "code", "unknown"]
    confidence: float = Field(ge=0, le=1)
    supporting_evidence: list[int] = Field(default_factory=list, description="indexes into the evidence list")


class TriageResult(BaseModel):
    category: Literal["data_quality", "pipeline_failure", "infrastructure", "access", "other"]
    severity: Literal["low", "medium", "high", "critical"]
    affected_rule: str | None
    summary: str


class RoutingDecision(BaseModel):
    next_agent: Literal["data_profiler", "lineage_analyst", "rules_analyst", "code_analyst", "change_history_analyst", "critic"]
    reason: str


class SpecialistFinding(BaseModel):
    summary: str
    hypotheses: list[Hypothesis] = Field(default_factory=list)
    confidence: float = Field(ge=0, le=1)


class Critique(BaseModel):
    accepted: bool
    gaps: list[str] = Field(default_factory=list)
    ranked_root_causes: list[str] = Field(default_factory=list)


class FixProposal(BaseModel):
    root_cause_id: str
    summary: str
    sql_patch: str
    code_patch: str
    risk: Literal["low", "medium", "high"]
    confidence: float = Field(ge=0, le=1)


class RCAState(TypedDict, total=False):
    incident_id: str
    incident: str
    triage: dict
    evidence: Annotated[list[dict], operator.add]          # append reducer: parallel specialists merge safely
    hypotheses: Annotated[list[dict], operator.add]
    visited: Annotated[list[str], operator.add]
    next_agent: str
    iterations: int
    critique: dict
    critic_rounds: int
    fixes: list[dict]
    approval: dict
    report: str
    tokens_used: int
