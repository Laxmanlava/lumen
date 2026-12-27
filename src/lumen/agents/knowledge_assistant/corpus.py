"""Synthetic knowledge corpus: runbooks, rule catalogue, data dictionary, FAQs and post-mortems.
Built from docs/ and conf/ in this repository plus generated FAQs. No external or real documents."""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]

FAQS = [
    ("FAQ-01", "Why is my engagement missing from the regulatory refresh?",
     "The CRR includes an engagement when it has an in-scope period for the dataset year and is not soft-deleted in ERA. "
     "Low LINKS client linkage confidence (below 0.80) is recorded and reported by CRR validation CV-02; it does not filter "
     "the engagement out. Quality quarantine is recorded separately and does not filter the CRR. Use the engagement status "
     "lookup to inspect scope, deletion, linkage confidence and associated quarantine rules."),
    ("FAQ-02", "What does reporting tier mean?",
     "reporting_tier is a KAR attribute that classifies an audited entity for regulatory reporting: TIER_A (large regulated), "
     "TIER_B, TIER_C or EXEMPT. A regulated issuer (regulated_issuer_flag = Y) must never have a NULL tier (CRR rule CV-07)."),
    ("FAQ-03", "Who can correct a reporting tier?",
     "Only members of the lumen-stewards group, through the Stewardship Console. Every change is logged in stewardship_change_log "
     "with a process type (Correction or ManualOverride). Agents may only propose fixes. They never apply them."),
    ("FAQ-04", "How often is the CRR refreshed?",
     "The CRR runs after each KAR load (quarterly) and on demand. Critical validation results are stored in crr_validation_results."),
]

POSTMORTEMS = [
    ("PM-2026-07", "Post-mortem: duplicate in-scope periods",
     "Root cause: steward and rule engine both selected a period for 0.4% of engagements. Fix: unique constraint check CV-01 and "
     "steward UI warning. Detection time reduced from 9 days to 1 hour by the RCA agent."),
]


def _split_markdown(doc_id: str, text: str, max_chars: int = 2400, overlap: int = 300):
    """Heading-aware chunking: split on ## headings, then window long sections with overlap."""
    sections = re.split(r"\n(?=#{1,3} )", text)
    chunks = []
    for sec in sections:
        title = sec.strip().splitlines()[0].lstrip("# ").strip() if sec.strip() else doc_id
        i = 0
        while i < len(sec):
            chunks.append({"title": title, "content": sec[i:i + max_chars]})
            i += max_chars - overlap
    return [{"chunk_id": f"{doc_id}#{n}", "doc_id": doc_id, **c} for n, c in enumerate(chunks) if c["content"].strip()]


def build_chunks() -> list[dict]:
    out = []
    runbook = (ROOT / "docs/RUNBOOK.md").read_text(encoding="utf-8")
    for part in re.split(r"\n(?=## RB-)", runbook):
        m = re.match(r"## (RB-\d+)", part)
        if m:
            out += [dict(c, doc_type="runbook", app="platform") for c in _split_markdown(m.group(1), part)]
    architecture = (ROOT / "docs/ARCHITECTURE.md").read_text(encoding="utf-8")
    match = re.search(r"(?ms)^## Data dictionary\s*\n(.*?)(?=^## |\Z)", architecture)
    if match is None:
        raise RuntimeError("Architecture document has no Data dictionary section")
    out += [dict(c, doc_type="data_dictionary", app="all") for c in _split_markdown("DATA_MODEL", match.group(1))]
    out += [dict(c, doc_type="rules", app="quality") for c in _split_markdown(
        "DQ_RULES", (ROOT / "conf/dq_rules.yml").read_text(encoding="utf-8")
    )]
    for fid, q, a in FAQS:
        out.append({"chunk_id": f"{fid}#0", "doc_id": fid, "title": q, "content": f"Q: {q}\nA: {a}", "doc_type": "faq", "app": "all"})
    for pid, t, body in POSTMORTEMS:
        out.append({"chunk_id": f"{pid}#0", "doc_id": pid, "title": t, "content": body, "doc_type": "postmortem", "app": "crr"})
    return out
