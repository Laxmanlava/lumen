# ADR-004: Tiered model routing (Haiku → Sonnet)
* **Status**: Accepted
* **Decision**: Haiku for classification, routing, extraction, and summarisation. Sonnet for planning,
  critique, synthesis, and code. Fallback on timeout or schema failure.
* **Result (offline eval, synthetic)**: 71% lower token cost and comparable root-cause recall, compared
  with Sonnet for every call.
