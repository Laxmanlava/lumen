"""Knowledge Assistant: Lumen corpus + BM25 + ACL + guardrails. Claude answers if ANTHROPIC_API_KEY is set, else extractive."""
import json, os, sys, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from lumen.agents.guardrails import check_input, check_output
from lumen.agents.knowledge_assistant.corpus import build_chunks
from lumen.agents.knowledge_assistant.index import bm25_scores

CHUNKS = build_chunks()
RESTRICTED = {"postmortem": "data_office"}

def _claude(q, top):
    ctx = "\n\n".join(f"[doc:{c['chunk_id']}] {c['content']}" for c in top)
    body = {"model": os.getenv("LUMEN_MODEL", "claude-haiku-5-5"), "max_tokens": 600,
            "system": "Answer only from the context. End every sentence with its [doc:id] citation. If unsupported, say you do not know.",
            "messages": [{"role": "user", "content": f"{ctx}\n\nQuestion: {q}"}]}
    req = urllib.request.Request("https://api.anthropic.com/v1/messages", json.dumps(body).encode(),
        {"x-api-key": os.environ["ANTHROPIC_API_KEY"], "anthropic-version": "2023-06-01", "content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return "".join(b.get("text", "") for b in json.load(r)["content"])

def ask(q, groups):
    guard = check_input(q)
    if guard["blocked"] or guard["write_intent"]:
        return {"status": "blocked", "retrieved": [], "answer": "Request refused."}
    q = guard["masked"]
    allowed = [c for c in CHUNKS if RESTRICTED.get(c["doc_type"], "all_staff") in groups]   # filter BEFORE ranking
    scores = bm25_scores(q, [c["title"] + " " + c["content"] for c in allowed])
    top = [c for s, c in sorted(zip(scores, allowed), key=lambda x: -x[0])[:5] if s > 0]
    if not top:
        return {"status": "no_answer", "retrieved": [], "answer": "No supporting document found."}
    mode = "claude" if os.getenv("ANTHROPIC_API_KEY") else "extractive"
    text = _claude(q, top) if mode == "claude" else f"{top[0]['content'][:600]} [doc:{top[0]['chunk_id']}]"
    out = check_output(text, {c["chunk_id"] for c in top})
    if out["invalid_citations"] or not out["cited"]:
        return {"status": "no_answer", "retrieved": [], "answer": "Answer failed the citation check."}
    return {"status": "ok", "mode": mode, "retrieved": [c["doc_id"] for c in top], "answer": out["answer"]}

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            q = json.loads(self.rfile.read(int(self.headers["content-length"])))["q"]
            code, res = 200, ask(q, ["all_staff"])   # groups are set server-side, never taken from the caller
        except Exception as e:
            code, res = 400, {"error": type(e).__name__}
        self.send_response(code); self.send_header("content-type", "application/json"); self.end_headers()
        self.wfile.write(json.dumps(res).encode())

if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
