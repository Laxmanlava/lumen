"""Hash-chained evidence ledger (extends the LedgerLens ledger): editing or removing an inner item breaks verify()."""
import hashlib, json

def _h(body):
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()

class Ledger:
    def __init__(self):
        self.items = []

    def check(self, claim, expected, actual):
        body = {"id": f"EV-{len(self.items)+1:03}", "claim": claim, "expected": expected, "actual": actual,
                "passed": expected == actual, "prev": self.head}
        self.items.append({**body, "hash": _h(body)})

    @property
    def head(self):
        return self.items[-1]["hash"] if self.items else "genesis"

def verify(items, head):
    prev = "genesis"
    for it in items:
        body = {k: v for k, v in it.items() if k != "hash"}
        if body["prev"] != prev or _h(body) != it["hash"]:
            return False
        prev = it["hash"]
    return prev == head
