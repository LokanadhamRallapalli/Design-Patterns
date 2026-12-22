"""Advanced event-driven patterns for AI-native microservices.

Runs offline with the standard library: python event_driven_patterns.py
In-memory structures stand in for the broker and databases.
"""
import hashlib
import json
from collections import defaultdict, deque


# ------------------------------------------- 1. Event sourcing, recorded decision
class ConflictError(Exception): pass


class EventStore:
    def __init__(self): self.streams = defaultdict(list)

    def append(self, stream, expected, event):
        if len(self.streams[stream]) != expected:
            raise ConflictError(stream)           # someone else wrote first
        self.streams[stream].append(event)


def decide_once(store, claim_id, model):
    history = store.streams[claim_id]
    for event in history:
        if event["type"] == "assessment.recorded":
            return event["answer"]                # replay: never ask again
    answer = model(claim_id)
    store.append(claim_id, len(history),
                 {"type": "assessment.recorded", "answer": answer})
    return answer


# ------------------------------------------------- 2. CQRS projection by version
class Projection:
    def __init__(self): self.rows = {}

    def apply(self, event) -> str:
        have = self.rows.get(event["id"], {"version": 0})["version"]
        if event["version"] <= have:
            return "duplicate"
        if event["version"] > have + 1:
            return "gap"                          # do not apply: fetch the missing ones
        self.rows[event["id"]] = {"version": event["version"], **event["data"]}
        return "applied"


# ---------------------------------------------------------------- 3. Upcaster
UPCASTERS = {
    ("claim.filed", 1): lambda d: {**d, "currency": "USD"},
    ("claim.filed", 2): lambda d: {**{k: v for k, v in d.items() if k != "amount"},
                                   "amount_cents": round(d["amount"] * 100)},
}


def upcast(event):
    kind, version, data = event["type"], event["schema"], event["data"]
    while (kind, version) in UPCASTERS:
        data, version = UPCASTERS[kind, version](data), version + 1
    return {**event, "schema": version, "data": data}


# ----------------------------------------------------- 4. Process manager
class ClaimProcess:
    """Reacts to events AND to events that never came."""
    NEEDED = {"photo.assessed", "coverage.checked"}

    def __init__(self, deadline): self.got, self.deadline, self.closed = set(), deadline, False

    def on(self, event_type):
        if self.closed:
            return None                           # late or repeated: ignore
        self.got.add(event_type)
        if self.NEEDED <= self.got:
            self.closed = True
            return "decide.claim"

    def tick(self, now):
        if not self.closed and now >= self.deadline:
            self.closed = True
            return "refer.to_adjuster"


# ------------------------------------------------- 5. Keyed dead-letter parking
class KeyedConsumer:
    def __init__(self, handle, attempts=3):
        self.handle, self.attempts, self.parked = handle, attempts, defaultdict(deque)

    def on(self, event):
        key = event["key"]
        if key in self.parked:
            self.parked[key].append(event)        # keep order behind the failure
            return
        for _ in range(self.attempts):
            try:
                return self.handle(event)
            except ValueError:
                pass
        self.parked[key].append(event)

    def replay(self, key):
        waiting = self.parked.pop(key, deque())
        while waiting:
            self.on(waiting.popleft())


# ----------------------------------------------------------- 6. Claim check
class BlobStore:
    def __init__(self): self.blobs = {}

    def put(self, data: bytes) -> dict:
        digest = hashlib.sha256(data).hexdigest()
        self.blobs[digest] = data
        return {"ref": digest, "size": len(data)}

    def get(self, ticket: dict) -> bytes:
        data = self.blobs[ticket["ref"]]
        if hashlib.sha256(data).hexdigest() != ticket["ref"]:
            raise ValueError("payload changed since the event was published")
        return data


# ---------------------------------------------------- 7. Event-time window
class FraudWindow:
    def __init__(self, size, lateness):
        self.size, self.lateness = size, lateness
        self.counts, self.watermark, self.late = defaultdict(int), 0, []

    def on(self, event_time):
        start = event_time // self.size * self.size
        if start + self.size <= self.watermark:
            self.late.append(event_time)          # window closed: correct separately
            return []
        self.counts[start] += 1
        self.watermark = max(self.watermark, event_time - self.lateness)
        closed = [s for s in sorted(self.counts) if s + self.size <= self.watermark]
        return [(s, self.counts.pop(s)) for s in closed]


# ------------------------------------------------------- 8. Semantic router
TOPICS = {"claims.auto", "claims.home"}


def route(event, model, min_score=0.8):
    topic, score = model(event["text"])           # the model proposes
    if topic not in TOPICS or score < min_score:  # code decides
        topic = "claims.triage"
    return {**event, "topic": topic, "routed_by": "router-v3"}


# --------------------------------------------------- 9. Causation and hop limit
def caused_by(parent, event_type, max_hops=6):
    hops = parent["hops"] + 1
    if hops > max_hops:
        raise RuntimeError(f"event loop stopped: {parent['correlation']}")
    seed = json.dumps([parent["id"], event_type])
    return {"id": hashlib.sha256(seed.encode()).hexdigest()[:16],   # stable on retry
            "type": event_type, "causation": parent["id"],
            "correlation": parent["correlation"], "hops": hops}


# -------------------------------------------------- 10. Admission control
class RetryBudget:
    def __init__(self, ratio=0.1, cap=10): self.ratio, self.cap, self.tokens = ratio, cap, 0.0

    def on_first_try(self): self.tokens = min(self.cap, self.tokens + self.ratio)

    def may_retry(self):
        if self.tokens < 1 - 1e-9:
            return False
        self.tokens -= 1
        return True


def raises(err, fn, *a):
    try: fn(*a)
    except err: return True
    return False


def main():
    s, calls = EventStore(), []
    model = lambda c: calls.append(c) or f"answer-{len(calls)}"
    assert decide_once(s, "C1", model) == decide_once(s, "C1", model) == "answer-1" and len(calls) == 1
    assert raises(ConflictError, s.append, "C1", 0, {})
    p = Projection(); e = lambda v: {"id": "C1", "version": v, "data": {"state": v}}
    assert [p.apply(e(v)) for v in (1, 1, 3, 2, 3)] == ["applied", "duplicate", "gap", "applied", "applied"]
    old = {"type": "claim.filed", "schema": 1, "data": {"amount": 19.99}}
    assert upcast(old) == {"type": "claim.filed", "schema": 3, "data": {"currency": "USD", "amount_cents": 1999}}
    assert upcast(upcast(old)) == upcast(old)
    c = ClaimProcess(10); assert c.on("photo.assessed") is None and c.on("coverage.checked") == "decide.claim"
    assert c.tick(99) is None and c.on("photo.assessed") is None
    c = ClaimProcess(10); c.on("photo.assessed"); assert c.tick(9) is None and c.tick(10) == "refer.to_adjuster"
    seen, broken = [], [True]
    def handle(ev):
        if ev["n"] == 1 and broken[0]: raise ValueError
        seen.append((ev["key"], ev["n"]))
    k = KeyedConsumer(handle)
    for ev in ({"key": "A", "n": 1}, {"key": "B", "n": 9}, {"key": "A", "n": 2}): k.on(ev)
    assert seen == [("B", 9)]
    k.replay("A"); assert seen == [("B", 9)] and [x["n"] for x in k.parked["A"]] == [1, 2]
    broken[0] = False; k.replay("A"); assert seen == [("B", 9), ("A", 1), ("A", 2)]
    b = BlobStore(); t = b.put(b"photo"); assert b.get(t) == b"photo"
    b.blobs[t["ref"]] = b"forged"; assert raises(ValueError, b.get, t)
    w = FraudWindow(10, 5)
    assert [w.on(x) for x in (1, 12, 8, 16)] == [[], [], [], [(0, 2)]] and w.on(3) == [] and w.late == [3]
    ev = {"text": "x"}
    assert route(ev, lambda _: ("claims.auto", .9))["topic"] == "claims.auto"
    assert route(ev, lambda _: ("payments", .99))["topic"] == route(ev, lambda _: ("claims.home", .3))["topic"] == "claims.triage"
    root = {"id": "e0", "correlation": "C1", "hops": 0}
    assert caused_by(root, "x") == caused_by(root, "x") and caused_by(root, "x")["id"] != caused_by(root, "y")["id"]
    def loop(ev):
        while True: ev = caused_by(ev, "ping")
    assert raises(RuntimeError, loop, root)
    r = RetryBudget(); [r.on_first_try() for _ in range(20)]
    assert [r.may_retry() for _ in range(3)] == [True, True, False]
    print("all 10 event-driven patterns pass")


if __name__ == "__main__": main()
