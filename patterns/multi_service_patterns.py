"""Data, change and recovery patterns across many services. Standard library only.

    python multi_service_patterns.py
"""
import hashlib, hmac, json


# ------------------------------------------------------------------- M1 saga
def run_saga(steps, log):
    """steps: (name, do, undo). undo=None marks the point of no return."""
    pivot = next((i for i, s in enumerate(steps) if s[2] is None), len(steps))
    for i, (name, do, _) in enumerate(steps):
        if name in log:
            continue                              # finished before a crash
        try:
            do()
            log.append(name)
        except Exception:
            if i > pivot:
                return "retry"                    # past the pivot: only forward
            for back, _, undo in reversed(steps[:i]):
                if back in log and f"undo:{back}" not in log:
                    undo()
                    log.append(f"undo:{back}")
            return "cancelled"
    return "completed"


# ---------------------------------------------------------- M2 outbox relay
def commit(claims, claim_id, change, event):
    claim = claims.get(claim_id, {"pending": []})
    claims[claim_id] = {**claim, **change,        # one atomic write to one record
                        "pending": claim["pending"] + [event]}


def relay(claims, publish):
    for claim in claims.values():
        while claim["pending"]:
            publish(claim["pending"][0])          # may raise: retried next time
            claim["pending"].pop(0)               # a crash here repeats, never loses


# ---------------------------------------------------------- M3 reconciliation
def reconcile(ours, theirs, now, grace=300):
    """Both map key -> list of (amount, time)."""
    findings = []
    for key in sorted(ours.keys() | theirs.keys()):
        mine, other = ours.get(key, []), theirs.get(key, [])
        if any(now - t < grace for _, t in mine + other):
            continue                              # still settling: look again later
        if len(other) > max(1, len(mine)):
            findings.append((key, "duplicate"))
        elif not other:
            findings.append((key, "missing there"))
        elif not mine:
            findings.append((key, "missing here"))
        elif sum(a for a, _ in mine) != sum(a for a, _ in other):
            findings.append((key, "amounts differ"))
    return findings


# -------------------------------------------------------- M4 read your writes
def read(key, seen_version, replica, primary):
    row = replica.get(key, {"version": 0})
    if row["version"] >= seen_version:
        return row, "replica"
    return primary[key], "primary"


# ------------------------------------------------------ M5 expand and contract
PHASES = {                  # writes            reads
    "expand":   (("old", "new"), "old"),
    "backfill": (("old", "new"), "old"),
    "switch":   (("old", "new"), "new"),
    "contract": (("new",),       "new"),
}


def next_phase(phase, mismatches, old_readers):
    order = list(PHASES)
    if phase == "backfill" and mismatches:
        return phase                              # the copies do not agree yet
    if phase == "switch" and old_readers:
        return phase                              # someone still reads the old form
    return order[min(order.index(phase) + 1, len(order) - 1)]


# ------------------------------------------------------ M6 health and draining
class Health:
    def __init__(self): self.stuck = self.warm = self.draining = False; self.active = 0

    def live(self): return not self.stuck         # false = restart me
    def ready(self): return self.warm and not self.draining    # false = no new traffic
    def may_exit(self): return self.draining and self.active == 0


# ----------------------------------------------------------- M7 slow start
def ramp(seconds_since_recovery, full_rate, floor=0.05, period=300):
    share = min(1.0, max(floor, seconds_since_recovery / period))
    return full_rate * share


# ---------------------------------------------------------- M8 kill switch
class Switches:
    def __init__(self, safe): self.safe, self.values = safe, {}

    def on(self, name, tenant=None) -> bool:
        for scope in ((name, None), (name, tenant)):
            if self.values.get(scope) is False:   # any "off" wins
                return False
        return self.values.get((name, tenant), self.values.get((name, None), self.safe[name]))


# ------------------------------------------------------- M9 scoped delegation
def issue(secret, user, service, action, resource, expires):
    body = json.dumps([user, service, action, resource, expires])
    return body, hmac.new(secret, body.encode(), hashlib.sha256).hexdigest()


def permitted(secret, token, service, action, resource, now, user_can):
    body, signature = token
    expected = hmac.new(secret, body.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(signature, expected):
        return False
    user, *scope, expires = json.loads(body)
    return (scope == [service, action, resource] and now < expires
            and user_can(user, action, resource))  # the person's own rights still apply


# ---------------------------------------------------------- M10 restore drill
def restore_drill(backup_time, failure_time, restored_at, checks, max_loss, max_down):
    problems = [name for name, passed in checks.items() if not passed]
    if failure_time - backup_time > max_loss: problems.append("too much data lost")
    if restored_at - failure_time > max_down: problems.append("too slow")
    return problems


def raises(e, f, *a):
    try: f(*a)
    except e: return True
    return False


def main():
    trail = []; ok = lambda n: lambda: trail.append(n)
    def bad(): raise ConnectionError
    steps = [("reserve", ok("r"), ok("-r")), ("charge", bad, ok("-c")), ("ship", ok("s"), None)]
    log = []; assert run_saga(steps, log) == "cancelled" and trail == ["r", "-r"]
    trail.clear(); log = []
    fwd = [("reserve", ok("r"), ok("-r")), ("pay", ok("p"), None), ("notify", bad, ok("x"))]
    assert run_saga(fwd, log) == "retry" and trail == ["r", "p"]
    fwd[2] = ("notify", ok("n"), ok("x")); assert run_saga(fwd, log) == "completed" and trail == ["r", "p", "n"]
    pv = [("reserve", ok("r"), ok("-r")), ("pay", bad, None)]; trail.clear()
    assert run_saga(pv, []) == "cancelled" and trail == ["r", "-r"]
    db, got = {}, []; commit(db, "C1", {"state": "filed"}, "e1"); commit(db, "C1", {"state": "assessed"}, "e2")
    assert db["C1"] == {"state": "assessed", "pending": ["e1", "e2"]}
    assert raises(ConnectionError, relay, db, lambda e: bad()); relay(db, got.append); relay(db, got.append)
    assert got == ["e1", "e2"] and db["C1"]["pending"] == []
    ours = {"a": [(5, 0)], "b": [(5, 0)], "c": [(5, 0)], "e": [(5, 0)], "f": [(5, 990)], "g": [(5, 0)]}
    theirs = {"a": [(5, 0)], "b": [(5, 0), (5, 1)], "d": [(5, 0)], "e": [(9, 0)], "g": [(5, 0)]}
    assert reconcile(ours, theirs, 1000) == [("b", "duplicate"), ("c", "missing there"), ("d", "missing here"), ("e", "amounts differ")]
    assert read("k", 2, {"k": {"version": 1}}, {"k": {"version": 2}})[1] == "primary"
    assert read("k", 1, {"k": {"version": 1}}, {})[1] == "replica"
    assert next_phase("backfill", 3, 0) == "backfill" and next_phase("backfill", 0, 0) == "switch"
    assert next_phase("switch", 0, 1) == "switch" and next_phase("switch", 0, 0) == "contract" == next_phase("contract", 0, 0)
    h = Health(); assert h.live() and not h.ready(); h.warm = True; assert h.ready()
    h.draining, h.active = True, 1; assert h.live() and not h.ready() and not h.may_exit(); h.active = 0; assert h.may_exit()
    assert [ramp(s, 1000) for s in (0, 150, 900)] == [50, 500, 1000]
    s = Switches({"auto_pay": False}); assert not s.on("auto_pay", "t1")
    s.values[("auto_pay", None)] = True; s.values[("auto_pay", "t2")] = False
    assert s.on("auto_pay", "t1") and not s.on("auto_pay", "t2")
    s.values[("auto_pay", "t1")] = True; s.values[("auto_pay", None)] = False; assert not s.on("auto_pay", "t1")
    k = b"test-only"; t = issue(k, "ana", "claims", "read", "C1", 100); can = lambda u, a, r: u == "ana"
    assert permitted(k, t, "claims", "read", "C1", 50, can)
    for args in (("pay", "read", "C1", 50, can), ("claims", "write", "C1", 50, can), ("claims", "read", "C2", 50, can),
                 ("claims", "read", "C1", 100, can), ("claims", "read", "C1", 50, lambda *_: False)):
        assert not permitted(k, t, *args)
    assert not permitted(k, (t[0].replace("C1", "C2"), t[1]), "claims", "read", "C2", 50, can)
    assert restore_drill(0, 10, 40, {"totals match": True}, 15, 60) == []
    assert restore_drill(0, 20, 90, {"totals match": False}, 15, 60) == ["totals match", "too much data lost", "too slow"]
    print("all 10 multi-service patterns pass")


if __name__ == "__main__": main()
