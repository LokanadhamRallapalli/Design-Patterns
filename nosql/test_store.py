"""Needs a replica set: python test_store.py mongodb://127.0.0.1:27101,...  """
import sys, time, threading
from datetime import datetime, timedelta, timezone
from store import *
URI = sys.argv[1]; db = connect(URI); db.client.drop_database("claims"); db = connect(URI)
now = lambda: datetime.now(timezone.utc)
ev = lambda i, t="claim.filed": {"id": i, "type": t, "at": now()}
class Stop(Exception): pass

file_claim(db, "C1", 30000, ev("e1"))
def race(fn, n=20):
    out = []; ts = [threading.Thread(target=lambda: out.append(fn())) for _ in range(n)]
    [t.start() for t in ts]; [t.join() for t in ts]; return out
r = race(lambda: handle_event(db, "C1", "m1", "filed", "assessed", ev("e2", "claim.assessed")))
assert r.count("handled") == 1 and r.count("duplicate") == 19, r
assert handle_event(db, "C1", "m9", "filed", "assessed", ev("x")) == "not allowed"
c = db.claims.find_one({"_id": "C1"}); assert c["version"] == 2 and [e["id"] for e in c["pending"]] == ["e1", "e2"]
got = []
def boom(k, e): got.append(e["id"]); raise Stop
try: relay_once(db, boom)
except Stop: pass
assert relay_once(db, lambda k, e: got.append(e["id"])) == 2 and got == ["e1", "e1", "e2"] and relay_once(db, print) == 0

paid = {}; lock = threading.Lock(); calls = []
def pay(k, a):
    with lock: calls.append(k); return paid.setdefault(k, {"ref": len(paid) + 1})
def slow(k, a): pay(k, a); raise TimeoutError
A = {"amount_cents": 30000}
race(lambda: execute(db, "pay:C1", "pay", A, pay)); assert calls == ["pay:C1"]
assert execute(db, "pay:C1", "pay", A, pay) == ("succeeded", {"ref": 1})
assert execute(db, "pay:C2", "pay", A, slow)[0] == "unknown"
def at(p):
    def f(x):
        if x == p: raise Stop
    return f
for k, p in (("pay:C3", "before call"), ("pay:C4", "after call")):
    try: execute(db, k, "pay", A, pay, at(p)); assert 0
    except Stop: pass
    assert execute(db, k, "pay", A, pay)[0] == "started"
time.sleep(.05); settle(db, paid.get, 0)
assert [(d["_id"], d["status"]) for d in db.commands.find().sort("_id")] == [("pay:C1", "succeeded"), ("pay:C2", "succeeded"), ("pay:C3", "failed"), ("pay:C4", "succeeded")]

assert acquire(db, "index", "a", 600) == 1 and acquire(db, "index", "b", 600) is None and acquire(db, "index", "a", 600) == 1
time.sleep(.7); assert acquire(db, "index", "b", 600) == 2 and acquire(db, "index", "a", 600) is None
time.sleep(.7); wins = [w for w in race(lambda: acquire(db, "index", threading.current_thread().name, 5000)) if w]; assert wins == [3], wins
assert len([w for w in race(lambda: acquire(db, "new", threading.current_thread().name, 5000)) if w]) == 1

assert race(lambda: append_event(db, "C1", 0, {"type": "x"})).count(True) == 1
exp = now() + timedelta(days=1)
assert save_step(db, "r1", 1, "12", {}, "q1", exp) and save_step(db, "r1", 2, "12", {}, "q2", exp) and not save_step(db, "r1", 1, "12", {}, "old", exp)
assert db.runs.find_one({"_id": "r1"})["next_request"] == "q2"

old = now() - timedelta(hours=1); db.commands.delete_many({}); 
db.commands.insert_many([{"_id": f"pay:{k}", "tool": "pay", "status": "succeeded", "args": {"amount_cents": a}, "started_at": old} for k, a in (("A", 5), ("B", 5), ("C", 5), ("E", 5))])
db.statement.insert_many([{"key": f"pay:{k}", "amount_cents": a, "at": t} for k, a, t in (("A", 5, old), ("B", 5, old), ("B", 5, old), ("D", 5, old), ("E", 9, old), ("F", 5, now()))])
assert [(d["_id"], d["problem"]) for d in differences(db)] == [("pay:B", "duplicate"), ("pay:C", "missing there"), ("pay:D", "missing here"), ("pay:E", "amounts differ")]

# read your own writes from a secondary, with a causal session
from pymongo import ReadPreference
sec = db.claims.with_options(read_preference=ReadPreference.SECONDARY)
with db.client.start_session(causal_consistency=True) as s:
    for i in range(200):
        db.claims.update_one({"_id": "C1"}, {"$set": {"n": i}}, session=s)
        assert sec.find_one({"_id": "C1"}, session=s)["n"] == i
print("MongoDB", db.client.server_info()["version"], "all store checks pass")
