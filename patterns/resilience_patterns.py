"""Resilience patterns for large microservice systems. Standard library only.

    python resilience_patterns.py
"""
import asyncio, hashlib, random
from collections import Counter
from itertools import combinations
from math import comb


# ------------------------------------------------ R1 circuit breaker + fallbacks
class Breaker:
    def __init__(self, threshold=0.5, window=20, cooldown=5.0):
        self.threshold, self.window, self.cooldown = threshold, window, cooldown
        self.results, self.opened_at, self.probing = [], None, False

    def allow(self, now):
        if self.opened_at is None:
            return True
        if now - self.opened_at >= self.cooldown and not self.probing:
            self.probing = True                   # half-open: one trial call
            return True
        return False

    def record(self, ok, now):
        if self.opened_at is not None:            # result of the trial call
            self.opened_at, self.probing = (None if ok else now), False
            self.results = []
            return
        self.results = (self.results + [ok])[-self.window:]
        failed = self.results.count(False) / len(self.results)
        if len(self.results) == self.window and failed >= self.threshold:
            self.opened_at = now


def with_fallbacks(steps):
    for name, step in steps:                      # best answer first
        try:
            return name, step()
        except Exception:
            continue
    raise RuntimeError("no fallback left")


# ----------------------------------------------------------------- R2 bulkhead
class Bulkhead:
    def __init__(self, limits): self.free = dict(limits)

    def enter(self, dependency) -> bool:
        if self.free[dependency] == 0:
            return False                          # only this dependency is full
        self.free[dependency] -= 1
        return True

    def leave(self, dependency): self.free[dependency] += 1


# ----------------------------------------------------- R3 deadline propagation
def child_timeout(deadline, now, own_limit, reserve=0.05):
    left = deadline - now - reserve               # keep time to build a reply
    if left <= 0:
        raise TimeoutError("caller has already given up")
    return min(left, own_limit)


# ------------------------------------------------------------- R4 hedged read
async def hedged(call, replicas, delay, may_hedge=lambda: True):
    tasks = {asyncio.ensure_future(call(replicas[0]))}
    done, _ = await asyncio.wait(tasks, timeout=delay)
    if not done and may_hedge():
        tasks.add(asyncio.ensure_future(call(replicas[1])))
    done, waiting = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in waiting:
        task.cancel()
    return done.pop().result()


# --------------------------------------------------------- R5 priority shedding
SHED_ABOVE = {"background": 0.60, "prefetch": 0.75, "browse": 0.90, "playback": 1.01}


def admit(priority, utilization) -> bool:
    return utilization < SHED_ABOVE[priority]


# ----------------------------------------------- R6 two choices + outlier ejection
def pick(instances, rng, max_ejected=0.3):
    healthy = [i for i in instances if i["errors"] < 0.5]
    if len(healthy) < len(instances) * (1 - max_ejected):
        healthy = instances                       # too many look bad: distrust the check
    a, b = rng.sample(healthy, 2)
    return a if a["in_flight"] <= b["in_flight"] else b


# ----------------------------------------------------------- R7 shuffle sharding
def shard(customer, workers, size):
    def rank(w): return hashlib.sha256(f"{customer}:{w}".encode()).digest()
    return frozenset(sorted(range(workers), key=rank)[:size])


# ---------------------------------------------------------- R8 static stability
class LastKnownGood:
    def __init__(self, initial): self.value, self.stale = initial, False

    def refresh(self, fetch, valid):
        try:
            candidate = fetch()
            if not valid(candidate):
                raise ValueError("refusing implausible data")
            self.value, self.stale = candidate, False
        except Exception:
            self.stale = True                     # keep serving, raise an alert
        return self.value


# --------------------------------------------------------- R9 region evacuation
def evacuate(load, capacity, failed):
    moved, healthy = load[failed], [r for r in load if r != failed]
    spare = {r: capacity[r] - load[r] for r in healthy}
    if sum(spare.values()) < moved:
        raise RuntimeError("not enough headroom: shed low-priority traffic first")
    total = sum(spare.values())
    return {r: load[r] + moved * spare[r] / total for r in healthy} | {failed: 0}


# ---------------------------------------------------------- R10 canary analysis
def judge(baseline, canary, max_ratio=1.2, min_requests=1000):
    if min(baseline["requests"], canary["requests"]) < min_requests:
        return "keep waiting"
    for metric in ("errors", "slow"):
        base = baseline[metric] / baseline["requests"]
        new = canary[metric] / canary["requests"]
        if new > max(base * max_ratio, base + 0.001):
            return f"roll back: {metric}"
    return "promote"


# --------------------------------------------------------- R11 chaos experiment
def experiment(control, treated, max_drop=0.02, min_users=500):
    """Each argument yields (users, successes) per interval."""
    c_users = c_ok = t_users = t_ok = 0
    for (cu, co), (tu, to) in zip(control, treated):
        c_users, c_ok, t_users, t_ok = c_users+cu, c_ok+co, t_users+tu, t_ok+to
        if t_users >= min_users and c_ok / c_users - t_ok / t_users > max_drop:
            return f"stopped after {t_users} users: weakness found"
    return "hypothesis held"


# ------------------------------------------------------- R12 burn-rate alert
def burn_rate(errors, requests, slo=0.999):
    return (errors / requests) / (1 - slo)


def page(long_window, short_window, limit=14.4):
    return burn_rate(*long_window) >= limit and burn_rate(*short_window) >= limit


def raises(err, fn, *a):
    try: fn(*a)
    except err: return True
    return False


async def hedge_check():
    seen = []
    async def call(r):
        seen.append(r); await asyncio.sleep(0.2 if r == "slow" else 0.005); return r
    assert await hedged(call, ["slow", "fast"], 0.02) == "fast"
    seen.clear(); assert await hedged(call, ["fast", "slow"], 0.05) == "fast" and seen == ["fast"]


def main():
    b = Breaker(window=4)
    for ok in (True, False, False, True): b.record(ok, 0)
    assert not b.allow(1) and b.allow(5) and not b.allow(5)
    b.record(False, 5); assert not b.allow(9) and b.allow(10); b.record(True, 10); assert b.allow(10)
    def down(): raise ConnectionError
    assert with_fallbacks([("live", down), ("cached", down), ("popular", lambda: [1])]) == ("popular", [1])
    k = Bulkhead({"ratings": 1, "billing": 1})
    assert k.enter("ratings") and not k.enter("ratings") and k.enter("billing")
    k.leave("ratings"); assert k.enter("ratings")
    assert abs(child_timeout(10, 9.5, 2) - .45) < 1e-9 and child_timeout(10, 0, 2) == 2
    assert raises(TimeoutError, child_timeout, 10, 9.96, 2)
    asyncio.run(hedge_check())
    assert [admit(p, .8) for p in SHED_ABOVE] == [False, False, True, True] and admit("playback", 1.0)
    rng = random.Random(1); inst = [{"id": i, "errors": 0, "in_flight": i} for i in range(10)]
    inst[0]["errors"] = .9; picks = Counter(pick(inst, rng)["id"] for _ in range(2000))
    assert 0 not in picks and 9 not in picks and picks[1] > picks[8]
    for i in inst: i["errors"] = .9
    assert pick(inst, rng) is not None
    s = [shard(f"c{i}", 8, 2) for i in range(2000)]
    same = sum(x == s[0] for x in s[1:]) / 1999
    assert abs(same - 1 / comb(8, 2)) < .015 and shard("c1", 8, 2) == s[1]
    g = LastKnownGood(["a", "b"]); assert g.refresh(down, bool) == ["a", "b"] and g.stale
    assert g.refresh(lambda: [], bool) == ["a", "b"] and g.refresh(lambda: ["c"], bool) == ["c"] and not g.stale
    out = evacuate({"east": 60, "west": 60, "eu": 60}, {r: 100 for r in ("east", "west", "eu")}, "east")
    assert out == {"west": 90, "eu": 90, "east": 0}
    assert raises(RuntimeError, evacuate, {"a": 60, "b": 60}, {"a": 100, "b": 100}, "a")
    base = {"requests": 10000, "errors": 20, "slow": 100}
    assert judge(base, {**base, "errors": 25}) == "promote" and judge(base, {**base, "errors": 40}) == "roll back: errors"
    assert judge(base, {**base, "requests": 10}) == "keep waiting"
    assert experiment([(100, 99)]*20, [(100, 99)]*20) == "hypothesis held"
    assert experiment([(100, 99)]*20, [(100, 90)]*20).startswith("stopped after 500")
    assert page((1500, 100000), (150, 10000)) and not page((1500, 100000), (1, 10000))
    print("all 12 resilience patterns pass")
    print("30 dependencies at 99.99%%: %.2f%%" % (100 * .9999**30), "| one pair of 8 shared by 1 in", comb(8, 2))
    print("safe utilization to lose one region:", {n: round(100*(n-1)/n) for n in (2, 3, 4)})
    print("99.9% budget over 30 days:", round(30*24*60*.001, 1), "min; burn 14.4 spends 2% in", round(.02*30*24/14.4, 2), "h")


if __name__ == "__main__": main()
