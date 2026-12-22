"""High-throughput patterns for AI-native microservices. Standard library only.

    python throughput_patterns.py
"""
import asyncio, heapq, zlib
from collections import Counter, defaultdict, deque


# ------------------------------------------------------------ T1 micro-batch
class MicroBatcher:
    def __init__(self, flush, max_items=100, max_wait=0.02):
        self.flush, self.max_items, self.max_wait = flush, max_items, max_wait
        self.items, self.opened = [], None

    def add(self, item, now):
        if not self.items:
            self.opened = now
        self.items.append(item)
        if len(self.items) >= self.max_items:
            self._send()

    def tick(self, now):
        if self.items and now - self.opened >= self.max_wait:
            self._send()

    def _send(self):
        batch, self.items = self.items, []
        self.flush(batch)


# ------------------------------------------- T2 ordered commit, parallel work
class OffsetTracker:
    """Work on one partition in parallel; commit only the finished prefix."""
    def __init__(self, start=0): self.next, self.done = start, []

    def finish(self, offset) -> int:
        heapq.heappush(self.done, offset)
        while self.done and self.done[0] == self.next:
            heapq.heappop(self.done)
            self.next += 1
        return self.next                          # safe to commit: resume from here


# ------------------------------------------------------------ T3 hot-key split
def partition(key, partitions, sequence=0, hot=frozenset(), ways=8):
    if key in hot:
        key = f"{key}#{sequence % ways}"          # order now holds per slice only
    return zlib.crc32(key.encode()) % partitions


# ----------------------------------------------------------- T4 bounded queue
class BoundedQueue:
    def __init__(self, limit, reserved=0.2):
        self.items, self.limit = deque(), limit
        self.normal_limit = int(limit * (1 - reserved))

    def offer(self, item, critical=False) -> bool:
        limit = self.limit if critical else self.normal_limit
        if len(self.items) >= limit:
            return False                          # tell the caller now, cheaply
        self.items.append(item)
        return True


# --------------------------------------------------------- T5 adaptive limit
class AdaptiveLimit:
    def __init__(self, start=10, low=1, high=500):
        self.limit, self.low, self.high = float(start), low, high

    def on_result(self, overloaded: bool):
        if overloaded:                            # timeout or "too many requests"
            self.limit = max(self.low, self.limit * 0.7)
        else:
            self.limit = min(self.high, self.limit + 1 / self.limit)


# ----------------------------------------------------------- T6 single flight
class SingleFlight:
    def __init__(self): self.running = {}

    async def get(self, key, load):
        if key not in self.running:
            task = asyncio.ensure_future(load())
            self.running[key] = task
            task.add_done_callback(lambda _: self.running.pop(key, None))
        return await asyncio.shield(self.running[key])


# ------------------------------------------------------ T7 token-aware limiter
class TokenBucket:
    def __init__(self, per_second, burst):
        self.rate, self.burst, self.level, self.at = per_second, burst, burst, 0.0

    def reserve(self, estimate, now) -> bool:
        self.level = min(self.burst, self.level + (now - self.at) * self.rate)
        self.at = now
        if estimate > self.level:
            return False
        self.level -= estimate
        return True

    def settle(self, estimate, actual):
        self.level = min(self.burst, self.level + estimate - actual)


# --------------------------------------------------------- T8 fair scheduling
class FairScheduler:
    def __init__(self): self.queues, self.turn = defaultdict(deque), deque()

    def add(self, tenant, job):
        if not self.queues[tenant]:
            self.turn.append(tenant)
        self.queues[tenant].append(job)

    def next(self):
        if not self.turn:
            return None
        tenant = self.turn.popleft()
        job = self.queues[tenant].popleft()
        if self.queues[tenant]:
            self.turn.append(tenant)
        return tenant, job


def in_flight(per_second, seconds_each):
    """Little's law: average work in progress = arrival rate x time in system."""
    return per_second * seconds_each


async def flight_check():
    calls, sf = [], SingleFlight()
    async def load():
        calls.append(1); await asyncio.sleep(0.01); return "policy"
    out = await asyncio.gather(*(sf.get("P1", load) for _ in range(50)))
    assert out == ["policy"] * 50 and len(calls) == 1
    await sf.get("P1", load); assert len(calls) == 2


def main():
    sent = []; b = MicroBatcher(sent.append, 3, 0.02)
    for i in range(4): b.add(i, now=0.0)
    b.tick(0.01); assert sent == [[0, 1, 2]]
    b.tick(0.02); assert sent == [[0, 1, 2], [3]]
    t = OffsetTracker(); assert [t.finish(o) for o in (1, 2, 0, 4, 3)] == [0, 0, 3, 3, 5]
    cold = {partition("big", 64, s) for s in range(100)}
    spread = Counter(partition("big", 64, s, {"big"}) for s in range(800))
    assert len(cold) == 1 and len(spread) > 4
    q = BoundedQueue(10); assert sum(q.offer(i) for i in range(20)) == 8
    assert sum(q.offer(i, critical=True) for i in range(5)) == 2
    a = AdaptiveLimit(10); [a.on_result(False) for _ in range(100)]; up = a.limit
    a.on_result(True); assert up > 15 and abs(a.limit - up * 0.7) < 1e-9
    asyncio.run(flight_check())
    k = TokenBucket(100, 1000); assert k.reserve(900, 0) and not k.reserve(500, 1)
    k.settle(900, 300); assert k.reserve(500, 1)
    f = FairScheduler(); [f.add("big", i) for i in range(100)]; f.add("small", "x")
    assert [f.next()[0] for _ in range(3)] == ["big", "small", "big"]
    r = 1_000_000 / 60
    print("all 8 throughput patterns pass;", f"{r:.0f}/s ->", round(in_flight(r, .02)), "in flight at 20 ms,",
          round(in_flight(r, 2)), "at 2 s,", round(in_flight(r * .02, 2)), "if 2% reach the model")
    print("hot key partitions used:", len(spread), "of 8 slices")


if __name__ == "__main__": main()
