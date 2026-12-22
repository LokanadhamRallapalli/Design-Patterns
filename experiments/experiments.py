"""Ten seeded experiments for the book. Needs numpy and matplotlib.

python experiments.py        # prints the results and writes the charts
"""

import heapq, math, random
from collections import deque
from pathlib import Path
import numpy as np
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams.update(
    {
        "font.family": ["Inter", "DejaVu Sans"],
        "font.size": 9,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "figure.figsize": (5.4, 2.7),
        "lines.linewidth": 1.8,
    }
)
CHARTS = Path(__file__).parent / "charts"
CHARTS.mkdir(exist_ok=True)
INK = ["#111111", "#777777", "#aaaaaa", "#444444"]
STY = ["-", "--", ":", "-."]


def save(name, x, y, legend=True):
    plt.xlabel(x)
    plt.ylabel(y)
    if legend:
        plt.legend(frameon=False)
    plt.tight_layout()
    plt.savefig(CHARTS / f"{name}.svg")
    plt.savefig(CHARTS / f"{name}.png", dpi=300)
    plt.close()


# --- X1 hedged reads
def hedging(n=400_000):
    rng = np.random.default_rng(1)

    def call():
        t = rng.lognormal(math.log(20), 0.35, n)
        return np.where(
            rng.random(n) < 0.02, t + rng.exponential(300, n), t
        )  # 2% stall

    a, b = call(), call()
    rows = [("none", 0.0, *np.percentile(a, [50, 99, 99.9]))]
    for q in (50, 90, 95, 99):
        d = np.percentile(a, q)
        t = np.minimum(a, d + b)
        rows.append(
            (
                f"p{q}",
                float((a > d).mean() * 100),
                *np.percentile(t, [50, 99, 99.9]),
            )
        )
    plt.bar(
        [r[0] for r in rows],
        [r[3] for r in rows],
        color=[INK[1]] + [INK[0]] * 4,
        width=0.55,
    )
    for i, r in enumerate(rows):
        plt.text(i, r[3] + 5, f"{r[3]:.0f} ms", ha="center")
    save(
        "x1",
        "Second request sent after this percentile",
        "99th percentile (ms)",
        False,
    )
    return rows


# --- X2 load balancing
def balancing(servers=50, load=0.9, n=300_000):
    out = {}
    for policy in ("random", "round robin", "two choices", "least busy"):
        rng = random.Random(2)
        free = [[] for _ in range(servers)]
        now = 0
        waits = []
        done = [deque() for _ in range(servers)]
        for i in range(n):
            now += rng.expovariate(servers * load)

            def depth(s):
                q = done[s]
                while q and q[0] <= now:
                    q.popleft()
                return len(q)

            if policy == "random":
                s = rng.randrange(servers)
            elif policy == "round robin":
                s = i % servers
            elif policy == "two choices":
                a, b = rng.sample(range(servers), 2)
                s = a if depth(a) <= depth(b) else b
            else:
                s = (
                    min(range(servers), key=lambda k: (depth(k), rng.random()))
                    if i % 1 == 0
                    else 0
                )
            depth(s)
            start = max(now, done[s][-1] if done[s] else now)
            end = start + rng.expovariate(1.0)
            done[s].append(end)
            if i > n // 10:
                waits.append(end - now)
        out[policy] = [round(float(x), 2) for x in np.percentile(waits, [50, 99])]
    k = list(out)
    plt.barh(
        k[::-1],
        [out[p][1] for p in k[::-1]],
        color=[INK[1], INK[0], INK[1], INK[1]],
        height=0.55,
    )
    for i, p in enumerate(k[::-1]):
        plt.text(out[p][1] + 0.3, i, f"{out[p][1]:.1f}", va="center")
    save("x2", "99th percentile response, in average service times", "", False)
    return out


# --- X3 shuffle sharding
def sharding(workers=40, size=4, customers=20_000):
    rng = random.Random(3)
    bad = frozenset(rng.sample(range(workers), size))
    hit = [
        len(bad & frozenset(rng.sample(range(workers), size)))
        for _ in range(customers)
    ]
    shuffled = [100 * sum(h == k for h in hit) / customers for k in range(size + 1)]
    return {
        "one pool": 100.0,
        "fixed shards": 100 * size / workers,
        "shuffle: all workers lost": 100 / math.comb(workers, size),
        "shuffle: k workers lost": [round(x, 2) for x in shuffled],
    }


# --- X4 micro-batching
def batching(rate=400, fixed=0.008, each=0.0002, n=60_000):
    rows = []
    for size in (1, 2, 4, 8, 16, 32, 64, 128):
        rng = random.Random(4)
        t = 0
        arr = []
        for _ in range(n):
            t += rng.expovariate(rate)
            arr.append(t)
        free = 0
        lat = []
        i = 0
        wait = 0.05
        while i < n:
            full = arr[min(i + size, n) - 1]
            ready = min(full, arr[i] + wait)
            start = max(free, ready)
            j = i
            while j < n and j - i < size and arr[j] <= start:
                j += 1
            free = start + fixed + each * (j - i)
            lat += [free - a for a in arr[i:j]]
            i = j
        cap = size / (fixed + each * size)
        rows.append(
            (size, round(cap), float(np.percentile(lat[n // 5 :], 99) * 1000))
        )
    ok = [r for r in rows if r[1] > rate]
    plt.plot([r[0] for r in ok], [r[2] for r in ok], "o-", color=INK[0])
    plt.xscale("log", base=2)
    plt.xticks([r[0] for r in ok], [r[0] for r in ok])
    plt.ylim(0, 75)
    save("x4", "Largest batch allowed", "99th percentile latency (ms)", False)
    return rows


# --- X5 bulkhead and breaker
def isolation(seconds=120, rate=100, threads=50):
    """Half the calls need a dependency that hangs from t=30 to t=90."""

    def run(bulkhead, breaker):
        rng = random.Random(5)
        now = 0
        busy = []
        held = 0
        good = [0] * seconds
        total = [0] * seconds
        fails = deque(maxlen=20)
        opened = None
        while now < seconds:
            now += rng.expovariate(rate)
            if now >= seconds:
                break
            while busy and busy[0][0] <= now:
                _, dep, ok = heapq.heappop(busy)
                if dep:
                    held -= 1
                    fails.append(ok)
                if (
                    dep
                    and breaker
                    and len(fails) == 20
                    and fails.count(False) >= 10
                    and opened is None
                ):
                    opened = now
            dep = rng.random() < 0.5
            sec = int(now)
            if not dep:
                total[sec] += 1
            if dep and breaker and opened is not None:
                if now - opened < 5:
                    continue
                opened = None
                fails.clear()
            if len(busy) >= threads or (dep and bulkhead and held >= 15):
                continue
            hang = dep and 30 <= now < 90
            heapq.heappush(busy, (now + (2.0 if hang else 0.05), dep, not hang))
            held += dep
            if not dep:
                good[sec] += 1
        return [100 * g / max(1, t) for g, t in zip(good, total)]

    res = {
        "no isolation": run(0, 0),
        "breaker only": run(0, 1),
        "bulkhead": run(1, 0),
    }
    for i, (k, v) in enumerate(res.items()):
        plt.plot(
            np.convolve(v, np.ones(3) / 3, "same")[1:-1],
            label=k,
            color=INK[i],
            ls=STY[i],
        )
    plt.ylim(0, 108)
    save(
        "x5",
        "Seconds (dependency hangs from 30 to 90)",
        "Unrelated calls served (%)",
    )
    return {k: round(float(np.mean(v[35:90])), 1) for k, v in res.items()}


# --- X6 single flight
def stampede(rate=2000, load=0.25, ttl=10, seconds=100):
    rng = random.Random(6)
    out = {}
    for name in ("plain cache", "single flight"):
        now = 0
        fresh_until = -1
        pending = None
        calls = 0
        peak = 0
        running = deque()
        while now < seconds:
            now += rng.expovariate(rate)
            if pending is not None and now >= pending:
                fresh_until = pending + ttl
                pending = None
            while running and running[0] <= now:
                running.popleft()
            if now >= fresh_until and (name == "plain cache" or pending is None):
                calls += 1
                running.append(now + load)
                peak = max(peak, len(running))
                if pending is None:
                    pending = now + load
        out[name] = (calls, peak)
    return out


# --- X7 canary rule
def canary(base=0.01, trials=4000):
    rng = np.random.default_rng(7)
    sizes = [1000, 3000, 10_000, 30_000, 100_000, 300_000]
    rows = []
    for n in sizes:
        r = []
        for actual in (base, base * 1.5):
            b = rng.binomial(n, base, trials) / n
            c = rng.binomial(n, actual, trials) / n
            r.append(100 * float((c > np.maximum(b * 1.2, b + 0.001)).mean()))
        rows.append((n, *[round(x, 1) for x in r]))
    plt.plot(
        sizes,
        [r[2] for r in rows],
        "o-",
        color=INK[0],
        label="Real 50% rise in errors",
    )
    plt.plot(
        sizes,
        [r[1] for r in rows],
        "o--",
        color=INK[1],
        label="No change (false alarm)",
    )
    plt.xscale("log")
    plt.ylim(0, 105)
    save("x7", "Requests in each group", "Rolled back (%)")
    return rows


# --- X8 adaptive limit
def adaptive():
    rng = random.Random(8)
    limit = 10.0
    xs, caps = [], []
    for step in range(3000):
        cap = 80 if step < 1000 else 30 if step < 2000 else 100
        over = limit > cap * rng.uniform(0.95, 1.05)
        limit = max(1, limit * 0.7) if over else min(500, limit + 1 / limit * 8)
        xs.append(limit)
        caps.append(cap)
    plt.plot(xs, color=INK[0], label="Limit")
    plt.plot(caps, color=INK[1], ls="--", label="Real capacity")
    plt.ylim(0, 125)
    save("x8", "Round of results", "Requests in progress")
    use = [min(x, c) / c for x, c in zip(xs, caps)]
    return (
        round(100 * float(np.mean(use[200:])), 1),
        next(i for i in range(1000, 2000) if xs[i] <= 31.5) - 1000,
    )


# --- X9 cascade
def cascade(n=200_000):
    rng = np.random.default_rng(9)
    hard = rng.random(n)
    small = rng.random(n) < 1 - 0.45 * hard
    large = rng.random(n) < 1 - 0.12 * hard
    p = 1 - 0.45 * hard
    rows = {}
    for name, conf in (
        ("useful confidence", p + rng.normal(0, 0.05, n)),
        ("uninformative confidence", rng.uniform(0.5, 1, n)),
    ):
        rows[name] = []
        for keep in (0, 0.2, 0.4, 0.6, 0.8, 1):
            cut = np.quantile(conf, 1 - keep) if keep > 0 else 9
            accept = conf >= cut if keep < 1 else np.ones(n, bool)
            rows[name].append(
                (
                    round(1 + 20 * float((~accept).mean()), 1),
                    round(100 * float(np.where(accept, small, large).mean()), 1),
                )
            )
    for i, (k, v) in enumerate(rows.items()):
        plt.plot(
            [a for a, _ in v],
            [b for _, b in v],
            "o" + STY[i],
            color=INK[i],
            label=k,
        )
    save("x9", "Average cost per request (small model = 1)", "Correct (%)")
    return rows


# --- X10 fair scheduling
def fairness(workers=10):
    out = {}
    for fair in (False, True):
        rng = random.Random(10)
        jobs = [(0.0, "big")] * 5000 + [
            (rng.uniform(0, 60), "small") for _ in range(200)
        ]
        jobs.sort()
        free = [0.0] * workers
        q = {"big": deque(), "small": deque()}
        fifo = deque()
        i = 0
        waits = []
        last = "small"
        while i < len(jobs) or q["big"] or q["small"]:
            now = heapq.heappop(free)
            if not (q["big"] or q["small"]) and i < len(jobs):
                now = max(now, jobs[i][0])
            while i < len(jobs) and jobs[i][0] <= now:
                q[jobs[i][1]].append(jobs[i][0])
                i += 1
            if fair:
                pick = "big" if last == "small" else "small"
                if not q[pick]:
                    pick = "small" if pick == "big" else "big"
                last = pick
            else:
                pick = min((k for k in q if q[k]), key=lambda k: q[k][0])
            t = q[pick].popleft()
            if pick == "small":
                waits.append(now - t)
            heapq.heappush(free, now + 0.2)
        out["fair turns" if fair else "first come"] = [
            round(float(x), 2) for x in np.percentile(waits, [50, 99])
        ]
    return out


if __name__ == "__main__":
    for f in (
        hedging,
        balancing,
        sharding,
        batching,
        isolation,
        stampede,
        canary,
        adaptive,
        cascade,
        fairness,
    ):
        print(f.__name__, f())
