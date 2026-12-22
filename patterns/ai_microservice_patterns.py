"""The 23 GoF patterns restated for AI-native microservices.

Runs offline with the standard library only: python ai_microservice_patterns.py
FakeModel stands in for a real model client; in-memory dicts stand in for
databases and brokers. Swap both before production use.
"""
from __future__ import annotations

import json
import time
from collections import Counter
from dataclasses import dataclass, field, replace
from functools import lru_cache, singledispatch
from typing import Callable, Iterator, Protocol


# ---------------------------------------------------------------- shared types
@dataclass(frozen=True)
class Reply:
    text: str
    tokens: int = 0
    confidence: float = 1.0


class Model(Protocol):
    def complete(self, prompt: str) -> Reply: ...


class FakeModel:
    def __init__(self, text="ok", tokens=10, confidence=0.9):
        self.reply, self.calls = Reply(text, tokens, confidence), 0

    def complete(self, prompt: str) -> Reply:
        self.calls += 1
        return self.reply


# ------------------------------------------------------------ Abstract Factory
@dataclass
class Embedder:
    name: str


@dataclass
class VectorIndex:
    built_with: str


class AIStack(Protocol):
    def chat(self) -> Model: ...
    def embedder(self) -> Embedder: ...
    def index(self) -> VectorIndex: ...


class EUStack:
    def chat(self): return FakeModel("eu")
    def embedder(self): return Embedder("embed-eu-v2")
    def index(self): return VectorIndex(built_with="embed-eu-v2")


def wire(stack: AIStack):
    embedder, index = stack.embedder(), stack.index()
    if embedder.name != index.built_with:
        raise ValueError("index was built with a different embedder")
    return stack.chat(), embedder, index


# --------------------------------------------------------------------- Builder
class ContextBuilder:
    def __init__(self, budget: int):
        self.budget, self.parts = budget, []

    def add(self, name: str, text: str, priority: int, required=False):
        self.parts.append((name, text, priority, required))
        return self

    def build(self, count=lambda s: len(s.split())) -> str:
        used, chosen = 0, set()
        for name, text, _, required in sorted(
                self.parts, key=lambda p: (not p[3], p[2])):
            size = count(text)
            if used + size <= self.budget:
                used += size
                chosen.add(name)
            elif required:
                raise ValueError(f"required section '{name}' does not fit")
        return "\n\n".join(f"<{n}>\n{t}\n</{n}>"
                           for n, t, _, _ in self.parts if n in chosen)


# -------------------------------------------------------------- Factory Method
class Worker:
    def handle(self, message: dict) -> str:
        agent = self.make_agent(message)          # the factory method
        return agent.complete(message["body"]).text

    def make_agent(self, message: dict) -> Model:
        raise NotImplementedError


class PhotoWorker(Worker):
    def make_agent(self, message): return FakeModel("dent, rear left door")


class LetterWorker(Worker):
    def make_agent(self, message): return FakeModel("claimant disputes fault")


# ------------------------------------------------------------------- Prototype
@dataclass(frozen=True)
class AgentSpec:
    version: str
    model: str
    prompt: str
    tools: tuple[str, ...] = ()
    temperature: float = 0.0


stable = AgentSpec("12", "medium-model", "Assess the claim.", ("read_policy",))
canary = replace(stable, version="13-canary", model="large-model")


# ------------------------------------------------------------------- Singleton
class LeaseStore:
    """In production this is one atomic operation in a consistent store."""
    def __init__(self): self.owner, self.expires, self.token = None, 0.0, 0

    def acquire(self, owner: str, now: float, ttl: float) -> int | None:
        if self.owner not in (None, owner) and now < self.expires:
            return None
        if self.owner != owner or now >= self.expires:
            self.token += 1                       # new term, higher token
        self.owner, self.expires = owner, now + ttl
        return self.token


class IndexWriter:
    def __init__(self): self.highest = 0

    def write(self, token: int, doc: str) -> bool:
        if token < self.highest:
            return False                          # a paused old leader woke up
        self.highest = token
        return True


# --------------------------------------------------------------------- Adapter
class LegacyPolicySystem:
    def PLCYINQ(self, raw: str) -> str:
        return f"{raw}|ACT|0050000"


class PolicyLookupTool:
    schema = {"name": "policy_lookup", "parameters": {"policy_id": "string"}}

    def __init__(self, legacy): self.legacy = legacy

    def __call__(self, args: dict) -> dict:
        policy_id = args.get("policy_id", "")
        if set(args) != {"policy_id"} or not (
                isinstance(policy_id, str) and policy_id.isalnum()):
            return {"error": "policy_id must be alphanumeric"}
        _, status, cents = self.legacy.PLCYINQ(policy_id).split("|")
        return {"active": status == "ACT", "limit_usd": int(cents) / 100}


# ---------------------------------------------------------------------- Bridge
class Skill:
    def __init__(self, runtime: Model): self.runtime = runtime


class Summarize(Skill):
    def run(self, text): return self.runtime.complete(f"Summarize: {text}").text


class Triage(Skill):
    def run(self, text): return self.runtime.complete(f"Triage: {text}").text


# ------------------------------------------------------------------- Composite
@dataclass
class Result:
    answers: list[str]
    failed: list[str]


class Agent:
    def __init__(self, name, model): self.name, self.model = name, model

    def run(self, task: str, budget: int) -> Result:
        try:
            reply = self.model.complete(task)
        except TimeoutError:
            return Result([], [self.name])
        if reply.tokens > budget:
            return Result([], [self.name])
        return Result([reply.text], [])


class Team:
    def __init__(self, *members): self.members = members

    def run(self, task: str, budget: int) -> Result:
        share = budget // len(self.members)
        results = [m.run(task, share) for m in self.members]
        return Result([a for r in results for a in r.answers],
                      [f for r in results for f in r.failed])


# ------------------------------------------------------------------- Decorator
class Redact:
    def __init__(self, inner: Model, secrets: list[str]):
        self.inner, self.secrets = inner, secrets

    def complete(self, prompt):
        for secret in self.secrets:
            prompt = prompt.replace(secret, "[redacted]")
        return self.inner.complete(prompt)


class Retry:
    def __init__(self, inner: Model, attempts=3):
        self.inner, self.attempts = inner, attempts

    def complete(self, prompt):
        for attempt in range(self.attempts):
            try:
                return self.inner.complete(prompt)
            except TimeoutError:
                if attempt == self.attempts - 1:
                    raise
                time.sleep(0.01 * 2 ** attempt)   # add jitter in production


# ---------------------------------------------------------------------- Facade
class ClaimsFacade:
    def __init__(self, policies, assessor: Model, payments):
        self.policies, self.assessor, self.payments = policies, assessor, payments

    def submit(self, claim: dict) -> dict:
        policy = self.policies({"policy_id": claim["policy_id"]})
        if not policy.get("active"):
            return {"status": "rejected", "reason": "no active policy"}
        note = self.assessor.complete(claim["text"]).text
        if claim["amount"] > policy["limit_usd"]:
            return {"status": "review", "note": note}
        return {"status": "approved", "note": note,
                "payment": self.payments(claim["id"], claim["amount"])}


# ------------------------------------------------------------------- Flyweight
@lru_cache(maxsize=128)
def shared_prefix(product: str, version: str) -> str:
    """Intrinsic state: identical for every claim on this product."""
    return f"[handbook {product} v{version}: thousands of tokens]"


def claim_prompt(product: str, version: str, claim: str) -> str:
    return shared_prefix(product, version) + "\n---\n" + claim


# ----------------------------------------------------------------------- Proxy
class ModelGateway:
    def __init__(self, model: Model, quota: dict[str, int]):
        self.model, self.left = model, dict(quota)

    def complete_for(self, tenant: str, prompt: str) -> Reply:
        if self.left.get(tenant, 0) <= 0:
            raise PermissionError(f"{tenant} has no model budget left")
        reply = self.model.complete(prompt)
        self.left[tenant] -= reply.tokens
        return reply


# ----------------------------------------------------- Chain of Responsibility
def cascade(prompt: str, models: list[Model],
            accept: Callable[[Reply], bool]) -> tuple[str, str]:
    for level, model in enumerate(models):
        reply = model.complete(prompt)
        if accept(reply):
            return f"level-{level}", reply.text
    return "human", "queued for an adjuster"


# --------------------------------------------------------------------- Command
@dataclass(frozen=True)
class ToolCall:
    key: str                                      # idempotency key
    tool: str
    args: dict
    undo: str | None = None


class Executor:
    def __init__(self, tools: dict[str, Callable], needs_approval: set[str]):
        self.tools, self.needs_approval, self.log = tools, needs_approval, {}

    def execute(self, call: ToolCall, approved=False):
        if call.key in self.log:
            return self.log[call.key]             # duplicate: replay the result
        if call.tool not in self.tools:
            raise PermissionError(f"{call.tool} is not an allowed tool")
        if call.tool in self.needs_approval and not approved:
            return "waiting for approval"
        self.log[call.key] = self.tools[call.tool](**call.args)
        return self.log[call.key]

    def saga(self, calls: list[ToolCall]) -> bool:
        done = []
        for call in calls:
            try:
                if self.execute(call) == "waiting for approval":
                    raise RuntimeError("approval required")
                done.append(call)
            except Exception:
                for prior in reversed(done):
                    if prior.undo:
                        self.execute(ToolCall(prior.key + ":undo",
                                              prior.undo, prior.args))
                return False
        return True


# ----------------------------------------------------------------- Interpreter
OPS = {
    "filter": lambda rows, field, equals: [r for r in rows if r[field] == equals],
    "sum": lambda rows, field: sum(r[field] for r in rows),
}


def interpret(plan_json: str, rows: list[dict], max_steps=5):
    plan = json.loads(plan_json)
    if len(plan) > max_steps:
        raise ValueError("plan too long")
    if any(step["op"] not in OPS for step in plan):
        raise ValueError("unknown operation")     # reject before running any step
    value = rows
    for step in plan:
        args = {k: v for k, v in step.items() if k != "op"}
        value = OPS[step["op"]](value, **args)
    return value


# -------------------------------------------------------------------- Iterator
def agent_steps(step: Callable[[int], dict], start=0,
                max_steps=8) -> Iterator[tuple[int, dict]]:
    for cursor in range(start, max_steps):
        event = step(cursor)
        yield cursor, event                       # caller saves the cursor
        if event["type"] == "final":
            return
    yield max_steps, {"type": "stopped", "reason": "step limit"}


# -------------------------------------------------------------------- Mediator
class Supervisor:
    def __init__(self, router: Model, agents: dict[str, Model], max_hops=4):
        self.router, self.agents, self.max_hops = router, agents, max_hops

    def run(self, task: str) -> list[str]:
        notes: list[str] = []
        for _ in range(self.max_hops):
            choice = self.router.complete(f"{task}\n{notes}").text
            if choice == "done":
                return notes
            if choice not in self.agents:
                return notes + ["escalated: unknown route"]
            notes.append(self.agents[choice].complete(task).text)
        return notes + ["escalated: hop limit"]


# --------------------------------------------------------------------- Memento
@dataclass(frozen=True)
class Checkpoint:
    run_id: str
    step: int
    spec_version: str
    state: str                                    # opaque to the store


class Run:
    def __init__(self, run_id, spec_version):
        self.run_id, self.spec_version = run_id, spec_version
        self.step, self.facts = 0, []

    def advance(self, fact): self.facts.append(fact); self.step += 1

    def save(self) -> Checkpoint:
        return Checkpoint(self.run_id, self.step, self.spec_version,
                          json.dumps(self.facts))

    @classmethod
    def restore(cls, cp: Checkpoint) -> "Run":
        run = cls(cp.run_id, cp.spec_version)
        run.step, run.facts = cp.step, json.loads(cp.state)
        return run


# -------------------------------------------------------------------- Observer
class ClaimService:
    def __init__(self): self.claims, self.outbox = {}, []

    def file(self, claim_id, body):
        # in a database, put both in ONE record or ONE transaction
        self.claims[claim_id] = body
        self.outbox.append({"id": f"{claim_id}:filed", "type": "claim.filed",
                            "claim_id": claim_id})


class Subscriber:
    def __init__(self, react): self.react, self.seen = react, set()

    def on(self, event):
        if event["id"] in self.seen:
            return                                # delivered twice, handled once
        self.react(event)
        self.seen.add(event["id"])


# ----------------------------------------------------------------------- State
TRANSITIONS = {
    "filed":    {"assess": "assessed"},
    "assessed": {"approve": "approved", "refer": "in_review"},
    "in_review": {"approve": "approved", "deny": "denied"},
}
PERSON_ONLY = {("in_review", "approve"), ("in_review", "deny")}


def advance(state: str, action: str, actor: str) -> str:
    if (state, action) in PERSON_ONLY and actor != "person":
        raise PermissionError("a person must decide this")
    try:
        return TRANSITIONS[state][action]
    except KeyError:
        raise ValueError(f"{action!r} is not allowed from {state!r}") from None


# -------------------------------------------------------------------- Strategy
@dataclass(frozen=True)
class Option:
    name: str
    quality: float                                # from YOUR evaluation set
    cost: float
    p95_ms: int


def cheapest_good_enough(options, min_quality, max_ms):
    fit = [o for o in options if o.quality >= min_quality and o.p95_ms <= max_ms]
    return min(fit, key=lambda o: o.cost) if fit else None


def best_quality(options, min_quality, max_ms):
    fit = [o for o in options if o.p95_ms <= max_ms]
    return max(fit, key=lambda o: o.quality) if fit else None


# ------------------------------------------------------------- Template Method
class GroundedAnswer:
    def __init__(self, model: Model): self.model = model

    def answer(self, question: str) -> str:       # the fixed skeleton
        sources = self.retrieve(question)
        if not sources:
            return "No source found."
        draft = self.model.complete(f"{question}\n{sources}").text
        return draft if self.verify(draft, sources) else "Sent for review."

    def retrieve(self, question) -> dict[str, str]: raise NotImplementedError

    def verify(self, draft, sources) -> bool:
        return any(f"[{key}]" in draft for key in sources)


class PolicyAnswer(GroundedAnswer):
    def retrieve(self, question):
        return {"P-4": "Flood damage is excluded."} if "flood" in question else {}


# --------------------------------------------------------------------- Visitor
@dataclass
class ModelSpan:
    tokens: int
    children: list = field(default_factory=list)


@dataclass
class ToolSpan:
    tool: str
    ok: bool
    children: list = field(default_factory=list)


@singledispatch
def measure(span, totals): raise TypeError(type(span))


@measure.register
def _(span: ModelSpan, totals): totals["tokens"] += span.tokens


@measure.register
def _(span: ToolSpan, totals): totals["tool_errors"] += not span.ok


def walk(span, visit, totals):
    visit(span, totals)
    for child in span.children:
        walk(child, visit, totals)
    return totals


# ----------------------------------------------------------------------- tests
def raises(error, fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except error:
        return True
    return False


class Flaky(FakeModel):
    def complete(self, prompt):
        self.calls += 1
        if self.calls < 3:
            raise TimeoutError
        return self.reply


class Script(FakeModel):
    def __init__(self, *texts): self.texts = list(texts)
    def complete(self, prompt): return Reply(self.texts.pop(0))


class Recorder(FakeModel):
    def complete(self, prompt): self.prompt = prompt; return self.reply


class Dead(FakeModel):
    def complete(self, prompt): raise TimeoutError


def main():
    # Creational
    assert wire(EUStack())[1].name == "embed-eu-v2"
    mixed = EUStack(); mixed.index = lambda: VectorIndex("other")
    assert raises(ValueError, wire, mixed)
    ctx = (ContextBuilder(6).add("rules", "be exact", 0, True)
           .add("history", "a b c d e f", 2).add("claim", "rear dent", 0, True))
    assert "<claim>" in ctx.build() and "history" not in ctx.build()
    assert raises(ValueError, ContextBuilder(1).add("r", "a b", 0, True).build)
    assert "dent" in PhotoWorker().handle({"body": "img"})
    assert "fault" in LetterWorker().handle({"body": "txt"})
    assert canary.tools == stable.tools and canary.model != stable.model
    lease, writer = LeaseStore(), IndexWriter()
    a = lease.acquire("a", 0, 10)
    assert lease.acquire("b", 5, 10) is None
    b = lease.acquire("b", 11, 10)
    assert writer.write(b, "x") and not writer.write(a, "stale")

    # Structural
    tool = PolicyLookupTool(LegacyPolicySystem())
    assert tool({"policy_id": "P77"}) == {"active": True, "limit_usd": 500.0}
    assert "error" in tool({"policy_id": "x|DROP"}) and "error" in tool({})
    assert Summarize(FakeModel("s")).run("t") == "s"
    assert Triage(FakeModel("u")).run("t") == "u"
    team = Team(Agent("photo", FakeModel("dent")),
                Team(Agent("fraud", Dead()), Agent("law", FakeModel("ok"))))
    r = team.run("claim", 100)
    assert r.answers == ["dent", "ok"] and r.failed == ["fraud"]
    rec = Recorder()
    Redact(Retry(rec), ["555-12"]).complete("id 555-12")
    assert rec.prompt == "id [redacted]"
    assert Retry(Flaky("up")).complete("x").text == "up"
    assert raises(TimeoutError, Retry(Dead(), 2).complete, "x")
    facade = ClaimsFacade(tool, FakeModel("minor"), lambda i, amt: f"pay-{i}")
    claim = {"id": "C1", "policy_id": "P77", "text": "dent", "amount": 300}
    assert facade.submit(claim)["payment"] == "pay-C1"
    assert facade.submit({**claim, "amount": 900})["status"] == "review"
    p1, p2 = (claim_prompt("auto", "3", c) for c in ("one", "two"))
    assert p1.split("---")[0] == p2.split("---")[0]
    gate = ModelGateway(FakeModel(tokens=10), {"claims": 10})
    gate.complete_for("claims", "x")
    assert raises(PermissionError, gate.complete_for, "claims", "x")

    # Behavioral
    ok = lambda reply: reply.confidence >= 0.8
    small, large = FakeModel("?", confidence=.4), FakeModel("yes", confidence=.9)
    assert cascade("q", [small, large], ok) == ("level-1", "yes")
    assert cascade("q", [small], ok)[0] == "human"
    paid = []
    ex = Executor({"reserve": lambda n: paid.append(n) or "held",
                   "release": lambda n: paid.remove(n) or "released",
                   "pay": lambda n: paid.append(n)}, {"pay"})
    c = ToolCall("k1", "reserve", {"n": 5})
    ex.execute(c); ex.execute(c)
    assert paid == [5] and raises(PermissionError, ex.execute,
                                  ToolCall("k2", "drop_table", {}))
    assert ex.execute(ToolCall("k3", "pay", {"n": 1})) == "waiting for approval"
    assert not ex.saga([ToolCall("s1", "reserve", {"n": 7}, "release"),
                        ToolCall("s2", "missing", {})])
    assert paid == [5]
    rows = [{"type": "auto", "usd": 10}, {"type": "home", "usd": 7},
            {"type": "auto", "usd": 5}]
    plan = ('[{"op":"filter","field":"type","equals":"auto"},'
            '{"op":"sum","field":"usd"}]')
    assert interpret(plan, rows) == 15
    assert raises(ValueError, interpret, '[{"op":"exec"}]', rows)
    step = lambda i: {"type": "final" if i == 2 else "tool"}
    assert [i for i, _ in agent_steps(step, start=1)] == [1, 2]
    assert list(agent_steps(lambda i: {"type": "tool"}, 0, 2))[-1][1]["type"] == "stopped"
    sup = lambda *t: Supervisor(Script(*t), {"fraud": FakeModel("clear")})
    assert sup("fraud", "done").run("c") == ["clear"]
    assert sup("hack").run("c") == ["escalated: unknown route"]
    assert sup(*["fraud"] * 4).run("c")[-1] == "escalated: hop limit"
    run = Run("r1", "12"); run.advance("dent")
    again = Run.restore(run.save()); again.advance("covered")
    assert again.facts == ["dent", "covered"] and run.facts == ["dent"]
    svc, got = ClaimService(), []
    svc.file("C1", "dent")
    sub = Subscriber(got.append)
    for event in svc.outbox * 2:
        sub.on(event)
    assert len(got) == 1
    assert advance("assessed", "refer", "model") == "in_review"
    assert raises(PermissionError, advance, "in_review", "approve", "model")
    assert raises(ValueError, advance, "filed", "approve", "person")
    opts = [Option("small", .82, 1, 300), Option("mid", .91, 4, 700),
            Option("large", .96, 20, 2500)]
    assert cheapest_good_enough(opts, .9, 1000).name == "mid"
    assert best_quality(opts, 0, 5000).name == "large"
    assert cheapest_good_enough(opts, .99, 1000) is None
    assert PolicyAnswer(FakeModel("Excluded [P-4]")).answer("flood?") == "Excluded [P-4]"
    assert PolicyAnswer(FakeModel("Covered")).answer("flood?") == "Sent for review."
    assert PolicyAnswer(FakeModel()).answer("fire?") == "No source found."
    trace = ModelSpan(100, [ToolSpan("lookup", False), ModelSpan(40)])
    assert walk(trace, measure, Counter()) == {"tokens": 140, "tool_errors": 1}
    print("all 23 patterns pass")


if __name__ == "__main__":
    main()
