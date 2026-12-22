# Design Patterns for AI-Native Microservices

Code for the book by Lokanadam Rallapalli: 71 design patterns for systems built from services and language models. It restates the original 23 Gang of Four patterns and adds 48 more for events, throughput, user interfaces, resilience, and data shared between services.

One rule runs through all of it: **the model proposes and deterministic code decides.** The running example is an insurance claims platform.

## Patterns

| Group | Numbers | File | Patterns |
|---|---|---|---|
| The original 23, restated | 1–23 | [`ai_microservice_patterns.py`](patterns/ai_microservice_patterns.py) | Abstract Factory, Builder, Factory Method, Prototype, Singleton, Adapter, Bridge, Composite, Decorator, Facade, Flyweight, Proxy, Chain of Responsibility, Command, Interpreter, Iterator, Mediator, Memento, Observer, State, Strategy, Template Method, Visitor |
| Event-driven | E1–E10 | [`event_driven_patterns.py`](patterns/event_driven_patterns.py) | Event sourcing with recorded decisions, Versioned projection, Event upcaster, Process manager with deadlines, Keyed dead-letter parking, Claim check, Event-time window, Semantic router, Causation chain with a hop limit, Retry budget |
| High throughput | T1–T8 | [`throughput_patterns.py`](patterns/throughput_patterns.py) | Micro-batching, Ordered commit, Hot-key splitting, Bounded queue with reserved space, Adaptive concurrency, Single flight, Token-aware limiter, Fair scheduling |
| User interface | U1–U8 | [`ui_patterns.ts`](patterns/ui_patterns.ts) | Optimistic command, Subscribe, load, merge, Frame coalescing, Resumable stream, Bound approval, Component registry, Virtual list, Explicit run states |
| Resilience | R1–R12 | [`resilience_patterns.py`](patterns/resilience_patterns.py) | Circuit breaker with fallbacks, Bulkhead, Deadline propagation, Hedged read, Priority shedding, Outlier-aware balancing, Shuffle sharding, Static stability, Region evacuation, Canary analysis, Chaos experiment, Burn-rate alert |
| Multiple services | M1–M10 | [`multi_service_patterns.py`](patterns/multi_service_patterns.py) | Saga with a point of no return, Outbox relay, Reconciliation, Read your own writes, Expand and contract, Health and draining, Slow start, Kill switch, Scoped delegation, Restore drill |

Each file runs on its own and checks itself. No API key is needed, because a fake model stands in for a real one.

```bash
python patterns/ai_microservice_patterns.py
python patterns/event_driven_patterns.py
python patterns/throughput_patterns.py
python patterns/resilience_patterns.py
python patterns/multi_service_patterns.py
node --experimental-strip-types patterns/ui_patterns.ts
```

The Python patterns use only the standard library. They were run on Python 3.13, and the TypeScript file on Node 22.

## Experiments

Ten small simulations with fixed random seeds, from Chapter 14. They print their results and save charts to `experiments/charts/`.

```bash
pip install -r requirements.txt
python experiments/experiments.py
```

## NoSQL reference implementation

[`nosql/store.py`](nosql/store.py) shows the central patterns on MongoDB, from Chapter 15. The tests need a replica set:

```bash
python nosql/test_store.py "mongodb://127.0.0.1:27101,127.0.0.1:27102,127.0.0.1:27103/?replicaSet=rs"
```

> **Use a throwaway database server.** The tests delete the `claims` database before they start. `failover.py` deletes the `lab` database and forcibly stops MongoDB processes.

[`nosql/failover.py`](nosql/failover.py) compares weak and majority writes when the primary is lost. It takes the path to `mongod` and expects a three-node replica set named `rs` on ports 27101 to 27103, with its data in `/tmp/rs`. [`failover.txt`](nosql/failover.txt) holds the recorded result: in all five trials, the weak write was reported as saved and then lost.

## Deployment examples

[`deploy/`](deploy) holds example Kubernetes and alert files. They were checked for syntax only, so test them on your own cluster first.

## Limits

These are teaching examples, not a production library. They have not been tested under real load, and the user interface patterns have not been tested in a browser.

Parts of this code were created with generative AI.
