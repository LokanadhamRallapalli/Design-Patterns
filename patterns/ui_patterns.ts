// UI patterns for event-driven and agent-driven screens. Framework-neutral.
// Run: node --experimental-strip-types ui_patterns.ts   (Node 22.6 or later)
import { createHash } from "node:crypto";
import assert from "node:assert/strict";

// ---------------------------------------------------------------- U1 optimistic command
type Item = { id: string; status: string; version: number };
type Pending = { commandId: string; id: string; status: string };

class OptimisticStore {
  confirmed = new Map<string, Item>();
  pending: Pending[] = [];

  view(id: string) {
    const base = this.confirmed.get(id)!;
    const last = this.pending.filter(p => p.id === id).at(-1);
    return last ? { ...base, status: last.status, saving: true } : { ...base, saving: false };
  }
  send(p: Pending) { this.pending.push(p); }
  settle(commandId: string, result?: Item) {      // no result = rejected
    this.pending = this.pending.filter(p => p.commandId !== commandId);
    if (result) mergeByVersion(this.confirmed, result);
  }
}

// ------------------------------------------------------- U2 subscribe, load, merge
function mergeByVersion(rows: Map<string, Item>, next: Item) {
  const have = rows.get(next.id);
  if (!have || next.version > have.version) rows.set(next.id, next);
}

async function openLiveView(subscribe: (f: (i: Item) => void) => void,
                            load: () => Promise<Item[]>) {
  const rows = new Map<string, Item>();
  subscribe(item => mergeByVersion(rows, item));  // first, so nothing slips between
  for (const item of await load()) mergeByVersion(rows, item);
  return rows;                                    // run again after every reconnect
}

// --------------------------------------------------------------- U3 frame coalescing
class FrameBuffer {
  text = ""; paints = 0; private queued = false;
  private schedule: (f: () => void) => void;
  private paint: (text: string) => void;
  constructor(schedule: (f: () => void) => void, paint: (text: string) => void) {
    this.schedule = schedule; this.paint = paint;
  }
  push(token: string) {
    this.text += token;
    if (this.queued) return;
    this.queued = true;
    this.schedule(() => { this.queued = false; this.paints++; this.paint(this.text); });
  }
}

// --------------------------------------------------------------- U4 resumable stream
class ResumableStream {
  next = 0; text = "";
  receive(chunk: { seq: number; text: string }): "ok" | "duplicate" | "resume" {
    if (chunk.seq < this.next) return "duplicate";
    if (chunk.seq > this.next) return "resume";   // reconnect, asking from this.next
    this.text += chunk.text; this.next++;
    return "ok";
  }
}

// ----------------------------------------------------------------- U5 bound approval
type Call = { tool: string; args: Record<string, string | number> };
const fingerprint = (c: Call) => createHash("sha256")
  .update(JSON.stringify([c.tool, Object.entries(c.args).sort(([a], [b]) => a < b ? -1 : 1)]))
  .digest("hex");

function runApproved(call: Call, approval: { hash: string; expires: number }, now: number) {
  if (now >= approval.expires) throw new Error("approval expired");
  if (fingerprint(call) !== approval.hash) throw new Error("not what the person approved");
  return `ran ${call.tool}`;
}

// ------------------------------------------------------------------ U6 component registry
type Node = { type: string; props?: Record<string, unknown>; children?: Node[] };
const esc = (s: unknown) => String(s).replace(/[&<>"]/g, c => `&#${c.charCodeAt(0)};`);
const REGISTRY: Record<string, (p: Record<string, unknown>, kids: string) => string> = {
  card: (p, kids) => `<section><h3>${esc(p.title)}</h3>${kids}</section>`,
  amount: p => `<b>${esc(Number(p.usd).toFixed(2))} USD</b>`,
};
function render(n: Node, depth = 0): string {
  if (depth > 5) return "";
  const make = Object.hasOwn(REGISTRY, n.type) ? REGISTRY[n.type] : undefined;
  if (!make) return "<p>Unsupported content</p>";
  return make(n.props ?? {}, (n.children ?? []).map(k => render(k, depth + 1)).join(""));
}

// ------------------------------------------------------------------ U7 virtual list
function visibleRange(scrollTop: number, height: number, rowHeight: number,
                      total: number, extra = 5) {
  const first = Math.max(0, Math.floor(scrollTop / rowHeight) - extra);
  const last = Math.min(total, Math.ceil((scrollTop + height) / rowHeight) + extra);
  return { first, last };
}

// ------------------------------------------------------------------ U8 run states
type Run =
  | { kind: "working"; step: string }
  | { kind: "needs_approval"; call: Call }
  | { kind: "stalled"; lastEventAt: number }
  | { kind: "done"; sources: string[] }
  | { kind: "failed"; canRetry: boolean };

function label(run: Run): string {
  switch (run.kind) {
    case "working": return `Working: ${run.step}`;
    case "needs_approval": return `Waiting for you to approve ${run.call.tool}`;
    case "stalled": return "No update for a while. Still checking.";
    case "done": return `Done, ${run.sources.length} sources`;
    case "failed": return run.canRetry ? "Failed. Nothing was sent. Retry?" : "Failed. Check before retrying.";
  }
}

// ------------------------------------------------------------------ checks
const it = (status: string, version: number): Item => ({ id: "C1", status, version });
const st = new OptimisticStore(); st.confirmed.set("C1", it("filed", 1));
st.send({ commandId: "k1", id: "C1", status: "approved" });
assert.deepEqual([st.view("C1").status, st.view("C1").saving], ["approved", true]);
st.settle("k1"); assert.equal(st.view("C1").status, "filed");
st.send({ commandId: "k2", id: "C1", status: "approved" }); st.settle("k2", it("approved", 2));
assert.deepEqual([st.view("C1").status, st.view("C1").saving], ["approved", false]);
const live = await openLiveView(f => f(it("paid", 3)), async () => [it("filed", 1)]);
assert.equal(live.get("C1")!.status, "paid");
const jobs: (() => void)[] = []; const fb = new FrameBuffer(f => jobs.push(f), () => {});
for (let i = 0; i < 500; i++) { fb.push("x"); if (i % 50 === 49) jobs.splice(0).forEach(f => f()); }
assert.deepEqual([fb.paints, fb.text.length], [10, 500]);
const rs = new ResumableStream();
assert.deepEqual([[0, "a"], [0, "a"], [2, "c"], [1, "b"], [2, "c"]].map(([seq, text]) =>
  rs.receive({ seq: seq as number, text: text as string })), ["ok", "duplicate", "resume", "ok", "ok"]);
assert.equal(rs.text, "abc");
const pay: Call = { tool: "pay", args: { claim: "C1", usd: 300 } };
const ok = { hash: fingerprint({ tool: "pay", args: { usd: 300, claim: "C1" } }), expires: 10 };
assert.equal(runApproved(pay, ok, 5), "ran pay");
assert.throws(() => runApproved({ ...pay, args: { claim: "C1", usd: 3000 } }, ok, 5));
assert.throws(() => runApproved(pay, ok, 10));
const html = render({ type: "card", props: { title: "<script>" }, children: [{ type: "amount", props: { usd: 5 } }, { type: "iframe" }, { type: "constructor" }] });
assert.ok(!html.includes("<script") && html.includes("5.00 USD") && html.split("Unsupported").length === 3);
assert.deepEqual(visibleRange(40000, 800, 40, 100000), { first: 995, last: 1025 });
assert.equal(label({ kind: "done", sources: ["a"] }), "Done, 1 sources");
console.log("all 8 UI patterns pass");
