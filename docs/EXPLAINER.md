# Explainer: Reliable command processing at shift handoff

> **What this document is.** A walkthrough of the prototype that addresses the PRD
> *"Concurrency at shift handoff causes sluggish command processing and occasional
> dropped commands."* It is written to be readable by someone who has never seen
> this codebase — skim the parts you already know.

---

## Background

### The wide view (skip if you live in this world already)

A **command** here is an instruction an operator issues to the fleet — for
example, a route override for a warehouse robot. The operator's app sends the
command to a backend, the backend does some work, and eventually the command
takes effect. The interesting moment is **shift handoff**: at 6am / 2pm / 10pm a
new crew logs in and, within a few seconds, many operators fire commands at once.

Two things go wrong under that burst:

1. **It feels slow.** Work piles up faster than it drains, so the time from
   "I pressed the button" to "it happened" grows.
2. **Commands seem to vanish.** When an operator gets no quick confirmation, they
   assume it failed and press again. Those resubmissions are *more* load, which
   makes everything slower, which triggers *more* resubmissions. A classic
   feedback loop.

> **Key definition — "dropped command."** The PRD flags that this is ambiguous:
> it could mean genuinely lost, merely delayed, or simply never acknowledged in
> the UI. A central design choice of this prototype is to make the ambiguity
> disappear: every command ends in an explicit, observable terminal state, so a
> "drop" is always a recorded `rejected`, never a silent disappearance.

### The narrow view (directly relevant here)

The repository was effectively empty (a placeholder `README`). So rather than
patch an existing service, this prototype builds the smallest self-contained
model that can *reproduce* the failure and *demonstrate* the fix, with tests and
a load harness. There is no framework and there are no dependencies — just Node's
standard library — so it runs and is reviewable without a build step.

---

## Intuition

The core idea is that the shift-handoff meltdown is not one problem but three,
and each has a small, well-understood remedy:

- **You can't fix what you can't see.** Give every command a **trace ID** and
  emit an event on each state change. Now "it vanished" becomes a concrete,
  answerable question: *show me the events for this trace ID.*

- **Resubmits should be free.** Make commands **idempotent** by `commandId`. The
  first submission does the work; every resubmission is acknowledged but does
  nothing. The retry loop loses its teeth.

- **Overload should be honest.** Put a **bounded queue** in front of the workers.
  When it's full, reject *explicitly* and immediately, instead of silently
  swallowing the command or letting latency creep to infinity.

A toy example makes it vivid. Suppose 8 operators each mean to send 12 commands —
96 real intents. Frustrated by no feedback, each command is sent 4 times. That's
**384** submissions hitting the backend.

- *Old world:* the backend treats all 384 as real work. The queue overflows, ~30
  commands are dropped, and ~54 commands actually execute **twice** (duplicate
  route overrides — operationally dangerous).
- *Prototype world:* 96 first-submissions do the work; the other 288 are
  recognized as duplicates and suppressed. Nothing overflows, nothing
  double-executes, and p95 latency falls.

That is exactly what the load test prints (numbers below are reproducible with
`SEED=42`).

---

## Code

The prototype is four small files. Here is the tour, in the order the data flows.

### 1. Telemetry — making the lifecycle observable (R1)

[`src/telemetry.js`](../src/telemetry.js) is a thin event recorder. Each event is
`{ traceId, commandId, operatorId, state, ts }`. Two helpers turn the raw log
into answers:

```js
trace(commandId)        // every event for one command, in order
stuckCommandIds()       // commands that never reached completed|failed|rejected
```

`stuckCommandIds()` is the observability contract: if it is ever non-empty, a
command was silently lost. The tests assert it stays empty.

### 2. The queue — acceptance, idempotency, back-pressure (R3, R4, R5)

[`src/commandQueue.js`](../src/commandQueue.js) is the heart of the prototype.
`submit()` acknowledges synchronously and then lets the command flow through the
lifecycle asynchronously.

The idempotency check is the first thing `submit()` does:

```js
if (this.idempotency && this.records.has(commandId)) {
  // Acknowledge the resubmit against the ORIGINAL trace id, but do no new work.
  this.telemetry.record({ /* ...state: 'duplicate_suppressed' */ });
  return existing;
}
```

Back-pressure is the second. A full queue produces a recorded `rejected`, not a
silent drop:

```js
if (this.queue.length >= this.maxQueueDepth) {
  this._emit(rec, 'rejected', 'queue_full');
  rec._resolve(rec);
  return rec;
}
this._emit(rec, 'queued');
this.queue.push(rec);
```

A small worker pool (`this.workers` slots) pulls from the queue, and the actual
side effect runs exactly once per record:

```js
async _process(rec) {
  this._emit(rec, 'processing');
  await delay(this.processMs + this.random() * this.jitterMs);
  rec.sideEffects += 1;          // stays 1 per logical command thanks to dedupe
  this._emit(rec, 'completed');
  this._schedule();
}
```

`getStatus(commandId)` (R4) returns the live state, full history, acknowledgment
latency, and end-to-end latency — the data an operator UI would render so nobody
needs to guess whether to resubmit.

> **Edge case — the baseline must still be faithful.** With idempotency *off*, two
> submissions of the same `commandId` must both be tracked (that's the bug we're
> reproducing). The queue namespaces the second record's internal key so both
> execute and the duplicate side effect is real and measurable.

### 3. The load test — reproducing the burst and proving the fix (R2)

[`loadtest/shiftHandoff.js`](../loadtest/shiftHandoff.js) drives the queue with a
seeded PRNG so runs are repeatable. It plays the same operator intent twice —
once as `baseline` (no idempotency, heavy resubmits) and once as `prototype`
(idempotency on, few resubmits) — and prints a comparison plus an SLO verdict. It
exits non-zero if the prototype misses its targets, so it can gate CI.

### 4. The server — a hands-on demo surface (R4)

[`src/server.js`](../src/server.js) exposes `POST /commands`, `GET /commands/:id`,
and `GET /commands` over Node's built-in HTTP so a reviewer can watch a resubmit
get deduplicated in real time.

---

## Verification

**Automated.** `npm test` runs six tests mapped to the acceptance criteria:

- R1 — a command emits `accepted → queued → processing → completed` with one
  stable trace ID, and nothing is stuck.
- R3 — a resubmit returns the same record and the side effect runs exactly once;
  the baseline contrast confirms that *without* idempotency the work doubles.
- R4 — status is available immediately and reflects live state.
- R5 — under a tiny queue + one slow worker, some commands are explicitly
  `rejected` and every command still reaches a terminal state.
- R2/R5 — end-to-end, the prototype has zero drops, zero duplicate effects, and
  p95 ≤ baseline.

All six pass. The load test prints:

```
Metric                              | baseline | prototype
------------------------------------+----------+----------
Logical commands                    |       96 |        96
Offered load (submissions accepted) |      384 |        96
Duplicates suppressed (idempotency) |        0 |        96
Completed                           |       66 |        96
Dropped (explicit rejections)       |       30 |         0
Duplicate side effects              |       54 |         0
p95 latency                         |  174.4ms |   142.8ms
SLO target: p95 <= 250ms -> PASS
```

**Manual QA.**

1. `npm test` — expect `# pass 6`.
2. `npm run loadtest` — expect `prototype` column with `Dropped 0`, `Duplicate
   side effects 0`, and `PASS`. Try `OPERATORS=10 CMDS=15` to push it.
3. `npm run server`, then submit `demo-1`, submit it again, and `GET
   /commands/demo-1`. The second submit returns `deduplicated: true` with the
   same `traceId`, and `sideEffects` stays `1`.

---

## Alternatives

Two other approaches were considered for the idempotency/back-pressure core.

**A. Client-side retry discipline (dedupe in the app) instead of server-side idempotency**

| Pros | Cons |
| --- | --- |
| No backend state to store | Doesn't protect against multiple clients / multiple tabs |
| Simple to ship in the app | The dangerous case (duplicate *side effect*) can still slip through |
| Less server load | Every client must implement it correctly and forever |

**B. Unbounded queue + autoscaling workers instead of a bounded, back-pressured queue**

| Pros | Cons |
| --- | --- |
| No explicit rejections to design for | Latency degrades without limit under a burst — the exact PRD complaint |
| Feels "lossless" | Hides overload instead of surfacing it; "dropped" stays ambiguous |
| Fewer product decisions up front | Scaling lags a seconds-long burst, so it doesn't help at handoff |

The prototype chooses **server-side idempotency** (correctness lives where the
side effect lives) and a **bounded queue** (overload is made explicit and
measurable), which is what lets the load test assert a concrete SLO.

---

## Suggested people to talk to

The repository had only an initial placeholder commit, so there is **no prior
authorship history** in these files to trace — this is greenfield code. For
context and review, the natural people are:

- **The PRD owner (Hollie Donnelly).** Owns scope and the open questions,
  especially the precise definition of "dropped command" and the target SLO,
  both of which are currently prototype assumptions.
- **Whoever owns the real command pipeline / queue in production.** They can say
  where the true bottleneck lives (API, queue, workers, DB locks) so the
  in-process model can be mapped onto the real system.
- **An operations lead for a shift-handoff site (the PRD cites WareEx).** They can
  validate that the modeled operator behavior (resubmitting on no feedback) and
  the command mix are realistic.

---

## Quiz

<details>
<summary><strong>1. Why does the baseline execute ~54 duplicate side effects while the prototype executes zero?</strong></summary>

- **A. The prototype uses more workers.** — Incorrect; both use 4 workers.
- **B. The prototype suppresses resubmitted `commandId`s before they do work (idempotency), while the baseline treats every resubmission as new work.** — **Correct.** Dedupe happens at `submit()`, so only the first submission per `commandId` reaches `_process()`.
- **C. The baseline drops them.** — Incorrect; drops and duplicate executions are separate metrics. Duplicates that *aren't* dropped still execute twice.
</details>

<details>
<summary><strong>2. What guarantees a command is never "silently" lost?</strong></summary>

- **A. The queue is unbounded.** — Incorrect; it is deliberately bounded.
- **B. Every command reaches a terminal state (`completed`/`failed`/`rejected`) and `stuckCommandIds()` is asserted empty.** — **Correct.** Overload becomes an explicit `rejected` event, not a disappearance.
- **C. The server returns 200 for everything.** — Incorrect; it returns 202 and, importantly, records lifecycle events regardless of HTTP status.
</details>

<details>
<summary><strong>3. Why is the load test seeded with a PRNG?</strong></summary>

- **A. To make runs reproducible so baseline-vs-prototype comparisons and CI gating are stable.** — **Correct.**
- **B. For cryptographic security.** — Incorrect; `mulberry32` is not cryptographic and isn't used for security.
- **C. To randomize trace IDs.** — Incorrect; trace IDs come from `crypto.randomUUID()`.
</details>

<details>
<summary><strong>4. A resubmit of an in-flight command returns which trace ID?</strong></summary>

- **A. A brand-new trace ID.** — Incorrect; that would fragment the command's history.
- **B. The original command's trace ID, with a `duplicate_suppressed` event recorded.** — **Correct.** The resubmit is acknowledged against the same record so the timeline stays coherent.
- **C. No trace ID; the request is rejected.** — Incorrect; resubmits are acknowledged, not rejected.
</details>

<details>
<summary><strong>5. What is measured over "logical commands" rather than raw submissions, and why?</strong></summary>

- **A. Latency percentiles and completion, because the operator's intent is the unit that matters — resubmissions are noise the system should absorb.** — **Correct.**
- **B. Nothing; everything is per-submission.** — Incorrect; offered load is per-submission, but outcomes are per logical command.
- **C. Only the SLO, by accident.** — Incorrect; it's a deliberate modeling choice reflected throughout the report.
</details>
