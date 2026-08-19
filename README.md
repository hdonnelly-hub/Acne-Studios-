# Command Queue Reliability Prototype

A narrow, demo-ready prototype for the PRD **"Concurrency at shift handoff causes
sluggish command processing and occasional dropped commands."**

During shift handoff, several operators come online at once and issue commands in
a short burst. Today the system slows down and some commands appear to "not go
through", so operators resubmit — which makes the overload worse. This prototype
shows a credible way out of that loop:

| PRD req | What it is | Where |
| --- | --- | --- |
| **R1** | Full command **lifecycle instrumentation** with trace IDs (`accepted → queued → processing → completed/failed/rejected`) | [`src/telemetry.js`](src/telemetry.js), [`src/commandQueue.js`](src/commandQueue.js) |
| **R2** | A **reproducible shift-handoff load test** (4–10 concurrent operators) with a baseline-vs-fixed report | [`loadtest/shiftHandoff.js`](loadtest/shiftHandoff.js) |
| **R3** | **Server-side idempotency** so a resubmitted command never does work twice | [`src/commandQueue.js`](src/commandQueue.js) |
| **R4** | **Immediate acknowledgment + inspectable status** so operators stop resubmitting | [`src/commandQueue.js`](src/commandQueue.js), [`src/server.js`](src/server.js) |
| **R5** | **Bounded, back-pressured queue** so overload is an *explicit* rejection, never a silent drop | [`src/commandQueue.js`](src/commandQueue.js) |

It is intentionally dependency-free (Node's built-in `http`, `test`, and `crypto`)
so it runs anywhere with Node 20+ and needs no `npm install`.

## Run it

```bash
# Unit tests (mapped to the PRD acceptance criteria R1–R5)
npm test

# Reproducible shift-handoff load test (baseline vs prototype)
npm run loadtest

# Optional: a small HTTP surface to poke by hand
npm run server
# then, in another shell:
curl -s -X POST localhost:3000/commands \
  -d '{"commandId":"demo-1","operatorId":"op7","type":"route_override"}'
curl -s localhost:3000/commands/demo-1
```

The load test is seeded and configurable via env vars:

```bash
OPERATORS=10 CMDS=15 SEED=7 SLO_P95_MS=250 npm run loadtest
```

## Example load-test result

```
Metric                              | baseline | prototype
------------------------------------+----------+----------
Logical commands                    |       96 |        96
Offered load (submissions accepted) |      384 |        96
Duplicates suppressed (idempotency) |        0 |        96
Completed                           |       66 |        96
Dropped (explicit rejections)       |       30 |         0
Duplicate side effects              |       54 |         0
Silent/stuck commands               |        0 |         0
p95 latency                         |  174.4ms |   142.8ms
```

Same operator intent (96 logical commands). The baseline turns operator
resubmissions into 384 units of real work, overflows the queue (30 dropped), and
executes 54 duplicate side effects. The prototype suppresses the resubmissions,
drops nothing, and never double-executes.

## What this prototype is *not*

Per the PRD non-goals, this does not redesign the real command pipeline. The
queue is in-process and the processing step is simulated. It exists to make the
lifecycle, idempotency, status-visibility, and load-test behavior concrete enough
to review and to anchor the real implementation.

See [`docs/EXPLAINER.md`](docs/EXPLAINER.md) for a full walkthrough.
