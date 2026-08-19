// shiftHandoff.js
//
// Reproducible load test for the shift-handoff concurrency scenario (PRD R2).
//
// It replays a shift handoff where several operators come online at once and
// issue a burst of commands, then compares two worlds:
//
//   baseline : today's behavior. No server-side idempotency, and because
//              operators get no fast/visible status they resubmit commands.
//   fixed    : the prototype. Server-side idempotency (R3) plus immediate,
//              visible acknowledgment (R4) means resubmits are suppressed and
//              operators resubmit far less.
//
// The harness is seeded, so the numbers are reproducible run-to-run.

import { CommandQueue } from '../src/commandQueue.js';

/** Tiny seeded PRNG (mulberry32) so load tests are reproducible. */
function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function percentile(sortedAsc, p) {
  if (sortedAsc.length === 0) return 0;
  const idx = Math.min(sortedAsc.length - 1, Math.floor((p / 100) * sortedAsc.length));
  return sortedAsc[idx];
}

/**
 * Run one shift-handoff scenario against a fresh queue.
 *
 * @param {Object} cfg
 * @param {string} cfg.label
 * @param {number} cfg.operators          Concurrent operators (PRD says 4-10).
 * @param {number} cfg.commandsPerOperator Distinct commands each operator issues.
 * @param {number} cfg.resubmitsPerCommand Extra resubmissions per command (operator behavior).
 * @param {number} cfg.windowMs           Duration of the arrival burst.
 * @param {boolean} cfg.idempotency
 * @param {number} cfg.workers
 * @param {number} cfg.maxQueueDepth
 * @param {number} cfg.seed
 */
async function runScenario(cfg) {
  const rng = mulberry32(cfg.seed);
  const q = new CommandQueue({
    idempotency: cfg.idempotency,
    workers: cfg.workers,
    maxQueueDepth: cfg.maxQueueDepth,
    processMs: 8,
    jitterMs: 6,
    random: rng,
  });

  /** @type {Map<string, import('../src/commandQueue.js').CommandRecord>} */
  const logical = new Map();
  const timers = [];

  for (let op = 0; op < cfg.operators; op++) {
    for (let c = 0; c < cfg.commandsPerOperator; c++) {
      const commandId = `op${op}-cmd${c}`;
      const submissions = 1 + cfg.resubmitsPerCommand;
      for (let s = 0; s < submissions; s++) {
        const at = rng() * cfg.windowMs + s * (2 + rng() * 4);
        timers.push(
          new Promise((resolve) => {
            setTimeout(() => {
              const rec = q.submit({
                commandId,
                operatorId: `op${op}`,
                type: 'route_override',
                payload: { c },
              });
              if (!logical.has(commandId)) logical.set(commandId, rec);
              resolve();
            }, at);
          }),
        );
      }
    }
  }

  await Promise.all(timers);
  await q.drain();

  // Metrics computed over logical commands (the operator's intent), not raw submissions.
  const latencies = [];
  let completed = 0;
  let rejected = 0;
  let duplicateSideEffects = 0;
  for (const rec of logical.values()) {
    if (rec.state === 'completed') {
      completed += 1;
      latencies.push(rec.completedAt - rec.submittedAt);
    } else if (rec.state === 'rejected') {
      rejected += 1;
    }
  }
  // Extra executions beyond one-per-logical-command = duplicate side effects.
  const totalSideEffects = q.telemetry.countsByState().completed ?? 0;
  duplicateSideEffects = Math.max(0, totalSideEffects - completed);

  latencies.sort((a, b) => a - b);
  const counts = q.telemetry.countsByState();
  const offeredLoad = counts.accepted ?? 0;

  return {
    label: cfg.label,
    logicalCommands: logical.size,
    offeredLoad,
    duplicatesSuppressed: counts.duplicate_suppressed ?? 0,
    completed,
    dropped: rejected,
    duplicateSideEffects,
    stuck: q.telemetry.stuckCommandIds().length,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
  };
}

function fmt(ms) {
  return `${ms.toFixed(1)}ms`;
}

function printReport(baseline, fixed, sloP95Ms) {
  const rows = [
    ['Metric', baseline.label, fixed.label],
    ['Logical commands', baseline.logicalCommands, fixed.logicalCommands],
    ['Offered load (submissions accepted)', baseline.offeredLoad, fixed.offeredLoad],
    ['Duplicates suppressed (idempotency)', baseline.duplicatesSuppressed, fixed.duplicatesSuppressed],
    ['Completed', baseline.completed, fixed.completed],
    ['Dropped (explicit rejections)', baseline.dropped, fixed.dropped],
    ['Duplicate side effects', baseline.duplicateSideEffects, fixed.duplicateSideEffects],
    ['Silent/stuck commands', baseline.stuck, fixed.stuck],
    ['p50 latency', fmt(baseline.p50), fmt(fixed.p50)],
    ['p95 latency', fmt(baseline.p95), fmt(fixed.p95)],
    ['p99 latency', fmt(baseline.p99), fmt(fixed.p99)],
  ];
  const w0 = Math.max(...rows.map((r) => String(r[0]).length));
  const w1 = Math.max(...rows.map((r) => String(r[1]).length));
  const w2 = Math.max(...rows.map((r) => String(r[2]).length));
  console.log('\nShift-handoff load test — baseline vs prototype\n');
  for (const [i, r] of rows.entries()) {
    console.log(
      `${String(r[0]).padEnd(w0)} | ${String(r[1]).padStart(w1)} | ${String(r[2]).padStart(w2)}`,
    );
    if (i === 0) console.log(`${'-'.repeat(w0)}-+-${'-'.repeat(w1)}-+-${'-'.repeat(w2)}`);
  }

  const sloPass = fixed.p95 <= sloP95Ms;
  console.log(`\nSLO target: p95 <= ${sloP95Ms}ms`);
  console.log(`Prototype p95 = ${fmt(fixed.p95)} -> ${sloPass ? 'PASS' : 'FAIL'}`);
  console.log(
    `Dropped commands: baseline=${baseline.dropped}, prototype=${fixed.dropped} (target 0)`,
  );
  console.log(
    `Duplicate side effects: baseline=${baseline.duplicateSideEffects}, prototype=${fixed.duplicateSideEffects} (target 0)\n`,
  );
  return { sloPass };
}

export async function main() {
  const operators = Number(process.env.OPERATORS ?? 8); // PRD: 4-10 concurrent operators
  const commandsPerOperator = Number(process.env.CMDS ?? 12);
  const seed = Number(process.env.SEED ?? 42);
  const sloP95Ms = Number(process.env.SLO_P95_MS ?? 250);

  const baseline = await runScenario({
    label: 'baseline',
    operators,
    commandsPerOperator,
    resubmitsPerCommand: 3, // no visible status -> operators resubmit
    windowMs: 150,
    idempotency: false,
    workers: 4,
    maxQueueDepth: 60,
    seed,
  });

  const fixed = await runScenario({
    label: 'prototype',
    operators,
    commandsPerOperator,
    resubmitsPerCommand: 1, // immediate visible status -> far fewer resubmits
    windowMs: 150,
    idempotency: true,
    workers: 4,
    maxQueueDepth: 60,
    seed,
  });

  const { sloPass } = printReport(baseline, fixed, sloP95Ms);

  // Non-zero exit if the prototype fails its own targets, so this can gate CI.
  if (!sloPass || fixed.dropped !== 0 || fixed.duplicateSideEffects !== 0) {
    process.exitCode = 1;
  }
  return { baseline, fixed };
}

// Run when invoked directly (node loadtest/shiftHandoff.js).
if (import.meta.url === `file://${process.argv[1]}`) {
  main();
}

export { runScenario };
