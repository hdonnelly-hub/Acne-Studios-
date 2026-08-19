// commandQueue.test.js
//
// Unit tests mapped to the PRD's acceptance criteria (R1, R3, R4, R5) plus an
// end-to-end guard that the prototype actually beats the baseline (R2/R5).

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { CommandQueue } from '../src/commandQueue.js';
import { runScenario } from '../loadtest/shiftHandoff.js';

test('R1: every command emits a complete, ordered lifecycle with a trace id', async () => {
  const q = new CommandQueue({ workers: 2 });
  const rec = q.submit({ commandId: 'c1', operatorId: 'op1', type: 'route_override' });
  await rec.done;

  assert.equal(rec.state, 'completed');
  assert.deepEqual(rec.history, ['accepted', 'queued', 'processing', 'completed']);
  assert.match(rec.traceId, /[0-9a-f-]{36}/);

  const events = q.telemetry.trace('c1');
  assert.deepEqual(
    events.map((e) => e.state),
    ['accepted', 'queued', 'processing', 'completed'],
  );
  // Trace id is stable across every event for the command.
  assert.equal(new Set(events.map((e) => e.traceId)).size, 1);
  // No command is left in a non-terminal ("silently dropped") state.
  assert.deepEqual(q.telemetry.stuckCommandIds(), []);
});

test('R3: resubmitting the same commandId does not create a duplicate side effect', async () => {
  const q = new CommandQueue({ workers: 1 });
  const first = q.submit({ commandId: 'dup', operatorId: 'op1', type: 'route_override' });
  const again = q.submit({ commandId: 'dup', operatorId: 'op1', type: 'route_override' });

  // The resubmit is acknowledged with the SAME record (same trace id).
  assert.equal(again, first);
  assert.equal(again.traceId, first.traceId);

  await first.done;
  assert.equal(first.sideEffects, 1, 'effect must run exactly once');
  assert.equal(q.telemetry.countsByState().duplicate_suppressed, 1);
});

test('R3 (baseline contrast): without idempotency, resubmits double the work', async () => {
  const q = new CommandQueue({ workers: 2, idempotency: false });
  q.submit({ commandId: 'dup', operatorId: 'op1', type: 'route_override' });
  q.submit({ commandId: 'dup', operatorId: 'op1', type: 'route_override' });
  await q.drain();

  // Two physical submissions -> two completions -> two side effects.
  assert.equal(q.telemetry.countsByState().completed, 2);
});

test('R4: status is immediately inspectable and reflects live state', async () => {
  const q = new CommandQueue({ workers: 1 });
  const rec = q.submit({ commandId: 'status1', operatorId: 'op1', type: 'route_override' });

  const early = q.getStatus('status1');
  assert.ok(early, 'status available immediately after submit');
  assert.ok(['accepted', 'queued', 'processing'].includes(early.state));
  assert.ok(early.ackMs != null && early.ackMs >= 0, 'acknowledgment latency is recorded');

  await rec.done;
  const done = q.getStatus('status1');
  assert.equal(done.state, 'completed');
  assert.ok(done.latencyMs >= 0);
  assert.equal(q.getStatus('does-not-exist'), null);
});

test('R5: overload produces explicit rejections, never silent drops', async () => {
  // 1 slow worker + tiny queue => guaranteed back-pressure.
  const q = new CommandQueue({ workers: 1, maxQueueDepth: 3, processMs: 20, jitterMs: 0 });
  for (let i = 0; i < 30; i++) {
    q.submit({ commandId: `c${i}`, operatorId: 'op1', type: 'route_override' });
  }
  await q.drain();

  const counts = q.telemetry.countsByState();
  assert.ok((counts.rejected ?? 0) > 0, 'some commands are explicitly rejected under overload');
  // Every command reached a terminal state; nothing vanished.
  assert.deepEqual(q.telemetry.stuckCommandIds(), []);
  assert.equal((counts.completed ?? 0) + (counts.rejected ?? 0), 30);
});

test('R2/R5: prototype beats baseline on drops, duplicate effects, and p95', async () => {
  const common = {
    operators: 8,
    commandsPerOperator: 12,
    windowMs: 150,
    workers: 4,
    maxQueueDepth: 60,
    seed: 42,
  };
  const baseline = await runScenario({
    ...common,
    label: 'baseline',
    idempotency: false,
    resubmitsPerCommand: 3,
  });
  const fixed = await runScenario({
    ...common,
    label: 'prototype',
    idempotency: true,
    resubmitsPerCommand: 1,
  });

  assert.equal(fixed.duplicateSideEffects, 0, 'prototype: no duplicate side effects');
  assert.equal(fixed.dropped, 0, 'prototype: zero dropped commands');
  assert.equal(fixed.stuck, 0, 'prototype: nothing silently stuck');
  assert.ok(
    fixed.p95 <= baseline.p95,
    `prototype p95 (${fixed.p95.toFixed(1)}ms) should be <= baseline p95 (${baseline.p95.toFixed(1)}ms)`,
  );
  assert.ok(baseline.dropped > 0, 'baseline reproduces dropped commands under load');
});
