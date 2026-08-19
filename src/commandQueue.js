// commandQueue.js
//
// A small, dependency-free command queue that models the shift-handoff failure
// mode described in the PRD and the mitigations we want to prototype:
//
//   R1  Full lifecycle instrumentation with trace IDs.
//   R3  Server-side idempotency so a resubmitted command never does work twice.
//   R4  Immediate, inspectable status (getStatus) so operators stop resubmitting.
//   R5  Bounded, back-pressured queue so overload produces *explicit* rejections
//       (visible "dropped" commands) rather than silent, mysterious drops.
//
// The queue is intentionally in-process and deterministic-ish so it can be
// driven by both unit tests and the load-test harness without a network.

import { randomUUID } from 'node:crypto';
import { Telemetry } from './telemetry.js';

const now = () => performance.now();

/**
 * @typedef {Object} CommandRecord
 * @property {string} commandId
 * @property {string} traceId
 * @property {string} operatorId
 * @property {string} type
 * @property {unknown} payload
 * @property {import('./telemetry.js').LifecycleState} state
 * @property {import('./telemetry.js').LifecycleState[]} history
 * @property {number} submittedAt
 * @property {number} [ackAt]
 * @property {number} [completedAt]
 * @property {number} sideEffects   Number of times the effect actually executed.
 * @property {boolean} deduplicated  True if this submit was a suppressed resubmit.
 * @property {Promise<CommandRecord>} done
 */

export class CommandQueue {
  /**
   * @param {Object} [opts]
   * @param {number} [opts.workers=4]         Concurrent processing slots.
   * @param {number} [opts.maxQueueDepth=200] Max in-flight (queued) commands before back-pressure.
   * @param {boolean} [opts.idempotency=true] Suppress duplicate commandIds.
   * @param {number} [opts.processMs=8]       Base processing time per command.
   * @param {number} [opts.jitterMs=6]        Random extra processing time.
   * @param {() => number} [opts.random=Math.random]
   */
  constructor(opts = {}) {
    this.workers = opts.workers ?? 4;
    this.maxQueueDepth = opts.maxQueueDepth ?? 200;
    this.idempotency = opts.idempotency ?? true;
    this.processMs = opts.processMs ?? 8;
    this.jitterMs = opts.jitterMs ?? 6;
    this.random = opts.random ?? Math.random;

    this.telemetry = new Telemetry();

    /** @type {Map<string, CommandRecord>} */
    this.records = new Map();
    /** @type {CommandRecord[]} */
    this.queue = [];
    this.activeWorkers = 0;
    this.startedAt = now();
  }

  _emit(rec, state, reason) {
    rec.state = state;
    rec.history.push(state);
    this.telemetry.record({
      traceId: rec.traceId,
      commandId: rec.commandId,
      operatorId: rec.operatorId,
      state,
      ts: now() - this.startedAt,
      ...(reason ? { reason } : {}),
    });
  }

  /**
   * Submit a command. Returns a record immediately (synchronous acknowledgment).
   * The record's `done` promise resolves when the command reaches a terminal
   * state. Resubmitting the same `commandId` (when idempotency is on) returns the
   * original record and does no additional work.
   *
   * @param {Object} cmd
   * @param {string} cmd.commandId
   * @param {string} cmd.operatorId
   * @param {string} cmd.type
   * @param {unknown} [cmd.payload]
   * @returns {CommandRecord}
   */
  submit({ commandId, operatorId, type, payload }) {
    // R3: idempotency. A rapid resubmit is acknowledged but does not re-enqueue.
    if (this.idempotency && this.records.has(commandId)) {
      const existing = this.records.get(commandId);
      this.telemetry.record({
        traceId: existing.traceId,
        commandId,
        operatorId,
        state: 'duplicate_suppressed',
        ts: now() - this.startedAt,
        reason: `resubmit while state=${existing.state}`,
      });
      return existing;
    }

    /** @type {CommandRecord} */
    const rec = {
      commandId,
      traceId: randomUUID(),
      operatorId,
      type,
      payload,
      state: 'accepted',
      history: [],
      submittedAt: now(),
      sideEffects: 0,
      deduplicated: false,
      done: undefined,
    };
    rec.done = new Promise((resolve) => {
      rec._resolve = resolve;
    });

    // Without idempotency, duplicate ids would collide; namespace them so the
    // baseline still tracks each physical submission (models the old behavior).
    const key = this.records.has(commandId) ? `${commandId}#${randomUUID()}` : commandId;
    this.records.set(key, rec);

    this._emit(rec, 'accepted');
    rec.ackAt = now();

    // R5: bounded queue. Overload is surfaced as an explicit rejection, never a
    // silent drop. This is what makes "dropped commands" measurable.
    if (this.queue.length >= this.maxQueueDepth) {
      this._emit(rec, 'rejected', 'queue_full');
      rec.completedAt = now();
      rec._resolve(rec);
      return rec;
    }

    this._emit(rec, 'queued');
    this.queue.push(rec);
    this._schedule();
    return rec;
  }

  /** R4: immediate, inspectable status for any command. */
  getStatus(commandId) {
    const rec = this.records.get(commandId);
    if (!rec) return null;
    return {
      commandId: rec.commandId,
      traceId: rec.traceId,
      state: rec.state,
      history: [...rec.history],
      sideEffects: rec.sideEffects,
      ackMs: rec.ackAt != null ? rec.ackAt - rec.submittedAt : null,
      latencyMs: rec.completedAt != null ? rec.completedAt - rec.submittedAt : null,
    };
  }

  _schedule() {
    while (this.activeWorkers < this.workers && this.queue.length > 0) {
      const rec = this.queue.shift();
      this.activeWorkers += 1;
      this._process(rec);
    }
  }

  async _process(rec) {
    this._emit(rec, 'processing');
    const duration = this.processMs + this.random() * this.jitterMs;
    await new Promise((r) => setTimeout(r, duration));

    // The actual side effect. Because a deduplicated resubmit never reaches
    // here, sideEffects stays at exactly 1 per logical command.
    rec.sideEffects += 1;
    rec.completedAt = now();
    this._emit(rec, 'completed');

    this.activeWorkers -= 1;
    rec._resolve(rec);
    this._schedule();
  }

  /** Resolve when the queue has fully drained (all work terminal). */
  async drain() {
    const pending = [...this.records.values()].map((r) => r.done);
    await Promise.all(pending);
  }
}
