// telemetry.js
//
// Structured, in-memory telemetry for the command lifecycle.
//
// Every command carries a `traceId`. As it moves through the lifecycle
// (accepted -> queued -> processing -> completed | failed | rejected) we emit a
// structured event. Collecting these events lets us (a) prove end-to-end
// delivery for every command and (b) detect *missing* transitions, which is the
// PRD's definition-of-done for observability (R1).

import { EventEmitter } from 'node:events';

/** @typedef {'accepted'|'queued'|'processing'|'completed'|'failed'|'rejected'|'duplicate_suppressed'} LifecycleState */

/**
 * @typedef {Object} LifecycleEvent
 * @property {string} traceId
 * @property {string} commandId
 * @property {string} operatorId
 * @property {LifecycleState} state
 * @property {number} ts        High-resolution timestamp (ms since queue start).
 * @property {string} [reason]  Optional human-readable reason (e.g. why rejected).
 */

export class Telemetry extends EventEmitter {
  constructor() {
    super();
    /** @type {LifecycleEvent[]} */
    this.events = [];
  }

  /**
   * Record a lifecycle transition.
   * @param {LifecycleEvent} event
   */
  record(event) {
    this.events.push(event);
    this.emit('event', event);
  }

  /** All events for a single command, in the order they were recorded. */
  trace(commandId) {
    return this.events.filter((e) => e.commandId === commandId);
  }

  /** Count of events by state, useful for assertions and reports. */
  countsByState() {
    /** @type {Record<string, number>} */
    const counts = {};
    for (const e of this.events) counts[e.state] = (counts[e.state] ?? 0) + 1;
    return counts;
  }

  /**
   * Detect commands that never reached a terminal state. A terminal state is
   * completed | failed | rejected. Anything else is a "stuck" command and is
   * exactly the kind of silent drop the PRD wants to make impossible.
   */
  stuckCommandIds() {
    const terminal = new Set(['completed', 'failed', 'rejected']);
    /** @type {Map<string, boolean>} */
    const reachedTerminal = new Map();
    const seen = new Set();
    for (const e of this.events) {
      seen.add(e.commandId);
      if (terminal.has(e.state)) reachedTerminal.set(e.commandId, true);
    }
    return [...seen].filter((id) => !reachedTerminal.get(id));
  }
}
