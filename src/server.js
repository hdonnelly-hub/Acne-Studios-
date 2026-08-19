// server.js
//
// A tiny HTTP surface over the CommandQueue so the prototype can be demoed by
// hand (curl / a browser). It is not the production API; it exists to make the
// lifecycle, idempotency, and status-visibility behavior tangible for review.
//
//   POST /commands            submit/resubmit a command (idempotent by commandId)
//   GET  /commands/:commandId  inspect a command's live status + history
//   GET  /commands             list all commands (summary)
//   GET  /healthz              liveness

import { createServer } from 'node:http';
import { CommandQueue } from './commandQueue.js';

export function createApp(queue = new CommandQueue()) {
  return createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    const send = (code, body) => {
      res.writeHead(code, { 'content-type': 'application/json' });
      res.end(JSON.stringify(body, null, 2));
    };

    if (req.method === 'GET' && url.pathname === '/healthz') {
      return send(200, { ok: true });
    }

    if (req.method === 'POST' && url.pathname === '/commands') {
      let raw = '';
      req.on('data', (chunk) => (raw += chunk));
      req.on('end', () => {
        let body;
        try {
          body = raw ? JSON.parse(raw) : {};
        } catch {
          return send(400, { error: 'invalid_json' });
        }
        const { commandId, operatorId, type, payload } = body;
        if (!commandId || !operatorId || !type) {
          return send(400, { error: 'commandId, operatorId and type are required' });
        }
        // A resubmit is one we've already seen (only meaningful with idempotency on).
        const deduplicated = queue.idempotency && queue.records.has(commandId);
        const rec = queue.submit({ commandId, operatorId, type, payload });
        // 202 Accepted: we acknowledge immediately (R4) and process async.
        return send(202, { deduplicated, ...queue.getStatus(rec.commandId) });
      });
      return;
    }

    if (req.method === 'GET' && url.pathname.startsWith('/commands/')) {
      const commandId = decodeURIComponent(url.pathname.slice('/commands/'.length));
      const status = queue.getStatus(commandId);
      if (!status) return send(404, { error: 'unknown_command', commandId });
      return send(200, status);
    }

    if (req.method === 'GET' && url.pathname === '/commands') {
      const all = [...queue.records.values()].map((r) => queue.getStatus(r.commandId));
      return send(200, { count: all.length, commands: all });
    }

    return send(404, { error: 'not_found' });
  });
}

// Start when invoked directly (node src/server.js).
if (import.meta.url === `file://${process.argv[1]}`) {
  const port = Number(process.env.PORT ?? 3000);
  const queue = new CommandQueue();
  createApp(queue).listen(port, () => {
    console.log(`command-queue prototype listening on http://localhost:${port}`);
  });
}
