import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { startRuntime, type StartedRuntime } from './main.js';
import type { MemoryRecord, MemorySearchHit } from './memory-store.js';
import type { ThreadRecord, ThreadTurnRecord } from './thread-store.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

function expectedNewRoutes(address: string): string[] {
  return [
    `  POST ${address}/threads`,
    `  GET  ${address}/threads/:threadId`,
    `  GET  ${address}/threads/:threadId/runs`,
    `  POST ${address}/threads/:threadId/runs`,
    `  POST ${address}/threads/:threadId/archive`,
    `  POST ${address}/memories`,
    `  POST ${address}/memories/search`,
    `  GET  ${address}/memories`,
    `  DELETE ${address}/memories/:memoryId`,
  ];
}

async function collectSseEventNames(url: string): Promise<string[]> {
  const res = await fetch(url);
  expect(res.status).toBe(200);
  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const eventNames: string[] = [];
  let buffer = '';

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      let sep = buffer.indexOf('\n\n');
      while (sep !== -1) {
        const block = buffer.slice(0, sep);
        buffer = buffer.slice(sep + 2);
        for (const line of block.split(/\r?\n/)) {
          if (line.startsWith('event:')) {
            eventNames.push(line.slice(6).trim());
          }
        }
        sep = buffer.indexOf('\n\n');
      }
    }
  } finally {
    reader.releaseLock();
  }

  return eventNames;
}

describe('Module 7 Main Runtime Integration (AC-6)', () => {
  let pool: Pool;
  const activeRuntimes: StartedRuntime[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (activeRuntimes.length > 0) {
      await activeRuntimes.pop()!.close();
    }
    vi.restoreAllMocks();
  });

  afterAll(async () => {
    await pool.end();
  });

  it('wires Thread/Memory in MODE=single (InMemory), logs all 9 routes, recalls memory on turn 2, and self-heals/archives cleanly', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const runtime = await startRuntime({
      MODE: 'single',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL: '',
      DEMO_STEP_DELAY_MS: '10',
    });
    activeRuntimes.push(runtime);

    try {
      const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
      for (const line of expectedNewRoutes(runtime.address!)) {
        expect(loggedLines).toContain(line);
      }

      const createThreadRes = await fetch(`${runtime.address}/threads`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ resourceId: 'res_single_mem', title: 'Checkout incident' }),
      });
      expect(createThreadRes.status).toBe(201);
      const { thread } = (await createThreadRes.json()) as { thread: ThreadRecord };

      const turn1Res = await fetch(`${runtime.address}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Check database pool exhaustion timeout' }),
      });
      expect(turn1Res.status).toBe(202);
      const turn1 = (await turn1Res.json()) as { runId: string; turnSeq: number };
      expect(turn1.turnSeq).toBe(1);

      const events1 = await collectSseEventNames(`${runtime.address}/runs/${turn1.runId}/events`);
      expect(events1).toContain('context.assembled');
      expect(events1).toContain('memory.stored');
      expect(events1[events1.length - 1]).toBe('run.completed');

      // Turn 2 recalls the stored episodic memory from turn 1
      const turn2Res = await fetch(`${runtime.address}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'database pool exhausted timeout' }),
      });
      expect(turn2Res.status).toBe(202);
      const turn2 = (await turn2Res.json()) as { runId: string; turnSeq: number };
      expect(turn2.turnSeq).toBe(2);

      const events2 = await collectSseEventNames(`${runtime.address}/runs/${turn2.runId}/events`);
      expect(events2).toContain('memory.recalled');
      expect(events2).toContain('context.assembled');
      expect(events2).toContain('memory.stored');
      expect(events2[events2.length - 1]).toBe('run.completed');

      const searchRes = await fetch(`${runtime.address}/memories/search`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          resourceId: 'res_single_mem',
          query: 'database connection pool exhausted',
        }),
      });
      expect(searchRes.status).toBe(200);
      const searchBody = (await searchRes.json()) as { hits: MemorySearchHit[] };
      expect(searchBody.hits.length).toBeGreaterThanOrEqual(1);
      expect(searchBody.hits[0]!.record.kind).toBe('episodic');

      const archiveRes = await fetch(`${runtime.address}/threads/${thread.threadId}/archive`, {
        method: 'POST',
      });
      expect(archiveRes.status).toBe(200);
      const archiveBody = (await archiveRes.json()) as { thread: ThreadRecord; changed: boolean };
      expect(archiveBody.changed).toBe(true);
      expect(archiveBody.thread.status).toBe('archived');
    } finally {
      await runtime.close();
    }
  }, 20_000);

  it('wires Thread/Memory in MODE=single (PostgreSQL 16) and persists turns and episodic memories', async () => {
    const runtime = await startRuntime({
      MODE: 'single',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      DEMO_STEP_DELAY_MS: '10',
    });
    activeRuntimes.push(runtime);

    try {
      const createThreadRes = await fetch(`${runtime.address}/threads`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ resourceId: 'res_single_pg' }),
      });
      expect(createThreadRes.status).toBe(201);
      const { thread } = (await createThreadRes.json()) as { thread: ThreadRecord };

      const turnRes = await fetch(`${runtime.address}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Inspect PostgreSQL pool exhaustion logs' }),
      });
      expect(turnRes.status).toBe(202);
      const { runId } = (await turnRes.json()) as { runId: string };

      const events = await collectSseEventNames(`${runtime.address}/runs/${runId}/events`);
      expect(events).toContain('context.assembled');
      expect(events).toContain('memory.stored');
      expect(events[events.length - 1]).toBe('run.completed');

      const runsRes = await fetch(`${runtime.address}/threads/${thread.threadId}/runs`);
      expect(runsRes.status).toBe(200);
      const runsBody = (await runsRes.json()) as { turns: ThreadTurnRecord[] };
      expect(runsBody.turns).toHaveLength(1);
      expect(runsBody.turns[0]?.status).toBe('completed');

      const listMemRes = await fetch(`${runtime.address}/memories?resourceId=res_single_pg`);
      expect(listMemRes.status).toBe(200);
      const memBody = (await listMemRes.json()) as { memories: MemoryRecord[] };
      expect(memBody.memories).toHaveLength(1);
      expect(memBody.memories[0]?.idempotencyKey).toBe(`mem:${runId}:report`);
    } finally {
      await runtime.close();
    }
  }, 25_000);

  it('wires Thread/Memory across MODE=api + MODE=worker on PostgreSQL 16 and shuts down cleanly without errors', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});

    const api = await startRuntime({
      MODE: 'api',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      SSE_FALLBACK_POLL_MS: '100',
    });
    activeRuntimes.push(api);

    const worker = await startRuntime({
      MODE: 'worker',
      DATABASE_URL,
      WORKER_ID: 'worker-t8-demo',
      DEMO_STEP_DELAY_MS: '10',
      WORKER_REAPER_INTERVAL_MS: '0',
      WORKER_GRACEFUL_SHUTDOWN_MS: '500',
    });
    activeRuntimes.push(worker);

    try {
      const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
      for (const line of expectedNewRoutes(api.address!)) {
        expect(loggedLines).toContain(line);
      }

      const createThreadRes = await fetch(`${api.address}/threads`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ resourceId: 'res_dist_t8' }),
      });
      expect(createThreadRes.status).toBe(201);
      const { thread } = (await createThreadRes.json()) as { thread: ThreadRecord };

      const turnRes = await fetch(`${api.address}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Check distributed db pool exhaustion' }),
      });
      expect(turnRes.status).toBe(202);
      const { runId } = (await turnRes.json()) as { runId: string };

      const events = await collectSseEventNames(`${api.address}/runs/${runId}/events`);
      expect(events).toContain('context.assembled');
      expect(events).toContain('memory.stored');
      expect(events[events.length - 1]).toBe('run.completed');

      const runsRes = await fetch(`${api.address}/threads/${thread.threadId}/runs`);
      expect(runsRes.status).toBe(200);
      const runsBody = (await runsRes.json()) as { turns: ThreadTurnRecord[] };
      expect(runsBody.turns).toHaveLength(1);
      expect(runsBody.turns[0]?.status).toBe('completed');

      const searchRes = await fetch(`${api.address}/memories/search`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          resourceId: 'res_dist_t8',
          query: 'database connection pool exhausted',
        }),
      });
      expect(searchRes.status).toBe(200);
      const searchBody = (await searchRes.json()) as { hits: MemorySearchHit[] };
      expect(searchBody.hits).toHaveLength(1);
      expect(searchBody.hits[0]?.record.idempotencyKey).toBe(`mem:${runId}:report`);

      const archiveRes = await fetch(`${api.address}/threads/${thread.threadId}/archive`, {
        method: 'POST',
      });
      expect(archiveRes.status).toBe(200);
      expect(((await archiveRes.json()) as { thread: ThreadRecord }).thread.status).toBe('archived');
    } finally {
      await api.close();
      await worker.close();
    }

    expect(errSpy).not.toHaveBeenCalled();
  }, 30_000);
});
