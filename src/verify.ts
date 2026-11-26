import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { Store } from './store.js';
import { MiddlewareService } from './middleware.js';

const here = path.dirname(fileURLToPath(import.meta.url));
const serverPath = path.join(here, 'server.js');

let passed = 0;
const failures: string[] = [];

function check(name: string, condition: unknown, detail?: unknown): asserts condition {
  if (condition) {
    passed += 1;
    console.log(`  ✅ ${name}`);
  } else {
    failures.push(name);
    console.error(`  ❌ ${name}${detail === undefined ? '' : ` — ${String(detail)}`}`);
  }
}

function section(title: string): void {
  console.log(`\n=== ${title} ===`);
}

type ApiResponse = { status: number; body: any };

async function api(
  baseUrl: string,
  method: string,
  urlPath: string,
  payload?: unknown,
): Promise<ApiResponse> {
  const response = await fetch(`${baseUrl}${urlPath}`, {
    method,
    headers: payload === undefined ? undefined : { 'content-type': 'application/json' },
    body: payload === undefined ? undefined : JSON.stringify(payload),
  });
  const text = await response.text();
  let body: unknown = null;
  if (text) {
    try {
      body = JSON.parse(text);
    } catch {
      body = text;
    }
  }
  return { status: response.status, body };
}

const post = (baseUrl: string, urlPath: string, payload?: unknown) =>
  api(baseUrl, 'POST', urlPath, payload ?? {});
const get = (baseUrl: string, urlPath: string) => api(baseUrl, 'GET', urlPath);

type ServerHandle = {
  child: ChildProcess;
  baseUrl: string;
  logs: () => { stdout: string; stderr: string };
};

function startServer(dataDir: string): Promise<ServerHandle> {
  return new Promise((resolve, reject) => {
    const child = spawn(
      process.execPath,
      ['--no-warnings', '--experimental-sqlite', serverPath],
      {
        env: { ...process.env, DATA_DIR: dataDir, PORT: '0', HOST: '127.0.0.1' },
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );

    let stdout = '';
    let stderr = '';
    let settled = false;
    const timer = setTimeout(() => {
      finishReject(new Error(`Server startup timed out.\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`));
    }, 25_000);

    function finishResolve(handle: ServerHandle): void {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(handle);
    }

    function finishReject(error: Error): void {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        child.kill('SIGKILL');
      } catch {
        // already exited
      }
      reject(error);
    }

    child.stdout.on('data', (chunk: Buffer) => {
      stdout += chunk.toString('utf8');
      const match = stdout.match(/HIL_MIDDLEWARE_READY (http:\/\/127\.0\.0\.1:\d+)/);
      if (match?.[1]) {
        finishResolve({
          child,
          baseUrl: match[1],
          logs: () => ({ stdout, stderr }),
        });
      }
    });
    child.stderr.on('data', (chunk: Buffer) => {
      stderr += chunk.toString('utf8');
    });
    child.on('error', (error) => finishReject(error));
    child.on('exit', (code, signal) => {
      finishReject(
        new Error(
          `Server exited before readiness (code=${code}, signal=${signal}).\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`,
        ),
      );
    });
  });
}

async function killHard(handle: ServerHandle): Promise<void> {
  if (handle.child.exitCode !== null) return;
  handle.child.kill('SIGKILL');
  await new Promise<void>((resolve) => {
    if (handle.child.exitCode !== null) return resolve();
    handle.child.once('exit', () => resolve());
  });
}

async function stopSoft(handle: ServerHandle): Promise<void> {
  if (handle.child.exitCode !== null) return;
  handle.child.kill('SIGTERM');
  await Promise.race([
    new Promise<void>((resolve) => handle.child.once('exit', () => resolve())),
    new Promise((resolve) => setTimeout(resolve, 3_000)),
  ]);
  if (handle.child.exitCode === null) await killHard(handle);
}

function median(values: number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)] ?? Number.NaN;
}

async function verifyPerformance(): Promise<string> {
  section('1/3  100k-row index and bounded-work check');
  const dir = await mkdtemp(path.join(tmpdir(), 'hil-perf-'));
  const dbPath = path.join(dir, 'perf.sqlite');
  const store = new Store(dbPath);

  try {
    const now = Date.now();
    store.createRound('perf-round', now);
    store.addSource('perf-round', 'selected', 'Selected source', now);
    store.addSource('perf-round', 'noise', 'Unselected noisy source', now);
    store.startRound('perf-round', now);

    const readable = Array.from({ length: 20 }, (_, index) => ({
      roundId: 'perf-round',
      sourceId: 'selected',
      logicalTime: index + 1,
      payload: { readable: true, index },
      idempotencyKey: null,
      requestHash: null,
      createdAt: now + index,
    }));

    // 50k selected rows are beyond the declared watermark: not deliverable yet.
    const undeliverable = Array.from({ length: 50_000 }, (_, index) => ({
      roundId: 'perf-round',
      sourceId: 'selected',
      logicalTime: 1_000_000 + index,
      payload: { undeliverable: true, index },
      idempotencyKey: null,
      requestHash: null,
      createdAt: now,
    }));

    // 50k rows belong to a source that this subscription does not select.
    const unrelated = Array.from({ length: 50_000 }, (_, index) => ({
      roundId: 'perf-round',
      sourceId: 'noise',
      logicalTime: index + 1,
      payload: { unrelated: true, index },
      idempotencyKey: null,
      requestHash: null,
      createdAt: now,
    }));

    const seedStart = performance.now();
    store.bulkInsertEvents([...readable, ...undeliverable, ...unrelated]);
    const seedMs = performance.now() - seedStart;

    const service = new MiddlewareService(store);
    service.declareWatermark('perf-round', 'selected', { logicalTime: 20 });
    const subscription = service.createSubscription('perf-round', {
      subscriptionId: 'perf-sub',
      name: 'performance subscription',
      sourceIds: ['selected'],
    });

    // Warm prepared statements/index pages.
    service.readPage(subscription.id, { pageSize: 10 });

    const readTimes: number[] = [];
    let firstPage: ReturnType<MiddlewareService['readPage']> | null = null;
    for (let i = 0; i < 25; i += 1) {
      const start = performance.now();
      const page = service.readPage(subscription.id, { pageSize: 10 });
      readTimes.push(performance.now() - start);
      if (i === 0) firstPage = page;
    }

    check('seeded exactly 100,000 irrelevant/undeliverable rows', undeliverable.length + unrelated.length === 100_000);
    check('page returns requested fixed size', firstPage?.returned === 10, firstPage?.returned);
    check(
      'page starts at logical time 1 and stays in selected prefix',
      firstPage?.events.map((e) => e.logicalTime).join(',') === '1,2,3,4,5,6,7,8,9,10',
      firstPage?.events.map((e) => e.logicalTime).join(','),
    );
    check(
      'page contains no unrelated source',
      firstPage?.events.every((e) => e.sourceId === 'selected'),
    );
    check('hasMore is true within 20 readable rows', firstPage?.hasMore === true);

    const readMedian = median(readTimes);
    const readMax = Math.max(...readTimes);
    check(
      'fixed-page work stays fast with 100k backlog (max < 250ms)',
      readMax < 250,
      `median=${readMedian.toFixed(3)}ms max=${readMax.toFixed(3)}ms`,
    );

    const planRows = store.db
      .prepare(
        `EXPLAIN QUERY PLAN
         SELECT * FROM events
         WHERE round_id = 'perf-round'
           AND source_id = 'selected'
           AND ts <= 20
           AND (ts > 0 OR (ts = 0 AND id > 0))
         ORDER BY ts ASC, id ASC
         LIMIT 11`,
      )
      .all() as unknown as Array<{ detail: string }>;
    const plan = planRows.map((row) => row.detail).join(' | ');
    check('read uses (round, source, ts, sequence) index', /idx_events_source_cursor/.test(plan), plan);
    check('read has no full events-table scan', !/SCAN events\b/.test(plan), plan);

    const watermarkPlanRows = store.db
      .prepare(
        `EXPLAIN QUERY PLAN
         UPDATE sources SET watermark = 999
         WHERE round_id = 'perf-round' AND source_id = 'selected'`,
      )
      .all() as unknown as Array<{ detail: string }>;
    const watermarkPlan = watermarkPlanRows.map((row) => row.detail).join(' | ');
    check(
      'watermark update locates one source by primary key',
      /PRIMARY KEY|sqlite_autoindex_sources_1/.test(watermarkPlan),
      watermarkPlan,
    );

    const watermarkTimes: number[] = [];
    for (let time = 21; time <= 40; time += 1) {
      const start = performance.now();
      service.declareWatermark('perf-round', 'selected', { logicalTime: time });
      watermarkTimes.push(performance.now() - start);
    }
    const watermarkMedian = median(watermarkTimes);
    check(
      'watermark/progress declaration is O(selected sources), not backlog scan',
      watermarkMedian < 500,
      `median=${watermarkMedian.toFixed(3)}ms; plan=${watermarkPlan}`,
    );

    const credential = firstPage?.ackCredential;
    check('page supplies an acknowledgement credential', typeof credential === 'string');
    const ackStart = performance.now();
    const ack = service.acknowledge(subscription.id, { credential });
    const ackMs = performance.now() - ackStart;
    check('credential ack advances cumulative prefix', ack.advanced === true);
    const ackPlanRows = store.db
      .prepare(
        `EXPLAIN QUERY PLAN
         UPDATE subscriptions SET ack_ts = 1, ack_id = 1
         WHERE id = 'perf-sub'
           AND (ack_ts IS NULL OR 1 > ack_ts OR (1 = ack_ts AND 1 > ack_id))`,
      )
      .all() as unknown as Array<{ detail: string }>;
    const ackPlan = ackPlanRows.map((row) => row.detail).join(' | ');
    check(
      'ack/progress update locates one subscription by primary key',
      /PRIMARY KEY|sqlite_autoindex_subscriptions_1/.test(ackPlan),
      ackPlan,
    );
    check(
      'ack/progress update stays fast with 100k backlog (< 500ms)',
      ackMs < 500,
      `${ackMs.toFixed(3)}ms; plan=${ackPlan}`,
    );

    console.log(
      `  ℹ️  bulk seed 100,020 rows in ${seedMs.toFixed(1)}ms; ` +
        `page median ${readMedian.toFixed(3)}ms / max ${readMax.toFixed(3)}ms; ` +
        `watermark median ${watermarkMedian.toFixed(3)}ms; ack ${ackMs.toFixed(3)}ms`,
    );
    console.log(`  ℹ️  query plan: ${plan}`);
    console.log(`  ℹ️  watermark plan: ${watermarkPlan}`);
    console.log(`  ℹ️  ack plan: ${ackPlan}`);

    store.close();
    await rm(dir, { recursive: true, force: true });
    return dir;
  } catch (error) {
    store.close();
    throw Object.assign(error instanceof Error ? error : new Error(String(error)), { perfDir: dir });
  }
}

async function readAllEvents(
  baseUrl: string,
  subscriptionId: string,
  pageSize: number,
): Promise<{ events: any[]; credential: string | null }> {
  const events: any[] = [];
  let pageToken: string | undefined;
  let credential: string | null = null;
  for (let page = 0; page < 100; page += 1) {
    const response = await post(baseUrl, `/v1/subscriptions/${subscriptionId}/read`, {
      pageSize,
      ...(pageToken ? { pageToken } : {}),
    });
    if (response.status !== 200) {
      throw new Error(`readAll failed: ${response.status} ${JSON.stringify(response.body)}`);
    }
    events.push(...(response.body.events as any[]));
    if (response.body.ackCredential) credential = response.body.ackCredential;
    if (!response.body.hasMore) return { events, credential };
    pageToken = response.body.nextPageToken;
  }
  throw new Error('readAll exceeded 100 pages');
}

function isOrdered(events: any[]): boolean {
  return events.every((event, index) => {
    if (index === 0) return true;
    const previous = events[index - 1]!;
    return (
      previous.logicalTime < event.logicalTime ||
      (previous.logicalTime === event.logicalTime && previous.sequence < event.sequence)
    );
  });
}

async function verifyConflictAndHorizon(baseUrl: string): Promise<void> {
  section('2/3  API semantics, conflicts, ordering and independent subscriptions');

  let response = await post(baseUrl, '/v1/rounds', {
    roundId: 'conflict-round',
    sources: [{ sourceId: 'a', name: 'A' }],
  });
  check('round and sources can be registered before start', response.status === 201, response.status);

  response = await post(baseUrl, '/v1/rounds/conflict-round/start', {});
  check('round starts', response.status === 200, response.body);

  response = await post(baseUrl, '/v1/rounds/conflict-round/events', {
    sourceId: 'a',
    logicalTime: 1,
    payload: { value: 'early' },
  });
  check('event before watermark is accepted', response.status === 201, response.body);

  response = await post(baseUrl, '/v1/rounds/conflict-round/sources/a/watermark', {
    logicalTime: 5,
  });
  check('watermark 5 is effective', response.status === 200 && response.body.source.watermark === 5);

  response = await post(baseUrl, '/v1/rounds/conflict-round/events', {
    sourceId: 'a',
    logicalTime: 5,
  });
  check(
    'publish at declared-through time is rejected',
    response.status === 409 && response.body?.error?.code === 'PUBLISH_CONFLICTS_WITH_WATERMARK',
    response.body,
  );

  response = await post(baseUrl, '/v1/rounds/conflict-round/events', {
    sourceId: 'a',
    logicalTime: 4,
  });
  check(
    'late publish below watermark is rejected',
    response.status === 409 && response.body?.error?.code === 'PUBLISH_CONFLICTS_WITH_WATERMARK',
  );

  response = await post(baseUrl, '/v1/rounds/conflict-round/sources/a/watermark', {
    logicalTime: 4,
  });
  check(
    'regressive watermark is rejected',
    response.status === 409 && response.body?.error?.code === 'WATERMARK_REGRESSION',
  );

  response = await post(baseUrl, '/v1/rounds/conflict-round/sources/a/end', {});
  check('source can end', response.status === 200 && response.body.source.ended === true);

  response = await post(baseUrl, '/v1/rounds/conflict-round/events', {
    sourceId: 'a',
    logicalTime: 100,
  });
  check(
    'publish after source end is rejected',
    response.status === 409 && response.body?.error?.code === 'SOURCE_ENDED',
  );

  response = await post(baseUrl, '/v1/rounds/conflict-round/sources/a/round-end', {});
  check(
    'a registered source can announce end of the whole round',
    response.status === 200 &&
      response.body.round.status === 'ended' &&
      response.body.round.endedBy === 'a',
    response.body,
  );

  response = await post(baseUrl, '/v1/rounds/conflict-round/events', {
    sourceId: 'a',
    logicalTime: 101,
  });
  check(
    'publish after round end is rejected',
    response.status === 409 && response.body?.error?.code === 'ROUND_ENDED',
  );

  // Horizon / ended-source behavior.
  await post(baseUrl, '/v1/rounds', { roundId: 'horizon-round' });
  await post(baseUrl, '/v1/rounds/horizon-round/sources', { sourceId: 'a' });
  await post(baseUrl, '/v1/rounds/horizon-round/sources', { sourceId: 'b' });
  await post(baseUrl, '/v1/rounds/horizon-round/start', {});
  await Promise.all([
    post(baseUrl, '/v1/rounds/horizon-round/events', { sourceId: 'a', logicalTime: 1 }),
    post(baseUrl, '/v1/rounds/horizon-round/events', { sourceId: 'b', logicalTime: 100 }),
  ]);
  await post(baseUrl, '/v1/rounds/horizon-round/subscriptions', {
    subscriptionId: 'hz-sub',
    sourceIds: ['a', 'b'],
  });

  response = await post(baseUrl, '/v1/subscriptions/hz-sub/read', { pageSize: 10 });
  check(
    'missing watermark on an active selected source blocks prefix',
    response.status === 200 &&
      response.body.horizon.kind === 'blocked' &&
      response.body.returned === 0,
    response.body,
  );

  await post(baseUrl, '/v1/rounds/horizon-round/sources/a/watermark', { logicalTime: 1 });
  await post(baseUrl, '/v1/rounds/horizon-round/sources/b/watermark', { logicalTime: 1 });
  response = await post(baseUrl, '/v1/subscriptions/hz-sub/read', { pageSize: 10 });
  check(
    'bounded common prefix delivers only a@1',
    response.body.events.map((e: any) => `${e.sourceId}@${e.logicalTime}`).join(',') === 'a@1',
    response.body.events,
  );

  await post(baseUrl, '/v1/rounds/horizon-round/sources/b/end', {});
  await post(baseUrl, '/v1/rounds/horizon-round/sources/a/watermark', { logicalTime: 100 });
  response = await post(baseUrl, '/v1/subscriptions/hz-sub/read', { pageSize: 10 });
  check(
    'ended source does not restrict prefix',
    response.body.events.map((e: any) => `${e.sourceId}@${e.logicalTime}`).join(',') ===
      'a@1,b@100',
    response.body.events,
  );

  // Ordering and independent pagination.
  await post(baseUrl, '/v1/rounds', { roundId: 'order-round' });
  await post(baseUrl, '/v1/rounds/order-round/sources', { sources: [{ sourceId: 'a' }, { sourceId: 'b' }, { sourceId: 'c' }] });
  await post(baseUrl, '/v1/rounds/order-round/start', {});

  const writes: Array<[string, number]> = [
    ['b', 2],
    ['a', 3],
    ['c', 1],
    ['a', 1],
    ['b', 1],
    ['c', 3],
    ['a', 2],
    ['b', 3],
    ['c', 2],
    ['a', 2],
    ['b', 2],
  ];
  const writeResults = await Promise.all(
    writes.map(([sourceId, logicalTime]) =>
      post(baseUrl, '/v1/rounds/order-round/events', { sourceId, logicalTime }),
    ),
  );
  check('concurrent/out-of-order publishes all succeed', writeResults.every((r) => r.status === 201));

  for (const sourceId of ['a', 'b', 'c']) {
    await post(baseUrl, `/v1/rounds/order-round/sources/${sourceId}/watermark`, {
      logicalTime: 3,
    });
  }

  await post(baseUrl, '/v1/rounds/order-round/subscriptions', {
    subscriptionId: 'order-all-small',
    sourceIds: ['a', 'b', 'c'],
  });
  await post(baseUrl, '/v1/rounds/order-round/subscriptions', {
    subscriptionId: 'order-all-large',
    sourceIds: ['a', 'b', 'c'],
  });
  await post(baseUrl, '/v1/rounds/order-round/subscriptions', {
    subscriptionId: 'order-ab',
    sourceIds: ['a', 'b'],
  });
  await post(baseUrl, '/v1/rounds/order-round/subscriptions', {
    subscriptionId: 'order-ac',
    sourceIds: ['a', 'c'],
  });

  const small = await readAllEvents(baseUrl, 'order-all-small', 2);
  const large = await readAllEvents(baseUrl, 'order-all-large', 4);
  const ab = await readAllEvents(baseUrl, 'order-ab', 3);
  const ac = await readAllEvents(baseUrl, 'order-ac', 3);

  check('all events are delivered in logical-time order', isOrdered(small.events));
  check(
    'different page sizes see identical total order',
    JSON.stringify(small.events.map((e) => e.sequence)) ===
      JSON.stringify(large.events.map((e) => e.sequence)),
  );

  const smallAb = small.events.filter((e) => e.sourceId === 'a' || e.sourceId === 'b');
  check(
    'source-subset subscription AB preserves global order',
    JSON.stringify(smallAb.map((e) => e.sequence)) ===
      JSON.stringify(ab.events.map((e) => e.sequence)),
  );
  const smallAc = small.events.filter((e) => e.sourceId === 'a' || e.sourceId === 'c');
  check(
    'source-subset subscription AC preserves global order',
    JSON.stringify(smallAc.map((e) => e.sequence)) ===
      JSON.stringify(ac.events.map((e) => e.sequence)),
  );

  const ackAll = await post(baseUrl, '/v1/subscriptions/order-all-small/ack', {
    credential: small.credential,
  });
  check('final page credential cumulatively acks whole prefix', ackAll.status === 200);
  response = await post(baseUrl, '/v1/subscriptions/order-all-small/read', { pageSize: 2 });
  check('acked subscription has no redelivered prefix', response.body.returned === 0);
  response = await post(baseUrl, '/v1/subscriptions/order-all-large/read', { pageSize: 2 });
  check(
    'another subscription independently retains its own start/cursor',
    response.body.returned === 2 && response.body.events[0]?.sequence === large.events[0]?.sequence,
  );

  // Offline/backlog behavior is simply publish-before-read after subscription creation.
  await post(baseUrl, '/v1/rounds', { roundId: 'offline-round' });
  await post(baseUrl, '/v1/rounds/offline-round/sources', { sourceId: 'o' });
  await post(baseUrl, '/v1/rounds/offline-round/start', {});
  await post(baseUrl, '/v1/rounds/offline-round/subscriptions', {
    subscriptionId: 'offline-sub',
    sourceIds: ['o'],
  });
  await Promise.all([1, 2, 3].map((t) => post(baseUrl, '/v1/rounds/offline-round/events', { sourceId: 'o', logicalTime: t })));
  await post(baseUrl, '/v1/rounds/offline-round/sources/o/watermark', { logicalTime: 3 });
  response = await post(baseUrl, '/v1/subscriptions/offline-sub/read', { pageSize: 10 });
  check('publishing continues while subscriber has not read; backlog is retained', response.body.returned === 3);
}

type DurabilityHandles = {
  dataDir: string;
  server: ServerHandle;
  unusedCredential: string;
};

async function prepareDurability(dataDir: string): Promise<DurabilityHandles> {
  const server = await startServer(dataDir);
  const baseUrl = server.baseUrl;

  await post(baseUrl, '/v1/rounds', { roundId: 'durability-round' });
  await post(baseUrl, '/v1/rounds/durability-round/sources', { sources: [{ sourceId: 'x' }, { sourceId: 'y' }] });
  await post(baseUrl, '/v1/rounds/durability-round/start', {});
  await post(baseUrl, '/v1/rounds/durability-round/subscriptions', {
    subscriptionId: 'dur-controller',
    name: 'controller',
    sourceIds: ['x', 'y'],
  });
  await post(baseUrl, '/v1/rounds/durability-round/subscriptions', {
    subscriptionId: 'dur-recorder',
    name: 'recorder',
    sourceIds: ['x'],
  });

  const writes: Array<[string, number]> = [
    ['x', 1],
    ['y', 2],
    ['x', 3],
    ['y', 4],
    ['x', 5],
  ];
  for (const [sourceId, logicalTime] of writes) {
    const result = await post(baseUrl, '/v1/rounds/durability-round/events', { sourceId, logicalTime });
    if (result.status !== 201) throw new Error(`durability publish failed: ${JSON.stringify(result.body)}`);
  }
  await post(baseUrl, '/v1/rounds/durability-round/sources/x/watermark', { logicalTime: 5 });
  await post(baseUrl, '/v1/rounds/durability-round/sources/y/watermark', { logicalTime: 5 });

  let response = await post(baseUrl, '/v1/subscriptions/dur-controller/read', { pageSize: 2 });
  check(
    'durability first page is times 1,2',
    response.body.events.map((e: any) => e.logicalTime).join(',') === '1,2',
  );
  const firstCredential = response.body.ackCredential as string;
  const ack = await post(baseUrl, '/v1/subscriptions/dur-controller/ack', {
    credential: firstCredential,
  });
  check('first prefix is acknowledged before kill', ack.status === 200 && ack.body.advanced === true);

  response = await post(baseUrl, '/v1/subscriptions/dur-controller/read', { pageSize: 2 });
  check(
    'unacked second page is times 3,4 before kill',
    response.body.events.map((e: any) => e.logicalTime).join(',') === '3,4',
  );
  const unusedCredential = response.body.ackCredential as string;
  check('server returns a durable-format credential', typeof unusedCredential === 'string' && unusedCredential.includes('.'));

  const wrong = await post(baseUrl, '/v1/subscriptions/dur-recorder/ack', {
    credential: unusedCredential,
  });
  check(
    'credential cannot acknowledge another subscription',
    wrong.status === 403 && wrong.body?.error?.code === 'CREDENTIAL_SUBSCRIPTION_MISMATCH',
    wrong.body,
  );

  const sixth = await post(baseUrl, '/v1/rounds/durability-round/events', {
    sourceId: 'x',
    logicalTime: 6,
  });
  check('sixth event published before kill', sixth.status === 201);
  await post(baseUrl, '/v1/rounds/durability-round/sources/x/watermark', { logicalTime: 6 });
  await post(baseUrl, '/v1/rounds/durability-round/sources/y/watermark', { logicalTime: 6 });

  await killHard(server);
  return { dataDir, server, unusedCredential };
}

async function verifyRestart(dataDir: string, unusedCredential: string): Promise<ServerHandle> {
  section('3/3  SIGKILL recovery, credentials and redelivery');
  const server = await startServer(dataDir);
  const baseUrl = server.baseUrl;

  let response = await get(baseUrl, '/health');
  check('service restarts and answers health check', response.status === 200);

  response = await get(baseUrl, '/v1/rounds/durability-round');
  const x = response.body?.sources?.find((s: any) => s.sourceId === 'x');
  check(
    'watermark/progress declaration survives SIGKILL',
    x?.watermark === 6,
    x,
  );

  response = await post(baseUrl, '/v1/rounds/durability-round/events', {
    sourceId: 'x',
    logicalTime: 6,
  });
  check(
    'restarted service still rejects writes conflicting with persisted declaration',
    response.status === 409 && response.body?.error?.code === 'PUBLISH_CONFLICTS_WITH_WATERMARK',
  );

  response = await post(baseUrl, '/v1/subscriptions/dur-controller/read', { pageSize: 2 });
  check(
    'read resumes after persisted ack and redelivers unacked 3,4',
    response.body.events.map((e: any) => e.logicalTime).join(',') === '3,4',
    response.body,
  );

  const ack = await post(baseUrl, '/v1/subscriptions/dur-controller/ack', {
    credential: unusedCredential,
  });
  check(
    'credential received before SIGKILL remains usable after restart',
    ack.status === 200 &&
      ack.body.advanced === true &&
      ack.body.acknowledgedThrough.logicalTime === 4,
    ack.body,
  );

  const replayAck = await post(baseUrl, '/v1/subscriptions/dur-controller/ack', {
    credential: unusedCredential,
  });
  check('replaying same valid credential is idempotent', replayAck.status === 200 && replayAck.body.advanced === false);

  response = await post(baseUrl, '/v1/subscriptions/dur-controller/read', { pageSize: 2 });
  check(
    'after old credential ack, read continues at 5,6 including killed-round publish',
    response.body.events.map((e: any) => e.logicalTime).join(',') === '5,6',
    response.body,
  );
  check('persisted horizon remains bounded at 6', response.body.horizon?.logicalTime === 6);

  return server;
}

async function main(): Promise<void> {
  const started = performance.now();
  let e2eDir: string | null = null;
  let server: ServerHandle | null = null;

  try {
    await verifyPerformance();

    e2eDir = await mkdtemp(path.join(tmpdir(), 'hil-e2e-'));
    const prepared = await prepareDurability(e2eDir);
    // prepareDurability kills its own server before returning.
    server = await verifyRestart(e2eDir, prepared.unusedCredential);
    await verifyConflictAndHorizon(server.baseUrl);

    if (failures.length > 0) {
      throw new Error(`${failures.length} verification checks failed`);
    }

    await stopSoft(server);
    server = null;
    await rm(e2eDir, { recursive: true, force: true });
    e2eDir = null;

    const elapsed = ((performance.now() - started) / 1000).toFixed(2);
    console.log(`\n✅ RESULT: ${passed} checks passed in ${elapsed}s.`);
    console.log('The middleware API, conflict rules, ordering, durability and 100k-row bounded reads were verified.');
  } catch (error) {
    if (server) {
      console.error('\nServer logs retained for diagnosis:');
      console.error(server.logs().stdout);
      console.error(server.logs().stderr);
      await killHard(server).catch(() => undefined);
    }
    console.error('\n❌ VERIFY FAILED');
    if (error instanceof Error) console.error(error.stack ?? error.message);
    if (e2eDir) console.error(`Temporary E2E database retained at: ${e2eDir}`);
    process.exitCode = 1;
  }
}

await main();
