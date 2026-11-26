import { mkdirSync } from 'node:fs';
import { randomBytes, randomUUID } from 'node:crypto';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { HttpError } from './errors.js';

export type RoundStatus = 'configured' | 'running' | 'ended';

export interface RoundRecord {
  id: string;
  status: RoundStatus;
  createdAt: number;
  startedAt: number | null;
  endedAt: number | null;
  endedBy: string | null;
}

export interface SourceRecord {
  roundId: string;
  sourceId: string;
  name: string;
  ordinal: number;
  watermark: number | null;
  ended: boolean;
  createdAt: number;
  endedAt: number | null;
}

export interface EventRecord {
  sequence: number;
  roundId: string;
  sourceId: string;
  logicalTime: number;
  payload: unknown;
  idempotencyKey: string | null;
  createdAt: number;
}

export interface SubscriptionRecord {
  id: string;
  roundId: string;
  name: string;
  sourceIds: string[];
  ackLogicalTime: number | null;
  ackSequence: number | null;
  createdAt: number;
  updatedAt: number;
}

interface RoundRow {
  id: string;
  status: RoundStatus;
  created_at: number;
  started_at: number | null;
  ended_at: number | null;
  ended_by: string | null;
}

interface SourceRow {
  round_id: string;
  source_id: string;
  name: string;
  ordinal: number;
  watermark: number | null;
  ended: number;
  created_at: number;
  ended_at: number | null;
}

interface EventRow {
  id: number;
  round_id: string;
  source_id: string;
  ts: number;
  payload_json: string;
  idempotency_key: string | null;
  created_at: number;
}

interface SubscriptionRow {
  id: string;
  round_id: string;
  name: string;
  ack_ts: number | null;
  ack_id: number | null;
  created_at: number;
  updated_at: number;
}

export function resolveDatabasePath(): string {
  if (process.env.DB_PATH && process.env.DB_PATH !== ':memory:') {
    return path.resolve(process.env.DB_PATH);
  }
  if (process.env.DB_PATH === ':memory:') return ':memory:';
  const dataDir = process.env.DATA_DIR ? path.resolve(process.env.DATA_DIR) : path.resolve('data');
  return path.join(dataDir, 'middleware.sqlite');
}

function mapRound(row: RoundRow): RoundRecord {
  return {
    id: row.id,
    status: row.status,
    createdAt: row.created_at,
    startedAt: row.started_at,
    endedAt: row.ended_at,
    endedBy: row.ended_by,
  };
}

function mapSource(row: SourceRow): SourceRecord {
  return {
    roundId: row.round_id,
    sourceId: row.source_id,
    name: row.name,
    ordinal: row.ordinal,
    watermark: row.watermark,
    ended: row.ended === 1,
    createdAt: row.created_at,
    endedAt: row.ended_at,
  };
}

function mapEvent(row: EventRow): EventRecord {
  return {
    sequence: Number(row.id),
    roundId: row.round_id,
    sourceId: row.source_id,
    logicalTime: Number(row.ts),
    payload: JSON.parse(row.payload_json) as unknown,
    idempotencyKey: row.idempotency_key,
    createdAt: row.created_at,
  };
}

export class Store {
  readonly db: DatabaseSync;
  readonly dbPath: string;
  readonly secret: string;

  constructor(dbPath = resolveDatabasePath()) {
    this.dbPath = dbPath;
    if (dbPath !== ':memory:') {
      mkdirSync(path.dirname(dbPath), { recursive: true });
    }
    this.db = new DatabaseSync(dbPath, { timeout: 5_000 });
    this.db.exec('PRAGMA journal_mode=WAL');
    this.db.exec('PRAGMA synchronous=FULL');
    this.db.exec('PRAGMA foreign_keys=ON');
    this.db.exec('PRAGMA busy_timeout=5000');
    this.migrate();
    this.secret = this.loadOrCreateSecret();
  }

  close(): void {
    this.db.close();
  }

  private migrate(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      ) STRICT;

      CREATE TABLE IF NOT EXISTS rounds (
        id TEXT PRIMARY KEY,
        status TEXT NOT NULL CHECK (status IN ('configured', 'running', 'ended')),
        created_at INTEGER NOT NULL,
        started_at INTEGER,
        ended_at INTEGER,
        ended_by TEXT
      ) STRICT;

      CREATE TABLE IF NOT EXISTS sources (
        round_id TEXT NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
        source_id TEXT NOT NULL,
        name TEXT NOT NULL,
        ordinal INTEGER NOT NULL,
        watermark INTEGER,
        ended INTEGER NOT NULL DEFAULT 0 CHECK (ended IN (0, 1)),
        created_at INTEGER NOT NULL,
        ended_at INTEGER,
        PRIMARY KEY (round_id, source_id)
      ) STRICT;

      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        round_id TEXT NOT NULL,
        source_id TEXT NOT NULL,
        ts INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        idempotency_key TEXT,
        request_hash TEXT,
        created_at INTEGER NOT NULL,
        FOREIGN KEY (round_id, source_id) REFERENCES sources(round_id, source_id)
      );

      CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idempotency
        ON events(round_id, source_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL;

      CREATE INDEX IF NOT EXISTS idx_events_source_cursor
        ON events(round_id, source_id, ts, id);

      CREATE TABLE IF NOT EXISTS subscriptions (
        id TEXT PRIMARY KEY,
        round_id TEXT NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
        name TEXT NOT NULL,
        ack_ts INTEGER,
        ack_id INTEGER,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      ) STRICT;

      CREATE TABLE IF NOT EXISTS subscription_sources (
        subscription_id TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
        round_id TEXT NOT NULL,
        source_id TEXT NOT NULL,
        PRIMARY KEY (subscription_id, source_id),
        FOREIGN KEY (round_id, source_id) REFERENCES sources(round_id, source_id) ON DELETE CASCADE
      ) STRICT;

      CREATE INDEX IF NOT EXISTS idx_subscription_sources_lookup
        ON subscription_sources(subscription_id);
    `);
  }

  private loadOrCreateSecret(): string {
    this.db
      .prepare(
        `INSERT INTO meta(key, value) VALUES ('hmac_secret', ?)
         ON CONFLICT(key) DO NOTHING`,
      )
      .run(randomBytes(32).toString('hex'));
    const row = this.db.prepare(`SELECT value FROM meta WHERE key = 'hmac_secret'`).get() as unknown as
      | { value: string }
      | undefined;
    if (!row) throw new Error('Failed to initialize credential signing secret');
    return row.value;
  }

  transaction<T>(work: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = work();
      this.db.exec('COMMIT');
      return result;
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        // The original error is more useful if rollback also fails.
      }
      throw error;
    }
  }

  createRound(roundId: string = randomUUID(), now = Date.now()): RoundRecord {
    this.db
      .prepare(
        `INSERT INTO rounds(id, status, created_at)
         VALUES (?, 'configured', ?)`,
      )
      .run(roundId, now);
    return this.getRound(roundId)!;
  }

  getRound(roundId: string): RoundRecord | null {
    const row = this.db.prepare(`SELECT * FROM rounds WHERE id = ?`).get(roundId) as unknown as
      | RoundRow
      | undefined;
    return row ? mapRound(row) : null;
  }

  requireRound(roundId: string): RoundRecord {
    const round = this.getRound(roundId);
    if (!round) {
      throw new HttpError(404, 'ROUND_NOT_FOUND', `Round '${roundId}' does not exist.`);
    }
    return round;
  }

  listRounds(): RoundRecord[] {
    const rows = this.db.prepare(`SELECT * FROM rounds ORDER BY created_at DESC, id`).all() as unknown as
      RoundRow[];
    return rows.map(mapRound);
  }

  addSource(roundId: string, sourceId: string, name: string, now = Date.now()): SourceRecord {
    const ordinalRow = this.db
      .prepare(`SELECT COALESCE(MAX(ordinal), 0) + 1 AS next_ordinal FROM sources WHERE round_id = ?`)
      .get(roundId) as unknown as { next_ordinal: number };
    this.db
      .prepare(
        `INSERT INTO sources(round_id, source_id, name, ordinal, created_at)
         VALUES (?, ?, ?, ?, ?)`,
      )
      .run(roundId, sourceId, name, Number(ordinalRow.next_ordinal), now);
    return this.getSource(roundId, sourceId)!;
  }

  getSource(roundId: string, sourceId: string): SourceRecord | null {
    const row = this.db
      .prepare(`SELECT * FROM sources WHERE round_id = ? AND source_id = ?`)
      .get(roundId, sourceId) as unknown as SourceRow | undefined;
    return row ? mapSource(row) : null;
  }

  requireSource(roundId: string, sourceId: string): SourceRecord {
    const source = this.getSource(roundId, sourceId);
    if (!source) {
      throw new HttpError(
        404,
        'SOURCE_NOT_FOUND',
        `Source '${sourceId}' is not registered in round '${roundId}'.`,
      );
    }
    return source;
  }

  listSources(roundId: string): SourceRecord[] {
    const rows = this.db
      .prepare(`SELECT * FROM sources WHERE round_id = ? ORDER BY ordinal, source_id`)
      .all(roundId) as unknown as SourceRow[];
    return rows.map(mapSource);
  }

  startRound(roundId: string, now = Date.now()): RoundRecord {
    this.db
      .prepare(`UPDATE rounds SET status = 'running', started_at = ? WHERE id = ?`)
      .run(now, roundId);
    return this.requireRound(roundId);
  }

  endRound(roundId: string, now = Date.now(), endedBy: string | null = null): RoundRecord {
    this.db
      .prepare(
        `UPDATE rounds
         SET status = 'ended',
             ended_at = COALESCE(ended_at, ?),
             ended_by = COALESCE(ended_by, ?)
         WHERE id = ?`,
      )
      .run(now, endedBy, roundId);
    this.db
      .prepare(
        `UPDATE sources SET ended = 1, ended_at = COALESCE(ended_at, ?)
         WHERE round_id = ? AND ended = 0`,
      )
      .run(now, roundId);
    return this.requireRound(roundId);
  }

  updateWatermark(roundId: string, sourceId: string, logicalTime: number): SourceRecord {
    this.db
      .prepare(`UPDATE sources SET watermark = ? WHERE round_id = ? AND source_id = ?`)
      .run(logicalTime, roundId, sourceId);
    return this.requireSource(roundId, sourceId);
  }

  endSource(roundId: string, sourceId: string, now = Date.now()): SourceRecord {
    this.db
      .prepare(
        `UPDATE sources SET ended = 1, ended_at = COALESCE(ended_at, ?)
         WHERE round_id = ? AND source_id = ?`,
      )
      .run(now, roundId, sourceId);
    return this.requireSource(roundId, sourceId);
  }

  findIdempotentEvent(
    roundId: string,
    sourceId: string,
    idempotencyKey: string,
  ): EventRecord | null {
    const row = this.db
      .prepare(
        `SELECT * FROM events
         WHERE round_id = ? AND source_id = ? AND idempotency_key = ?
         LIMIT 1`,
      )
      .get(roundId, sourceId, idempotencyKey) as unknown as EventRow | undefined;
    return row ? mapEvent(row) : null;
  }

  insertEvent(input: {
    roundId: string;
    sourceId: string;
    logicalTime: number;
    payload: unknown;
    idempotencyKey: string | null;
    requestHash: string | null;
    createdAt?: number;
  }): EventRecord {
    const result = this.db
      .prepare(
        `INSERT INTO events(
           round_id, source_id, ts, payload_json, idempotency_key, request_hash, created_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        input.roundId,
        input.sourceId,
        input.logicalTime,
        JSON.stringify(input.payload ?? null),
        input.idempotencyKey,
        input.requestHash,
        input.createdAt ?? Date.now(),
      );
    const sequence = Number(result.lastInsertRowid);
    const row = this.db.prepare(`SELECT * FROM events WHERE id = ?`).get(sequence) as unknown as EventRow;
    return mapEvent(row);
  }

  bulkInsertEvents(events: Array<Parameters<Store['insertEvent']>[0]>): number {
    return this.transaction(() => {
      const insert = this.db.prepare(
        `INSERT INTO events(
           round_id, source_id, ts, payload_json, idempotency_key, request_hash, created_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      );
      for (const event of events) {
        insert.run(
          event.roundId,
          event.sourceId,
          event.logicalTime,
          JSON.stringify(event.payload ?? null),
          event.idempotencyKey,
          event.requestHash,
          event.createdAt ?? Date.now(),
        );
      }
      return events.length;
    });
  }

  fetchSourceEvents(input: {
    roundId: string;
    sourceId: string;
    upperTime: number;
    after: { logicalTime: number; sequence: number } | null;
    limit: number;
  }): EventRecord[] {
    const rows = input.after
      ? (this.db
          .prepare(
            `SELECT * FROM events
             WHERE round_id = ?
               AND source_id = ?
               AND ts <= ?
               AND (ts > ? OR (ts = ? AND id > ?))
             ORDER BY ts ASC, id ASC
             LIMIT ?`,
          )
          .all(
            input.roundId,
            input.sourceId,
            input.upperTime,
            input.after.logicalTime,
            input.after.logicalTime,
            input.after.sequence,
            input.limit,
          ) as unknown as EventRow[])
      : (this.db
          .prepare(
            `SELECT * FROM events
             WHERE round_id = ?
               AND source_id = ?
               AND ts <= ?
             ORDER BY ts ASC, id ASC
             LIMIT ?`,
          )
          .all(input.roundId, input.sourceId, input.upperTime, input.limit) as unknown as EventRow[]);
    return rows.map(mapEvent);
  }

  createSubscription(input: {
    id: string;
    roundId: string;
    name: string;
    sourceIds: string[];
    now?: number;
  }): SubscriptionRecord {
    const now = input.now ?? Date.now();
    // Callers wrap this multi-table insert in a transaction.
    this.db
      .prepare(
        `INSERT INTO subscriptions(id, round_id, name, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?)`,
      )
      .run(input.id, input.roundId, input.name, now, now);
    const insertSource = this.db.prepare(
      `INSERT INTO subscription_sources(subscription_id, round_id, source_id)
       VALUES (?, ?, ?)`,
    );
    for (const sourceId of input.sourceIds) {
      insertSource.run(input.id, input.roundId, sourceId);
    }
    return this.getSubscription(input.id)!;
  }

  getSubscription(id: string): SubscriptionRecord | null {
    const row = this.db.prepare(`SELECT * FROM subscriptions WHERE id = ?`).get(id) as unknown as
      | SubscriptionRow
      | undefined;
    if (!row) return null;
    const sourceRows = this.db
      .prepare(
        `SELECT source_id FROM subscription_sources
         WHERE subscription_id = ? ORDER BY source_id`,
      )
      .all(id) as unknown as Array<{ source_id: string }>;
    return {
      id: row.id,
      roundId: row.round_id,
      name: row.name,
      sourceIds: sourceRows.map((r) => r.source_id),
      ackLogicalTime: row.ack_ts,
      ackSequence: row.ack_id,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  requireSubscription(id: string): SubscriptionRecord {
    const subscription = this.getSubscription(id);
    if (!subscription) {
      throw new HttpError(404, 'SUBSCRIPTION_NOT_FOUND', `Subscription '${id}' does not exist.`);
    }
    return subscription;
  }

  updateAck(id: string, cursor: { logicalTime: number; sequence: number }, now = Date.now()): void {
    // Prefix order is the delivery key (logicalTime, sequence).
    this.db
      .prepare(
        `UPDATE subscriptions
         SET ack_ts = ?, ack_id = ?, updated_at = ?
         WHERE id = ?
           AND (
             ack_ts IS NULL
             OR ? > ack_ts
             OR (? = ack_ts AND ? > ack_id)
           )`,
      )
      .run(
        cursor.logicalTime,
        cursor.sequence,
        now,
        id,
        cursor.logicalTime,
        cursor.logicalTime,
        cursor.sequence,
      );
  }
}

export function newId(prefix: string): string {
  return `${prefix}_${randomUUID()}`;
}
