import { createHash } from 'node:crypto';
import {
  Store,
  newId,
  type EventRecord,
  type SourceRecord,
  type SubscriptionRecord,
} from './store.js';
import { HttpError, badRequest, conflict } from './errors.js';
import { signCursorToken, verifyCursorToken, type Cursor } from './tokens.js';

export const DEFAULT_PAGE_SIZE = 100;
export const MAX_PAGE_SIZE = 1_000;
const UNBOUNDED_TIME = Number.MAX_SAFE_INTEGER;

export type Horizon =
  | { kind: 'blocked'; missingWatermarkSources: string[] }
  | { kind: 'bounded'; logicalTime: number }
  | { kind: 'unbounded' };

export interface EventDto {
  sequence: number;
  sourceId: string;
  logicalTime: number;
  payload: unknown;
  publishedAt: number;
  idempotencyKey: string | null;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function requireObject(value: unknown, field = 'body'): Record<string, unknown> {
  if (!isPlainObject(value)) badRequest('INVALID_BODY', `${field} must be a JSON object.`);
  return value;
}

export function requireString(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    badRequest('INVALID_FIELD', `${field} must be a non-empty string.`, { field });
  }
  return value.trim();
}

export function optionalString(value: unknown, field: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  return requireString(value, field);
}

export function requireLogicalTime(value: unknown, field = 'logicalTime'): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    badRequest('INVALID_LOGICAL_TIME', `${field} must be a non-negative safe integer.`, { field });
  }
  return value;
}

export function normalizePageSize(value: unknown): number {
  if (value === undefined || value === null) return DEFAULT_PAGE_SIZE;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    badRequest('INVALID_PAGE_SIZE', `pageSize must be an integer from 1 to ${MAX_PAGE_SIZE}.`);
  }
  return Math.min(value, MAX_PAGE_SIZE);
}

function stableHash(value: unknown): string {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

function eventDto(event: EventRecord): EventDto {
  return {
    sequence: event.sequence,
    sourceId: event.sourceId,
    logicalTime: event.logicalTime,
    payload: event.payload,
    publishedAt: event.createdAt,
    idempotencyKey: event.idempotencyKey,
  };
}

function isAfter(a: Cursor, b: Cursor | null): boolean {
  if (!b) return true;
  return (
    a.logicalTime > b.logicalTime ||
    (a.logicalTime === b.logicalTime && a.sequence > b.sequence)
  );
}

export class MiddlewareService {
  constructor(public readonly store: Store) {}

  get secret(): string {
    return this.store.secret;
  }

  createRound(input: {
    roundId?: string;
    sources?: unknown;
    autoStart?: boolean;
  }): ReturnType<Store['createRound']> {
    const roundId = optionalString(input.roundId, 'roundId') ?? newId('round');
    const sourceInputs = this.normalizeSourceInputs(input.sources);

    return this.store.transaction(() => {
      if (this.store.getRound(roundId)) {
        conflict('ROUND_EXISTS', `Round '${roundId}' already exists.`);
      }
      const round = this.store.createRound(roundId);
      const seen = new Set<string>();
      for (const source of sourceInputs) {
        if (seen.has(source.sourceId)) {
          badRequest('DUPLICATE_SOURCE', `Source '${source.sourceId}' appears more than once.`);
        }
        seen.add(source.sourceId);
        this.store.addSource(round.id, source.sourceId, source.name);
      }
      if (input.autoStart === true) {
        if (sourceInputs.length === 0) {
          badRequest('NO_SOURCES', 'Cannot start a round without at least one source.');
        }
        return this.store.startRound(round.id);
      }
      return round;
    });
  }

  private normalizeSourceInputs(value: unknown): Array<{ sourceId: string; name: string }> {
    if (value === undefined || value === null) return [];
    if (!Array.isArray(value)) {
      badRequest('INVALID_SOURCES', 'sources must be an array of source registrations.');
    }
    return value.map((item, index) => {
      const obj = requireObject(item, `sources[${index}]`);
      const sourceId = requireString(obj.sourceId ?? obj.id, `sources[${index}].sourceId`);
      const name = optionalString(obj.name, `sources[${index}].name`) ?? sourceId;
      return { sourceId, name };
    });
  }

  registerSources(roundId: string, body: unknown): SourceRecord[] {
    const obj = requireObject(body);
    const inputs = this.normalizeSourceInputs(obj.sources ?? [obj]);
    if (inputs.length === 0) badRequest('NO_SOURCES', 'At least one source is required.');

    return this.store.transaction(() => {
      const round = this.store.requireRound(roundId);
      if (round.status !== 'configured') {
        conflict(
          'REGISTRATION_CLOSED',
          `Sources must be registered before starting round '${roundId}'.`,
          { status: round.status },
        );
      }
      const created: SourceRecord[] = [];
      for (const input of inputs) {
        if (this.store.getSource(roundId, input.sourceId)) {
          conflict('SOURCE_EXISTS', `Source '${input.sourceId}' is already registered.`);
        }
        created.push(this.store.addSource(roundId, input.sourceId, input.name));
      }
      return created;
    });
  }

  startRound(roundId: string): ReturnType<Store['requireRound']> {
    return this.store.transaction(() => {
      const round = this.store.requireRound(roundId);
      if (round.status === 'running') return round;
      if (round.status === 'ended') conflict('ROUND_ENDED', `Round '${roundId}' has ended.`);
      if (this.store.listSources(roundId).length === 0) {
        badRequest('NO_SOURCES', 'Register at least one source before starting the round.');
      }
      return this.store.startRound(roundId);
    });
  }

  endRound(roundId: string, announcedBySourceId?: string): ReturnType<Store['requireRound']> {
    return this.store.transaction(() => {
      const round = this.store.requireRound(roundId);
      if (announcedBySourceId) this.store.requireSource(roundId, announcedBySourceId);
      if (round.status === 'ended') return round;
      if (round.status !== 'running') {
        conflict('ROUND_NOT_STARTED', `Round '${roundId}' is not running.`);
      }
      return this.store.endRound(roundId, Date.now(), announcedBySourceId ?? null);
    });
  }

  announceRoundEnd(roundId: string, sourceId: string): ReturnType<MiddlewareService['endRound']> {
    return this.endRound(roundId, sourceId);
  }

  publishEvent(
    roundId: string,
    body: unknown,
  ): { event: EventDto; idempotentReplay: boolean } {
    const obj = requireObject(body);
    const sourceId = requireString(obj.sourceId, 'sourceId');
    const logicalTime = requireLogicalTime(obj.logicalTime ?? obj.time ?? obj.ts);
    const payload = obj.payload ?? null;
    const idempotencyKey = optionalString(obj.idempotencyKey ?? obj.eventId, 'idempotencyKey');
    const requestHash = stableHash({ logicalTime, payload });

    return this.store.transaction(() => {
      const round = this.store.requireRound(roundId);
      if (round.status === 'configured') {
        conflict('ROUND_NOT_STARTED', `Round '${roundId}' has not been started.`);
      }
      if (round.status === 'ended') {
        conflict('ROUND_ENDED', `Round '${roundId}' has ended; no further events are accepted.`);
      }

      const source = this.store.requireSource(roundId, sourceId);
      if (source.ended) {
        conflict(
          'SOURCE_ENDED',
          `Source '${sourceId}' has announced the end of its stream/round.`,
        );
      }
      if (source.watermark !== null && logicalTime <= source.watermark) {
        conflict(
          'PUBLISH_CONFLICTS_WITH_WATERMARK',
          `Event at logicalTime ${logicalTime} is at or below the effective watermark ${source.watermark} for source '${sourceId}'.`,
          { sourceId, logicalTime, watermark: source.watermark },
        );
      }

      if (idempotencyKey) {
        const existing = this.store.findIdempotentEvent(roundId, sourceId, idempotencyKey);
        if (existing) {
          const existingHash = this.store.db
            .prepare(`SELECT request_hash FROM events WHERE id = ?`)
            .get(existing.sequence) as { request_hash: string | null } | undefined;
          if (existingHash?.request_hash && existingHash.request_hash !== requestHash) {
            conflict(
              'IDEMPOTENCY_KEY_CONFLICT',
              'idempotencyKey was already used with a different logicalTime or payload.',
            );
          }
          return { event: eventDto(existing), idempotentReplay: true };
        }
      }

      const event = this.store.insertEvent({
        roundId,
        sourceId,
        logicalTime,
        payload,
        idempotencyKey: idempotencyKey ?? null,
        requestHash,
      });
      return { event: eventDto(event), idempotentReplay: false };
    });
  }

  declareWatermark(roundId: string, sourceId: string, body: unknown): SourceRecord {
    const obj = requireObject(body);
    const logicalTime = requireLogicalTime(obj.logicalTime ?? obj.through ?? obj.watermark);

    return this.store.transaction(() => {
      const round = this.store.requireRound(roundId);
      if (round.status !== 'running') {
        conflict(
          round.status === 'ended' ? 'ROUND_ENDED' : 'ROUND_NOT_STARTED',
          `Watermark can only be declared while round '${roundId}' is running.`,
        );
      }
      const source = this.store.requireSource(roundId, sourceId);
      if (source.ended) {
        conflict('SOURCE_ENDED', `Source '${sourceId}' has ended; its prefix is already unbounded.`);
      }
      if (source.watermark !== null && logicalTime < source.watermark) {
        conflict(
          'WATERMARK_REGRESSION',
          `Cannot lower effective watermark from ${source.watermark} to ${logicalTime}.`,
          { currentWatermark: source.watermark, attemptedWatermark: logicalTime },
        );
      }
      if (source.watermark === logicalTime) return source;
      return this.store.updateWatermark(roundId, sourceId, logicalTime);
    });
  }

  endSource(roundId: string, sourceId: string): SourceRecord {
    return this.store.transaction(() => {
      const round = this.store.requireRound(roundId);
      const source = this.store.requireSource(roundId, sourceId);
      if (source.ended) return source;
      if (round.status !== 'running') {
        conflict('ROUND_NOT_STARTED', `Round '${roundId}' is not running.`);
      }
      return this.store.endSource(roundId, sourceId);
    });
  }

  createSubscription(roundId: string, body: unknown): SubscriptionRecord {
    const obj = requireObject(body);
    const round = this.store.requireRound(roundId);
    const id = optionalString(obj.subscriptionId ?? obj.id, 'subscriptionId') ?? newId('sub');
    const name = optionalString(obj.name, 'name') ?? id;

    if (!Array.isArray(obj.sourceIds) && !Array.isArray(obj.sources)) {
      badRequest('INVALID_SOURCE_SELECTION', 'sourceIds must be a non-empty array.');
    }
    const rawSourceIds = (obj.sourceIds ?? obj.sources) as unknown;
    if (!Array.isArray(rawSourceIds) || rawSourceIds.length === 0) {
      badRequest('INVALID_SOURCE_SELECTION', 'Select at least one source.');
    }

    const sourceIds = Array.from(
      new Set(rawSourceIds.map((value, i) => requireString(value, `sourceIds[${i}]`))),
    );

    return this.store.transaction(() => {
      if (this.store.getSubscription(id)) {
        conflict('SUBSCRIPTION_EXISTS', `Subscription '${id}' already exists.`);
      }
      for (const sourceId of sourceIds) {
        this.store.requireSource(roundId, sourceId);
      }
      return this.store.createSubscription({ id, roundId: round.id, name, sourceIds });
    });
  }

  horizonFor(subscription: SubscriptionRecord): Horizon {
    const round = this.store.requireRound(subscription.roundId);
    if (round.status === 'ended') return { kind: 'unbounded' };

    const missingWatermarkSources: string[] = [];
    let safeTime: number | null = null;

    for (const sourceId of subscription.sourceIds) {
      const source = this.store.requireSource(subscription.roundId, sourceId);
      if (source.ended) continue;
      if (source.watermark === null) {
        missingWatermarkSources.push(sourceId);
      } else {
        safeTime = safeTime === null ? source.watermark : Math.min(safeTime, source.watermark);
      }
    }

    if (missingWatermarkSources.length > 0) {
      return { kind: 'blocked', missingWatermarkSources };
    }
    if (safeTime === null) return { kind: 'unbounded' };
    return { kind: 'bounded', logicalTime: safeTime };
  }

  readPage(
    subscriptionId: string,
    body: unknown = {},
  ): {
    subscriptionId: string;
    roundId: string;
    events: EventDto[];
    pageSize: number;
    returned: number;
    hasMore: boolean;
    horizon: Horizon;
    nextPageToken: string | null;
    ackCredential: string | null;
    acknowledgedThrough: Cursor | null;
  } {
    const obj = isPlainObject(body) ? body : {};
    const subscription = this.store.requireSubscription(subscriptionId);
    const pageSize = normalizePageSize(obj.pageSize ?? obj.limit);

    let after: Cursor | null =
      subscription.ackSequence !== null && subscription.ackLogicalTime !== null
        ? { logicalTime: subscription.ackLogicalTime, sequence: subscription.ackSequence }
        : null;

    if (obj.pageToken !== undefined && obj.pageToken !== null) {
      after = verifyCursorToken(this.secret, obj.pageToken, 'page', subscriptionId);
    } else if (obj.cursor !== undefined && obj.cursor !== null) {
      // Convenience for callers using the response cursor token under another name.
      after = verifyCursorToken(this.secret, obj.cursor, 'page', subscriptionId);
    }

    const horizon = this.horizonFor(subscription);
    if (horizon.kind === 'blocked') {
      return {
        subscriptionId,
        roundId: subscription.roundId,
        events: [],
        pageSize,
        returned: 0,
        hasMore: false,
        horizon,
        nextPageToken: null,
        ackCredential: null,
        acknowledgedThrough: after,
      };
    }

    const upperTime = horizon.kind === 'bounded' ? horizon.logicalTime : UNBOUNDED_TIME;

    // One index seek + at most pageSize+1 rows per selected source. The extra
    // row determines hasMore without a count/scan over the full backlog.
    const candidates = subscription.sourceIds.flatMap((sourceId) =>
      this.store.fetchSourceEvents({
        roundId: subscription.roundId,
        sourceId,
        upperTime,
        after,
        limit: pageSize + 1,
      }),
    );

    candidates.sort((a, b) => a.logicalTime - b.logicalTime || a.sequence - b.sequence);
    const page = candidates.slice(0, pageSize);
    const hasMore = candidates.length > pageSize;
    const last = page[page.length - 1] ?? null;
    const lastCursor: Cursor | null = last
      ? { logicalTime: last.logicalTime, sequence: last.sequence }
      : null;

    return {
      subscriptionId,
      roundId: subscription.roundId,
      events: page.map(eventDto),
      pageSize,
      returned: page.length,
      hasMore,
      horizon,
      nextPageToken: lastCursor
        ? signCursorToken(this.secret, 'page', subscriptionId, lastCursor)
        : null,
      ackCredential: lastCursor
        ? signCursorToken(this.secret, 'ack', subscriptionId, lastCursor)
        : null,
      acknowledgedThrough:
        subscription.ackLogicalTime !== null && subscription.ackSequence !== null
          ? {
              logicalTime: subscription.ackLogicalTime,
              sequence: subscription.ackSequence,
            }
          : null,
    };
  }

  acknowledge(
    subscriptionId: string,
    body: unknown,
  ): { ok: true; advanced: boolean; acknowledgedThrough: Cursor } {
    const obj = requireObject(body);
    const subscription = this.store.requireSubscription(subscriptionId);
    const credential = obj.credential ?? obj.ackCredential;
    const cursor = verifyCursorToken(this.secret, credential, 'ack', subscriptionId);

    const before: Cursor | null =
      subscription.ackLogicalTime !== null && subscription.ackSequence !== null
        ? {
            logicalTime: subscription.ackLogicalTime,
            sequence: subscription.ackSequence,
          }
        : null;
    const advanced = isAfter(cursor, before);

    this.store.transaction(() => {
      // Re-read inside the transaction and let the monotonic SQL guard reject
      // regression. Replaying an old valid credential remains a successful no-op.
      this.store.requireSubscription(subscriptionId);
      this.store.updateAck(subscriptionId, cursor);
    });

    const updated = this.store.requireSubscription(subscriptionId);
    if (updated.ackLogicalTime === null || updated.ackSequence === null) {
      throw new HttpError(500, 'ACK_NOT_PERSISTED', 'Acknowledgement was not persisted.');
    }
    return {
      ok: true,
      advanced,
      acknowledgedThrough: {
        logicalTime: updated.ackLogicalTime,
        sequence: updated.ackSequence,
      },
    };
  }
}
