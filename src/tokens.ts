import { createHmac, timingSafeEqual } from 'node:crypto';
import { HttpError } from './errors.js';

export type Cursor = {
  logicalTime: number;
  sequence: number;
};

type TokenPurpose = 'ack' | 'page';

type TokenPayload = Cursor & {
  v: 1;
  purpose: TokenPurpose;
  subscriptionId: string;
};

function base64UrlJson(value: unknown): string {
  return Buffer.from(JSON.stringify(value), 'utf8').toString('base64url');
}

export function signCursorToken(
  secret: string,
  purpose: TokenPurpose,
  subscriptionId: string,
  cursor: Cursor,
): string {
  const payload: TokenPayload = {
    v: 1,
    purpose,
    subscriptionId,
    logicalTime: cursor.logicalTime,
    sequence: cursor.sequence,
  };
  const body = base64UrlJson(payload);
  const signature = createHmac('sha256', secret).update(body, 'utf8').digest('base64url');
  return `${body}.${signature}`;
}

export function verifyCursorToken(
  secret: string,
  token: unknown,
  expectedPurpose: TokenPurpose,
  expectedSubscriptionId: string,
): Cursor {
  if (typeof token !== 'string' || token.length === 0) {
    throw new HttpError(400, 'INVALID_TOKEN', 'A server-issued cursor token is required.');
  }

  const dot = token.lastIndexOf('.');
  if (dot <= 0 || dot === token.length - 1) {
    throw new HttpError(400, 'INVALID_TOKEN', 'Malformed cursor token.');
  }

  const body = token.slice(0, dot);
  const providedSignature = token.slice(dot + 1);
  const expectedSignature = createHmac('sha256', secret).update(body, 'utf8').digest('base64url');

  const providedBuffer = Buffer.from(providedSignature);
  const expectedBuffer = Buffer.from(expectedSignature);
  if (
    providedBuffer.length !== expectedBuffer.length ||
    !timingSafeEqual(providedBuffer, expectedBuffer)
  ) {
    throw new HttpError(403, 'INVALID_TOKEN_SIGNATURE', 'Cursor token signature is invalid.');
  }

  let payload: TokenPayload;
  try {
    payload = JSON.parse(Buffer.from(body, 'base64url').toString('utf8')) as TokenPayload;
  } catch {
    throw new HttpError(400, 'INVALID_TOKEN', 'Cursor token payload is not valid JSON.');
  }

  if (
    payload.v !== 1 ||
    payload.purpose !== expectedPurpose ||
    !Number.isSafeInteger(payload.logicalTime) ||
    !Number.isSafeInteger(payload.sequence) ||
    payload.sequence < 0
  ) {
    throw new HttpError(400, 'INVALID_TOKEN_CLAIMS', 'Cursor token claims are invalid.');
  }
  if (payload.subscriptionId !== expectedSubscriptionId) {
    throw new HttpError(
      403,
      'CREDENTIAL_SUBSCRIPTION_MISMATCH',
      'This credential belongs to a different subscription.',
    );
  }

  return { logicalTime: payload.logicalTime, sequence: payload.sequence };
}
