export class HttpError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly details?: Record<string, unknown>,
  ) {
    super(message);
    this.name = 'HttpError';
  }
}

export function badRequest(code: string, message: string, details?: Record<string, unknown>): never {
  throw new HttpError(400, code, message, details);
}

export function notFound(code: string, message: string, details?: Record<string, unknown>): never {
  throw new HttpError(404, code, message, details);
}

export function conflict(code: string, message: string, details?: Record<string, unknown>): never {
  throw new HttpError(409, code, message, details);
}
