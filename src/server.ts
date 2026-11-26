import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { pathToFileURL } from 'node:url';
import { Store } from './store.js';
import { MiddlewareService } from './middleware.js';
import { HttpError } from './errors.js';

function sendJson(response: ServerResponse, status: number, body: unknown): void {
  const json = JSON.stringify(body, null, 2);
  response.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(json),
    'cache-control': 'no-store',
  });
  response.end(json);
}

async function readJsonBody(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    size += buffer.length;
    if (size > 10 * 1024 * 1024) {
      throw new HttpError(413, 'BODY_TOO_LARGE', 'JSON body is larger than 10 MiB.');
    }
    chunks.push(buffer);
  }
  if (chunks.length === 0) return {};
  const text = Buffer.concat(chunks).toString('utf8');
  try {
    return JSON.parse(text) as unknown;
  } catch {
    throw new HttpError(400, 'INVALID_JSON', 'Request body is not valid JSON.');
  }
}

type RouteContext = {
  body: unknown;
  params: Record<string, string>;
};

type RouteHandler = (context: RouteContext) => unknown | Promise<unknown>;

function matchRoute(
  method: string,
  pathname: string,
  pattern: string,
): Record<string, string> | null {
  const expectedParts = pattern.split('/').filter(Boolean);
  const actualParts = pathname.split('/').filter(Boolean);
  if (expectedParts.length !== actualParts.length) return null;
  const params: Record<string, string> = {};
  for (let i = 0; i < expectedParts.length; i += 1) {
    const expected = expectedParts[i]!;
    const actual = decodeURIComponent(actualParts[i]!);
    if (expected.startsWith(':')) params[expected.slice(1)] = actual;
    else if (expected !== actual) return null;
  }
  return params;
}

export function createHttpServer(service: MiddlewareService) {
  const routes: Array<{ method: string; pattern: string; status?: number; handler: RouteHandler }> = [
    {
      method: 'GET',
      pattern: '/health',
      handler: () => ({ ok: true, service: 'hil-message-middleware', time: Date.now() }),
    },
    {
      method: 'GET',
      pattern: '/',
      handler: () => ({
        service: 'hil-message-middleware',
        version: '1.0.0',
        docs: 'README.md',
        endpoints: [
          'POST /v1/rounds',
          'GET  /v1/rounds',
          'GET  /v1/rounds/:roundId',
          'POST /v1/rounds/:roundId/sources',
          'POST /v1/rounds/:roundId/start',
          'POST /v1/rounds/:roundId/end',
          'POST /v1/rounds/:roundId/events',
          'POST /v1/rounds/:roundId/sources/:sourceId/watermark',
          'POST /v1/rounds/:roundId/sources/:sourceId/end',
          'POST /v1/rounds/:roundId/sources/:sourceId/round-end',
          'POST /v1/rounds/:roundId/subscriptions',
          'GET  /v1/subscriptions/:subscriptionId',
          'POST /v1/subscriptions/:subscriptionId/read',
          'POST /v1/subscriptions/:subscriptionId/ack',
        ],
      }),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds',
      status: 201,
      handler: ({ body }) => service.createRound(body as Parameters<MiddlewareService['createRound']>[0]),
    },
    {
      method: 'GET',
      pattern: '/v1/rounds',
      handler: () => ({ rounds: service.store.listRounds() }),
    },
    {
      method: 'GET',
      pattern: '/v1/rounds/:roundId',
      handler: ({ params }) => {
        const round = service.store.requireRound(params.roundId!);
        return { round, sources: service.store.listSources(round.id) };
      },
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/sources',
      status: 201,
      handler: ({ params, body }) => ({
        sources: service.registerSources(params.roundId!, body),
      }),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/start',
      handler: ({ params }) => ({ round: service.startRound(params.roundId!) }),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/end',
      handler: ({ params }) => ({ round: service.endRound(params.roundId!) }),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/events',
      status: 201,
      handler: ({ params, body }) => service.publishEvent(params.roundId!, body),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/sources/:sourceId/watermark',
      handler: ({ params, body }) => ({
        source: service.declareWatermark(params.roundId!, params.sourceId!, body),
      }),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/sources/:sourceId/end',
      handler: ({ params }) => ({
        source: service.endSource(params.roundId!, params.sourceId!),
      }),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/sources/:sourceId/round-end',
      handler: ({ params }) => ({
        round: service.announceRoundEnd(params.roundId!, params.sourceId!),
      }),
    },
    {
      method: 'POST',
      pattern: '/v1/rounds/:roundId/subscriptions',
      status: 201,
      handler: ({ params, body }) => ({
        subscription: service.createSubscription(params.roundId!, body),
      }),
    },
    {
      method: 'GET',
      pattern: '/v1/subscriptions/:subscriptionId',
      handler: ({ params }) => ({
        subscription: service.store.requireSubscription(params.subscriptionId!),
      }),
    },
    {
      method: 'POST',
      pattern: '/v1/subscriptions/:subscriptionId/read',
      handler: ({ params, body }) => service.readPage(params.subscriptionId!, body),
    },
    {
      method: 'POST',
      pattern: '/v1/subscriptions/:subscriptionId/ack',
      handler: ({ params, body }) => service.acknowledge(params.subscriptionId!, body),
    },
  ];

  return createServer(async (request, response) => {
    try {
      const method = request.method ?? 'GET';
      const url = new URL(request.url ?? '/', 'http://localhost');
      const pathname = url.pathname;
      let body: unknown = {};
      if (method !== 'GET' && method !== 'HEAD') body = await readJsonBody(request);

      for (const route of routes) {
        const params = matchRoute(method, pathname, route.pattern);
        if (!params) continue;
        const result = await route.handler({ body, params });
        sendJson(response, route.status ?? 200, result);
        return;
      }

      sendJson(response, 404, {
        ok: false,
        error: { code: 'NOT_FOUND', message: `No route for ${method} ${pathname}.` },
      });
    } catch (error) {
      if (error instanceof HttpError) {
        sendJson(response, error.status, {
          ok: false,
          error: {
            code: error.code,
            message: error.message,
            ...(error.details ? { details: error.details } : {}),
          },
        });
        return;
      }
      const message = error instanceof Error ? error.message : String(error);
      sendJson(response, 500, {
        ok: false,
        error: { code: 'INTERNAL_ERROR', message },
      });
    }
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = Number(process.env.PORT ?? 8787);
  const host = process.env.HOST ?? '127.0.0.1';
  const store = new Store();
  const service = new MiddlewareService(store);
  const server = createHttpServer(service);

  server.listen(port, host, () => {
    const address = server.address();
    const actualPort = typeof address === 'object' && address ? address.port : port;
    // The verify harness waits for this line when PORT=0.
    console.log(`HIL_MIDDLEWARE_READY http://${host}:${actualPort}`);
  });

  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.on(signal, () => {
      server.close(() => {
        store.close();
        process.exit(0);
      });
    });
  }
}
