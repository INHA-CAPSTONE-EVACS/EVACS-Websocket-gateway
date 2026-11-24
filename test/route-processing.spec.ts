import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createConnection, createServer, type Socket as NetSocket } from 'node:net';
import type { Socket } from 'socket.io';
import type { AppConfig } from '../src/config/configuration';
import type { RouteMessage, RouteUpdateEvent } from '../src/contracts/route.contracts';
import { RedisClient, type RedisWithSnapshotCommands } from '../src/messaging/redis.client';
import { RouteMessageSender, ROUTE_UPDATE_EVENT } from '../src/route/route-message.sender';
import { RouteMessageService } from '../src/route/route-message.service';
import { RouteStateStore } from '../src/route/route-state.store';
import { WsSessionRegistry } from '../src/session/ws-session.registry';

const PREFIX = `test:route-processing:${process.pid}`;
const REDIS_PORT = Number(process.env.REDIS_PORT ?? 63790);

// Explicit configuration: do not inherit or mutate the environment of other suites.
function configuration(suffix: string, port = REDIS_PORT, commandTimeoutMs = 10000): AppConfig {
  const prefix = `${PREFIX}:${suffix}`;
  return {
    port: 0,
    redis: {
      host: '127.0.0.1', port,
      locationStream: `${prefix}:locations`, locationSnapshotKey: `${prefix}:snapshot`,
      locationStreamMaxLen: 100, alertStream: `${prefix}:alerts`,
      alertGroup: `${prefix}:alerts-group`, consumerName: `${prefix}:consumer`, blockMs: 10,
    },
    subscriber: { autostart: false },
    route: {
      stream: `${prefix}:stream`, group: `${prefix}:group`, consumerName: `${prefix}:consumer`,
      blockMs: 10, claimIdleMs: 30000, autostart: false,
      stateKey: `${prefix}:state`, receiptKey: `${prefix}:receipts`, commandTimeoutMs,
    },
  };
}

function route(version = 1, dispatchId = 'dispatch'): RouteUpdateEvent {
  return {
    eventId: `${dispatchId}:route:${version}`, eventType: 'ROUTE_UPDATE_REQUESTED',
    schemaVersion: 1, occurredAt: '2026-11-23T09:00:00.000Z', producer: 'emergency-worker',
    payload: {
      dispatchId, targetVehicleId: 'AMB_1', routeVersion: version,
      destination: { latitude: 37.45123456789012, longitude: 126.65678901234567 },
      waypoints: [{ latitude: -37.45123456789012, longitude: -126.65678901234567 }],
      congestedSegments: ['edge-a', '한글-edge'], estimatedTravelSeconds: 95,
    },
  };
}

function message(event: RouteUpdateEvent): RouteMessage {
  const { dispatchId, targetVehicleId: _targetVehicleId, routeVersion, ...details } = event.payload;
  return { type: 'EMERGENCY_ROUTE_UPDATED', dispatchId, eventId: event.eventId, routeVersion, details };
}

function fakeSocket(connected = true) {
  const emit = jest.fn((_name: string, _payload: RouteMessage) => true);
  return { socket: { id: 'socket-1', connected, emit } as unknown as Socket, emit };
}

describe('Route processing (real Redis state, service and sender)', () => {
  let options: AppConfig;
  let config: ConfigService<AppConfig, true>;
  let redis: RedisClient;
  let commands: RedisWithSnapshotCommands;
  let store: RouteStateStore;
  let sessions: WsSessionRegistry;
  let service: RouteMessageService;
  let sequence = 0;

  beforeEach(async () => {
    jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    jest.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
    options = configuration(String(++sequence));
    config = new ConfigService<AppConfig, true>(options);
    redis = new RedisClient(options.redis);
    commands = await redis.connectRouteCommands(options.route.commandTimeoutMs);
    expect(await commands.ping()).toBe('PONG');
    store = new RouteStateStore(redis, config);
    sessions = new WsSessionRegistry();
    service = new RouteMessageService(store, new RouteMessageSender(sessions));
  });

  afterEach(async () => {
    try {
      if (commands?.status === 'ready') {
        await commands.del(options.route.stateKey, options.route.receiptKey);
      }
    } finally {
      await redis?.close();
      jest.restoreAllMocks();
    }
  });

  async function state(dispatchId = 'dispatch') {
    const raw = await commands.hget(options.route.stateKey, dispatchId);
    return raw === null ? null : JSON.parse(raw) as { latest: string; completed: string | false };
  }

  function connectedSocket() {
    const result = fakeSocket();
    sessions.register('AMB_1', result.socket);
    return result;
  }

  it('retries an unfinished identity, then deduplicates a completed event without another emit', async () => {
    const event = route();
    expect(await store.prepare(event.eventId, event)).toBe('READY');
    expect(await store.prepare(event.eventId, event)).toBe('READY');
    const { emit } = connectedSocket();
    expect(await service.deliver(event.eventId, event)).toBe(true);
    expect(await store.prepare(event.eventId, event)).toBe('COMPLETED');
    expect(await service.deliver(event.eventId, event)).toBe(true);
    expect(emit).toHaveBeenCalledTimes(1);
    expect(emit).toHaveBeenCalledWith(ROUTE_UPDATE_EVENT, message(event));
    expect(await commands.hget(options.route.receiptKey, event.eventId)).toBe('SENT');
    expect(JSON.parse((await state())!.completed as string)).toEqual(event);
  });

  it('rejects stale versions and same-version different identities without overwriting latest', async () => {
    const current = route(3);
    const stale = route(2);
    const conflict = { ...current, eventId: 'conflicting-event' };
    await store.prepare(current.eventId, current);
    const before = await state();
    expect(await store.prepare(stale.eventId, stale)).toBe('STALE');
    expect(await store.prepare(conflict.eventId, conflict)).toBe('CONFLICT');
    expect(await commands.hget(options.route.receiptKey, stale.eventId)).toBe('STALE');
    expect(await commands.hget(options.route.receiptKey, conflict.eventId)).toBe('CONFLICT');
    const { emit } = connectedSocket();
    expect(await service.deliver(stale.eventId, stale)).toBe(true);
    expect(await service.deliver(conflict.eventId, conflict)).toBe(true);
    expect(emit).not.toHaveBeenCalled();
    expect(await state()).toEqual(before);
  });

  it('logs a fresh conflict and safely discards it without sending', async () => {
    const event = route();
    await store.prepare(event.eventId, event);
    const { emit } = connectedSocket();
    expect(await service.deliver('conflict', { ...event, eventId: 'conflict' })).toBe(true);
    expect(Logger.prototype.warn).toHaveBeenCalledWith(expect.objectContaining({ reason: 'route version conflict' }));
    expect(emit).not.toHaveBeenCalled();
  });

  it.each(['missing', 'closed'] as const)('retains retryable state when the session is %s', async kind => {
    const event = route();
    if (kind === 'closed') sessions.register('AMB_1', fakeSocket(false).socket);
    expect(await service.deliver(event.eventId, event)).toBe(false);
    expect(await commands.hget(options.route.receiptKey, event.eventId)).toBeNull();
    expect((await state())!.completed).toBe(false);
    expect(await store.prepare(event.eventId, event)).toBe('READY');
    const { emit } = connectedSocket();
    expect(await service.deliver(event.eventId, event)).toBe(true);
    expect(emit).toHaveBeenCalledTimes(1);
  });

  it('propagates emit exceptions without marking delivery complete and retries safely', async () => {
    const event = route();
    const { emit } = connectedSocket();
    emit.mockImplementationOnce(() => { throw new Error('socket emit failed'); });
    await expect(service.deliver(event.eventId, event)).rejects.toThrow('socket emit failed');
    expect(await commands.hget(options.route.receiptKey, event.eventId)).toBeNull();
    expect((await state())!.completed).toBe(false);
    expect(await service.deliver(event.eventId, event)).toBe(true);
    expect(emit).toHaveBeenCalledTimes(2);
  });

  it('a newer pending event blocks older retry, then permits that version and a later new version', async () => {
    const old = route(1), pending = route(2), next = route(3);
    expect(await service.deliver(old.eventId, old)).toBe(false);
    expect(await service.deliver(pending.eventId, pending)).toBe(false);
    const { emit } = connectedSocket();
    expect(await service.deliver(old.eventId, old)).toBe(true);
    expect(emit).not.toHaveBeenCalled();
    expect(await commands.hget(options.route.receiptKey, old.eventId)).toBe('STALE');
    expect(await service.deliver(pending.eventId, pending)).toBe(true);
    expect(await service.deliver(next.eventId, next)).toBe(true);
    expect(emit.mock.calls).toEqual([
      [ROUTE_UPDATE_EVENT, message(pending)], [ROUTE_UPDATE_EVENT, message(next)],
    ]);
    expect(JSON.parse((await state())!.completed as string)).toEqual(next);
  });

  it('keeps dispatch versions independent', async () => {
    const high = route(100, 'dispatch-a'), low = route(1, 'dispatch-b');
    const { emit } = connectedSocket();
    expect(await service.deliver(high.eventId, high)).toBe(true);
    expect(await service.deliver(low.eventId, low)).toBe(true);
    expect(emit).toHaveBeenCalledTimes(2);
    expect(JSON.parse((await state('dispatch-a'))!.latest)).toEqual(high);
    expect(JSON.parse((await state('dispatch-b'))!.latest)).toEqual(low);
  });

  it('rejects completion of missing or superseded state without recording a receipt', async () => {
    const old = route(1), newer = route(2);
    await expect(store.complete(old.eventId, old)).rejects.toThrow('route state changed before completion');
    await store.prepare(old.eventId, old);
    await store.prepare(newer.eventId, newer);
    const before = await state();
    await expect(store.complete(old.eventId, old)).rejects.toThrow('route state changed before completion');
    expect(await state()).toEqual(before);
    expect(await commands.hget(options.route.receiptKey, old.eventId)).toBeNull();
  });

  it('does not partially mutate state when prepare encounters a wrong-type receipt key', async () => {
    const old = route(1), newer = route(2);
    await store.prepare(old.eventId, old);
    const before = await state();
    await commands.set(options.route.receiptKey, 'wrong type');
    await expect(store.prepare(newer.eventId, newer)).rejects.toThrow(/WRONGTYPE/);
    expect(await state()).toEqual(before);
    expect(await commands.get(options.route.receiptKey)).toBe('wrong type');
    await commands.del(options.route.receiptKey);
    expect(await store.prepare(newer.eventId, newer)).toBe('READY');
  });

  it('complete failure leaves state and receipt atomic and allows safe at-least-once retry', async () => {
    const previous = route(1), event = route(2);
    const { emit } = connectedSocket();
    await service.deliver(previous.eventId, previous);
    await store.prepare(event.eventId, event);
    const before = await state();
    // A real Redis type error, injected exactly after emit and before complete.
    const complete = store.complete.bind(store);
    jest.spyOn(store, 'complete').mockImplementationOnce(async (key, value) => {
      await commands.del(options.route.receiptKey);
      await commands.set(options.route.receiptKey, 'wrong type');
      return complete(key, value);
    });
    await expect(service.deliver(event.eventId, event)).rejects.toThrow(/WRONGTYPE/);
    expect(await state()).toEqual(before);
    expect(await commands.get(options.route.receiptKey)).toBe('wrong type');
    await commands.del(options.route.receiptKey);
    expect(await service.deliver(event.eventId, event)).toBe(true);
    expect(await commands.hget(options.route.receiptKey, event.eventId)).toBe('SENT');
    expect(JSON.parse((await state())!.completed as string)).toEqual(event);
    expect(emit.mock.calls.filter(([, payload]) => payload.eventId === event.eventId)).toHaveLength(2);
  });

  it('preserves max safe versions and coordinates exactly across a RedisClient/store restart', async () => {
    const previous = route(Number.MAX_SAFE_INTEGER - 1), event = route(Number.MAX_SAFE_INTEGER);
    const { emit } = connectedSocket();
    await service.deliver(previous.eventId, previous);
    await store.prepare(event.eventId, event);
    expect((await state())!.latest).toBe(JSON.stringify(event));
    expect((await state())!.completed).toBe(JSON.stringify(previous));
    await redis.close();
    redis = new RedisClient(options.redis);
    commands = await redis.connectRouteCommands(options.route.commandTimeoutMs);
    store = new RouteStateStore(redis, config);
    service = new RouteMessageService(store, new RouteMessageSender(sessions));
    expect(await store.prepare(event.eventId, event)).toBe('READY');
    expect(await service.deliver(event.eventId, event)).toBe(true);
    expect(emit).toHaveBeenLastCalledWith(ROUTE_UPDATE_EVENT, message(event));
    expect((await state())!.latest).toBe(JSON.stringify(event));
    expect((await state())!.completed).toBe(JSON.stringify(event));
    expect(await store.prepare(event.eventId, event)).toBe('COMPLETED');
    const stale = { ...previous, eventId: 'unseen-stale-at-max' };
    expect(await store.prepare(stale.eventId, stale)).toBe('STALE');
    const conflict = { ...event, eventId: 'conflict-at-max' };
    expect(await store.prepare(conflict.eventId, conflict)).toBe('CONFLICT');
  });
});

describe('Route Redis bounded timeouts', () => {
  it.each(['ready', 'command'] as const)('bounds the %s wait for an unresponsive TCP peer', async phase => {
    jest.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
    const sockets = new Set<NetSocket>();
    let drop = phase === 'ready';
    let accepted = 0;
    let dropped = 0;
    // Proxy the actual Redis handshake for command timeout; never pause shared Redis.
    const server = createServer(socket => {
      accepted++;
      sockets.add(socket);
      socket.on('error', () => undefined);
      socket.on('close', () => sockets.delete(socket));
      if (phase === 'ready') {
        socket.on('data', () => { dropped++; });
        return;
      }
      const upstream = createConnection({ host: '127.0.0.1', port: REDIS_PORT });
      sockets.add(upstream);
      upstream.on('error', () => socket.destroy());
      upstream.on('close', () => sockets.delete(upstream));
      socket.on('close', () => upstream.destroy());
      upstream.on('data', chunk => socket.write(chunk));
      socket.on('data', chunk => {
        if (drop) { dropped++; return; }
        upstream.write(chunk);
      });
    });
    let redis: RedisClient | undefined;
    try {
      await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
      const address = server.address();
      if (!address || typeof address === 'string') throw new Error('missing TCP address');
      const options = configuration(`timeout-${phase}`, address.port, 1000);
      redis = new RedisClient(options.redis);
      const store = new RouteStateStore(redis, new ConfigService<AppConfig, true>(options));
      if (phase === 'command') {
        const commands = await redis.connectRouteCommands(options.route.commandTimeoutMs);
        expect(await commands.ping()).toBe('PONG');
        drop = true;
      }
      const event = route();
      const started = Date.now();
      await expect(store.prepare(event.eventId, event)).rejects.toThrow(/tim(?:e|ed) ?out/i);
      expect(Date.now() - started).toBeLessThan(2000);
      expect(accepted).toBeGreaterThan(0);
      expect(dropped).toBeGreaterThan(0);
    } finally {
      await redis?.close();
      const closed = [...sockets].map(socket => new Promise<void>(resolve => socket.once('close', () => resolve())));
      for (const socket of sockets) socket.destroy();
      await Promise.all(closed);
      await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
      jest.restoreAllMocks();
    }
  });
});
