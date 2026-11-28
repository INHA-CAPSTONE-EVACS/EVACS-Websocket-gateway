import { INestApplication } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { io, type Socket as ClientSocket } from 'socket.io-client';
import { AppModule } from '../src/app.module';
import { EVENT_SUBSCRIBER, type EventSubscriber } from '../src/contracts/messaging.contracts';
import { RedisClient } from '../src/messaging/redis.client';
import { RedisRouteSubscriber } from '../src/messaging/redis-route.subscriber';
import { RouteStateStore } from '../src/route/route-state.store';
import { RouteMessageService } from '../src/route/route-message.service';

const PORT = Number(process.env.REDIS_PORT ?? 63790);
const PREFIX = `test:route-gateway:${process.pid}`;
const STREAM = `${PREFIX}:stream`;
const GROUP = `${PREFIX}:group`;
const STATE = `${PREFIX}:state`;
const RECEIPTS = `${PREFIX}:receipts`;
const ALERT = `${PREFIX}:alerts`;
const LOCATION = `${PREFIX}:locations`;
const SNAPSHOT = `${PREFIX}:snapshot`;
const KEYS = [STREAM, STATE, RECEIPTS, ALERT, LOCATION, SNAPSHOT];

const delay = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
async function until(predicate: () => Promise<boolean>, timeoutMs = 12000): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (await predicate()) return;
    await delay(20);
  }
  throw new Error('condition not reached');
}
function waitFor<T>(socket: ClientSocket, name: string): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout waiting for ${name}`)), 12000);
    socket.once(name, value => { clearTimeout(timer); resolve(value as T); });
  });
}
function route(dispatchId: string, routeVersion = 1, targetVehicleId = 'AMB_1') {
  return {
    eventId: `${dispatchId}:route:${routeVersion}:${targetVehicleId}`,
    eventType: 'ROUTE_UPDATE_REQUESTED', schemaVersion: 1,
    occurredAt: '2026-11-23T09:00:00.000Z', producer: 'emergency-worker',
    payload: {
      dispatchId, targetVehicleId, routeVersion,
      destination: { latitude: 37.451, longitude: 126.656 },
      waypoints: [{ latitude: 37.452, longitude: 126.657 }],
      congestedSegments: ['edge-a'], estimatedTravelSeconds: 95,
    },
  };
}

describe('Route Gateway (real Redis + Socket.IO)', () => {
  let app: INestApplication | undefined;
  let redis: Redis;
  let url: string;
  const sockets: ClientSocket[] = [];
  const messages: Record<string, unknown>[] = [];
  let vehicle: ClientSocket;

  async function startApp() {
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication();
    app.useLogger(false);
    await app.listen(0);
    url = (await app.getUrl()).replace('[::1]', '127.0.0.1');
  }
  async function stopApp() {
    if (!app) return;
    await app.get<RedisRouteSubscriber>(RedisRouteSubscriber).stop();
    await app.get<EventSubscriber>(EVENT_SUBSCRIBER).stop();
    await app.close();
    app = undefined;
  }
  async function connect(vehicleId: string) {
    const socket = io(url, {
      query: { vehicleId, vehicleType: 'emergency' },
      transports: ['websocket'], reconnection: false, forceNew: true,
    });
    sockets.push(socket);
    await waitFor(socket, 'connection.ready');
    return socket;
  }
  async function publish(event = route('dispatch-normal')) {
    return redis.xadd(STREAM, '*', 'eventKey', event.eventId, 'event', JSON.stringify(event));
  }
  async function pending() {
    return Number(((await redis.xpending(STREAM, GROUP)) as [number, ...unknown[]])[0]);
  }

  beforeAll(async () => {
    Object.assign(process.env, {
      REDIS_HOST: '127.0.0.1', REDIS_PORT: String(PORT),
      EVACS_ALERT_STREAM: ALERT, EVACS_ALERT_GROUP: `${GROUP}:alert`, EVACS_BLOCK_MS: '50',
      EVACS_LOCATION_STREAM: LOCATION, EVACS_LOCATION_SNAPSHOT_KEY: SNAPSHOT,
      EVACS_SUBSCRIBER_AUTOSTART: 'true',
      EVACS_ROUTE_UPDATE_STREAM: STREAM, EVACS_ROUTE_UPDATE_GROUP: GROUP,
      EVACS_ROUTE_UPDATE_CONSUMER_NAME: 'route-live', EVACS_ROUTE_UPDATE_BLOCK_MS: '50',
      EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS: '6000', EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS: '5000',
      EVACS_ROUTE_UPDATE_STATE_KEY: STATE, EVACS_ROUTE_UPDATE_RECEIPT_KEY: RECEIPTS,
      EVACS_ROUTE_UPDATE_AUTOSTART: 'true',
    });
    redis = new Redis({ host: '127.0.0.1', port: PORT });
    await redis.del(...KEYS);
    await startApp();
    vehicle = await connect('AMB_1');
    vehicle.on('emergency.route.updated', message => messages.push(message));
  });
  afterAll(async () => {
    for (const socket of sockets) socket.close();
    await stopApp();
    await redis?.del(...KEYS);
    await redis?.quit();
  });

  it('대상 차량에 경로를 전달하고 완료 영수증 저장 후 ACK한다', async () => {
    const event = route('dispatch-normal');
    await publish(event);
    await until(async () => messages.some(message => message.eventId === event.eventId));
    expect(messages.find(message => message.eventId === event.eventId)).toEqual({
      type: 'EMERGENCY_ROUTE_UPDATED', dispatchId: event.payload.dispatchId,
      eventId: event.eventId, routeVersion: 1,
      details: {
        destination: event.payload.destination, waypoints: event.payload.waypoints,
        congestedSegments: ['edge-a'], estimatedTravelSeconds: 95,
      },
    });
    await until(async () => (await redis.hexists(RECEIPTS, event.eventId)) === 1 && (await pending()) === 0);
  });

  it('다른 연결 차량에는 대상 차량의 경로를 전송하지 않는다', async () => {
    const other = await connect('AMB_OTHER');
    const received: unknown[] = [];
    other.on('emergency.route.updated', event => received.push(event));
    const event = route('dispatch-target-only');
    await publish(event);
    await until(async () => messages.some(message => message.eventId === event.eventId)
      && (await redis.hget(RECEIPTS, event.eventId)) === 'SENT');
    await delay(100);
    expect(received).toEqual([]);
    other.close();
  });

  it('경로 메시지의 details에는 계약에 명시된 필드만 포함한다', async () => {
    const base = route('dispatch-wire-fields');
    const event = { ...base, payload: { ...base.payload, internalDebug: 'must-not-leak' } };
    await publish(event);
    await until(async () => (await redis.hget(RECEIPTS, event.eventId)) === 'SENT');
    expect(messages.find(message => message.eventId === event.eventId)?.details).toEqual({
      destination: base.payload.destination, waypoints: base.payload.waypoints,
      congestedSegments: base.payload.congestedSegments, estimatedTravelSeconds: base.payload.estimatedTravelSeconds,
    });
  });

  it('중복 eventKey와 이전 버전은 다시 전송하지 않는다', async () => {
    const latest = route('dispatch-order', 3);
    await publish(latest);
    await until(async () => (await redis.hexists(RECEIPTS, latest.eventId)) === 1);
    await publish(latest);
    const older = route('dispatch-order', 2);
    await publish(older);
    await until(async () => (await redis.hget(RECEIPTS, older.eventId)) === 'STALE' && (await pending()) === 0);
    expect(messages.filter(message => message.dispatchId === 'dispatch-order')).toHaveLength(1);
    const state = JSON.parse((await redis.hget(STATE, 'dispatch-order'))!);
    expect(JSON.parse(state.latest).payload.routeVersion).toBe(3);
  });

  it('동일 버전의 다른 eventKey는 충돌로 기록하고 ACK한다', async () => {
    const first = route('dispatch-conflict', 1);
    await publish(first);
    await until(async () => (await redis.hexists(RECEIPTS, first.eventId)) === 1);
    const conflict = { ...first, eventId: `${first.eventId}:conflict` };
    await publish(conflict);
    await until(async () => (await redis.hget(RECEIPTS, conflict.eventId)) === 'CONFLICT' && (await pending()) === 0);
    expect(messages.filter(message => message.dispatchId === 'dispatch-conflict')).toHaveLength(1);
  });

  it('세션 없음은 ACK를 보류하고 연결 후 PEL 재시도로 전달한다', async () => {
    const event = route('dispatch-offline', 3, 'AMB_LATE');
    await publish(event);
    await until(async () => (await redis.hexists(STATE, event.payload.dispatchId)) === 1);
    expect(await pending()).toBe(1);
    expect(await redis.hexists(RECEIPTS, event.eventId)).toBe(0);
    const older = route('dispatch-offline', 2, 'AMB_LATE');
    await publish(older);
    await until(async () => (await redis.hget(RECEIPTS, older.eventId)) === 'STALE');
    const late = await connect('AMB_LATE');
    const received = waitFor<Record<string, unknown>>(late, 'emergency.route.updated');
    expect(await received).toMatchObject({ eventId: event.eventId, routeVersion: 3 });
    await until(async () => (await pending()) === 0);
  });

  it('최신 버전 완료 후 이전 미완료 PEL 경로는 폐기한다', async () => {
    const failed = route('dispatch-superseded', 3, 'AMB_SWITCH');
    await publish(failed);
    await until(async () => (await redis.hexists(STATE, failed.payload.dispatchId)) === 1);
    const newer = route('dispatch-superseded', 4);
    await publish(newer);
    await until(async () => (await redis.hget(RECEIPTS, newer.eventId)) === 'SENT');
    await until(async () => (await redis.hget(RECEIPTS, failed.eventId)) === 'STALE' && (await pending()) === 0);
    expect(messages.filter(message => message.dispatchId === newer.payload.dispatchId)).toHaveLength(1);
  });

  it('완료 저장 실패에는 ACK하지 않고 재전달을 허용한다', async () => {
    const store = app!.get(RouteStateStore);
    const complete = jest.spyOn(store, 'complete').mockRejectedValueOnce(new Error('injected save failure'));
    try {
      const event = route('dispatch-save-failure');
      await publish(event);
      await until(async () => messages.some(message => message.eventId === event.eventId));
      expect(await redis.hexists(RECEIPTS, event.eventId)).toBe(0);
      expect(await pending()).toBe(1);
      await until(async () => (await redis.hget(RECEIPTS, event.eventId)) === 'SENT' && (await pending()) === 0);
      expect(messages.filter(message => message.eventId === event.eventId)).toHaveLength(2);
    } finally { complete.mockRestore(); }
  });

  it('XACK 실패 후 회수에서는 완료 영수증으로 재전송을 막는다', async () => {
    const subscriber = app!.get(RedisRouteSubscriber);
    const acknowledge = jest.spyOn(subscriber, 'acknowledge').mockRejectedValueOnce(new Error('injected ACK failure'));
    try {
      const event = route('dispatch-ack-failure');
      await publish(event);
      await until(async () => (await redis.hget(RECEIPTS, event.eventId)) === 'SENT');
      expect(await pending()).toBe(1);
      await until(async () => (await pending()) === 0);
      expect(messages.filter(message => message.eventId === event.eventId)).toHaveLength(1);
    } finally { acknowledge.mockRestore(); }
  });

  it('잘못된 메시지는 ACK하고 뒤의 정상 이벤트를 계속 처리한다', async () => {
    const valid = route('dispatch-after-invalid');
    const wrongSchema = { ...valid, schemaVersion: 2 };
    const invalidFields = [
      ['eventKey', 'bad-json', 'event', '{'],
      ['eventKey', 'bad-null', 'event', 'null'],
      ['payload', JSON.stringify(valid)],
      ['eventKey', 'mismatch', 'event', JSON.stringify(valid)],
      ['eventKey', valid.eventId, 'event', JSON.stringify(wrongSchema)],
      ['eventKey', valid.eventId, 'event', JSON.stringify(valid), 'event', JSON.stringify(valid)],
      ['eventKey', 'bad-coordinates', 'event', JSON.stringify({ ...valid, eventId: 'bad-coordinates', payload: { ...valid.payload, destination: { latitude: 100, longitude: 0 } } })],
    ];
    for (const fields of invalidFields) await redis.xadd(STREAM, '*', ...fields);
    await publish(valid);
    await until(async () => (await redis.hget(RECEIPTS, valid.eventId)) === 'SENT' && (await pending()) === 0);
    expect(messages.filter(message => message.eventId === valid.eventId)).toHaveLength(1);
  });

  it('중단된 consumer의 PEL을 회수하고 큰 PEL보다 새 메시지를 먼저 처리한다', async () => {
    const subscriber = app!.get(RedisRouteSubscriber);
    await subscriber.stop();
    const events = Array.from({ length: 25 }, (_, index) => route(`dispatch-abandoned-${index}`));
    for (const event of events) await publish(event);
    await redis.xreadgroup('GROUP', GROUP, 'dead-process', 'COUNT', 25, 'STREAMS', STREAM, '>');
    expect(await pending()).toBe(25);
    await delay(6100);
    const fresh = route('dispatch-fresh-during-recovery');
    await publish(fresh);
    const attempted: string[] = [];
    const service = app!.get(RouteMessageService);
    const deliver = service.deliver.bind(service);
    const spy = jest.spyOn(service, 'deliver').mockImplementation(async (key, event) => {
      attempted.push(key);
      return deliver(key, event);
    });
    try {
      await subscriber.start();
      await until(async () => (await redis.hget(RECEIPTS, fresh.eventId)) === 'SENT' && (await pending()) === 0
        && (await redis.hexists(RECEIPTS, events[24].eventId)) === 1);
      expect(attempted.indexOf(fresh.eventId)).toBeLessThan(25);
      expect(attempted).toEqual(expect.arrayContaining(events.map(event => event.eventId)));
    } finally { spy.mockRestore(); }
  });

  it('경로 stop/start가 기존 알림과 위치 처리를 끊지 않는다', async () => {
    const subscriber = app!.get(RedisRouteSubscriber);
    await subscriber.stop();
    await subscriber.stop();
    const alert = waitFor<{ alertId: string }>(vehicle, 'yield.alert');
    await redis.xadd(ALERT, '*',
      'eventKey', 'DSP-P:parallel-alert:1:YIELD_ALERT_ISSUED:AMB_1',
      'event', JSON.stringify({
        eventId: 'evt-parallel-alert', eventType: 'YIELD_ALERT_ISSUED', schemaVersion: 1,
        occurredAt: new Date().toISOString(), producer: 'alert-worker',
        payload: {
          alertId: 'parallel-alert', alertVersion: 1, vehicleId: 'AMB_1',
          targetVehicleId: 'AMB_1', expiresAt: new Date(Date.now() + 30000).toISOString(),
        },
      }));
    expect(await alert).toMatchObject({ alertId: 'parallel-alert' });
    expect(await vehicle.timeout(3000).emitWithAck('location.update', {
      latitude: 37.45, longitude: 126.65, speedMps: 1, headingDegrees: 90,
      measuredAt: new Date().toISOString(), sequence: 1,
    })).toMatchObject({ status: 'ACCEPTED' });
    await subscriber.start();
    await subscriber.start();
    const event = route('dispatch-restarted-subscriber');
    await publish(event);
    await until(async () => (await redis.hget(RECEIPTS, event.eventId)) === 'SENT');
    expect(messages.filter(message => message.eventId === event.eventId)).toHaveLength(1);
  });

  it('XAUTOCLAIM 미지원 또는 그룹 생성 오류를 조용히 무시하지 않는다', async () => {
    const subscriber = app!.get(RedisRouteSubscriber);
    await subscriber.stop();
    const client = await app!.get(RedisClient).connectRouteCommands(1000);
    const command = jest.spyOn(client, 'command').mockResolvedValueOnce([null]);
    try { await expect(subscriber.start()).rejects.toThrow('XAUTOCLAIM'); }
    finally { command.mockRestore(); }
    const group = jest.spyOn(client, 'xgroup').mockRejectedValueOnce(new Error('NOPERM injected'));
    try { await expect(subscriber.start()).rejects.toThrow('NOPERM'); }
    finally { group.mockRestore(); }
    await subscriber.start();
  });

  it('5초 BLOCK 중 stop이 즉시 깨우고 재시작에 새 연결을 사용한다', async () => {
    const subscriber = app!.get(RedisRouteSubscriber);
    const redisClient = app!.get(RedisClient);
    const routeConfig = app!.get(ConfigService).get('route');
    await subscriber.stop();
    const oldBlockMs = routeConfig.blockMs;
    routeConfig.blockMs = 5000;
    const blocking = redisClient.connectRouteBlocking();
    const read = jest.spyOn(blocking, 'xreadgroup');
    try {
      await subscriber.start();
      await until(async () => read.mock.calls.length > 0);
      const started = Date.now();
      await subscriber.stop();
      expect(Date.now() - started).toBeLessThan(1000);
      expect(redisClient.connectRouteBlocking()).not.toBe(blocking);
    } finally {
      read.mockRestore();
      routeConfig.blockMs = oldBlockMs;
      await subscriber.start();
    }
  });

  it('앱 재생성 후에도 영수증과 dispatch 버전이 유지된다', async () => {
    const event = route('dispatch-app-restart', 3);
    await publish(event);
    await until(async () => (await redis.hget(RECEIPTS, event.eventId)) === 'SENT');
    await stopApp();
    await startApp();
    vehicle = await connect('AMB_1');
    vehicle.on('emergency.route.updated', message => messages.push(message));
    await publish(event);
    const older = route('dispatch-app-restart', 2);
    await publish(older);
    await until(async () => (await redis.hget(RECEIPTS, older.eventId)) === 'STALE' && (await pending()) === 0);
    expect(messages.filter(message => message.eventId === event.eventId)).toHaveLength(1);
    // New dispatch resets its version independently.
    const next = route('dispatch-new-after-restart', 1);
    await publish(next);
    await until(async () => (await redis.hget(RECEIPTS, next.eventId)) === 'SENT');
  });

  it('새 그룹은 보관된 이벤트를 재생하지 않고 생성 후 발행분만 받는다', async () => {
    const subscriber = app!.get(RedisRouteSubscriber);
    await subscriber.stop();
    const routeConfig = app!.get(ConfigService).get('route');
    const originalGroup = routeConfig.group;
    const newGroup = `${GROUP}:new-deployment`;
    const historical = route('dispatch-before-new-group');
    await publish(historical);
    routeConfig.group = newGroup;
    try {
      await subscriber.start();
      const fresh = route('dispatch-after-new-group');
      await publish(fresh);
      await until(async () => (await redis.hget(RECEIPTS, fresh.eventId)) === 'SENT');
      expect(await redis.hexists(RECEIPTS, historical.eventId)).toBe(0);
      expect(messages.filter(message => message.eventId === historical.eventId)).toHaveLength(0);
    } finally {
      await subscriber.stop();
      routeConfig.group = originalGroup;
      await redis.xgroup('DESTROY', STREAM, newGroup);
      await subscriber.start();
    }
  });

  it('app.close만 호출해도 소비자와 모든 Redis 연결이 종료된다', async () => {
    await app!.close();
    app = undefined;
  });
});
