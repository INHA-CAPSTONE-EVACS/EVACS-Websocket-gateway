import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { io, type Socket as ClientSocket } from 'socket.io-client';
import { AppModule } from '../src/app.module';
import { EVENT_SUBSCRIBER } from '../src/contracts/messaging.contracts';
import type { EventSubscriber } from '../src/contracts/messaging.contracts';
import { RedisClient } from '../src/messaging/redis.client';

const REDIS_PORT = Number(process.env.REDIS_PORT ?? 63790);
const ALERT_STREAM = 'test:evacs:stream:yield-alert';
const LOCATION_STREAM = 'test:evacs:stream:location-updated';
const LOCATION_SNAPSHOT = 'test:evacs:vehicle:location';
const ALERT_GROUP = 'ws-server-test';

jest.setTimeout(30000);

function waitFor<T>(socket: ClientSocket, event: string, timeoutMs = 5000): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout waiting for ${event}`)), timeoutMs);
    socket.once(event, (payload: T) => {
      clearTimeout(timer);
      resolve(payload);
    });
  });
}

describe('WsGateway (e2e)', () => {
  let app: INestApplication;
  let port: number;
  let redis: Redis;
  const openSockets: ClientSocket[] = [];

  const connect = async (query?: Record<string, string>): Promise<ClientSocket> => {
    const socket = io(`http://127.0.0.1:${port}`, { query, transports: ['websocket'], reconnection: false });
    openSockets.push(socket);
    return socket;
  };

  beforeAll(async () => {
    process.env.REDIS_HOST = '127.0.0.1';
    process.env.REDIS_PORT = String(REDIS_PORT);
    process.env.EVACS_ALERT_STREAM = ALERT_STREAM;
    process.env.EVACS_LOCATION_STREAM = LOCATION_STREAM;
    process.env.EVACS_LOCATION_SNAPSHOT_KEY = LOCATION_SNAPSHOT;
    process.env.EVACS_ALERT_GROUP = ALERT_GROUP;
    process.env.EVACS_BLOCK_MS = '200';
    process.env.EVACS_ROUTE_UPDATE_AUTOSTART = 'false';

    redis = new Redis({ host: '127.0.0.1', port: REDIS_PORT });
    await redis.del(ALERT_STREAM, LOCATION_STREAM, LOCATION_SNAPSHOT);

    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication();
    await app.init();
    await app.listen(0);
    const url = await app.getUrl();
    port = Number(new URL(url.replace('[::1]', '127.0.0.1')).port);
  });

  afterAll(async () => {
    for (const socket of openSockets) socket.close();
    await app?.get<EventSubscriber>(EVENT_SUBSCRIBER).stop();
    await app?.get(RedisClient).close();
    await app?.close();
    await redis.del(ALERT_STREAM, LOCATION_STREAM, LOCATION_SNAPSHOT);
    await redis.quit();
  });

  describe('WS 연결 시작', () => {
    it('vehicleId/vehicleType을 보내면 connection.ready를 받는다', async () => {
      const socket = await connect({ vehicleId: 'CAR_001', vehicleType: 'general' });
      const ready = await waitFor<{ vehicleId: string; vehicleType: string }>(socket, 'connection.ready');
      expect(ready.vehicleId).toBe('CAR_001');
      expect(ready.vehicleType).toBe('general');
      socket.close();
    });

    it('식별 정보가 누락되면 연결이 종료된다', async () => {
      const socket = await connect({ vehicleType: 'general' });
      await waitFor(socket, 'disconnect');
      expect(socket.connected).toBe(false);
    });

    it('같은 차량이 재연결하면 이전 Socket이 종료된다', async () => {
      const first = await connect({ vehicleId: 'CAR_DUP', vehicleType: 'general' });
      await waitFor(first, 'connection.ready');
      const second = await connect({ vehicleId: 'CAR_DUP', vehicleType: 'general' });
      await waitFor(second, 'connection.ready');
      await waitFor(first, 'disconnect');
      expect(first.connected).toBe(false);
      expect(second.connected).toBe(true);
      second.close();
    });
  });

  describe('일반 차량 위치 정보 수신', () => {
    it('유효한 위치는 ACCEPTED ACK과 함께 브로커로 발행된다', async () => {
      const socket = await connect({ vehicleId: 'CAR_LOC', vehicleType: 'general' });
      await waitFor(socket, 'connection.ready');
      const before = await redis.xlen(LOCATION_STREAM);

      const ack = await socket.emitWithAck('location.update', {
        vehicleId: 'CAR_LOC',
        latitude: 37.4503,
        longitude: 126.6531,
        speedMps: 12.5,
        headingDegrees: 90,
        measuredAt: new Date().toISOString(),
        sequence: 1,
        laneIndex: 0,
        laneCount: 3,
      });

      expect(ack).toMatchObject({ status: 'ACCEPTED', sequence: 1 });
      expect(await redis.xlen(LOCATION_STREAM)).toBe(before + 1);

      const entries = await redis.xrevrange(LOCATION_STREAM, '+', '-', 'COUNT', 1);
      const fields = entries[0][1];
      const payload = JSON.parse(fields[fields.indexOf('payload') + 1]);
      expect(payload).toMatchObject({ vehicleId: 'CAR_LOC', vehicleType: 'general', laneIndex: 0, laneCount: 3 });

      const snapshot = JSON.parse((await redis.hget(LOCATION_SNAPSHOT, 'CAR_LOC')) as string);
      expect(snapshot).toMatchObject({ vehicleId: 'CAR_LOC', latitude: 37.4503, sequence: 1 });
      socket.close();
    });

    it('같은 차량이 다시 보고하면 스냅샷은 필드가 늘지 않고 제자리 갱신된다', async () => {
      const socket = await connect({ vehicleId: 'CAR_UPSERT', vehicleType: 'general' });
      await waitFor(socket, 'connection.ready');

      const send = (sequence: number, latitude: number) =>
        socket.emitWithAck('location.update', {
          vehicleId: 'CAR_UPSERT',
          latitude,
          longitude: 126.6531,
          speedMps: 10,
          headingDegrees: 90,
          measuredAt: new Date().toISOString(),
          sequence,
        });

      expect(await send(1, 37.4001)).toMatchObject({ status: 'ACCEPTED' });
      const fieldsAfterFirst = await redis.hlen(LOCATION_SNAPSHOT);

      expect(await send(2, 37.4002)).toMatchObject({ status: 'ACCEPTED' });
      expect(await send(3, 37.4003)).toMatchObject({ status: 'ACCEPTED' });

      // 보고를 3번 더 했어도 차량이 하나면 해시 필드도 하나다.
      expect(await redis.hlen(LOCATION_SNAPSHOT)).toBe(fieldsAfterFirst);
      const latest = JSON.parse((await redis.hget(LOCATION_SNAPSHOT, 'CAR_UPSERT')) as string);
      expect(latest).toMatchObject({ sequence: 3, latitude: 37.4003 });
      socket.close();
    });

    it('늦게 도착한 오래된 위치는 스냅샷을 덮지 않는다', async () => {
      const client = app.get(RedisClient).connect();
      const field = 'CAR_REORDER';
      const snapshot = (occurredAt: string, latitude: number) =>
        JSON.stringify({ vehicleId: field, latitude, occurredAt });

      const older = '2026-11-09T00:00:00.000Z';
      const newer = '2026-11-09T00:00:01.000Z';

      // 최신 위치가 먼저 기록된 뒤,
      expect(await client.hsetIfNewer(LOCATION_SNAPSHOT, field, snapshot(newer, 37.5), newer)).toBe(1);
      // 동시 처리로 역전된 오래된 위치가 뒤늦게 도착하면 버려진다.
      expect(await client.hsetIfNewer(LOCATION_SNAPSHOT, field, snapshot(older, 37.1), older)).toBe(0);

      const stored = JSON.parse((await redis.hget(LOCATION_SNAPSHOT, field)) as string);
      expect(stored).toMatchObject({ occurredAt: newer, latitude: 37.5 });

      // 더 새로운 위치는 정상적으로 덮는다.
      const newest = '2026-11-09T00:00:02.000Z';
      expect(await client.hsetIfNewer(LOCATION_SNAPSHOT, field, snapshot(newest, 37.9), newest)).toBe(1);
      expect(JSON.parse((await redis.hget(LOCATION_SNAPSHOT, field)) as string)).toMatchObject({
        occurredAt: newest,
        latitude: 37.9,
      });
    });

    it('형식이 잘못된 위치는 REJECTED ACK을 받고 발행되지 않는다', async () => {
      const socket = await connect({ vehicleId: 'CAR_BAD', vehicleType: 'general' });
      await waitFor(socket, 'connection.ready');
      const before = await redis.xlen(LOCATION_STREAM);

      const ack = await socket.emitWithAck('location.update', {
        latitude: 999,
        longitude: 126.6,
        speedMps: 10,
        headingDegrees: 10,
        measuredAt: new Date().toISOString(),
        sequence: 2,
      });

      expect(ack).toMatchObject({ status: 'REJECTED' });
      expect(await redis.xlen(LOCATION_STREAM)).toBe(before);
      socket.close();
    });
  });

  describe('알람 발송', () => {
    const publishAlert = async (vehicleId: string, overrides: Record<string, unknown> = {}) => {
      const event = {
        alertId: `alert-${Date.now()}-${Math.random().toString(16).slice(2)}`,
        alertVersion: 1,
        vehicleId,
        emergencyVehicleId: 'EVACS_EMG_001',
        issuedAt: new Date().toISOString(),
        expiresAt: new Date(Date.now() + 30000).toISOString(),
        details: { reason: 'EMERGENCY_APPROACHING' },
        ...overrides,
      };
      await redis.xadd(ALERT_STREAM, '*', 'payload', JSON.stringify(event));
      return event;
    };

    const pendingCount = async (): Promise<number> => {
      const summary = (await redis.xpending(ALERT_STREAM, ALERT_GROUP)) as [number, ...unknown[]];
      return Number(summary[0] ?? 0);
    };

    it('브로커 이벤트가 대상 차량에게 yield.alert로 전달되고 ack된다', async () => {
      const socket = await connect({ vehicleId: 'CAR_ALERT', vehicleType: 'general' });
      await waitFor(socket, 'connection.ready');

      const received = waitFor<{ type: string; alertId: string }>(socket, 'yield.alert');
      const event = await publishAlert('CAR_ALERT');
      const message = await received;

      expect(message).toMatchObject({ type: 'YIELD_ALERT_ISSUED', alertId: event.alertId, alertVersion: 1 });
      await new Promise(resolve => setTimeout(resolve, 300));
      expect(await pendingCount()).toBe(0);
      socket.close();
    });

    it('세션이 없는 차량의 알림은 전달되지 않지만 ack되어 적체되지 않는다', async () => {
      await publishAlert('CAR_OFFLINE');
      await new Promise(resolve => setTimeout(resolve, 600));
      expect(await pendingCount()).toBe(0);
    });

    it('만료된 알림은 클라이언트로 전송하지 않는다', async () => {
      const socket = await connect({ vehicleId: 'CAR_EXPIRED', vehicleType: 'general' });
      await waitFor(socket, 'connection.ready');
      let delivered = false;
      socket.on('yield.alert', () => {
        delivered = true;
      });

      await publishAlert('CAR_EXPIRED', { expiresAt: new Date(Date.now() - 1000).toISOString() });
      await new Promise(resolve => setTimeout(resolve, 600));

      expect(delivered).toBe(false);
      expect(await pendingCount()).toBe(0);
      socket.close();
    });
  });
});
