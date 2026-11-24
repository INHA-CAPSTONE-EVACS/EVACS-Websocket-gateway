import { Inject, Injectable, Logger, OnApplicationShutdown } from '@nestjs/common';
import Redis, { type ChainableCommander } from 'ioredis';

export interface RedisConfig {
  host: string;
  port: number;
  username?: string;
  password?: string;
  /** 위치 이벤트 발행 스트림. */
  locationStream: string;
  /** 차량별 최신 위치 스냅샷 해시 키. 필드는 vehicleId. */
  locationSnapshotKey: string;
  /** 위치 스트림 보관 최대 길이(근사 트림). */
  locationStreamMaxLen: number;
  /** 양보 알림 수신 스트림. */
  alertStream: string;
  /** 알림 소비자 그룹. */
  alertGroup: string;
  /** 소비자 이름. 인스턴스마다 달라야 한다. */
  consumerName: string;
  /** XREADGROUP 블로킹 시간(ms). */
  blockMs: number;
}

export const REDIS_CONFIG = Symbol('RedisConfig');

/**
 * 스냅샷 해시를 "더 새로운 값일 때만" 갱신하는 CAS 스크립트.
 *
 * 위치 보고는 `handleLocation`이 동시에 실행될 수 있어 Redis 도달 순서가 뒤바뀔 수 있다.
 * 그냥 HSET하면 늦게 도착한 오래된 위치가 최신을 덮어 스냅샷이 역행한다.
 *
 * 비교 기준은 서버가 찍은 `occurredAt`이다. 클라이언트의 `measuredAt`은 기기 시계를
 * 믿어야 해서 쓸 수 없고(시계가 틀어진 기기 하나가 스냅샷을 점유한다), `sequence`는
 * 클라이언트가 재시작하면 0으로 리셋되어 가드로 쓸 수 없다.
 *
 * `occurredAt`은 전부 `toISOString()`이 만든 고정 폭 UTC 문자열이라 사전식 비교가
 * 곧 시간 순서 비교다.
 *
 * 반환값: 1이면 기록, 0이면 더 새로운 값이 이미 있어 버림.
 */
const HSET_IF_NEWER_LUA = `
local stored = redis.call('HGET', KEYS[1], ARGV[1])
if stored then
  local ok, previous = pcall(cjson.decode, stored)
  if ok and type(previous) == 'table' and previous.occurredAt and previous.occurredAt >= ARGV[3] then
    return 0
  end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1
`;

/** ioredis의 defineCommand로 추가한 커스텀 명령을 타입에 드러낸다. */
export interface RedisWithSnapshotCommands extends Redis {
  hsetIfNewer(key: string, field: string, value: string, occurredAt: string): Promise<number>;
}

/** 파이프라인에서도 같은 커스텀 명령을 체인할 수 있어야 한다. */
export interface SnapshotPipeline extends ChainableCommander {
  hsetIfNewer(key: string, field: string, value: string, occurredAt: string): SnapshotPipeline;
}

/**
 * Redis 연결 수명주기를 한곳에서 관리한다.
 *
 * 블로킹 읽기(XREADGROUP BLOCK)는 연결을 점유하므로 발행용/구독용 연결을 분리한다.
 * 같은 연결을 쓰면 블로킹 중 publish가 전부 밀린다.
 */
@Injectable()
export class RedisClient implements OnApplicationShutdown {
  private readonly logger = new Logger(RedisClient.name);
  private command?: RedisWithSnapshotCommands;
  private blocking?: RedisWithSnapshotCommands;
  private routeCommands?: RedisWithSnapshotCommands;
  private routeBlocking?: RedisWithSnapshotCommands;

  constructor(@Inject(REDIS_CONFIG) public readonly config: RedisConfig) {}

  /** 명령용(비블로킹) 연결. */
  connect(): RedisWithSnapshotCommands {
    if (!this.command) this.command = this.create('command');
    return this.command;
  }

  /** 블로킹 읽기 전용 연결. */
  connectBlocking(): Redis {
    if (!this.blocking) this.blocking = this.create('blocking');
    return this.blocking;
  }

  /** Route commands fail within a bounded interval; never queue offline writes. */
  async connectRouteCommands(timeoutMs: number): Promise<RedisWithSnapshotCommands> {
    if (!this.routeCommands) this.routeCommands = this.create('route-command', timeoutMs);
    const client = this.routeCommands;
    if (client.status !== 'ready') {
      await new Promise<void>((resolve, reject) => {
        const cleanup = () => {
          clearTimeout(timer);
          client.off('ready', ready);
          client.off('error', failed);
        };
        const ready = () => { cleanup(); resolve(); };
        const failed = (error: Error) => { cleanup(); reject(error); };
        const timer = setTimeout(() => failed(new Error('route Redis ready timeout')), timeoutMs);
        client.once('ready', ready);
        client.once('error', failed);
      });
    }
    return client;
  }

  connectRouteBlocking(): Redis {
    if (!this.routeBlocking) this.routeBlocking = this.create('route-blocking');
    return this.routeBlocking;
  }

  disconnectRouteBlocking(): void {
    this.routeBlocking?.disconnect();
    this.routeBlocking = undefined;
  }

  private create(role: string, timeoutMs?: number): RedisWithSnapshotCommands {
    const client = new Redis({
      host: this.config.host,
      port: this.config.port,
      username: this.config.username,
      password: this.config.password,
      lazyConnect: false,
      maxRetriesPerRequest: null,
      enableReadyCheck: true,
      ...(timeoutMs === undefined ? {} : {
        commandTimeout: timeoutMs,
        connectTimeout: timeoutMs,
        maxRetriesPerRequest: 1,
        enableOfflineQueue: false,
        autoResendUnfulfilledCommands: false,
      }),
    });
    // 스크립트는 EVALSHA로 캐시되고, NOSCRIPT가 나면 ioredis가 자동으로 재등록한다.
    client.defineCommand('hsetIfNewer', { numberOfKeys: 1, lua: HSET_IF_NEWER_LUA });
    client.on('error', error => this.logger.error(`redis ${role} 연결 오류: ${String(error)}`));
    return client as RedisWithSnapshotCommands;
  }

  async close(): Promise<void> {
    this.disconnectRouteBlocking();
    this.routeCommands?.disconnect();
    this.routeCommands = undefined;
    await Promise.allSettled([this.command?.quit(), this.blocking?.quit()]);
    this.command = undefined;
    this.blocking = undefined;
  }

  async onApplicationShutdown(): Promise<void> {
    await this.close();
  }
}
