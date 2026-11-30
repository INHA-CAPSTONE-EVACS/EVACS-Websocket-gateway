import { hostname } from 'node:os';
import type { LogLevel } from '@nestjs/common';

/**
 * 환경 변수를 한곳에서 읽어 타입이 있는 설정 객체로 만든다.
 *
 * 애플리케이션 코드는 `process.env`를 직접 보지 않고 ConfigService로만 접근한다.
 * 기본값·형 변환·빈 문자열 처리를 이 파일에 모아 두는 것이 목적이다.
 */

/** `X=`(빈 값)을 "설정하지 않음"으로 취급한다. `??`는 빈 문자열을 통과시켜 버린다. */
function str(value: string | undefined, fallback: string): string {
  return value && value.trim() !== '' ? value : fallback;
}

function optional(value: string | undefined): string | undefined {
  return value && value.trim() !== '' ? value : undefined;
}

function int(value: string | undefined, fallback: number): number {
  const parsed = Number(str(value, String(fallback)));
  if (!Number.isFinite(parsed)) {
    throw new Error(`숫자 환경 변수에 잘못된 값: "${value}"`);
  }
  return parsed;
}

function positiveInt(value: string | undefined, fallback: number): number {
  const parsed = int(value, fallback);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`양의 안전한 정수 환경 변수에 잘못된 값: "${value}"`);
  }
  return parsed;
}

function bool(value: string | undefined, fallback: boolean): boolean {
  const raw = optional(value)?.toLowerCase();
  if (raw === undefined) return fallback;
  if (raw === 'true' || raw === '1') return true;
  if (raw === 'false' || raw === '0') return false;
  throw new Error(`불리언 환경 변수에 잘못된 값: "${value}"`);
}

/**
 * Nest 로거 레벨. `NestFactory.create()` 시점에 필요해서 ConfigService로는 읽을 수 없으므로
 * `process.env`를 보는 유일한 곳이라는 이 파일의 규칙을 지키려고 여기에 둔다.
 *
 * 지정한 레벨 **이상**만 출력한다(기본 `log` = verbose·debug 끔). 위치 이벤트마다
 * `logger.debug`가 도는 핫패스가 있어서, 기본값으로 debug를 켜 두면 초당 수백 줄이 나온다.
 */
const LOG_LEVELS: LogLevel[] = ['verbose', 'debug', 'log', 'warn', 'error', 'fatal'];

/** 워커 레포들이 `LOG_LEVEL=info`를 쓰므로 Nest의 `log`와 같은 값으로 받아 준다. */
const LOG_LEVEL_ALIASES: Record<string, LogLevel> = { info: 'log', trace: 'verbose' };

export function resolveLogLevels(value: string | undefined = process.env.LOG_LEVEL): LogLevel[] {
  const raw = str(value, 'log').trim().toLowerCase();
  const level = LOG_LEVEL_ALIASES[raw] ?? (raw as LogLevel);
  const index = LOG_LEVELS.indexOf(level);
  if (index < 0) {
    throw new Error(
      `로그 레벨 환경 변수에 잘못된 값: "${value}" (가능한 값: ${LOG_LEVELS.join(', ')})`,
    );
  }
  return LOG_LEVELS.slice(index);
}

export interface AppConfig {
  port: number;
  redis: {
    host: string;
    port: number;
    username?: string;
    password?: string;
    locationStream: string;
    /** 차량별 최신 위치 스냅샷 해시 키. 필드는 vehicleId. */
    locationSnapshotKey: string;
    /** 위치 스트림 보관 최대 길이(근사 트림). */
    locationStreamMaxLen: number;
    alertStream: string;
    alertGroup: string;
    consumerName: string;
    blockMs: number;
  };
  subscriber: {
    autostart: boolean;
  };
  route: {
    stream: string;
    group: string;
    consumerName: string;
    blockMs: number;
    claimIdleMs: number;
    autostart: boolean;
    stateKey: string;
    receiptKey: string;
    commandTimeoutMs: number;
  };
}

export function configuration(): AppConfig {
  const env = process.env;
  const claimIdleMs = positiveInt(env.EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS, 30000);
  const commandTimeoutMs = positiveInt(env.EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS, 5000);
  if (claimIdleMs <= commandTimeoutMs) {
    throw new Error('EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS must exceed EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS');
  }
  return {
    port: int(env.PORT, 8080),
    redis: {
      host: str(env.REDIS_HOST, '127.0.0.1'),
      port: int(env.REDIS_PORT, 6379),
      username: optional(env.REDIS_USERNAME),
      password: optional(env.REDIS_PASSWORD),
      locationStream: str(env.EVACS_LOCATION_STREAM, 'evacs:stream:location-updated'),
      locationSnapshotKey: str(env.EVACS_LOCATION_SNAPSHOT_KEY, 'evacs:vehicle:location'),
      locationStreamMaxLen: int(env.EVACS_LOCATION_STREAM_MAXLEN, 10000),
      alertStream: str(env.EVACS_ALERT_STREAM, 'evacs:stream:yield-alert'),
      alertGroup: str(env.EVACS_ALERT_GROUP, 'ws-server'),
      // 인스턴스마다 유일해야 한다. 비워 두면 pid로 생성한다.
      consumerName: str(env.EVACS_CONSUMER_NAME, `ws-${process.pid}`),
      blockMs: int(env.EVACS_BLOCK_MS, 5000),
    },
    subscriber: {
      autostart: bool(env.EVACS_SUBSCRIBER_AUTOSTART, true),
    },
    route: {
      stream: str(env.EVACS_ROUTE_UPDATE_STREAM, 'stream:evacs_route:update'),
      group: str(env.EVACS_ROUTE_UPDATE_GROUP, 'ws-gateway-route'),
      consumerName: str(env.EVACS_ROUTE_UPDATE_CONSUMER_NAME, `ws-route-${hostname()}-${process.pid}`),
      blockMs: positiveInt(env.EVACS_ROUTE_UPDATE_BLOCK_MS, 5000),
      claimIdleMs,
      autostart: bool(env.EVACS_ROUTE_UPDATE_AUTOSTART, true),
      stateKey: str(env.EVACS_ROUTE_UPDATE_STATE_KEY, 'evacs:route:state'),
      receiptKey: str(env.EVACS_ROUTE_UPDATE_RECEIPT_KEY, 'evacs:route:receipt'),
      commandTimeoutMs,
    },
  };
}
