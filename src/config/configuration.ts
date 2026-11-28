import { hostname } from 'node:os';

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
      // Emergency Worker의 `ALERT_STREAM` 기본값과 같아야 한다(SoT: Emergency-Worker).
      alertStream: str(env.EVACS_ALERT_STREAM, 'stream:alert:event'),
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
      autostart: bool(env.EVACS_ROUTE_UPDATE_AUTOSTART, false),
      stateKey: str(env.EVACS_ROUTE_UPDATE_STATE_KEY, 'evacs:route:state'),
      receiptKey: str(env.EVACS_ROUTE_UPDATE_RECEIPT_KEY, 'evacs:route:receipt'),
      commandTimeoutMs,
    },
  };
}
