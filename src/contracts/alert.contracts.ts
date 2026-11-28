/** 알림 스트림(`stream:alert:event`) 계약. SoT는 Emergency-Worker의 `src/domain/contracts.ts`다. */

/**
 * Emergency Worker가 발행하는 이벤트 타입. 이 세 가지가 한 스트림으로 들어온다.
 * 이름은 Worker의 `YIELD_ALERT_REQUESTED` / `YIELD_ALERT_CLEAR_REQUESTED` /
 * `ROUTE_UPDATE_REQUESTED` 상수와 1:1이다 — Gateway가 이름을 바꿔 부르면 해제가 유실된다.
 */
export type AlertEventType =
  | 'YIELD_ALERT_REQUESTED'
  | 'YIELD_ALERT_CLEAR_REQUESTED'
  | 'ROUTE_UPDATE_REQUESTED';

export const ALERT_EVENT_TYPES: readonly AlertEventType[] = [
  'YIELD_ALERT_REQUESTED',
  'YIELD_ALERT_CLEAR_REQUESTED',
  'ROUTE_UPDATE_REQUESTED',
];

/** 지원하는 Envelope 스키마 버전. 다른 버전은 로그 후 ACK한다. */
export const ALERT_SCHEMA_VERSION = 1;

/** 표준 Event Envelope. 엔트리의 `event` 필드에 JSON 문자열로 담겨 온다. */
export interface AlertEventEnvelope {
  eventId: string;
  eventType: AlertEventType;
  schemaVersion: number;
  occurredAt: string;
  producer: string;
  payload: Record<string, unknown>;
}

/**
 * 클라이언트로 전송되는 메시지. `{ type: eventType, ...payload }`다.
 * payload 필드를 골라 재조립하지 않는다 — 한국어 안내 문구(`message`), `approachDirection`,
 * `reason` 등은 Worker가 만들고, Gateway가 고르면 Worker가 필드를 추가할 때 조용히 유실된다.
 */
export interface AlertClientMessage extends Record<string, unknown> {
  type: AlertEventType;
}

/** 스트림 엔트리 하나를 해석한 결과. */
export interface AlertStreamEvent {
  /** 업무 멱등성 키. Redis entry id는 ACK/로그 전용이다. */
  eventKey: string;
  /** 알림을 받을 차량. `payload.targetVehicleId`. */
  targetVehicleId: string;
  envelope: AlertEventEnvelope;
  message: AlertClientMessage;
  /**
   * 브로커 전달 식별자(Redis Stream entry id).
   * EventSubscriber.acknowledge()에 그대로 되돌려 주어야 재전달이 멈춘다.
   */
  deliveryId: string;
}

export type DeliveryStatus =
  | 'SENT_TO_SOCKET'
  | 'NO_SESSION'
  | 'SOCKET_CLOSED'
  | 'INVALID_EVENT';

export interface DeliveryResult {
  status: DeliveryStatus;
  eventType: AlertEventType | 'UNKNOWN';
  vehicleId: string;
  eventKey?: string;
  /** false면 브로커에 ack하지 않고 재전달을 유도한다. */
  delivered: boolean;
  reason?: string;
}
