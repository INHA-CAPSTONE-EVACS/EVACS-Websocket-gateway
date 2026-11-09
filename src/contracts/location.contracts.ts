/**
 * 위치 관련 계약.
 * 클라이언트(@evacs/client-core)의 `VehicleLocation` / `LocationUpdateDto`와 1:1로 맞춘다.
 */

export interface LocationUpdatePayload {
  vehicleId: string;
  latitude: number;
  longitude: number;
  speedMps: number;
  headingDegrees: number;
  measuredAt: string;
  sequence: number;
  /** 진행방향 기준 가장 오른쪽 차선이 0. 실제 GPS 소스에서는 생략된다. */
  laneIndex?: number;
  /** 현재 도로의 편도 전체 차선 수. */
  laneCount?: number;
}

export type LocationAckStatus = 'ACCEPTED' | 'REJECTED';

/** 클라이언트 ACK 콜백으로 돌려주는 응답. */
export interface LocationAck {
  status: LocationAckStatus;
  /** 요청 payload의 sequence를 되돌려 주어 클라이언트가 상관짓게 한다. */
  sequence: number;
  reason?: string;
}

/** 브로커로 발행되는 내부 이벤트 DTO. */
export interface LocationUpdatedEvent {
  eventId: string;
  vehicleId: string;
  vehicleType: string;
  latitude: number;
  longitude: number;
  speedMps: number;
  headingDegrees: number;
  laneIndex?: number;
  laneCount?: number;
  measuredAt: string;
  sequence: number;
  occurredAt: string;
}

/** LocationMessageService가 Gateway에 돌려주는 처리 결과. */
export interface LocationProcessResult {
  accepted: boolean;
  sequence: number;
  eventId?: string;
  messageId?: string;
  reason?: string;
}
