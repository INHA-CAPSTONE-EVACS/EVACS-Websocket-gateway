/** 양보 알림 관련 계약. */

/** 브로커에서 수신하는 양보 알림 이벤트. */
export interface YieldAlertEvent {
  alertId: string;
  alertVersion: number;
  /** 알림을 받을 일반 차량. */
  vehicleId: string;
  /** 양보 대상 긴급차량. */
  emergencyVehicleId?: string;
  expiresAt: string;
  issuedAt: string;
  details?: unknown;
  /**
   * 브로커 전달 식별자(Redis Stream entry id).
   * EventSubscriber.acknowledge()에 그대로 되돌려 주어야 재전달이 멈춘다.
   */
  deliveryId: string;
}

/** 클라이언트로 전송되는 메시지. client-core의 `YieldAlertIssued`와 동일 형태. */
export interface YieldAlertMessage {
  type: 'YIELD_ALERT_ISSUED';
  alertId: string;
  alertVersion: number;
  expiresAt: string;
  details?: unknown;
}

export type DeliveryStatus =
  | 'SENT_TO_SOCKET'
  | 'NO_SESSION'
  | 'SOCKET_CLOSED'
  | 'INVALID_EVENT'
  | 'EXPIRED';

export interface DeliveryResult {
  status: DeliveryStatus;
  alertId: string;
  vehicleId: string;
  /** false면 브로커에 ack하지 않고 재전달을 유도한다. */
  delivered: boolean;
  reason?: string;
}
