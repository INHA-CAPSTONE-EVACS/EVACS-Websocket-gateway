import { Inject, Injectable, Logger } from '@nestjs/common';
import { SESSION_REGISTRY } from '../contracts/messaging.contracts';
import type {
  AlertClientMessage,
  AlertEventType,
  DeliveryResult,
} from '../contracts/alert.contracts';
import type { SessionRegistry } from '../session/session-registry.interface';

/** 클라이언트가 수신하는 이벤트 이름. client-adapter의 리스너와 1:1로 맞춘다. */
export const YIELD_ALERT_EVENT = 'yield.alert';
export const YIELD_ALERT_CLEARED_EVENT = 'yield.alert.cleared';
export const EMERGENCY_ROUTE_UPDATED_EVENT = 'emergency.route.updated';

const WIRE_EVENTS: Record<AlertEventType, string> = {
  YIELD_ALERT_REQUESTED: YIELD_ALERT_EVENT,
  YIELD_ALERT_CLEAR_REQUESTED: YIELD_ALERT_CLEARED_EVENT,
  ROUTE_UPDATE_REQUESTED: EMERGENCY_ROUTE_UPDATED_EVENT,
};

/**
 * 인메모리 세션 저장소에서 대상 Socket을 조회하고 WebSocket 메시지를 전송한다.
 */
@Injectable()
export class WsMessageSender {
  private readonly logger = new Logger(WsMessageSender.name);

  constructor(@Inject(SESSION_REGISTRY) private readonly sessionRegistry: SessionRegistry) {}

  sendToVehicle(
    vehicleId: string,
    message: AlertClientMessage,
    eventKey?: string,
  ): DeliveryResult {
    const eventType = message.type;
    const base = { eventType, vehicleId, eventKey };
    const socket = this.sessionRegistry.find(vehicleId);
    if (!socket) {
      // 주행을 끝냈거나 아직 접속 전인 차량. 재시도해도 같으므로 영구 실패로 본다.
      this.logger.warn(`세션 없음: vehicleId=${vehicleId} type=${eventType}`);
      return { ...base, status: 'NO_SESSION', delivered: false };
    }
    if (!socket.connected) {
      // 끊기는 중인 소켓. 재연결되면 전달될 수 있으므로 재시도 대상이다.
      this.logger.warn(`소켓 비활성: vehicleId=${vehicleId} type=${eventType}`);
      return { ...base, status: 'SOCKET_CLOSED', delivered: false };
    }
    socket.emit(WIRE_EVENTS[eventType], message);
    this.logger.log(`알림 전송: vehicleId=${vehicleId} type=${eventType} eventKey=${eventKey}`);
    return { ...base, status: 'SENT_TO_SOCKET', delivered: true };
  }
}
