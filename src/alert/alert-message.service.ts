import { Injectable } from '@nestjs/common';
import type { AlertStreamEvent, DeliveryResult } from '../contracts/alert.contracts';
import { WsMessageSender } from './ws-message.sender';

/**
 * 알림 스트림 이벤트를 대상 차량 세션으로 전송한다.
 * 메시지 본문은 Worker의 payload 그대로다(안내 문구 등을 재조립하지 않는다).
 *
 * `expiresAt`으로 폐기하지 않는다. 알림을 끄는 것은 Worker의
 * `YIELD_ALERT_CLEAR_REQUESTED` 하나뿐이므로(해제 전까지 유지), 만료를 이유로 버리면
 * 재전달이 TTL보다 늦어진 알림이 영구히 사라진다 — Worker는 결정이 바뀌지 않으면 재발행하지 않는다.
 */
@Injectable()
export class AlertMessageService {
  constructor(private readonly sender: WsMessageSender) {}

  async deliver(event: AlertStreamEvent): Promise<DeliveryResult> {
    return this.sender.sendToVehicle(event.targetVehicleId, event.message, event.eventKey);
  }
}
