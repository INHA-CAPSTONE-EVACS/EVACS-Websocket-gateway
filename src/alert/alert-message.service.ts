import { Injectable, Logger } from '@nestjs/common';
import type { AlertStreamEvent, DeliveryResult } from '../contracts/alert.contracts';
import { WsMessageSender } from './ws-message.sender';

/**
 * 알림 스트림 이벤트를 검증하고 대상 차량 세션으로 전송을 요청한다.
 * 메시지 본문은 Worker의 payload 그대로다(안내 문구 등을 재조립하지 않는다).
 */
@Injectable()
export class AlertMessageService {
  private readonly logger = new Logger(AlertMessageService.name);

  constructor(private readonly sender: WsMessageSender) {}

  async deliver(event: AlertStreamEvent): Promise<DeliveryResult> {
    const { targetVehicleId, message, eventKey } = event;
    const base = {
      eventType: message.type,
      vehicleId: targetVehicleId,
      eventKey,
      delivered: false,
    } as const;
    // expiresAt은 YIELD_ALERT_ISSUED에만 있다. 이미 지난 알림을 운전자에게 띄우면 오히려 위험하다.
    const { expiresAt } = message;
    if (expiresAt !== undefined) {
      const expiresAtMs = typeof expiresAt === 'string' ? Date.parse(expiresAt) : Number.NaN;
      if (Number.isNaN(expiresAtMs)) {
        this.logger.warn(
          `expiresAt 형식 오류(폐기): eventKey=${eventKey} expiresAt=${String(expiresAt)}`,
        );
        return { ...base, status: 'INVALID_EVENT', reason: 'expiresAt 형식 오류' };
      }
      if (expiresAtMs <= Date.now()) {
        this.logger.warn(`만료된 알림 폐기: eventKey=${eventKey} expiresAt=${expiresAt}`);
        return { ...base, status: 'EXPIRED', reason: 'expired' };
      }
    }
    return this.sender.sendToVehicle(targetVehicleId, message, eventKey);
  }
}
