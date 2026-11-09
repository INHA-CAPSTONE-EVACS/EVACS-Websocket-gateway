import { Injectable, Logger } from '@nestjs/common';
import type { DeliveryResult, YieldAlertEvent, YieldAlertMessage } from '../contracts/alert.contracts';
import { WsMessageSender } from './ws-message.sender';

/** 양보 알림 이벤트의 유효성을 검증하고 전송을 요청한다. */
@Injectable()
export class AlertMessageService {
  private readonly logger = new Logger(AlertMessageService.name);

  constructor(private readonly sender: WsMessageSender) {}

  async deliver(event: YieldAlertEvent): Promise<DeliveryResult> {
    const invalidReason = this.validate(event);
    if (invalidReason) {
      this.logger.warn(`유효하지 않은 알림 이벤트: ${invalidReason}`);
      return {
        status: 'INVALID_EVENT',
        alertId: event.alertId ?? 'unknown',
        vehicleId: event.vehicleId ?? 'unknown',
        delivered: false,
        reason: invalidReason,
      };
    }
    if (Date.parse(event.expiresAt) <= Date.now()) {
      // 이미 지난 알림을 운전자에게 띄우면 오히려 위험하다. 전송하지 않고 소비만 한다.
      this.logger.warn(`만료된 알림 폐기: alertId=${event.alertId} expiresAt=${event.expiresAt}`);
      return {
        status: 'EXPIRED',
        alertId: event.alertId,
        vehicleId: event.vehicleId,
        delivered: false,
        reason: 'expired',
      };
    }
    return this.sender.sendToVehicle(event.vehicleId, this.createAlertMessage(event));
  }

  createAlertMessage(event: YieldAlertEvent): YieldAlertMessage {
    return {
      type: 'YIELD_ALERT_ISSUED',
      alertId: event.alertId,
      alertVersion: event.alertVersion,
      expiresAt: event.expiresAt,
      details: event.details,
    };
  }

  private validate(event: YieldAlertEvent): string | undefined {
    if (!event?.alertId || typeof event.alertId !== 'string') return 'alertId 누락';
    if (!event.vehicleId || typeof event.vehicleId !== 'string') return 'vehicleId 누락';
    if (!Number.isFinite(event.alertVersion)) return 'alertVersion 형식 오류';
    if (!event.expiresAt || Number.isNaN(Date.parse(event.expiresAt))) return 'expiresAt 형식 오류';
    return undefined;
  }
}
