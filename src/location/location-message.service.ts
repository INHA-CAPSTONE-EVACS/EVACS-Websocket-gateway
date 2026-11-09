import { randomUUID } from 'node:crypto';
import { Inject, Injectable, Logger } from '@nestjs/common';
import { EVENT_PUBLISHER } from '../contracts/messaging.contracts';
import type { EventPublisher } from '../contracts/messaging.contracts';
import type {
  LocationProcessResult,
  LocationUpdatePayload,
  LocationUpdatedEvent,
} from '../contracts/location.contracts';
import type { VehicleContext } from '../contracts/vehicle.contracts';

/** 차량 위치를 내부 이벤트 DTO로 변환하고 메시지 브로커로 발행 요청한다. */
@Injectable()
export class LocationMessageService {
  private readonly logger = new Logger(LocationMessageService.name);

  constructor(@Inject(EVENT_PUBLISHER) private readonly publisher: EventPublisher) {}

  async handleLocation(context: VehicleContext, dto: LocationUpdatePayload): Promise<LocationProcessResult> {
    const event = this.createLocationEvent(context, dto);
    try {
      const receipt = await this.publisher.publish(event);
      return { accepted: true, sequence: dto.sequence, eventId: event.eventId, messageId: receipt.messageId };
    } catch (error) {
      // 발행 실패를 ACCEPTED로 돌려주면 클라이언트가 유실을 모른다. 그대로 거절한다.
      this.logger.error(`위치 이벤트 발행 실패: vehicleId=${context.vehicleId} ${String(error)}`);
      return { accepted: false, sequence: dto.sequence, reason: 'publish_failed' };
    }
  }

  createLocationEvent(context: VehicleContext, dto: LocationUpdatePayload): LocationUpdatedEvent {
    return {
      eventId: randomUUID(),
      // 소켓 세션의 vehicleId를 신뢰한다. payload의 vehicleId는 위조 가능하다.
      vehicleId: context.vehicleId,
      vehicleType: context.vehicleType,
      latitude: dto.latitude,
      longitude: dto.longitude,
      speedMps: dto.speedMps,
      headingDegrees: dto.headingDegrees,
      laneIndex: dto.laneIndex,
      laneCount: dto.laneCount,
      measuredAt: dto.measuredAt,
      sequence: dto.sequence,
      occurredAt: new Date().toISOString(),
    };
  }
}
