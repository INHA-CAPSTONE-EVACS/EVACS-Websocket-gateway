import { Injectable, Logger } from '@nestjs/common';
import type { EventPublisher, PublishReceipt } from '../contracts/messaging.contracts';
import type { LocationUpdatedEvent } from '../contracts/location.contracts';
import { RedisClient, type SnapshotPipeline } from './redis.client';

/**
 * Redis Stream(XADD) 기반 EventPublisher 구현.
 * 반환되는 messageId는 Stream entry id이며, 소비 측 추적에 그대로 쓸 수 있다.
 *
 * 스트림 추가와 함께 차량별 "최신 위치" 스냅샷 해시를 제자리 갱신한다.
 *   - 스트림: 소비자에게 변화를 밀어 주는 이벤트 로그. 백엔드가 XREADGROUP으로 읽는다.
 *   - 해시: 차량당 필드 1개. 같은 차량이 다시 보고하면 덮어쓰므로 차량 수만큼만 메모리를 쓴다.
 *     "지금 이 차량 어디 있나"를 알려면 스트림을 되감지 않고 HGET 한 번으로 끝난다.
 * 두 쓰기는 파이프라인으로 묶어 1왕복에 보낸다.
 *
 * 스트림은 MAXLEN 근사 트림으로 상한을 둔다. 트림이 없으면 소비자가 붙기 전까지
 * 무한히 쌓인다.
 */
@Injectable()
export class RedisEventPublisher implements EventPublisher {
  private readonly logger = new Logger(RedisEventPublisher.name);

  constructor(private readonly redis: RedisClient) {}

  async publish(event: LocationUpdatedEvent): Promise<PublishReceipt> {
    const { locationStream, locationSnapshotKey, locationStreamMaxLen } = this.redis.config;
    const payload = JSON.stringify(event);

    const results = await (
      this.redis
        .connect()
        .pipeline()
        // '~'는 근사 트림이다. 정확히 N개로 자르려 매크로 노드를 쪼개지 않아 훨씬 싸다.
        .xadd(
          locationStream,
          'MAXLEN',
          '~',
          locationStreamMaxLen,
          '*',
          'eventId',
          event.eventId,
          'vehicleId',
          event.vehicleId,
          'payload',
          payload,
        ) as SnapshotPipeline
    )
      // 스냅샷은 더 새로운 값일 때만 덮는다. 동시 처리로 도달 순서가 뒤바뀌어도 역행하지 않는다.
      .hsetIfNewer(locationSnapshotKey, event.vehicleId, payload, event.occurredAt)
      .exec();

    if (!results) throw new Error('파이프라인이 결과를 반환하지 않았습니다');
    const [xaddError, messageId] = results[0] as [Error | null, string | null];
    if (xaddError) throw xaddError;
    const [snapshotError, written] = results[1] as [Error | null, number];
    if (snapshotError) throw snapshotError;
    if (!messageId) throw new Error('브로커가 메시지 ID를 반환하지 않았습니다');

    if (written === 0) {
      // 스트림에는 남지만 "현재 위치"로는 채택되지 않았다는 뜻이다.
      this.logger.debug(`스냅샷 갱신 생략(더 새로운 위치 있음): vehicleId=${event.vehicleId}`);
    }
    this.logger.debug(`위치 이벤트 발행: vehicleId=${event.vehicleId} messageId=${messageId}`);
    return { messageId, publishedAt: new Date().toISOString() };
  }
}
