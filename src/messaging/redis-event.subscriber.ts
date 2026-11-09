import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { EventSubscriber } from '../contracts/messaging.contracts';
import type { YieldAlertEvent } from '../contracts/alert.contracts';
import type { AppConfig } from '../config/configuration';
import { AlertMessageService } from '../alert/alert-message.service';
import { RedisClient } from './redis.client';

type StreamEntry = [id: string, fields: string[]];
type StreamResponse = [stream: string, entries: StreamEntry[]][] | null;

/**
 * Redis Stream 소비자 그룹 기반 EventSubscriber 구현.
 *
 * 소비자 그룹을 쓰는 이유는 acknowledge()가 필요하기 때문이다. Pub/Sub은 ack이 없어
 * 전송 실패한 알림이 그대로 유실된다. XACK하지 않은 메시지는 PEL에 남아 재전달된다.
 */
@Injectable()
export class RedisEventSubscriber implements EventSubscriber, OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(RedisEventSubscriber.name);
  private running = false;
  private loop?: Promise<void>;

  constructor(
    private readonly redis: RedisClient,
    private readonly alertMessageService: AlertMessageService,
    private readonly config: ConfigService<AppConfig, true>,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    if (!this.config.get('subscriber.autostart', { infer: true })) return;
    await this.start();
  }

  async start(): Promise<void> {
    if (this.running) return;
    const { alertStream, alertGroup } = this.redis.config;
    const client = this.redis.connect();
    try {
      // MKSTREAM: 스트림이 아직 없어도 그룹을 만들어 둔다.
      await client.xgroup('CREATE', alertStream, alertGroup, '$', 'MKSTREAM');
    } catch (error) {
      if (!String(error).includes('BUSYGROUP')) throw error;
    }
    this.running = true;
    this.loop = this.consume();
    this.logger.log(`양보 알림 구독 시작: stream=${alertStream} group=${alertGroup}`);
  }

  private async consume(): Promise<void> {
    const { alertStream, alertGroup, consumerName, blockMs } = this.redis.config;
    const client = this.redis.connectBlocking();
    while (this.running) {
      try {
        const response = (await client.xreadgroup(
          'GROUP',
          alertGroup,
          consumerName,
          'COUNT',
          10,
          'BLOCK',
          blockMs,
          'STREAMS',
          alertStream,
          '>',
        )) as StreamResponse;
        if (!response) continue;
        for (const [, entries] of response) {
          for (const [id, fields] of entries) {
            const event = this.parse(id, fields);
            if (!event) {
              // 역직렬화 불가 메시지는 영구 실패다. 재전달해도 같으므로 ack하고 버린다.
              await this.acknowledge(id);
              continue;
            }
            await this.onMessage(event);
          }
        }
      } catch (error) {
        if (!this.running) return;
        this.logger.error(`알림 수신 루프 오류: ${String(error)}`);
        await new Promise(resolve => setTimeout(resolve, 1000));
      }
    }
  }

  private parse(deliveryId: string, fields: string[]): YieldAlertEvent | undefined {
    const map = new Map<string, string>();
    for (let i = 0; i + 1 < fields.length; i += 2) map.set(fields[i], fields[i + 1]);
    const raw = map.get('payload');
    if (!raw) {
      this.logger.warn(`payload 필드가 없는 알림 메시지: ${deliveryId}`);
      return undefined;
    }
    try {
      return { ...(JSON.parse(raw) as Omit<YieldAlertEvent, 'deliveryId'>), deliveryId };
    } catch {
      this.logger.warn(`알림 payload 파싱 실패: ${deliveryId}`);
      return undefined;
    }
  }

  async onMessage(event: YieldAlertEvent): Promise<void> {
    try {
      const result = await this.alertMessageService.deliver(event);
      // 전송에 성공했거나, 재시도해도 결과가 같은 영구 실패(세션 없음/만료/형식 오류)면 ack한다.
      if (result.delivered || result.status !== 'SOCKET_CLOSED') {
        await this.acknowledge(event.deliveryId);
      } else {
        this.logger.warn(`알림 재전달 대기: alertId=${event.alertId} status=${result.status}`);
      }
    } catch (error) {
      // 일시적 장애로 보고 ack하지 않는다 → PEL에 남아 재전달된다.
      this.logger.error(`알림 처리 예외(ack 보류): alertId=${event.alertId} ${String(error)}`);
    }
  }

  async acknowledge(deliveryId: string): Promise<void> {
    const { alertStream, alertGroup } = this.redis.config;
    await this.redis.connect().xack(alertStream, alertGroup, deliveryId);
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    // 블로킹 중인 XREADGROUP을 끊어 루프를 즉시 빠져나오게 한다.
    this.redis.connectBlocking().disconnect();
    await this.loop?.catch(() => undefined);
    this.loop = undefined;
    this.logger.log('양보 알림 구독 종료');
  }

  async onModuleDestroy(): Promise<void> {
    await this.stop();
  }
}
