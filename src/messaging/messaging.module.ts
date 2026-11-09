import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AlertModule } from '../alert/alert.module';
import type { AppConfig } from '../config/configuration';
import { EVENT_PUBLISHER, EVENT_SUBSCRIBER } from '../contracts/messaging.contracts';
import { RedisClient, REDIS_CONFIG, type RedisConfig } from './redis.client';
import { RedisEventPublisher } from './redis-event.publisher';
import { RedisEventSubscriber } from './redis-event.subscriber';

function loadRedisConfig(config: ConfigService<AppConfig, true>): RedisConfig {
  return config.get('redis', { infer: true });
}

@Module({
  imports: [AlertModule],
  providers: [
    { provide: REDIS_CONFIG, useFactory: loadRedisConfig, inject: [ConfigService] },
    RedisClient,
    { provide: EVENT_PUBLISHER, useClass: RedisEventPublisher },
    { provide: EVENT_SUBSCRIBER, useClass: RedisEventSubscriber },
  ],
  exports: [EVENT_PUBLISHER, EVENT_SUBSCRIBER, RedisClient, REDIS_CONFIG],
})
export class MessagingModule {}
