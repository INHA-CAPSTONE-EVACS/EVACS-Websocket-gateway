import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AlertModule } from '../alert/alert.module';
import type { AppConfig } from '../config/configuration';
import { EVENT_PUBLISHER, EVENT_SUBSCRIBER } from '../contracts/messaging.contracts';
import { RedisClient, REDIS_CONFIG, type RedisConfig } from './redis.client';
import { RedisEventPublisher } from './redis-event.publisher';
import { RedisEventSubscriber } from './redis-event.subscriber';
import { RedisRouteSubscriber } from './redis-route.subscriber';
import { RouteModule } from '../route/route.module';
import { RouteStateStore } from '../route/route-state.store';
import { RouteMessageService } from '../route/route-message.service';

function loadRedisConfig(config: ConfigService<AppConfig, true>): RedisConfig {
  return config.get('redis', { infer: true });
}

@Module({
  imports: [AlertModule, RouteModule],
  providers: [
    { provide: REDIS_CONFIG, useFactory: loadRedisConfig, inject: [ConfigService] },
    RedisClient,
    RouteStateStore,
    RouteMessageService,
    RedisRouteSubscriber,
    { provide: EVENT_PUBLISHER, useClass: RedisEventPublisher },
    { provide: EVENT_SUBSCRIBER, useClass: RedisEventSubscriber },
  ],
  exports: [EVENT_PUBLISHER, EVENT_SUBSCRIBER, RedisClient, REDIS_CONFIG, RedisRouteSubscriber],
})
export class MessagingModule {}
