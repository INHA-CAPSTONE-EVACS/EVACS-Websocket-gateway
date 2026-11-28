import type { LocationUpdatedEvent } from './location.contracts';
import type { AlertStreamEvent } from './alert.contracts';

export interface PublishReceipt {
  messageId: string;
  publishedAt: string;
}

/**
 * 이벤트 발행 추상화.
 * 특정 메시지 브로커에 종속되지 않도록 인터페이스로 두고, 구현만 교체한다.
 */
export interface EventPublisher {
  publish(event: LocationUpdatedEvent): Promise<PublishReceipt>;
}

/** 브로커로부터 알림 스트림 이벤트를 수신한다. */
export interface EventSubscriber {
  start(): Promise<void>;
  onMessage(event: AlertStreamEvent): Promise<void>;
  acknowledge(deliveryId: string): Promise<void>;
  stop(): Promise<void>;
}

export const EVENT_PUBLISHER = Symbol('EventPublisher');
export const EVENT_SUBSCRIBER = Symbol('EventSubscriber');
export const SESSION_REGISTRY = Symbol('SessionRegistry');
