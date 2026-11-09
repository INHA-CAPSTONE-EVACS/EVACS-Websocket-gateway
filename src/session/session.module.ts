import { Module } from '@nestjs/common';
import { SESSION_REGISTRY } from '../contracts/messaging.contracts';
import { WsSessionRegistry } from './ws-session.registry';

@Module({
  providers: [{ provide: SESSION_REGISTRY, useClass: WsSessionRegistry }],
  exports: [SESSION_REGISTRY],
})
export class SessionModule {}
