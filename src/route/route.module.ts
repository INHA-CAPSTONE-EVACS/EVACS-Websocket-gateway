import { Module } from '@nestjs/common';
import { SessionModule } from '../session/session.module';
import { RouteMessageSender } from './route-message.sender';

@Module({
  imports: [SessionModule],
  providers: [RouteMessageSender],
  exports: [RouteMessageSender],
})
export class RouteModule {}
