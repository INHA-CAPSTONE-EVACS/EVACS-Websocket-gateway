import { Module } from '@nestjs/common';
import { SessionModule } from '../session/session.module';
import { AlertMessageService } from './alert-message.service';
import { WsMessageSender } from './ws-message.sender';

@Module({
  imports: [SessionModule],
  providers: [WsMessageSender, AlertMessageService],
  exports: [AlertMessageService, WsMessageSender],
})
export class AlertModule {}
