import { Module } from '@nestjs/common';
import { MessagingModule } from '../messaging/messaging.module';
import { LocationMessageService } from './location-message.service';

@Module({
  imports: [MessagingModule],
  providers: [LocationMessageService],
  exports: [LocationMessageService],
})
export class LocationModule {}
