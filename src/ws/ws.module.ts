import { Module } from '@nestjs/common';
import { LocationModule } from '../location/location.module';
import { SessionModule } from '../session/session.module';
import { WsGateway } from './ws.gateway';

@Module({
  imports: [SessionModule, LocationModule],
  providers: [WsGateway],
})
export class WsModule {}
