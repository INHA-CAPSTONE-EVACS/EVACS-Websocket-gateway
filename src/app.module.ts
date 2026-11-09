import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { AlertModule } from './alert/alert.module';
import { configuration } from './config/configuration';
import { LocationModule } from './location/location.module';
import { MessagingModule } from './messaging/messaging.module';
import { SessionModule } from './session/session.module';
import { WsModule } from './ws/ws.module';

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      // 프로세스 cwd 기준. 레포 루트에서 실행한다고 가정한다.
      envFilePath: ['.env'],
      load: [configuration],
      cache: true,
    }),
    SessionModule,
    MessagingModule,
    AlertModule,
    LocationModule,
    WsModule,
  ],
})
export class AppModule {}
