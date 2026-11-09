import { Inject, Logger } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayConnection,
  OnGatewayDisconnect,
  SubscribeMessage,
  WebSocketGateway,
} from '@nestjs/websockets';
import type { Socket } from 'socket.io';
import { SESSION_REGISTRY } from '../contracts/messaging.contracts';
import type { LocationAck } from '../contracts/location.contracts';
import { VEHICLE_DATA_KEY, type VehicleContext } from '../contracts/vehicle.contracts';
import { LocationMessageService } from '../location/location-message.service';
import { validateLocationDto } from '../location/location.validator';
import type { SessionRegistry } from '../session/session-registry.interface';

export const LOCATION_UPDATE_EVENT = 'location.update';
export const CONNECTION_READY_EVENT = 'connection.ready';

/**
 * 클라이언트의 WebSocket 연결 수립, 위치 메시지 수신, 연결 종료를 처리한다.
 * 도메인 판단은 하지 않고 세션/검증/위임만 담당한다.
 */
@WebSocketGateway({ cors: { origin: '*' } })
export class WsGateway implements OnGatewayConnection, OnGatewayDisconnect {
  private readonly logger = new Logger(WsGateway.name);

  constructor(
    @Inject(SESSION_REGISTRY) private readonly sessionRegistry: SessionRegistry,
    private readonly locationMessageService: LocationMessageService,
  ) {}

  handleConnection(socket: Socket): void {
    const context = this.readVehicleContext(socket);
    if (!context) {
      // 식별 정보가 없으면 어떤 차량의 세션인지 알 수 없어 등록 자체가 불가능하다.
      this.logger.warn(`식별 정보 누락으로 연결 종료: socketId=${socket.id}`);
      socket.disconnect(true);
      return;
    }

    socket.data[VEHICLE_DATA_KEY] = context;
    const previousSocket = this.sessionRegistry.register(context.vehicleId, socket);
    // 같은 차량의 이전 연결은 즉시 끊는다. 두 소켓이 살아 있으면 알림이 어디로 갈지 알 수 없다.
    if (previousSocket) previousSocket.disconnect(true);

    socket.emit(CONNECTION_READY_EVENT, {
      vehicleId: context.vehicleId,
      vehicleType: context.vehicleType,
      connectedAt: context.connectedAt,
    });
    this.logger.log(`연결 수립: vehicleId=${context.vehicleId} socketId=${socket.id}`);
  }

  @SubscribeMessage(LOCATION_UPDATE_EVENT)
  async handleLocation(
    @ConnectedSocket() socket: Socket,
    @MessageBody() body: unknown,
  ): Promise<LocationAck> {
    const context = socket.data[VEHICLE_DATA_KEY] as VehicleContext | undefined;
    if (!context) return { status: 'REJECTED', sequence: -1, reason: 'no_session' };
    // 재연결 직후 이전 소켓이 흘려보낸 지연 메시지를 걸러낸다.
    if (!this.sessionRegistry.isCurrent(context.vehicleId, socket.id)) {
      return { status: 'REJECTED', sequence: -1, reason: 'stale_session' };
    }

    const validation = validateLocationDto(body);
    if (!validation.valid) {
      this.logger.warn(`위치 DTO 검증 실패: vehicleId=${context.vehicleId} ${validation.reason}`);
      return { status: 'REJECTED', sequence: -1, reason: validation.reason };
    }

    const result = await this.locationMessageService.handleLocation(context, validation.value);
    return result.accepted
      ? { status: 'ACCEPTED', sequence: result.sequence }
      : { status: 'REJECTED', sequence: result.sequence, reason: result.reason };
  }

  handleDisconnect(socket: Socket): void {
    const context = socket.data[VEHICLE_DATA_KEY] as VehicleContext | undefined;
    if (!context) return;
    const removed = this.sessionRegistry.remove(context.vehicleId, socket.id);
    this.logger.log(`연결 종료: vehicleId=${context.vehicleId} socketId=${socket.id} removed=${removed}`);
  }

  /** 핸드셰이크(query 우선, auth 보조)에서 차량 식별 정보를 읽는다. */
  private readVehicleContext(socket: Socket): VehicleContext | undefined {
    const query = socket.handshake.query ?? {};
    const auth = (socket.handshake.auth ?? {}) as Record<string, unknown>;
    const pick = (key: string): string | undefined => {
      const fromQuery = query[key];
      const raw = Array.isArray(fromQuery) ? fromQuery[0] : (fromQuery ?? auth[key]);
      return typeof raw === 'string' && raw.trim() ? raw.trim() : undefined;
    };
    const vehicleId = pick('vehicleId');
    const vehicleType = pick('vehicleType');
    if (!vehicleId || !vehicleType) return undefined;
    return { vehicleId, vehicleType, socketId: socket.id, connectedAt: new Date().toISOString() };
  }
}
