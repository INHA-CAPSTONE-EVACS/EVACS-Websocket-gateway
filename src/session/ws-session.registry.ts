import { Injectable, Logger } from '@nestjs/common';
import type { Socket } from 'socket.io';
import type { SessionRegistry } from './session-registry.interface';

/**
 * 차량 ID를 기준으로 실제 Socket 객체를 서버 메모리에 관리하는 구현체.
 *
 * 단일 인스턴스 전제다. 수평 확장 시에는 같은 인터페이스로 공유 저장소 구현을 추가하고
 * 알림 전송을 소유 인스턴스로 라우팅해야 한다.
 */
@Injectable()
export class WsSessionRegistry implements SessionRegistry {
  private readonly logger = new Logger(WsSessionRegistry.name);
  private readonly sessions = new Map<string, Socket>();

  register(vehicleId: string, socket: Socket): Socket | undefined {
    const previous = this.sessions.get(vehicleId);
    this.sessions.set(vehicleId, socket);
    if (previous && previous.id !== socket.id) {
      this.logger.warn(`중복 연결 감지: vehicleId=${vehicleId} previous=${previous.id} current=${socket.id}`);
      return previous;
    }
    return undefined;
  }

  find(vehicleId: string): Socket | undefined {
    return this.sessions.get(vehicleId);
  }

  isCurrent(vehicleId: string, socketId: string): boolean {
    return this.sessions.get(vehicleId)?.id === socketId;
  }

  remove(vehicleId: string, socketId: string): boolean {
    // 재연결로 이미 새 Socket이 등록된 경우, 늦게 도착한 이전 소켓의 disconnect가
    // 현재 세션을 지우지 않도록 ID가 일치할 때만 제거한다.
    if (this.sessions.get(vehicleId)?.id !== socketId) return false;
    return this.sessions.delete(vehicleId);
  }

  size(): number {
    return this.sessions.size;
  }
}
