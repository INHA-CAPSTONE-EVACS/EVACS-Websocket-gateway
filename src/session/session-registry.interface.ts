import type { Socket } from 'socket.io';

/**
 * 세션 관리 인터페이스.
 * 구현체가 바뀌어도(로컬 메모리 → 분산 저장소) Gateway/Sender는 영향받지 않는다.
 */
export interface SessionRegistry {
  /** 세션을 등록하고, 같은 차량의 기존 연결이 있었다면 그 Socket을 반환한다. */
  register(vehicleId: string, socket: Socket): Socket | undefined;
  /** 차량 ID로 활성 Socket을 조회한다. */
  find(vehicleId: string): Socket | undefined;
  /** 요청을 보낸 Socket이 해당 차량의 현재 활성 세션인지 확인한다. */
  isCurrent(vehicleId: string, socketId: string): boolean;
  /** 현재 등록된 Socket ID와 일치하는 경우에만 제거한다. */
  remove(vehicleId: string, socketId: string): boolean;
  /** 현재 활성 세션 수(운영 점검용). */
  size(): number;
}
