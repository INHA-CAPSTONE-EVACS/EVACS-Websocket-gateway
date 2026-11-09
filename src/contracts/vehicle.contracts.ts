/**
 * 차량 세션 컨텍스트.
 * WS 핸드셰이크에서 읽어 `socket.data.vehicle`에 보관하며, 이후 모든 메시지 처리의 기준이 된다.
 */
export interface VehicleContext {
  vehicleId: string;
  vehicleType: string;
  /** 세션 소유권 판별용. 재연결 시 이전 소켓의 잔여 메시지를 거르는 데 쓴다. */
  socketId: string;
  connectedAt: string;
}

/** WsGateway가 socket.data에 저장할 때 쓰는 키. */
export const VEHICLE_DATA_KEY = 'vehicle' as const;
