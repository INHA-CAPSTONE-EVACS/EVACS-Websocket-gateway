export interface RoutePayload {
  dispatchId: string;
  targetVehicleId: string;
  routeVersion: number;
  destination: { latitude: number; longitude: number };
  waypoints: Array<{ latitude: number; longitude: number }>;
  congestedSegments: string[];
  estimatedTravelSeconds: number;
}

export interface RouteUpdateEvent {
  eventId: string;
  eventType: 'ROUTE_UPDATE_REQUESTED';
  schemaVersion: 1;
  occurredAt: string;
  producer: 'emergency-worker';
  payload: RoutePayload;
}

/**
 * 클라이언트로 보내는 메시지. 이 모양은 경로 전용 스트림 소비자(Gateway) 소유다 —
 * SoT 가이드가 소켓 메시지 형식을 Gateway 책임으로 두고, 계약에 명시된 필드만 내보낸다.
 */
export interface RouteMessage {
  type: 'EMERGENCY_ROUTE_UPDATED';
  dispatchId: string;
  eventId: string;
  routeVersion: number;
  details: Pick<
    RoutePayload,
    'destination' | 'waypoints' | 'congestedSegments' | 'estimatedTravelSeconds'
  >;
}

export type StreamEntry = [string, string[]];
