export interface RoutePayload {
  dispatchId: string;
  targetVehicleId: string;
  routeVersion: number;
  destination: { latitude: number; longitude: number };
  waypoints: Array<{ latitude: number; longitude: number }>;
  roadSegments?: string[];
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

export interface RouteMessage {
  type: 'EMERGENCY_ROUTE_UPDATED';
  dispatchId: string;
  eventId: string;
  routeVersion: number;
  details: Pick<
    RoutePayload,
    'destination' | 'waypoints' | 'roadSegments' | 'congestedSegments' | 'estimatedTravelSeconds'
  >;
}

export type StreamEntry = [string, string[]];
