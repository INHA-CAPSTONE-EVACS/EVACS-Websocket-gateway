import { RouteUpdateEvent } from '../contracts/route.contracts';

export function parseRouteUpdate(
  entryId: string,
  fields: string[],
): { eventKey: string; event: RouteUpdateEvent } {
  const invalid = (reason: string): never => {
    throw new Error(`invalid route entry ${entryId}: ${reason}`);
  };
  if (!Array.isArray(fields) || fields.length % 2 !== 0) {
    invalid('fields must contain key/value pairs');
  }
  const values = new Map<string, string>();
  for (let index = 0; index < fields.length; index += 2) {
    const key = fields[index]!;
    const value = fields[index + 1]!;
    if (typeof key !== 'string' || typeof value !== 'string') invalid('fields must be strings');
    if (values.has(key)) invalid(`duplicate Redis field: ${key}`);
    values.set(key, value);
  }
  const eventKey = values.get('eventKey');
  const rawEvent = values.get('event');
  if (!isNonBlankString(eventKey) || !isNonBlankString(rawEvent)) {
    return invalid('eventKey and event are required');
  }
  let event: unknown;
  try {
    event = JSON.parse(rawEvent);
  } catch {
    return invalid('event must be valid JSON');
  }
  if (!isObject(event)) return invalid('event must be an object');
  if (event.eventId !== eventKey) invalid('eventId must equal eventKey');
  if (event.eventType !== 'ROUTE_UPDATE_REQUESTED' || event.schemaVersion !== 1
    || event.producer !== 'emergency-worker') invalid('unsupported event envelope');
  if (typeof event.occurredAt !== 'string'
    || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(event.occurredAt)
    || !Number.isFinite(Date.parse(event.occurredAt))
    || new Date(event.occurredAt).toISOString() !== event.occurredAt) {
    invalid('occurredAt must be a canonical millisecond UTC timestamp');
  }
  const payload = event.payload;
  if (!isObject(payload)) return invalid('payload must be an object');
  if (!isNonBlankString(payload.dispatchId) || !isNonBlankString(payload.targetVehicleId)) {
    invalid('dispatchId and targetVehicleId must be nonblank strings');
  }
  if (!isSafeIntegerAtLeast(payload.routeVersion, 1)
    || !isSafeIntegerAtLeast(payload.estimatedTravelSeconds, 0)) {
    invalid('routeVersion/estimatedTravelSeconds must be safe integers in range');
  }
  if (!isCoordinate(payload.destination) || !Array.isArray(payload.waypoints)
    || payload.waypoints.length === 0 || !payload.waypoints.every(isCoordinate)) {
    invalid('destination and nonempty waypoints must contain valid coordinates');
  }
  if (!Array.isArray(payload.congestedSegments)
    || !payload.congestedSegments.every((segment: unknown) => typeof segment === 'string')) {
    invalid('congestedSegments must be a string array');
  }
  if (payload.roadSegments !== undefined
    && (!Array.isArray(payload.roadSegments) || !payload.roadSegments.every(isNonBlankString))) {
    invalid('roadSegments must be an array of nonblank strings');
  }
  return { eventKey, event: event as unknown as RouteUpdateEvent };
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isNonBlankString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

function isSafeIntegerAtLeast(value: unknown, minimum: number): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= minimum;
}

function isCoordinate(value: unknown): boolean {
  return isObject(value)
    && typeof value.latitude === 'number' && Number.isFinite(value.latitude)
    && value.latitude >= -90 && value.latitude <= 90
    && typeof value.longitude === 'number' && Number.isFinite(value.longitude)
    && value.longitude >= -180 && value.longitude <= 180;
}
