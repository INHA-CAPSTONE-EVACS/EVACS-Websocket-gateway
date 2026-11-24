import { parseRouteUpdate } from '../src/route/route-event.parser';

function validEvent() {
  return {
    eventId: 'dispatch-42:route:3:ROUTE_UPDATE_REQUESTED:ambulance-7',
    eventType: 'ROUTE_UPDATE_REQUESTED',
    schemaVersion: 1,
    occurredAt: '2026-11-23T09:00:00.000Z',
    producer: 'emergency-worker',
    payload: {
      dispatchId: 'dispatch-42',
      targetVehicleId: 'ambulance-7',
      routeVersion: 3,
      destination: { latitude: 37.451, longitude: 126.656 },
      waypoints: [{ latitude: 37.452, longitude: 126.657 }],
      congestedSegments: ['edge-a'],
      estimatedTravelSeconds: 95,
    },
  };
}

function fieldsFor(event: unknown, eventKey = validEvent().eventId): string[] {
  return ['eventKey', eventKey, 'event', JSON.stringify(event)];
}

describe('parseRouteUpdate', () => {
  it.each([
    ['odd field count', ['eventKey', validEvent().eventId, 'event']],
    ['duplicate field', [...fieldsFor(validEvent()), 'eventKey', validEvent().eventId]],
    ['duplicate unknown field', [...fieldsFor(validEvent()), 'extra', 'a', 'extra', 'b']],
    ['missing eventKey', ['event', JSON.stringify(validEvent())]],
    ['empty eventKey', fieldsFor(validEvent(), '')],
    ['blank eventKey', fieldsFor({ ...validEvent(), eventId: '  ' }, '  ')],
    ['empty event', ['eventKey', validEvent().eventId, 'event', '']],
    ['legacy payload', ['eventKey', validEvent().eventId, 'payload', JSON.stringify(validEvent().payload)]],
    ['malformed JSON', ['eventKey', validEvent().eventId, 'event', '{']],
  ])('rejects %s', (_name, fields) => {
    expect(() => parseRouteUpdate('123-0', fields)).toThrow();
  });

  it.each([
    ['null envelope', null],
    ['array envelope', []],
    ['string envelope', 'event'],
    ['numeric envelope', 1],
    ['missing eventId', { ...validEvent(), eventId: undefined }],
    ['mismatched eventId', { ...validEvent(), eventId: 'other' }],
    ['wrong eventType', { ...validEvent(), eventType: 'YIELD_ALERT_CREATED' }],
    ['wrong schemaVersion', { ...validEvent(), schemaVersion: 2 }],
    ['string schemaVersion', { ...validEvent(), schemaVersion: '1' }],
    ['wrong producer', { ...validEvent(), producer: 'other' }],
    ...[undefined, null, 123, '', 'invalid', '2026-11-23T09:00:00Z',
      '2026-11-23T09:00:00.000+00:00', '2026-11-23T09:00:00.0000Z',
      '2026-02-30T09:00:00.000Z'].map((occurredAt): [string, unknown] => [
      `invalid occurredAt ${occurredAt}`, { ...validEvent(), occurredAt },
    ]),
  ])('rejects %s', (_name, event) => {
    expect(() => parseRouteUpdate('123-0', fieldsFor(event))).toThrow();
  });

  it('preserves identifiers verbatim rather than trimming them', () => {
    const event = validEvent();
    event.eventId = ' event-key ';
    event.payload.dispatchId = ' dispatch-42 ';
    event.payload.targetVehicleId = ' ambulance-7 ';
    expect(parseRouteUpdate('123-0', fieldsFor(event, event.eventId))).toEqual({
      eventKey: ' event-key ', event,
    });
  });

  it.each([
    ...[undefined, null, [], 'payload'].map((payload): [string, unknown] => [
      `invalid payload ${payload}`, { ...validEvent(), payload },
    ]),
    ...['dispatchId', 'targetVehicleId'].flatMap((key) =>
      [undefined, null, 1, '', ' \t\n'].map((value): [string, unknown] => [
        `invalid ${key} ${value}`, {
          ...validEvent(), payload: { ...validEvent().payload, [key]: value },
        },
      ])),
    ...['routeVersion', 'estimatedTravelSeconds'].flatMap((key) =>
      [undefined, null, '1', -1, 1.5, Number.MAX_SAFE_INTEGER + 1, Infinity, NaN,
        ...(key === 'routeVersion' ? [0] : [])].map((value): [string, unknown] => [
        `invalid ${key} ${value}`, {
          ...validEvent(), payload: { ...validEvent().payload, [key]: value },
        },
      ])),
    ...[undefined, null, [], {}, { latitude: '0', longitude: 0 },
      { latitude: 0 }, { latitude: 90.1, longitude: 0 },
      { latitude: -90.1, longitude: 0 }, { latitude: 0, longitude: 180.1 },
      { latitude: 0, longitude: -180.1 }, { latitude: NaN, longitude: 0 },
      { latitude: 0, longitude: Infinity }].flatMap((point) =>
      ['destination', 'waypoints'].map((key): [string, unknown] => [
        `invalid ${key} ${JSON.stringify(point)}`, {
          ...validEvent(), payload: {
            ...validEvent().payload, [key]: key === 'waypoints' ? [point] : point,
          },
        },
      ])),
    ...[undefined, null, {}, [], 'waypoints'].map((waypoints): [string, unknown] => [
      `invalid waypoints ${JSON.stringify(waypoints)}`, {
        ...validEvent(), payload: { ...validEvent().payload, waypoints },
      },
    ]),
    ...[undefined, null, 'edge-a', {}, [1], ['edge-a', null]].map((congestedSegments): [string, unknown] => [
      `invalid congestedSegments ${JSON.stringify(congestedSegments)}`, {
        ...validEvent(), payload: { ...validEvent().payload, congestedSegments },
      },
    ]),
  ])('rejects %s', (_name, event) => {
    expect(() => parseRouteUpdate('123-0', fieldsFor(event))).toThrow();
  });

  it('accepts inclusive coordinate boundaries, safe integer limits, and empty congestion', () => {
    const event = validEvent();
    event.payload.destination = { latitude: -90, longitude: -180 };
    event.payload.waypoints = [{ latitude: 90, longitude: 180 }];
    event.payload.routeVersion = Number.MAX_SAFE_INTEGER;
    event.payload.estimatedTravelSeconds = 0;
    event.payload.congestedSegments = [];
    expect(parseRouteUpdate('123-0', fieldsFor(event)).event).toEqual(event);
    event.payload.estimatedTravelSeconds = Number.MAX_SAFE_INTEGER;
    event.payload.congestedSegments = ['', ' edge-a '];
    expect(parseRouteUpdate('456-0', fieldsFor(event)).event).toEqual(event);
  });

  it('parses the event envelope using eventKey, not the Redis entry ID', () => {
    const event = validEvent();
    expect(parseRouteUpdate('123-0', fieldsFor(event))).toEqual({
      eventKey: event.eventId,
      event,
    });
  });
});
