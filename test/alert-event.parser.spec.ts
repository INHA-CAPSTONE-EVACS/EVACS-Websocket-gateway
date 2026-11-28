import { parseAlertEvent } from '../src/alert/alert-event.parser';

// Worker의 `decisionEventKey`: {dispatchId}:{decisionVersion}:{eventType}:{targetVehicleId}
const EVENT_KEY = 'DSP-001:1:YIELD_ALERT_REQUESTED:VEH-001';

/** Emergency Worker `YieldAlertRequestedPayload` 그대로. */
const payload = {
  alertId: 'yield-abc123',
  emergencyId: 'EMG-001',
  dispatchId: 'DSP-001',
  emergencyVehicleId: 'AMB-001',
  targetVehicleId: 'VEH-001',
  approachDirection: 'REAR',
  estimatedArrivalSeconds: 15,
  recommendedAction: 'YIELD_WHEN_SAFE',
  reason: 'SAME_ROUTE_AHEAD',
  decisionVersion: 1,
  expiresAt: '2026-11-24T09:30:20.000Z',
};

const envelope = (overrides: Record<string, unknown> = {}) => ({
  eventId: EVENT_KEY,
  eventType: 'YIELD_ALERT_REQUESTED',
  schemaVersion: 1,
  occurredAt: '2026-11-24T09:30:00.000Z',
  producer: 'emergency-worker',
  payload,
  ...overrides,
});

const fields = (event: unknown, eventKey: string = EVENT_KEY) => [
  'eventKey',
  eventKey,
  'event',
  JSON.stringify(event),
];

describe('parseAlertEvent', () => {
  it('eventKey + event envelope를 해석한다', () => {
    const result = parseAlertEvent('1-0', fields(envelope()));
    expect(result.reason).toBeUndefined();
    expect(result.event).toMatchObject({
      eventKey: EVENT_KEY,
      targetVehicleId: 'VEH-001',
      deliveryId: '1-0',
    });
    // payload를 그대로 펼치고 type만 덧붙인다.
    expect(result.event?.message).toEqual({ ...payload, type: 'YIELD_ALERT_REQUESTED' });
  });

  it('세 가지 이벤트 타입을 모두 받는다', () => {
    for (const eventType of ['YIELD_ALERT_REQUESTED', 'YIELD_ALERT_CLEAR_REQUESTED', 'ROUTE_UPDATE_REQUESTED']) {
      const result = parseAlertEvent('1-0', fields(envelope({ eventType })));
      expect(result.event?.message.type).toBe(eventType);
    }
  });

  it('targetVehicleId가 없으면 폐기한다', () => {
    const { targetVehicleId: _drop, ...rest } = payload;
    const result = parseAlertEvent('1-0', fields(envelope({ payload: rest })));
    expect(result.event).toBeUndefined();
    expect(result.reason).toContain('targetVehicleId is required');
  });

  it('eventId와 eventKey가 달라도 받는다', () => {
    // Worker는 둘을 같은 값으로 쓰지만(eventId = eventKey), 동일성을 요구하지는 않는다.
    const result = parseAlertEvent('1-0', fields(envelope({ eventId: 'evt-001' })));
    expect(result.event?.envelope.eventId).toBe('evt-001');
  });

  it.each([
    ['필드가 비었다', [] as string[], 'fields must contain'],
    ['필드 수가 홀수다', ['eventKey'], 'fields must contain'],
    ['eventKey가 없다', ['event', JSON.stringify(envelope())], 'eventKey and event are required'],
    ['eventKey가 공백이다', fields(envelope(), '   '), 'eventKey and event are required'],
    ['event JSON이 깨졌다', ['eventKey', EVENT_KEY, 'event', '{not json'], 'must be a JSON object'],
    ['event가 배열이다', fields([1, 2]), 'must be a JSON object'],
    ['알 수 없는 eventType이다', fields(envelope({ eventType: 'SOMETHING' })), 'unsupported eventType'],
    ['schemaVersion이 다르다', fields(envelope({ schemaVersion: 2 })), 'unsupported schemaVersion'],
    ['eventId가 없다', fields(envelope({ eventId: '' })), 'eventId must be'],
    ['payload가 객체가 아니다', fields(envelope({ payload: 'x' })), 'payload must be an object'],
    ['차량 식별자가 없다', fields(envelope({ payload: { alertId: 'ALT-001' } })), 'targetVehicleId is required'],
  ])('해석 불가면 사유를 돌려준다: %s', (_label, entryFields, expected) => {
    const result = parseAlertEvent('1-0', entryFields as string[]);
    expect(result.event).toBeUndefined();
    expect(result.reason).toContain(expected as string);
  });
});
