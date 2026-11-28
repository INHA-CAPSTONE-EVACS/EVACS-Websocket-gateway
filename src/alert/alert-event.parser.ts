import {
  ALERT_EVENT_TYPES,
  ALERT_SCHEMA_VERSION,
  type AlertEventEnvelope,
  type AlertEventType,
  type AlertStreamEvent,
} from '../contracts/alert.contracts';

/**
 * `evacs:stream:yield-alert` 엔트리를 해석한다.
 * 필드는 `eventKey`(업무 멱등성 키) + `event`(표준 Envelope JSON) 쌍이다.
 *
 * 해석 실패/미지원 스키마는 영구 실패이므로 reason을 돌려주고, 호출자가 로그 후 ACK한다.
 */
export function parseAlertEvent(
  deliveryId: string,
  fields: string[],
): { event: AlertStreamEvent; reason?: undefined } | { event?: undefined; reason: string } {
  const values = toFieldMap(fields);
  if (!values) return { reason: 'fields must contain string key/value pairs' };

  const eventKey = nonBlank(values.get('eventKey'));
  const rawEvent = nonBlank(values.get('event'));
  if (!eventKey || !rawEvent) return { reason: 'eventKey and event are required' };

  const parsed = parseJson(rawEvent);
  if (!isObject(parsed)) return { reason: 'event must be a JSON object' };

  if (!isAlertEventType(parsed.eventType)) {
    return { reason: `unsupported eventType: ${String(parsed.eventType)}` };
  }
  if (parsed.schemaVersion !== ALERT_SCHEMA_VERSION) {
    return { reason: `unsupported schemaVersion: ${String(parsed.schemaVersion)}` };
  }
  if (!nonBlank(parsed.eventId)) return { reason: 'eventId must be a nonblank string' };
  if (!isObject(parsed.payload)) return { reason: 'payload must be an object' };

  // 라우팅 키. 설계서의 targetVehicleId를 쓰고, 없으면 vehicleId로 대체한다(같은 값이 온다).
  const targetVehicleId =
    nonBlank(parsed.payload.targetVehicleId) ?? nonBlank(parsed.payload.vehicleId);
  if (!targetVehicleId) return { reason: 'payload.targetVehicleId is required' };

  const envelope = parsed as unknown as AlertEventEnvelope;
  return {
    event: {
      eventKey,
      targetVehicleId,
      envelope,
      // payload를 그대로 펼치고 클라이언트 계약의 type만 덧붙인다.
      message: { ...envelope.payload, type: envelope.eventType },
      deliveryId,
    },
  };
}

function toFieldMap(fields: string[]): Map<string, string> | undefined {
  if (!Array.isArray(fields) || fields.length === 0 || fields.length % 2 !== 0) return undefined;
  const values = new Map<string, string>();
  for (let index = 0; index < fields.length; index += 2) {
    const key = fields[index];
    const value = fields[index + 1];
    if (typeof key !== 'string' || typeof value !== 'string') return undefined;
    values.set(key, value);
  }
  return values;
}

function isAlertEventType(value: unknown): value is AlertEventType {
  return typeof value === 'string' && (ALERT_EVENT_TYPES as readonly string[]).includes(value);
}

function parseJson(raw: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    return undefined;
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function nonBlank(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim().length > 0 ? value : undefined;
}
