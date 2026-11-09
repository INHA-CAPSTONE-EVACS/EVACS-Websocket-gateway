import type { LocationUpdatePayload } from '../contracts/location.contracts';

const isFiniteNumber = (value: unknown): value is number => typeof value === 'number' && Number.isFinite(value);

/**
 * 위치 DTO 형식 검증.
 *
 * 브로커에 쓰레기 이벤트가 쌓이는 것을 Gateway 경계에서 막는다.
 * 데코레이터 기반 검증 대신 순수 함수로 둔 이유는 초당 수백 건이 들어오는 경로라
 * 인스턴스 변환 비용을 피하기 위해서다.
 */
export function validateLocationDto(dto: unknown): { valid: true; value: LocationUpdatePayload } | { valid: false; reason: string } {
  if (!dto || typeof dto !== 'object') return { valid: false, reason: 'payload가 객체가 아님' };
  const candidate = dto as Record<string, unknown>;

  if (!isFiniteNumber(candidate.latitude) || candidate.latitude < -90 || candidate.latitude > 90) {
    return { valid: false, reason: 'latitude 범위 오류' };
  }
  if (!isFiniteNumber(candidate.longitude) || candidate.longitude < -180 || candidate.longitude > 180) {
    return { valid: false, reason: 'longitude 범위 오류' };
  }
  if (!isFiniteNumber(candidate.speedMps) || candidate.speedMps < 0) {
    return { valid: false, reason: 'speedMps 범위 오류' };
  }
  if (!isFiniteNumber(candidate.headingDegrees) || candidate.headingDegrees < 0 || candidate.headingDegrees >= 360) {
    return { valid: false, reason: 'headingDegrees 범위 오류' };
  }
  if (typeof candidate.measuredAt !== 'string' || Number.isNaN(Date.parse(candidate.measuredAt))) {
    return { valid: false, reason: 'measuredAt 형식 오류' };
  }
  if (!isFiniteNumber(candidate.sequence) || candidate.sequence < 0) {
    return { valid: false, reason: 'sequence 형식 오류' };
  }
  // laneIndex / laneCount는 실제 GPS 소스에서 판별 불가하므로 선택 필드다.
  if (candidate.laneIndex !== undefined && (!isFiniteNumber(candidate.laneIndex) || candidate.laneIndex < 0)) {
    return { valid: false, reason: 'laneIndex 형식 오류' };
  }
  if (candidate.laneCount !== undefined && (!isFiniteNumber(candidate.laneCount) || candidate.laneCount <= 0)) {
    return { valid: false, reason: 'laneCount 형식 오류' };
  }

  return { valid: true, value: candidate as unknown as LocationUpdatePayload };
}
