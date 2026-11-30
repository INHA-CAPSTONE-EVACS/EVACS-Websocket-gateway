import { resolveLogLevels } from '../src/config/configuration';

describe('resolveLogLevels', () => {
  it('기본값은 log 이상만 — 위치 핫패스의 debug를 끈다', () => {
    expect(resolveLogLevels(undefined)).toEqual(['log', 'warn', 'error', 'fatal']);
  });

  it('빈 문자열도 "설정하지 않음"으로 본다', () => {
    expect(resolveLogLevels('')).toEqual(['log', 'warn', 'error', 'fatal']);
  });

  it('debug를 주면 debug부터 켠다', () => {
    expect(resolveLogLevels('debug')).toEqual(['debug', 'log', 'warn', 'error', 'fatal']);
  });

  it('워커 레포 규약인 info를 log로 받아 준다', () => {
    expect(resolveLogLevels('INFO')).toEqual(resolveLogLevels('log'));
  });

  it('warn 이상만 남길 수 있다', () => {
    expect(resolveLogLevels('warn')).toEqual(['warn', 'error', 'fatal']);
  });

  it('모르는 값은 조용히 무시하지 않고 던진다', () => {
    expect(() => resolveLogLevels('loud')).toThrow(/로그 레벨/);
  });
});
