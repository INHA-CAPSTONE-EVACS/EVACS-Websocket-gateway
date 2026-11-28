import { hostname } from 'node:os';
import { configuration } from '../src/config/configuration';

describe('route configuration', () => {
  const originalEnv = process.env;

  beforeEach(() => {
    process.env = {};
  });

  afterEach(() => {
    process.env = originalEnv;
  });

  it('defaults to a disabled dedicated route consumer with instance identity', () => {
    expect(configuration()).toHaveProperty('route', {
      stream: 'stream:evacs_route:update',
      group: 'ws-gateway-route',
      consumerName: `ws-route-${hostname()}-${process.pid}`,
      blockMs: 5000,
      claimIdleMs: 30000,
      autostart: false,
      stateKey: 'evacs:route:state',
      receiptKey: 'evacs:route:receipt',
      commandTimeoutMs: 5000,
    });
  });

  it('reads all route overrides and accepts short positive timings', () => {
    process.env = {
      EVACS_ROUTE_UPDATE_STREAM: 'test:route:stream',
      EVACS_ROUTE_UPDATE_GROUP: 'test-route-group',
      EVACS_ROUTE_UPDATE_CONSUMER_NAME: 'test-route-consumer',
      EVACS_ROUTE_UPDATE_BLOCK_MS: '1',
      EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS: '2',
      EVACS_ROUTE_UPDATE_AUTOSTART: 'true',
      EVACS_ROUTE_UPDATE_STATE_KEY: 'test:route:state',
      EVACS_ROUTE_UPDATE_RECEIPT_KEY: 'test:route:receipt',
      EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS: '1',
    };
    expect(configuration().route).toEqual({
      stream: 'test:route:stream',
      group: 'test-route-group',
      consumerName: 'test-route-consumer',
      blockMs: 1,
      claimIdleMs: 2,
      autostart: true,
      stateKey: 'test:route:state',
      receiptKey: 'test:route:receipt',
      commandTimeoutMs: 1,
    });
  });

  it.each(['', '   '])('uses defaults for empty values (%j)', (value) => {
    const defaults = configuration().route;
    for (const suffix of [
      'STREAM', 'GROUP', 'CONSUMER_NAME', 'BLOCK_MS', 'CLAIM_IDLE_MS',
      'AUTOSTART', 'STATE_KEY', 'RECEIPT_KEY', 'COMMAND_TIMEOUT_MS',
    ]) {
      process.env[`EVACS_ROUTE_UPDATE_${suffix}`] = value;
    }
    expect(configuration().route).toEqual(defaults);
  });

  it.each([
    ['true', true], ['1', true], ['TRUE', true],
    ['false', false], ['0', false], ['FALSE', false],
  ])('parses autostart %s as %s', (value, expected) => {
    process.env.EVACS_ROUTE_UPDATE_AUTOSTART = String(value);
    expect(configuration().route.autostart).toBe(expected);
  });

  it('rejects invalid autostart values', () => {
    process.env.EVACS_ROUTE_UPDATE_AUTOSTART = 'yes';
    expect(() => configuration()).toThrow();
  });

  it('preserves the existing configuration defaults', () => {
    const { route: _route, ...existing } = configuration();
    expect(existing).toEqual({
      port: 8080,
      redis: {
        host: '127.0.0.1', port: 6379, username: undefined, password: undefined,
        locationStream: 'evacs:stream:location-updated',
        locationSnapshotKey: 'evacs:vehicle:location', locationStreamMaxLen: 10000,
        alertStream: 'evacs:stream:yield-alert', alertGroup: 'ws-server',
        consumerName: `ws-${process.pid}`, blockMs: 5000,
      },
      subscriber: { autostart: true },
    });
  });

  it('does not impose extra timing limits or change existing numeric parsing', () => {
    process.env.EVACS_ROUTE_UPDATE_BLOCK_MS = String(Number.MAX_SAFE_INTEGER);
    process.env.EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS = String(Number.MAX_SAFE_INTEGER);
    process.env.EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS = '1';
    process.env.PORT = '8080.5';
    expect(configuration().route.blockMs).toBe(Number.MAX_SAFE_INTEGER);
    expect(configuration().route.claimIdleMs).toBe(Number.MAX_SAFE_INTEGER);
    expect(configuration().port).toBe(8080.5);
  });

  it.each(['4', '5'])('rejects claim idle %s when command timeout is 5', (claimIdleMs) => {
    process.env.EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS = claimIdleMs;
    process.env.EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS = '5';
    expect(() => configuration()).toThrow(/CLAIM_IDLE_MS.*COMMAND_TIMEOUT_MS/);
  });

  describe.each([
    'EVACS_ROUTE_UPDATE_BLOCK_MS',
    'EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS',
    'EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS',
  ])('%s', (name) => {
    it.each(['0', '-1', '1.5', 'NaN', 'Infinity', 'not-a-number', '9007199254740992'])(
      'rejects a non-positive or unsafe integer: %s',
      (value) => {
        process.env[name] = value;
        expect(() => configuration()).toThrow();
      },
    );
  });
});
