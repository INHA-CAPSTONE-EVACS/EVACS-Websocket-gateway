import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { AppConfig } from '../config/configuration';
import type { RouteUpdateEvent } from '../contracts/route.contracts';
import { RedisClient } from '../messaging/redis.client';

export type RouteDecision = 'READY' | 'COMPLETED' | 'STALE' | 'CONFLICT';

// Store event JSON as a string inside state: Lua cjson re-encoding must not round
// safe integer versions or route coordinates. Both key types are checked before writes.
const PREPARE = `
local receipt = redis.call('HGET', KEYS[2], ARGV[1])
if receipt then return 'COMPLETED' end
local stored = redis.call('HGET', KEYS[1], ARGV[2])
local state = {completed=false}
if stored then
  state = cjson.decode(stored)
  local previous = cjson.decode(state.latest)
  local version = previous.payload.routeVersion
  if version > tonumber(ARGV[3]) then
    redis.call('HSET', KEYS[2], ARGV[1], 'STALE')
    return 'STALE'
  end
  if version == tonumber(ARGV[3]) then
    if previous.eventId ~= ARGV[1] then
      redis.call('HSET', KEYS[2], ARGV[1], 'CONFLICT')
      return 'CONFLICT'
    end
    return 'READY'
  end
end
state.latest = ARGV[4]
redis.call('HSET', KEYS[1], ARGV[2], cjson.encode(state))
return 'READY'
`;

const COMPLETE = `
redis.call('HGET', KEYS[2], ARGV[1])
local stored = redis.call('HGET', KEYS[1], ARGV[2])
if not stored then return 0 end
local state = cjson.decode(stored)
local latest = cjson.decode(state.latest)
if latest.eventId ~= ARGV[1] or latest.payload.routeVersion ~= tonumber(ARGV[3]) then return 0 end
state.completed = state.latest
redis.call('HSET', KEYS[1], ARGV[2], cjson.encode(state))
redis.call('HSET', KEYS[2], ARGV[1], 'SENT')
return 1
`;

@Injectable()
export class RouteStateStore {
  constructor(private readonly redis: RedisClient, private readonly config: ConfigService<AppConfig, true>) {}

  async prepare(eventKey: string, event: RouteUpdateEvent): Promise<RouteDecision> {
    const route = this.config.get('route', { infer: true });
    const client = await this.redis.connectRouteCommands(route.commandTimeoutMs);
    return await client.eval(
      PREPARE, 2, route.stateKey, route.receiptKey,
      eventKey, event.payload.dispatchId, event.payload.routeVersion, JSON.stringify(event),
    ) as RouteDecision;
  }

  async complete(eventKey: string, event: RouteUpdateEvent): Promise<void> {
    const route = this.config.get('route', { infer: true });
    const client = await this.redis.connectRouteCommands(route.commandTimeoutMs);
    const result = await client.eval(
      COMPLETE, 2, route.stateKey, route.receiptKey,
      eventKey, event.payload.dispatchId, event.payload.routeVersion,
    );
    if (result !== 1) throw new Error('route state changed before completion');
  }
}
