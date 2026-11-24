import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { AppConfig } from '../config/configuration';
import type { StreamEntry } from '../contracts/route.contracts';
import { parseRouteUpdate } from '../route/route-event.parser';
import { RouteMessageService } from '../route/route-message.service';
import { RedisClient } from './redis.client';

type ReadResponse = [stream: string, entries: StreamEntry[]][] | null;
type ClaimResponse = [cursor: string, entries: StreamEntry[], deletedIds?: string[]];

@Injectable()
export class RedisRouteSubscriber implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(RedisRouteSubscriber.name);
  private running = false;
  private loop?: Promise<void>;
  private cursor = '0-0';
  private wakeBackoff?: () => void;

  constructor(
    private readonly redis: RedisClient,
    private readonly service: RouteMessageService,
    private readonly config: ConfigService<AppConfig, true>,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    if (this.config.get('route.autostart', { infer: true })) await this.start();
  }

  async start(): Promise<void> {
    if (this.running) return;
    const route = this.config.get('route', { infer: true });
    const client = await this.redis.connectRouteCommands(route.commandTimeoutMs);
    const commands = await client.command('INFO', 'XAUTOCLAIM') as unknown[];
    if (!Array.isArray(commands) || !commands[0]) throw new Error('Redis XAUTOCLAIM support is required');
    try {
      await client.xgroup('CREATE', route.stream, route.group, '$', 'MKSTREAM');
    } catch (error) {
      if (!(error instanceof Error) || !error.message.startsWith('BUSYGROUP')) throw error;
    }
    this.running = true;
    this.cursor = '0-0';
    this.loop = this.consume();
    this.logger.log({ stream: route.stream, group: route.group, consumer: route.consumerName, status: 'started' });
  }

  private async consume(): Promise<void> {
    const route = this.config.get('route', { infer: true });
    const blocking = this.redis.connectRouteBlocking();
    while (this.running) {
      try {
        const client = await this.redis.connectRouteCommands(route.commandTimeoutMs);
        // One claim page per read turn: keep the cursor without starving fresh routes.
        const claim = await client.xautoclaim(
          route.stream, route.group, route.consumerName, route.claimIdleMs,
          this.cursor, 'COUNT', 10,
        ) as ClaimResponse;
        this.cursor = claim[0];
        if (claim[2]?.length) {
          this.logger.warn({ reason: 'pending entries deleted from stream', entryIds: claim[2] });
        }
        for (const entry of claim[1]) {
          if (!this.running) return;
          await this.processEntry(entry);
        }
        if (!this.running) return;
        const response = await blocking.xreadgroup(
          'GROUP', route.group, route.consumerName, 'COUNT', 10,
          'BLOCK', route.blockMs, 'STREAMS', route.stream, '>',
        ) as ReadResponse;
        for (const [, entries] of response ?? []) {
          for (const entry of entries) {
            if (!this.running) return;
            await this.processEntry(entry);
          }
        }
      } catch (error) {
        if (!this.running) return;
        this.logger.error({ reason: 'route consume error', error: String(error), cursor: this.cursor });
        await new Promise<void>(resolve => {
          const timer = setTimeout(() => { this.wakeBackoff = undefined; resolve(); }, 1000);
          this.wakeBackoff = () => { clearTimeout(timer); this.wakeBackoff = undefined; resolve(); };
        });
      }
    }
  }

  async processEntry([entryId, fields]: StreamEntry): Promise<void> {
    let parsed: ReturnType<typeof parseRouteUpdate>;
    try {
      parsed = parseRouteUpdate(entryId, fields);
    } catch (error) {
      const index = fields.indexOf('eventKey');
      this.logger.warn({ entryId, eventKey: index >= 0 ? fields[index + 1] : undefined, reason: String(error) });
      try { await this.acknowledge(entryId); }
      catch (ackError) { this.logger.error({ entryId, reason: 'invalid route ACK failed', error: String(ackError) }); }
      return;
    }
    try {
      if (await this.service.deliver(parsed.eventKey, parsed.event)) {
        await this.acknowledge(entryId);
      } else {
        this.logger.warn({ entryId, eventKey: parsed.eventKey, reason: 'route socket unavailable; ACK deferred' });
      }
    } catch (error) {
      this.logger.error({ entryId, eventKey: parsed.eventKey, reason: 'route processing failed; ACK deferred', error: String(error) });
    }
  }

  async acknowledge(entryId: string): Promise<void> {
    const route = this.config.get('route', { infer: true });
    const client = await this.redis.connectRouteCommands(route.commandTimeoutMs);
    await client.xack(route.stream, route.group, entryId);
  }

  async stop(): Promise<void> {
    this.running = false;
    this.wakeBackoff?.();
    this.redis.disconnectRouteBlocking();
    await this.loop;
    this.loop = undefined;
  }

  async onModuleDestroy(): Promise<void> {
    await this.stop();
  }
}
