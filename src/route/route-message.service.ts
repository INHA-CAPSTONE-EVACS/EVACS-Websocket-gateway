import { Injectable, Logger } from '@nestjs/common';
import type { RouteUpdateEvent } from '../contracts/route.contracts';
import { RouteStateStore } from './route-state.store';
import { RouteMessageSender } from './route-message.sender';

@Injectable()
export class RouteMessageService {
  private readonly logger = new Logger(RouteMessageService.name);

  constructor(private readonly store: RouteStateStore, private readonly sender: RouteMessageSender) {}

  /** Only the route subscriber invokes this service, serially (one active Gateway). */
  async deliver(eventKey: string, event: RouteUpdateEvent): Promise<boolean> {
    const decision = await this.store.prepare(eventKey, event);
    if (decision !== 'READY') {
      if (decision === 'CONFLICT') {
        this.logger.warn({ eventKey, dispatchId: event.payload.dispatchId, reason: 'route version conflict' });
      }
      return true;
    }
    const { dispatchId, targetVehicleId, routeVersion, destination, waypoints, roadSegments, congestedSegments, estimatedTravelSeconds } = event.payload;
    if (!this.sender.send(targetVehicleId, {
      type: 'EMERGENCY_ROUTE_UPDATED', dispatchId, eventId: event.eventId, routeVersion,
      details: {
        destination, waypoints, congestedSegments, estimatedTravelSeconds,
        ...(roadSegments !== undefined ? { roadSegments } : {}),
      },
    })) return false;
    await this.store.complete(eventKey, event);
    return true;
  }
}
