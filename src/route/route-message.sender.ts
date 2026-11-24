import { Inject, Injectable } from '@nestjs/common';
import { SESSION_REGISTRY } from '../contracts/messaging.contracts';
import type { SessionRegistry } from '../session/session-registry.interface';
import type { RouteMessage } from '../contracts/route.contracts';

export const ROUTE_UPDATE_EVENT = 'emergency.route.updated';

@Injectable()
export class RouteMessageSender {
  constructor(@Inject(SESSION_REGISTRY) private readonly sessions: SessionRegistry) {}

  send(vehicleId: string, message: RouteMessage): boolean {
    const socket = this.sessions.find(vehicleId);
    if (!socket?.connected) return false;
    // emit is the delivery boundary, not a client receipt acknowledgement.
    socket.emit(ROUTE_UPDATE_EVENT, message);
    return true;
  }
}
