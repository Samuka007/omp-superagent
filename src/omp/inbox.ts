import type { Socket } from 'node:net';
import { join } from 'node:path';
import type { CompletionContext, TurnResult } from '../app/actions.ts';

export type UiBinding =
  | { role: 'main'; session: string; ticket?: never }
  | { role: 'worker'; session: string; ticket: string };
export type DeliveryRequest = { op: 'deliver'; id: string; prompt: string; completion: CompletionContext; expiresAt?: number };
export type DeliveryEvent =
  | { type: 'pong' | 'accepted' | 'read' | 'busy' }
  | { type: 'action'; result: TurnResult }
  | { type: 'result'; result: TurnResult }
  | { type: 'error'; error: string };

export const inboxPath = (state: string, session: string) => join(state, `v4-${session}.sock`);
export const readinessPath = (state: string, session: string) => join(state, `up-v4-${session}.sock`);

export function readFrames(socket: Socket, limit: number, receive: (frame: Record<string, unknown>) => boolean,
  invalid: () => void): void {
  let line = '';
  const fail = () => {
    socket.off('data', read);
    invalid();
  };
  function read(chunk: string) {
    let offset = 0;
    while (offset < chunk.length) {
      const end = chunk.indexOf('\n', offset);
      const stop = end < 0 ? chunk.length : end;
      if (line.length + stop - offset > limit) return fail();
      line += chunk.slice(offset, stop);
      if (end < 0) return;
      offset = end + 1;
      let value: unknown;
      try { value = JSON.parse(line); } catch { return fail(); }
      line = '';
      if (!value || typeof value !== 'object' || Array.isArray(value)) return fail();
      if (!receive(value as Record<string, unknown>)) {
        socket.off('data', read);
        return;
      }
    }
  }
  socket.setEncoding('utf8').on('data', read);
}
