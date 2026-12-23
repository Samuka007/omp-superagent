import { setTimeout as sleep } from 'node:timers/promises';
import { z } from 'zod';
import type { Context } from '../registry.ts';
import { KfApiError, pollInterval, type KfConfig } from './api.ts';

const reconciliationMs = 5 * 60_000;
const packet = z.object({
  openKfId: z.string(),
  notice: z.object({ id: z.uuid(), token: z.string().min(1).max(128), expiresAt: z.number().int() }).nullable(),
});

// One reader owns both the relay position and sync_msg cursor. Notifications that arrive
// during a pull are held by the relay until the next request; no competing cursor writes.
export async function runSync({ signal, log }: Pick<Context, 'signal' | 'log'>, config: KfConfig,
  poll: (token?: string) => Promise<boolean>) {
  const { relay } = config;
  let after: string | undefined;
  let connected = false;
  let ready = false;
  let failures = 0;
  let nextSync = 0;
  let notice: z.infer<typeof packet>['notice'] = null;
  while (!signal.aborted) {
    const remaining = nextSync - Date.now();
    if (remaining > 0 && !notice) {
      if (!relay) {
        await sleep(remaining, undefined, { signal });
        continue;
      }
      try {
        const response = await fetch(relay.url, {
          headers: { authorization: `Bearer ${relay.key}`, ...(after && { 'x-kf-after': after }) },
          redirect: 'error', signal: AbortSignal.any([signal, AbortSignal.timeout(28_000)]),
        });
        if (!response.ok) throw new Error('Relay unavailable');
        const result = packet.parse(await response.json());
        if (result.openKfId !== config.openKfId) throw new Error('Relay account mismatch');
        if (!connected) log('callback_ready');
        connected = true;
        if (result.notice && result.notice.id !== after) {
          after = result.notice.id;
          if (result.notice.expiresAt > Date.now()) notice = result.notice;
        }
        after ??= 'start';
      } catch {
        if (signal.aborted) return;
        if (connected || !after) log('callback_disconnected');
        connected = false;
        after ??= 'start';
        nextSync = Math.min(nextSync, Date.now() + pollInterval);
        const pause = Math.min(5000, Math.max(0, nextSync - Date.now()));
        if (pause && !signal.aborted) await sleep(pause, undefined, { signal });
      }
      continue;
    }
    try {
      let more: boolean;
      do {
        const token = notice && notice.expiresAt > Date.now() ? notice.token : undefined;
        more = await poll(token);
        if (more) await sleep(3000, undefined, { signal });
      } while (more);
      if (!ready || failures) log('sync_ready');
      if (notice) log('callback_synced');
      ready = true;
      failures = 0;
      nextSync = Date.now() + (connected ? reconciliationMs : pollInterval);
    } catch (error) {
      if (signal.aborted) return;
      log(error instanceof KfApiError ? `poll_error_${error.code}` : 'poll_failed');
      // Discard rejected/expired tokens; the next pull still starts at the last committed cursor.
      nextSync = Date.now() + Math.min(reconciliationMs, pollInterval * 2 ** Math.min(failures++, 4));
    }
    notice = null;
  }
}
