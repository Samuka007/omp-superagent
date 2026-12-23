import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { z } from 'zod';
import type { SettingsController } from '../../app/routing/policy.ts';

const list = z.object({ ok: z.literal(true), data: z.object({
  chat_id: z.string().optional(), users: z.array(z.object({ member_id: z.string().min(1), name: z.string() })),
  has_more: z.literal(false), truncations: z.array(z.unknown()).max(0).optional(),
}) });

async function readMembers(chat: string, signal: AbortSignal): Promise<unknown> {
  const { stdout } = await promisify(execFile)('lark-cli', ['im', '+chat-members-list', '--as', 'bot',
    '--chat-id', chat, '--member-types', 'user', '--page-all', '--page-limit', '0', '--format', 'json'],
  { signal, timeout: 45_000, maxBuffer: 8 * 1024 * 1024 });
  return JSON.parse(stdout);
}

/** Only a complete snapshot can replace the list. Preserve ordering so retries don't invalidate Evals. */
export function membershipSync(settings: SettingsController, wake: () => void, read = readMembers) {
  let retry: NodeJS.Timeout | undefined;
  let wait = 0;
  let active: AbortController | undefined;

  function stop() {
    clearTimeout(retry);
    wait = 0;
    active?.abort();
  }

  async function sync(): Promise<number | undefined> {
    const { syncChat, allowed } = settings.get().feishu;
    if (!syncChat) return;
    clearTimeout(retry);
    active?.abort();
    const controller = active = new AbortController();
    const version = settings.policy().version;
    try {
      const { data } = list.parse(await read(syncChat, controller.signal));
      if (controller.signal.aborted) return;
      if ((data.chat_id !== undefined && data.chat_id !== syncChat) || settings.policy().version !== version
        || settings.get().feishu.syncChat !== syncChat) throw new Error('Feishu sync source or policy changed');
      const users = new Map(data.users.map(user => [user.member_id, user.name.trim()]));
      const ids = new Set(allowed.map(entry => entry.id).filter(id => users.has(id)));
      for (const id of users.keys()) ids.add(id);
      settings.update({ feishu: { allowed: Array.from(ids, id => ({ id, name: users.get(id) || undefined })) } });
      wait = 0;
      wake();
      return ids.size;
    } catch {
      if (controller.signal.aborted) return;
      console.error('SA_ERROR feishu member_sync_failed');
      wait = Math.min(wait ? wait * 2 : 60_000, 3_600_000);
      retry = setTimeout(() => { if (settings.get().feishu.syncChat === syncChat) void sync(); }, wait);
      retry.unref();
    } finally {
      if (active === controller) active = undefined;
    }
  }
  return { sync, stop };
}
