import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { messages } from '../../../src/app/orchestration.ts';
import { membershipSync } from '../../../src/sources/feishu/members.ts';

const snapshot = { chat_id: 'oc_team', has_more: false, users: [
  { member_id: 'ou_joined', name: 'Joined' }, { member_id: 'ou_current', name: 'New name' },
] };

test('only complete matching snapshots replace the list, retaining order and scope', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  let data: unknown;
  const sync = membershipSync(bus.settings, () => {}, async () => ({ ok: true, data }));
  try {
    const allowed = [{ id: 'ou_current', name: 'Old name' }, { id: 'ou_left' }];
    const chats = [{ chatId: 'oc_listened', listen: 'mentions' }];
    bus.settings.update({ feishu: { syncChat: 'oc_team', allowed, chats } });
    for (const invalid of [{ has_more: true }, { truncations: [{ limit: 100 }] }, { chat_id: 'oc_wrong' }]) {
      data = { ...snapshot, ...invalid };
      expect(await sync.sync()).toBeUndefined();
      expect(bus.settings.get().feishu.allowed).toEqual(allowed);
    }
    data = snapshot;
    expect(await sync.sync()).toBe(2);
    expect(bus.settings.get().feishu).toMatchObject({ chats, syncChat: 'oc_team', allowed: [
      { id: 'ou_current', name: 'New name' }, { id: 'ou_joined', name: 'Joined' },
    ] });
    const version = bus.settings.policy().version;
    await sync.sync();
    expect(bus.settings.policy().version).toBe(version);
  } finally { sync.stop(); await bus.close(); }
});

test('a stale sync cannot overwrite manual policy changes or run after unload', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  const sync = membershipSync(bus.settings, () => {}, async () => ({ ok: true, data: snapshot }));
  try {
    bus.settings.update({ feishu: { syncChat: 'oc_team' } });
    const pending = sync.sync();
    const allowed = [{ id: 'ou_operator' }];
    bus.settings.update({ feishu: { allowed } });
    await pending;
    expect(bus.settings.get().feishu.allowed).toEqual(allowed);
    const reloading = sync.sync();
    sync.stop();
    await reloading;
    expect(bus.settings.get().feishu.allowed).toEqual(allowed);
  } finally { sync.stop(); await bus.close(); }
});
