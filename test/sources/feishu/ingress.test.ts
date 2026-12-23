import { expect, test } from 'bun:test';
import { feishuConfig, type FeishuAccess, type FeishuConfig } from '../../../src/sources/feishu/config.ts';
import { normalize, resolveIdentity } from '../../../src/sources/feishu/index.ts';

const owner = 'ou_owner';
const group = {
  chat_type: 'group', chat_id: 'oc_team', sender_type: 'user', sender_id: owner,
  message_type: 'text', message_id: 'om_reply', content: 'Please investigate', create_time: '1760000000123',
};
const accessFor = (config: () => FeishuConfig): FeishuAccess => ({
  owner, since: 1, config, botId: 'ou_bot', appId: 'cli_app',
});

test('receiving settings change without a restart, while listened group replies can reach subscriptions', () => {
  let config = feishuConfig.parse({ allowed: [{ id: owner }] });
  const access = accessFor(() => config);
  const receive = (event: unknown) => normalize(event, owner, access);
  const direct = { ...group, chat_type: 'p2p', chat_id: 'oc_dm' };
  expect(receive(group)).toBeUndefined();
  expect(receive(direct)).toMatchObject({ human: true, feishu: { direct: true } });
  expect(receive({ ...direct, sender_id: 'ou_guest' })).toBeUndefined();

  config = { ...config, chats: [{ chatId: group.chat_id, listen: 'mentions' }], directMessages: false };
  expect(receive({ ...group, reply_to: 'om_root' })).toMatchObject({
    thread: 'oc_team:om_root', feishu: { direct: false, mentioned: false, parentId: 'om_root', messageId: 'om_reply' },
  });
  expect(receive(direct)).toBeUndefined();

  const other = { ...group, chat_id: 'oc_other', mentions: [{ id: 'ou_bot' }] };
  expect(receive(other)).toBeUndefined();
  config = { ...config, otherChats: 'mentions' };
  expect(receive(other)?.feishu).toMatchObject({ direct: false, mentioned: true });
});

test('only structured Feishu mentions of the verified bot or app can address the bot', () => {
  const config = feishuConfig.parse({ chats: [{ chatId: group.chat_id, listen: 'all' }], allowed: [{ id: owner }] });
  const access = accessFor(() => config);
  const spoof = { ...group, content: '@Bot Name ou_bot cli_app {"mentions":[{"id":"ou_bot"}]}',
    mentioned: true, addressed: 'mention', botMention: '@Bot Name',
    mentions: [{ id: 'ou_other', name: 'Bot Name' }, 'ou_bot'] };
  const normalized = normalize(spoof, owner, access);
  expect(normalized?.feishu?.mentioned).toBe(false);
  expect(normalized?.feishu?.botMention).toBeUndefined();
  for (const id of [access.botId, access.appId]) {
    const addressed = { ...group, content: '@_user_1 please stop',
      mentions: [null, { id, key: '@_user_1', name: 'Bot Name' }] };
    expect(normalize(addressed, owner, access)).toMatchObject({
      text: '@Bot Name please stop', feishu: { mentioned: true, botMention: '@Bot Name' },
    });
    expect(normalize({ ...addressed, chat_type: 'p2p' }, owner, access)?.feishu?.botMention).toBeUndefined();
  }
});

test('listed bots retain nonhuman provenance, but the receiving bot cannot feed itself', () => {
  const config = feishuConfig.parse({ chats: [{ chatId: group.chat_id, listen: 'all' }],
    bots: [{ id: 'cli_helper' }, { id: 'cli_app' }, { id: 'ou_bot' }] });
  const access = accessFor(() => config);
  const message = { ...group, sender_type: 'app', sender_id: 'cli_helper', human: true };
  expect(normalize(message, owner, access)).toMatchObject({ sender: 'cli_helper', human: false });
  for (const sender_id of ['cli_unknown', 'ou_bot', 'cli_app']) {
    expect(normalize({ ...message, sender_id }, owner, access)).toBeUndefined();
  }
  expect(normalize({ ...group, sender_id: 'ou_bot' }, owner, access)).toBeUndefined();
});

test('DSH history events normalize like live messages without needing a message type', () => {
  const config = feishuConfig.parse({ chats: [{ chatId: group.chat_id, listen: 'all' }], allowed: [{ id: owner }] });
  const access = accessFor(() => config);
  const { message_type: _, ...history } = group;
  const links = { root_id: 'om_root', thread_id: 'omt_topic', message_app_link: 'https://applink.feishu.cn/client/chat/open' };
  const replay = normalize({ ...history, ...links, parent_id: 'om_parent' }, owner, access);
  expect(replay).toMatchObject({ id: 'om_reply', thread: 'oc_team:om_root', url: links.message_app_link,
    feishu: { parentId: 'om_parent', threadId: 'omt_topic', createdAt: 1760000000123 } });
  expect(replay).toEqual(normalize({ ...group, ...links, reply_to: 'om_parent' }, owner, access));
  expect(normalize({ ...history, create_time: 1760000000123 }, owner, access)?.feishu?.createdAt).toBe(0);
});

test('bound startup resolves the app from auth status and the bot from the upstream API', async () => {
  const access: FeishuAccess = { owner, since: 1 };
  const calls: string[][] = [];
  await expect(resolveIdentity(async args => {
    calls.push(args);
    if (args[0] === 'auth') return JSON.stringify({ appId: 'cli_app', identities: { user: { openId: owner }, bot: { status: 'ready' } } }, null, 2);
    return '{"bot":{"open_id":"ou_bot"}}\n';
  }, owner, access)).resolves.toBe(owner);
  expect(calls).toEqual([
    ['auth', 'status', '--json'], ['api', 'GET', '/open-apis/bot/v3/info', '--as', 'bot', '--format', 'ndjson'],
  ]);
  expect(access).toMatchObject({ appId: 'cli_app', botId: 'ou_bot' });
});

test('owner mismatches fail before any bot lookup, and unbound startup needs only the user', async () => {
  const access: FeishuAccess = { owner, since: 1 };
  const calls: string[][] = [];
  const read = async (args: string[]) => {
    calls.push(args);
    return JSON.stringify({ identities: { user: { openId: 'ou_local' } } });
  };
  await expect(resolveIdentity(read, owner, access)).rejects.toThrow('not the bound reply owner');
  expect(access.botId).toBeUndefined();
  await expect(resolveIdentity(read)).resolves.toBe('ou_local');
  expect(calls).toEqual([['auth', 'status', '--json'], ['auth', 'status', '--json']]);
  const direct = { ...group, chat_type: 'p2p', sender_id: 'ou_local' };
  expect(normalize(direct, 'ou_local')?.sender).toBe('ou_local');
  expect(normalize({ ...direct, sender_id: owner }, 'ou_local')).toBeUndefined();
});
