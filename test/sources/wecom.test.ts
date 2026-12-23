import { expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { WSClient } from '@wecom/aibot-node-sdk';
import { key, type OutboundMessage } from '../../../dsh-superagent-prototype/src/core/index.ts';
import { channels } from '../../src/app/delivery/channels.ts';
import { messages } from '../../src/app/orchestration.ts';
import { channelAllowed, inbox } from '../../src/runtime.ts';
import type { ChannelSender, Context, Message } from '../../src/sources/registry.ts';
import start, { connectWecom } from '../../src/sources/wecom/index.ts';

const logger = { debug() {}, info() {}, warn() {}, error() {} };
const source = 'wecom';
const botId = 'bot';
const secret = 'test-credential';
const ordinary = { aibotid: botId, chattype: 'single', from: { userid: 'owner' }, msgtype: 'text', text: { content: '请处理试点工单' } };

function endpoint(authCode = 0) {
  const requests: { chatid: string; chat_type: number; msgtype: string; markdown: { content: string } }[] = [];
  const subscriptions: unknown[] = [];
  const server = Bun.serve<undefined>({
    hostname: '127.0.0.1', port: 0,
    fetch(req, server) { return server.upgrade(req) ? undefined : new Response(null, { status: 400 }); },
    websocket: {
      open(socket) { serverSocket = socket; },
      message(socket, data) {
        const { cmd, headers, body } = JSON.parse(data.toString());
        if (cmd === 'aibot_subscribe') subscriptions.push(body);
        if (cmd === 'aibot_send_msg') requests.push(body);
        socket.send(JSON.stringify({ headers, errcode: cmd === 'aibot_subscribe' ? authCode : 0,
          errmsg: authCode && cmd === 'aibot_subscribe' ? secret : 'ok' }));
      },
    },
  });
  let serverSocket: Bun.ServerWebSocket<undefined>;
  const frame = (cmd: string, body: object) => serverSocket.send(JSON.stringify({ cmd, headers: { req_id: 'callback' }, body }));
  return {
    client: new WSClient({ wsUrl: `ws://${server.hostname}:${server.port}`, botId, secret, logger,
      reconnectInterval: 10, maxAuthFailureAttempts: 0 }),
    requests, subscriptions,
    message(msgid: string, fields: object = {}) { frame('aibot_msg_callback', { ...ordinary, msgid, ...fields }); },
    replace() { frame('aibot_event_callback', { msgtype: 'event', event: { eventtype: 'disconnected_event' } }); },
    disconnect() { serverSocket.close(1012); },
    close() { return server.stop(true); },
  };
}

function fixture(onMessage: (message: Message) => number | null = () => null) {
  const controller = new AbortController();
  const events: string[] = [];
  const allowed = new Set(['owner']);
  let sender: ChannelSender;
  let changed = Promise.withResolvers<void>();
  const ctx: Context = {
    signal: controller.signal, source: undefined, wecom: { configPath: '', allows: id => allowed.has(id) },
    failed: () => controller.abort(),
    emit(message) { const seq = onMessage(message); changed.resolve(); return seq; },
    log(event) { events.push(event); changed.resolve(); },
    channel(send) { sender = send; },
  };
  return { controller, events, allowed, ctx, get sender() { return sender; },
    async until(condition: () => boolean) {
      while (!condition()) {
        await changed.promise;
        changed = Promise.withResolvers<void>();
      }
    },
  };
}

test('WeCom DMs deduplicate and deliver the original ticket’s acknowledgement and result across reconnect', async () => {
  using db = new Database(':memory:');
  const bus = messages(db, undefined, async () => { throw new Error('No model needed'); });
  const save = inbox(db);
  const accepted = new Map<string, Message>();
  const f = fixture(message => {
    const seq = save(source, message);
    if (seq !== null) {
      accepted.set(message.id, message);
      bus.receive(source, message);
    }
    return seq;
  });
  const remote = endpoint();
  const outbox = channels(db, undefined, () => f.sender, message => channelAllowed(bus, message));
  try {
    bus.settings.update({ sources: { wecom: { allowed: [{ id: 'owner' }] } } });
    await connectWecom(f.ctx, botId, remote.client);
    remote.message('stranger', { from: { userid: 'other' } });
    remote.message('group', { chattype: 'group' });
    remote.message('nontext', { msgtype: 'voice' });
    remote.message('channel', { compat_info: { source: 'channel' } });
    remote.message('empty', { text: { content: '   ' } });
    remote.message('wrong-bot', { aibotid: 'another-bot' });
    remote.message('first');
    remote.message('first');
    remote.message('second');
    await f.until(() => accepted.has('bot:second'));
    expect([...accepted.keys()]).toEqual(['bot:first', 'bot:second']);
    expect(db.query('SELECT id FROM inbox ORDER BY seq').all()).toEqual([{ id: 'bot:first' }, { id: 'bot:second' }]);
    const trigger = bus.repo.triggers.get(key(source, 'bot:first'))!;
    expect(trigger).toMatchObject({ human: true, addressed: 'direct', actor: { id: 'owner', source } });
    bus.engine.evaluateDue();
    const { ticketId } = bus.engine.decide(trigger.id, { evalId: bus.engine.candidate(trigger.id)!.evalId,
      kind: 'accept', title: 'Pilot', scope: 'Pilot test', reason: 'Requested' });
    const ack: OutboundMessage = { id: 'ack', ticketId, kind: 'reply', text: '已收到', channel: trigger.channel! };
    outbox.enqueue(ack);
    await outbox.flush(f.ctx.signal);
    expect(outbox.status('ack')).toBe('sent');

    remote.disconnect();
    await f.until(() => f.events.filter(event => event === 'authenticated').length === 2);
    remote.message('after-reconnect');
    await f.until(() => accepted.has('bot:after-reconnect'));
    const long = '🙂'.repeat(5_120) + 'extra';
    outbox.enqueue({ ...ack, id: 'result', text: long });
    await outbox.flush(f.ctx.signal);
    expect(outbox.status('result')).toBe('sent');
    expect(remote.subscriptions).toEqual([{ bot_id: botId, secret }, { bot_id: botId, secret }]);
    expect(remote.requests).toEqual([
      { chatid: 'owner', chat_type: 1, msgtype: 'markdown', markdown: { content: '已收到' } },
      { chatid: 'owner', chat_type: 1, msgtype: 'markdown', markdown: { content: '🙂'.repeat(5_119) + '…' } },
    ]);

    f.allowed.delete('owner');
    outbox.enqueue({ ...ack, id: 'revoked' });
    await outbox.flush(f.ctx.signal);
    expect(outbox.status('revoked')).toBe('dropped');
    expect(remote.requests).toHaveLength(2);
    remote.replace();
    await f.until(() => f.ctx.signal.aborted);
    expect(f.events).toContain('connection_replaced');
  } finally {
    f.controller.abort();
    await remote.close();
    await bus.close();
  }
});

test('a rejected subscription fails startup without exposing the provider response', async () => {
  const remote = endpoint(40001);
  const f = fixture();
  try {
    await expect(connectWecom(f.ctx, botId, remote.client)).rejects.toThrow('WeCom authentication_failed');
    expect(f.events).not.toContain('authenticated');
    expect(f.events.join(' ')).not.toContain(secret);
    expect(remote.subscriptions).toHaveLength(1);
  } finally {
    f.controller.abort();
    await remote.close();
  }
});

test('credential loading rejects readable files and redacts invalid JSON input', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'sa-wecom-'));
  const f = fixture();
  const file = join(dir, 'wecom.json');
  const ctx = { ...f.ctx, wecom: { ...f.ctx.wecom!, configPath: file } };
  try {
    await writeFile(file, JSON.stringify({ botId, secret }), { mode: 0o644 });
    await expect(start(ctx)).rejects.toThrow('requires a private');
    const bad = join(dir, 'bad.json');
    await writeFile(bad, `unparseable-${secret}`, { mode: 0o600 });
    ctx.wecom.configPath = bad;
    await expect(start(ctx)).rejects.toThrow('requires a private');
    expect(f.events).toEqual(['invalid_credentials_file', 'invalid_credentials_file']);
  } finally { await rm(dir, { recursive: true, force: true }); }
});
