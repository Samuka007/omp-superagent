import { Database } from 'bun:sqlite';
import { z } from 'zod';
import { key, type OutboundMessage } from '../../dsh-superagent-prototype/src/core/index.ts';
import { controlCommands, validProviderName } from './app/control.ts';
import { channels } from './app/delivery/channels.ts';
import { messages, type MessageBus } from './app/orchestration.ts';
import { Providers, type Message } from './sources/registry.ts';
import { createSourceContext } from './sources/context.ts';
import { DEFAULT_SCOPE } from './sources/trigger.ts';
import { controlSocket, frameworkRoot, stateDir } from './infra/paths.ts';
import { ensurePrivateDir, prepareSocket } from './infra/socket.ts';
import { acceptsFeishu, type FeishuAccess } from './sources/feishu/config.ts';
import { membershipSync } from './sources/feishu/members.ts';
import { delivery } from './sources/feishu/delivery.ts';
import { sendFeishu } from './sources/feishu/reply.ts';
import { startHistory } from './sources/feishu/history.ts';

export function inbox(db: Database) {
  db.run(`CREATE TABLE IF NOT EXISTS inbox (
    seq INTEGER PRIMARY KEY, source TEXT NOT NULL, id TEXT NOT NULL,
    sender TEXT NOT NULL, thread TEXT NOT NULL, text TEXT NOT NULL,
    received TEXT DEFAULT CURRENT_TIMESTAMP, UNIQUE(source, id))`);
  const insert = db.query(`INSERT INTO inbox(source,id,sender,thread,text) VALUES (?,?,?,?,?)
    ON CONFLICT(source,id) DO NOTHING`);
  return (source: string, message: Message) => {
    const { id, sender, thread, text } = message;
    const result = insert.run(source, id, sender, thread, text);
    if (!result.changes) return null;
    const seq = Number(result.lastInsertRowid);
    return seq;
  };
}

/** Deliver only to the exact destination recorded on a currently listened-to Trigger. */
export function channelAllowed({ repo, settings }: Pick<MessageBus, 'repo' | 'settings'>, message: OutboundMessage): boolean {
  const { channel: { source, thread, address }, ticketId } = message;
  if (source === 'local' || source === 'feishu') return false;
  const fields = Object.keys(address);
  const matches = (id: string) => {
    const trigger = repo.triggers.get(id);
    const target = trigger?.channel;
    if (trigger?.source !== source || target?.source !== source || target.thread !== thread
      || Object.keys(target.address).length !== fields.length
      || !fields.every(field => Object.hasOwn(target.address, field) && target.address[field] === address[field])) return false;
    const disposition = repo.triggers.disposition(id);
    return !!disposition && !disposition.filtered && settings.scope.scope(trigger).listened;
  };
  if (!ticketId) return !!address.messageId && matches(key(source, address.messageId));
  const ticket = repo.tickets.get(ticketId);
  // Adapter-specific addresses need not contain a native ID, so resolve them through the ticket's own Triggers.
  return !!ticket && ticket.ended?.by !== 'human' && (ticket.origin.triggerIds.some(matches)
    || ticket.inputs.some(input => input.kind === 'trigger' && !input.context && matches(input.triggerId)));
}

// Live events and backfill share the same receiving scope and activation horizon.
export function admitted(message: Message, policy: FeishuAccess) {
  const meta = message.feishu;
  return !!meta && /^om_[\w-]+$/.test(message.id) && /^oc_[\w-]+$/.test(meta.chatId)
    && Number.isSafeInteger(meta.createdAt) && meta.createdAt >= policy.since && acceptsFeishu(message, policy);
}

// A disabled source exposes no due replies (no timer spin) and never flushes;
// re-enabling it wakes the bus, which drains the delivery ledger instead.
export function sourceGated<T extends { flush(signal: AbortSignal): Promise<void>; nextDue?(): number | undefined }>(
  channel: T, enabled: () => boolean) {
  return {
    ...channel,
    async flush(signal: AbortSignal) { if (enabled()) await channel.flush(signal); },
    nextDue(): number | undefined { return enabled() ? channel.nextDue?.() : undefined; },
  };
}

if (import.meta.main) {
  process.umask(0o077);
  ensurePrivateDir(stateDir);
  await prepareSocket(controlSocket);
  const db = new Database(`${stateDir}/inbox.sqlite`);
  const save = inbox(db);
  const settings = Bun.file(`${stateDir}/feishu-replies.json`);
  const policy: FeishuAccess | undefined = await settings.exists() ? z.object({
    owner: z.string().startsWith('ou_'), since: z.number().int().positive(),
  }).parse(await settings.json()) : undefined;
  const replies = policy ? delivery(db, policy, sendFeishu) : undefined;
  const monitors = new Set<ReadableStreamDefaultController<Uint8Array>>();
  const encoder = new TextEncoder();
  // Bun's Unix listener has a 10s idle limit between writes. Blank lines are keepalives.
  const heartbeat = encoder.encode('\n');
  let keepalive: NodeJS.Timeout | undefined;
  let providers: Providers;
  const enabled = () => providers.names().includes('feishu');
  // Sender and scope checks run during delivery, after bus and providers are constructed.
  const replyChannel = channels(db, replies && sourceGated(replies, enabled),
    source => {
      const { sources } = messageBus.settings.get();
      return Object.hasOwn(sources, source) && sources[source]?.enabled ? providers.sender(source) : undefined;
    }, message => channelAllowed(messageBus, message));
  const messageBus = messages(db, line => {
    if (!monitors.size) return;
    const chunk = encoder.encode(line + '\n');
    for (const monitor of monitors) monitor.enqueue(chunk);
  }, undefined, replyChannel, policy?.owner);
  if (policy) policy.config = () => messageBus.settings.get().feishu;
  let monitored: Promise<void> | undefined;
  const bus = {
    ...messageBus,
    wake() {
      const drain = messageBus.wake();
      if (drain !== monitored) {
        monitored = drain;
        void drain.catch(() => {
          console.error('SA_ERROR runtime drain_failed');
          process.exit(1);
        });
      }
      return drain;
    },
  };
  const members = membershipSync(bus.settings, () => { void bus.wake(); });
  const receive = db.transaction((source: string, input: Message) => {
    const channel = source === 'feishu' ? replies : undefined;
    const message = channel?.resolve(input) ?? input;
    if (policy && source === 'feishu' && !admitted(message, policy)) return null;
    const seq = save(source, message);
    if (seq === null) return null;
    channel?.admit(message);
    bus.receive(source, message);
    return seq;
  });
  const store = (source: string, message: Message) => {
    const seq = receive(source, message);
    if (seq !== null) {
      console.log(`SA_RECEIVED ${source} seq=${seq}`);
      void bus.wake();
    }
    return seq;
  };
  // History follows the provider lifecycle: one tracked run, started only while Feishu
  // is enabled with a bound owner, aborted cleanly before the database closes.
  let feishuHistory: { controller: AbortController; done: Promise<void> } | undefined;
  let historyOps: Promise<void> = Promise.resolve();
  const stopHistory = () => {
    const current = feishuHistory;
    feishuHistory = undefined;
    current?.controller.abort();
    return current?.done ?? Promise.resolve();
  };
  const restartHistory = async () => {
    await stopHistory();
    if (!policy || !enabled()) return;
    const controller = new AbortController();
    feishuHistory = { controller, done: (async () => {
      try { await startHistory(db, policy, message => store('feishu', message), controller.signal); }
      catch {
        if (!controller.signal.aborted) console.error('SA_ERROR feishu history_failed');
      }
    })().finally(() => { if (feishuHistory?.controller === controller) feishuHistory = undefined; }) };
  };
  let shuttingDown = false;
  providers = new Providers(frameworkRoot, store, {
    feishu: policy,
    wechatKf: {
      configPath: `${stateDir}/wechat-kf.json`,
      owner() {
        const config = bus.settings.get().sources['wechat-kf'];
        if (config?.enabled && Object.hasOwn(config.scopes, DEFAULT_SCOPE) && config.allowed.length === 1
          && config.allowed[0]!.id !== config.self) return config.allowed[0]!.id;
      },
      resumeReplies() {
        replyChannel.resume('wechat-kf');
        queueMicrotask(() => { void bus.wake(); });
      },
      deferReply(id) { replyChannel.defer('wechat-kf', id); },
    },
    syncMembers: async () => { if (policy) await members.sync(); },
    context: (source, signal) => createSourceContext(db, bus, source, signal),
    committed(name) {
      if (name === 'feishu') historyOps = historyOps.then(restartHistory);
      void bus.wake(); // A newly available sender can drain its pending replies.
    },
    async stopping(name) {
      if (!shuttingDown) void bus.wake();
      if (name === 'feishu') {
        members.stop();
        historyOps = historyOps.then(stopHistory);
        await historyOps;
      }
    },
  }, policy?.owner);
  const status = () => {
    const loaded = providers.names();
    const { paused, feishu } = bus.settings.get();
    const groups = feishu.chats.length > 0 || feishu.otherChats === 'mentions';
    const listening = !!replies && loaded.includes('feishu');
    return { pid: process.pid, main: messageBus.mainSession, loaded, paused,
      feishuReplies: !listening || !(groups || feishu.directMessages) ? 'off' : groups ? 'scoped-thread' : 'direct-thread',
      history: feishuHistory ? 'on' : 'off' };
  };
  const command = controlCommands({ db, bus, providers, status, replyStatus: id => replyChannel.status(id),
    syncMembers: policy ? members.sync : undefined });
  // Eagerly create the one visible main before any provider can deliver input.
  await messageBus.start();
  for (const name of Bun.argv.slice(2)) {
    if (!validProviderName.test(name)) throw new Error('Invalid provider name');
    await providers.load(name);
  }
  const server = Bun.serve({
    unix: controlSocket, maxRequestBodySize: 33 * 1024 * 1024,
    async fetch(req, srv) {
      const path = new URL(req.url).pathname;
      if (path !== '/kf/media/upload' && (Number(req.headers.get('content-length')) > 128 * 1024
        || req.headers.has('transfer-encoding'))) return new Response('request too large', { status: 413 });
      if (path.startsWith('/kf/')) {
        srv.timeout(req, 120);
        return providers.kfRequest(req);
      }
      if (req.method === 'GET' && path === '/watch') {
        srv.timeout(req, 0);
        let client: ReadableStreamDefaultController<Uint8Array>;
        return new Response(new ReadableStream<Uint8Array>({
          start(controller) {
            client = controller;
            controller.enqueue(encoder.encode('Superagent · Orchestrator / Worker · metadata only\n'));
            monitors.add(client);
            keepalive ??= setInterval(() => {
              for (const monitor of monitors) monitor.enqueue(heartbeat);
            }, 5000);
          },
          cancel() {
            monitors.delete(client);
            if (!monitors.size) {
              clearInterval(keepalive);
              keepalive = undefined;
            }
          },
        }), { headers: { 'Content-Type': 'text/plain; charset=utf-8' } });
      }
      srv.timeout(req, 60);
      if (req.method !== 'POST') return new Response('use POST', { status: 400 });
      return command(await req.json().catch(() => null), () => srv.timeout(req, 0));
    },
  });
  console.log('SA_READY', JSON.stringify(status()));
  void bus.wake();
  async function shutdown() {
    shuttingDown = true;
    clearInterval(keepalive);
    members.stop();
    for (const client of monitors) client.close();
    monitors.clear();
    for (const name of providers.names()) await providers.unload(name);
    await historyOps; // History resolves on abort, before the database closes.
    await bus.close();
    await server.stop(true);
    db.close();
  }
  process.once('SIGTERM', shutdown);
  process.once('SIGINT', shutdown);
}
