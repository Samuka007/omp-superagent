import { basename, join } from 'node:path';
import { unlink } from 'node:fs/promises';
import type { OutboundMessage } from '../../../dsh-superagent-prototype/src/core/index.ts';
import type { SourceContext } from './context.ts';
import type { FeishuAccess } from './feishu/config.ts';

export type Message = {
  id: string;
  sender: string;
  thread: string;
  text: string;
  /** Other native thread IDs this event belongs to, in the same Source. */
  threads?: readonly string[];
  /** Adapter facts, not claims parsed from message text. For custom Sources both must be explicit to address as a person. */
  human?: boolean;
  addressed?: 'mention' | 'direct' | null;
  /** Configured receiving row (defaults to "default"). Metadata alone cannot select it. */
  scope?: string;
  meta?: Record<string, unknown>;
  /** Defaults to the primary thread and native message ID. Null means no reply Channel. */
  channel?: { thread?: string; address: Record<string, string> } | null;
  url?: string;
  feishu?: {
    chatId: string;
    direct?: boolean;
    mentioned?: boolean;
    botMention?: string;
    messageId?: string;
    rootId?: string;
    parentId?: string;
    threadId?: string;
    createdAt: number; // Epoch milliseconds; zero when untrusted or missing.
  };
};
export type ChannelDelivery = 'sent' | 'gone' | 'deferred';
export type ChannelSender = (message: OutboundMessage, signal: AbortSignal) => Promise<ChannelDelivery>;

type KfHandler = (request: Request) => Promise<Response>;
type WechatKfAccess = { configPath: string; owner(): string | undefined; resumeReplies(): void; deferReply(id: string): void };

export type Context = {
  signal: AbortSignal;
  source: SourceContext | undefined;
  failed(): void;
  emit(message: Message): number | null;
  log(event: string): void;
  /** Register this generation's outbound sender during startup. */
  channel(send: ChannelSender): void;
  // Configured Feishu reply owner; a provider must verify its authenticated identity against it.
  owner?: string;
  feishu?: FeishuAccess;
  wechatKf?: WechatKfAccess & { register?(handler: KfHandler): void };
  syncMembers?(): Promise<void>;
};

type Receive = (input: string, thread?: string) => number | null;
export type Provider = (ctx: Context) => void | Receive | Promise<void | Receive>;

// Bundle local imports too: changing a helper must not reuse Bun's module cache.
async function compile(root: string, name: string): Promise<Provider> {
  const build = await Bun.build({
    entrypoints: [join(root, 'src', 'sources', name, 'index.ts')],
    target: 'bun', packages: 'external', throw: false,
  });
  if (!build.success) {
    const pos = build.logs[0]?.position;
    throw new Error(pos ? `compile:${pos.line}:${pos.column}` : 'compile');
  }
  // Resolve external packages against the framework, not the workspace's persistent state.
  const file = join(root, 'node_modules', '.cache', 'omp-superagent', `${name}-${crypto.randomUUID()}.mjs`);
  await Bun.write(file, build.outputs[0]);
  try {
    const { default: start } = await import(file);
    if (typeof start !== 'function') throw new Error('invalid provider');
    return start;
  } finally {
    await unlink(file);
  }
}

// Lifecycle hooks let the host react to committed loads and stopped providers,
// e.g. start/stop history only while its source is enabled.
export type ProviderHooks = {
  context?(source: string, signal: AbortSignal): SourceContext;
  committed?(name: string): void;
  stopping?(name: string): void | Promise<void>;
  feishu?: FeishuAccess;
  wechatKf?: WechatKfAccess;
  syncMembers?(): Promise<void>;
};

export class Providers {
  private active = new Map<string, { controller: AbortController; receive: void | Receive; sender?: ChannelSender; kf?: KfHandler }>();
  private updating = new Set<string>();

  constructor(private root: string, private store: (source: string, message: Message) => number | null,
    private hooks: ProviderHooks = {}, private owner?: string) {}

  names() { return [...this.active.keys()]; }

  send(name: string, text: string, thread?: string) {
    return this.active.get(name)?.receive?.(text, thread);
  }

  sender(source: string): ChannelSender | undefined {
    return this.active.get(source)?.sender;
  }

  kfRequest(request: Request) {
    const handler = this.active.get('wechat-kf')?.kf;
    if (!handler || !this.hooks.wechatKf?.owner()) {
      return Response.json({ error: 'WeChat KF is disabled or not loaded' }, { status: 503 });
    }
    return handler(request);
  }

  async load(name: string) {
    if (!name || basename(name) !== name || name === '.' || name === '..') throw new Error('invalid provider');
    if (this.updating.has(name)) throw new Error('busy');
    this.updating.add(name);
    const controller = new AbortController();
    const { signal } = controller;
    let sender: ChannelSender | undefined;
    let kf: KfHandler | undefined;
    let starting = true;
    try {
      const start = await compile(this.root, name);
      const receive = await start({
        signal,
        source: this.hooks.context?.(name, signal),
        owner: this.owner,
        ...(name === 'feishu' ? {
          feishu: this.hooks.feishu,
          syncMembers: this.hooks.syncMembers,
        } : {}),
        ...(name === 'wechat-kf' && this.hooks.wechatKf ? { wechatKf: {
          ...this.hooks.wechatKf,
          register(handler: KfHandler) { kf = handler; },
        } } : {}),
        failed: () => {
          if (signal.aborted) return;
          const active = this.active.get(name)?.controller === controller;
          if (active) this.active.delete(name);
          controller.abort();
          if (active) void this.hooks.stopping?.(name);
          console.error(`SA_ERROR ${name} stopped`);
        },
        emit: message => signal.aborted ? null : this.store(name, message),
        log: event => { if (!signal.aborted) console.log(JSON.stringify({ provider: name, event })); },
        channel: send => {
          signal.throwIfAborted();
          if (!starting) throw new Error('channel registration is only available during startup');
          sender = async (message, delivery) => {
            signal.throwIfAborted();
            delivery.throwIfAborted();
            if (message.channel.source !== name) return 'gone';
            return send(message, AbortSignal.any([signal, delivery]));
          };
        },
      });
      starting = false;
      signal.throwIfAborted();
      if (receive !== undefined && typeof receive !== 'function') throw new Error('invalid provider');
      const old = this.active.get(name);
      this.active.set(name, { controller, receive, sender, kf });
      old?.controller.abort();
      this.hooks.committed?.(name);
      console.log(`SA_LOADED ${name}`);
    } catch (error) {
      controller.abort();
      throw error;
    } finally {
      this.updating.delete(name);
    }
  }

  async unload(name: string) {
    if (this.updating.has(name)) throw new Error('busy');
    const active = this.active.get(name);
    this.active.delete(name);
    active?.controller.abort();
    console.log(`SA_UNLOADED ${name}`);
    await this.hooks.stopping?.(name);
  }
}
