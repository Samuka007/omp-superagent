import { execFileSync } from 'node:child_process';
import { chmodSync } from 'node:fs';
import { createConnection, createServer, type Server, type Socket } from 'node:net';
import { isAbsolute, join } from 'node:path';
import {
  completionTools, isAction, unsubmitted, validateSubmission, type CompletionContext, type CompletionToolSpec, type TurnResult,
} from '../app/actions.ts';
import { inboxPath, readFrames, readinessPath, type DeliveryEvent, type UiBinding } from './inbox.ts';
import { ensurePrivateDir, prepareSocket } from '../infra/socket.ts';

type Message = {
  role: string;
  content?: string | readonly { type: string; text?: string }[];
  attribution?: string;
  userInitiated?: boolean;
  stopReason?: string;
};
type Context = {
  mode: string;
  agent: { kind: string };
  sessionManager: { getSessionId(): string };
  isIdle(): boolean;
  hasPendingMessages(): boolean;
};
type Events = {
  session_start: unknown;
  session_switch: unknown;
  session_branch: unknown;
  session_tree: unknown;
  session_clear: unknown;
  session_shutdown: unknown;
  message_start: { message: Message };
  context: { messages: readonly Message[] };
  agent_end: { messages: readonly Message[]; willContinue?: boolean };
};
type ToolReply = { content: [{ type: 'text'; text: string }]; details: Record<string, never>; isError?: true };
type CompletionTool = CompletionToolSpec & {
  loadMode: 'essential';
  approval: 'read';
  execute(id: string, args: unknown, signal: AbortSignal | undefined, onUpdate: unknown, ctx: Context): Promise<ToolReply>;
};
type ExtensionAPI = {
  registerTool(tool: CompletionTool): void;
  on<E extends keyof Events>(event: E, handler: (event: Events[E], ctx: Context) => unknown): void;
  sendUserMessage(prompt: string, options: { attribution: 'agent'; deliverAs: 'followUp' }): Promise<void>;
};
type Dispatch = {
  id: string;
  token: string;
  sockets: Set<Socket>;
  completion: CompletionContext;
  expiresAt?: number;
  accepted: boolean;
  read: boolean;
};
type Listener = { server: Server; sockets: Set<Socket>; ready: boolean };

function restoredLaunch() {
  const pane = process.env.TERN_PANE;
  if (process.env.TERN_HIBERNATE_RESUME !== '1' || !pane) return;
  // Tern resumes with `omp --restore`, omitting the original env arguments.
  // The daemon retains the launch command; read metadata from our pane without running it.
  try {
    const { sessions } = JSON.parse(execFileSync('tern', ['ls', '--json'], { encoding: 'utf8', timeout: 5_000 }));
    for (const session of sessions) for (const tab of session.tabs) for (const block of tab.blocks) {
      if (String(block.id) !== pane || typeof block.command !== 'string' || !isAbsolute(block.cwd ?? '')) continue;
      const match = /^env OMP_SA_UI_SESSION=([\da-f-]+) OMP_SA_UI_ROLE=(main|worker) OMP_SA_UI_TICKET=([\da-f]*) /.exec(block.command);
      if (!match) return;
      const dir = join(block.cwd, '.state');
      const state = `OMP_SA_UI_STATE=${dir}`;
      const rest = block.command.slice(match[0].length);
      if (!rest.startsWith(`${state} `) && !rest.startsWith(`'${state.replaceAll("'", "'\\''")}' `)) return;
      return { OMP_SA_UI_SESSION: match[1], OMP_SA_UI_ROLE: match[2], OMP_SA_UI_TICKET: match[3], OMP_SA_UI_STATE: dir };
    }
  } catch { /* No valid launch metadata is available for this pane. */ }
}

function launchBinding(): { binding: UiBinding; dir: string } | undefined {
  const env = process.env.OMP_SA_UI_SESSION ? process.env : restoredLaunch();
  if (!env) return;
  const { OMP_SA_UI_SESSION: session, OMP_SA_UI_ROLE: role, OMP_SA_UI_TICKET: ticket, OMP_SA_UI_STATE: dir } = env;
  if (session?.length !== 36 || !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(session) ||
      !dir || !isAbsolute(dir)) return;
  if (role === 'main' && ticket === '') return { binding: { role, session }, dir };
  if (role === 'worker' && ticket?.length === 32 && /^[0-9a-f]+$/.test(ticket)) {
    return { binding: { role, session, ticket }, dir };
  }
}

function completionFor(binding: UiBinding, value: unknown): CompletionContext | undefined {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return;
  const { stage, acknowledged, followup, inferred } = value as Record<string, unknown>;
  if (stage !== 'work' && stage !== 'candidate' && stage !== 'followup' && stage !== 'report') return;
  if ((binding.role === 'worker') !== (stage === 'work')) return;
  if (acknowledged !== undefined && typeof acknowledged !== 'boolean') return;
  if (followup !== undefined && typeof followup !== 'boolean') return;
  if (inferred !== undefined && typeof inferred !== 'boolean') return;
  return { stage, acknowledged, followup, inferred };
}

function operatorMessage(message: Message): boolean {
  return (message.role === 'user' && message.attribution !== 'agent') ||
    (message.role === 'custom' && message.attribution === 'user') ||
    (message.role === 'developer' && message.userInitiated === true);
}

function toolReply(text: string, rejected = false): ToolReply {
  return { content: [{ type: 'text', text }], details: {}, ...(rejected && { isError: true }) };
}

function textBlocks(content: Message['content']): string {
  if (typeof content === 'string') return content;
  let text = '';
  for (const block of content ?? []) if (block.type === 'text' && block.text) text += block.text;
  return text;
}

// The native user-message API acknowledges actual queue admission, but has no
// metadata field. A leading per-attempt tag is trusted only on agent-attributed
// input; identical pasted text, or history from an earlier attempt, cannot own tools.
function deliveryToken(message: Message): string | undefined {
  if (message.role !== 'user' || message.attribution !== 'agent') return;
  const content = typeof message.content === 'string' ? message.content : message.content?.[0]?.text;
  return content?.match(/^〔SuperAgent delivery ([0-9a-f-]{36})〕\n/)?.[1];
}

function send(socket: Socket, id: string, event: DeliveryEvent) {
  if (!socket.writable || socket.destroyed) return;
  const line = `${JSON.stringify({ id, ...event })}\n`;
  if (event.type === 'result' || event.type === 'error' || event.type === 'pong' || event.type === 'busy') socket.end(line);
  else socket.write(line);
}

export default function (pi: ExtensionAPI) {
  const launched = launchBinding();
  if (!launched) return;
  const { binding, dir } = launched;
  const pending = new Map<string, Dispatch>();
  const tracked = new Map<string, Dispatch>();
  const completed = new Map<string, TurnResult>();
  let listener: Listener | undefined;
  let active: Dispatch | undefined;
  let contextToken: string | undefined;

  function bound(ctx: Context) {
    return ctx.mode === 'tui' && ctx.agent.kind === 'main' && ctx.sessionManager.getSessionId() === binding.session;
  }

  function publish(dispatch: Dispatch, event: DeliveryEvent) {
    for (const socket of dispatch.sockets) send(socket, dispatch.id, event);
  }

  function accept(dispatch: Dispatch) {
    if (pending.get(dispatch.id) !== dispatch || dispatch.accepted) return;
    dispatch.accepted = true;
    publish(dispatch, { type: 'accepted' });
  }

  function read(dispatch: Dispatch) {
    if (dispatch.read) return;
    accept(dispatch);
    dispatch.read = true;
    publish(dispatch, { type: 'read' });
  }

  function finish(dispatch: Dispatch, event: Extract<DeliveryEvent, { type: 'error' | 'result' }>) {
    if (pending.get(dispatch.id) !== dispatch) return;
    pending.delete(dispatch.id);
    tracked.delete(dispatch.token);
    if (active === dispatch) active = undefined;
    if (event.type === 'result') completed.set(dispatch.id, event.result);
    publish(dispatch, event);
  }

  for (const tool of completionTools(binding.role)) {
    pi.registerTool({
      ...tool,
      loadMode: 'essential',
      approval: 'read',
      async execute(_id, args, signal, _onUpdate, ctx) {
        if (signal?.aborted) return toolReply('This completion call was interrupted.', true);
        const dispatch = active;
        if (!dispatch || !bound(ctx)) return toolReply('This tool is only available to an active SuperAgent dispatch.', true);
        let result: TurnResult;
        try {
          result = validateSubmission(dispatch.completion, tool.name, args);
        } catch (error) {
          return toolReply(error instanceof Error ? error.message : 'Invalid completion; check the tool arguments.', true);
        }
        read(dispatch);
        if (isAction(result)) {
          if (result.kind === 'ack') dispatch.completion.acknowledged = true;
          publish(dispatch, { type: 'action', result });
          return toolReply('Action published. Continue working on this dispatch.');
        }
        finish(dispatch, { type: 'result', result });
        return toolReply('Completion published for this dispatch.');
      },
    });
  }

  function reset(error: string) {
    for (const dispatch of pending.values()) finish(dispatch, { type: 'error', error });
  }

  function stop(error: string) {
    if (!listener) return;
    const { server, sockets } = listener;
    listener = undefined;
    reset(error);
    server.close();
    for (const socket of sockets) if (!socket.writableEnded) socket.destroy();
  }

  function connect(socket: Socket, owner: Listener, ctx: Context) {
    if (listener !== owner || !owner.ready || !bound(ctx)) return socket.destroy();
    owner.sockets.add(socket);
    let subscribed: Dispatch | undefined;
    socket.on('error', () => socket.destroy());
    socket.once('close', () => {
      owner.sockets.delete(socket);
      subscribed?.sockets.delete(socket);
    });
    socket.setTimeout(10_000, () => socket.destroy());
    readFrames(socket, 8 * 1024 * 1024, value => {
      socket.setTimeout(0);
      const id = typeof value.id === 'string' ? value.id : '';
      const respond = (event: DeliveryEvent) => { send(socket, id, event); return false; };
      if (!id || listener !== owner || !bound(ctx) || value.session !== binding.session ||
          value.role !== binding.role || value.ticket !== binding.ticket) {
        return respond({ type: 'error', error: 'OMP delivery does not match the session' });
      }
      if (value.op === 'ping') return respond({ type: 'pong' });
      const { prompt, expiresAt } = value;
      const completion = completionFor(binding, value.completion);
      if (value.op !== 'deliver' || typeof prompt !== 'string' || !prompt.trim() || !completion ||
          (expiresAt !== undefined && (typeof expiresAt !== 'number' || !Number.isFinite(expiresAt)))) {
        return respond({ type: 'error', error: 'Invalid OMP delivery' });
      }
      const cached = completed.get(id);
      if (cached) {
        send(socket, id, { type: 'accepted' });
        send(socket, id, { type: 'read' });
        return respond({ type: 'result', result: cached });
      }
      if (binding.role === 'main') {
        const now = Date.now();
        if (expiresAt !== undefined && expiresAt <= now) return respond({ type: 'busy' });
        for (const dispatch of pending.values()) {
          if (dispatch.expiresAt === undefined || dispatch.expiresAt > now) continue;
          // A host timeout releases the durable lane, but OMP still owns the native turn.
          // Let the host retry without queueing more prompts behind the expired turn.
          if (!ctx.isIdle() || ctx.hasPendingMessages()) return respond({ type: 'busy' });
          finish(dispatch, { type: 'error', error: 'The OMP delivery did not finish' });
        }
      }
      const existing = pending.get(id);
      if (existing) {
        // OMP can withdraw an accepted queued prompt on interrupt. Only retry
        // an orphan once the native session has neither running nor queued work.
        if (existing.accepted && existing.sockets.size === 0 && ctx.isIdle() && !ctx.hasPendingMessages()) {
          finish(existing, { type: 'error', error: 'The OMP delivery did not finish' });
        } else {
          subscribed = existing;
          existing.sockets.add(socket);
          if (existing.accepted) send(socket, id, { type: 'accepted' });
          if (existing.read) send(socket, id, { type: 'read' });
          return false;
        }
      }

      const token = crypto.randomUUID();
      const dispatch: Dispatch = { id, token, completion, expiresAt, sockets: new Set([socket]), accepted: false, read: false };
      subscribed = dispatch;
      pending.set(id, dispatch);
      tracked.set(token, dispatch);
      // The follow-up queue also wakes an idle OMP session. Using it for both cases
      // avoids an idle check racing a newly started manual prompt or another delivery.
      void (async () => {
        try {
          await pi.sendUserMessage(`〔SuperAgent delivery ${token}〕\n${prompt}`, { attribution: 'agent', deliverAs: 'followUp' });
          accept(dispatch);
        } catch {
          finish(dispatch, { type: 'error', error: 'OMP could not enqueue the delivery' });
        }
      })();
      return false;
    }, () => send(socket, '', { type: 'error', error: 'Invalid OMP request' }));
  }

  pi.on('session_start', async (_event, ctx) => {
    if (!bound(ctx) || listener) return;
    const path = inboxPath(dir, binding.session);
    ensurePrivateDir(dir);

    const server = createServer(socket => connect(socket, owner, ctx));
    const owner: Listener = { server, sockets: new Set(), ready: false };
    listener = owner;
    try {
      await prepareSocket(path);
      if (listener !== owner) return;
      const ready = Promise.withResolvers<void>();
      server.once('close', ready.resolve);
      server.on('error', error => {
        if (owner.ready && listener === owner) stop('OMP listener failed');
        else ready.reject(error);
      });
      server.listen(path, () => {
        if (listener !== owner) return;
        try {
          chmodSync(path, 0o600);
          owner.ready = true;
          const up = createConnection(readinessPath(dir, binding.session));
          up.once('connect', () => up.end());
          up.once('error', () => up.destroy());
          ready.resolve();
        } catch (error) { ready.reject(error); }
      });
      await ready.promise;
    } catch (error) {
      if (listener === owner) stop('OMP listener failed');
      throw error;
    }
  });

  pi.on('message_start', ({ message }, ctx) => {
    if (!bound(ctx)) return;
    const token = deliveryToken(message);
    if (!token && !operatorMessage(message)) return;
    const next = token ? tracked.get(token) : undefined;
    if (active && active !== next) finish(active, { type: 'error', error: 'Another prompt entered the OMP turn' });
    active = next;
    if (next && next.token === contextToken) read(next);
  });

  pi.on('context', ({ messages }, ctx) => {
    if (!pending.size || !bound(ctx)) return;
    // OMP can compose the provider context before emitting the queued input's
    // message_start. Pair those observations without relying on object identity.
    contextToken = undefined;
    for (let i = messages.length - 1; i >= 0; i--) {
      const message = messages[i]!;
      if (operatorMessage(message)) break;
      const token = deliveryToken(message);
      if (token) {
        contextToken = token;
        if (active?.token === token) read(active);
        break;
      }
    }
  });

  pi.on('agent_end', (event, ctx) => {
    const dispatch = active;
    if (!dispatch || !bound(ctx) || event.willContinue) return;
    // An end notification from an earlier loop may arrive after a follow-up started.
    const start = event.messages.findLastIndex(message => deliveryToken(message) === dispatch.token);
    if (start < 0) return;
    let assistant: Message | undefined;
    for (let i = event.messages.length - 1; i > start; i--) {
      const message = event.messages[i]!;
      if (operatorMessage(message) || deliveryToken(message)) {
        finish(dispatch, { type: 'error', error: 'Another prompt entered the OMP turn' });
        return;
      }
      if (!assistant && message.role === 'assistant') assistant = message;
    }
    if (!assistant || assistant.stopReason === 'aborted' || assistant.stopReason === 'error') {
      finish(dispatch, { type: 'error', error: assistant?.stopReason === 'aborted'
        ? 'The dispatched OMP turn was aborted' : 'The dispatched OMP turn failed' });
      return;
    }
    read(dispatch);
    const { stage } = dispatch.completion;
    finish(dispatch, { type: 'result', result: unsubmitted(stage, stage === 'work' ? textBlocks(assistant.content) : '') });
  });

  function conversationChanged(_event: unknown, ctx: Context) {
    if (!bound(ctx)) stop('OMP session changed');
    else reset('OMP conversation changed');
  }

  pi.on('session_switch', () => stop('OMP session changed'));
  pi.on('session_branch', conversationChanged);
  pi.on('session_tree', conversationChanged);
  pi.on('session_clear', conversationChanged);
  pi.on('session_shutdown', () => stop('OMP session closed'));
}
