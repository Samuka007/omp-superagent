import { checkedImText } from '../../../../dsh-superagent-prototype/src/infra/text.ts';

const messageIdPattern = /^om_[A-Za-z0-9_-]+$/;
const threadIdPattern = /^omt?_[A-Za-z0-9_-]+$/;
export const replyTimeoutMs = 15_000;

type Reply = { messageId: string; threadId?: string };
type FailureKind = 'gone' | 'blocked' | 'rejected' | 'retry' | 'unknown';
type FailureReason = 'target_gone' | 'confirmation_required' | 'permission_denied' | 'provider_rejected'
  | 'invalid_content' | 'command_failed' | 'invalid_response' | 'aborted';

export class FeishuReplyError extends Error {
  constructor(readonly kind: FailureKind, readonly reason: FailureReason, message: string) { super(message); }
}

export function replyArgs(target: string, key: string): string[] {
  if (!messageIdPattern.test(target)) throw new Error('Invalid Feishu reply target');
  if (!/^[0-9a-f]{32}$/i.test(key)) throw new Error('Invalid Feishu reply key');
  return [
    'im', '+messages-reply', '--as', 'bot', '--reply-in-thread', '--message-id', target,
    '--msg-type', 'post', '--content', '-', '--idempotency-key', key,
  ];
}

const inertMarkdown: Record<string, string> = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '[': '&#91;', ']': '&#93;', '@': '&#64;' };

export function replyContent(text: string): string {
  try { checkedImText(text); }
  catch { throw new FeishuReplyError('blocked', 'invalid_content', 'Feishu reply exceeds the IM word limit'); }
  // Build only a fixed markdown node. Do not use --markdown, which uploads embedded images.
  // Entity-encode markdown/XML controls for links, images, raw HTML, and mentions.
  return JSON.stringify({ zh_cn: { content: [[{ tag: 'md', text: text.replace(/[&<>\[\]]|@(?=\S)/g, char => inertMarkdown[char]) }]] } });
}

// The CLI's one canonical object guard for loosely typed JSON envelopes and payloads.
const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);
const invalidResponse = new FeishuReplyError('unknown', 'invalid_response', 'Invalid Feishu reply response');
const confirmationError = new FeishuReplyError('blocked', 'confirmation_required', 'Feishu reply requires confirmation');
const goneMessage = /\b(?:message(?:[_ ]id)? (?:(?:is|was|has been|cannot be) )?(?:recalled|withdrawn|not found)|message (?:does not|doesn't) exist|no such message)\b/i;

function failed(result: unknown): FeishuReplyError {
  if (isRecord(result) && result.ok === false && isRecord(result.error)) {
    const { code, message, type, subtype } = result.error;
    if (type === 'confirmation' || subtype === 'confirmation_required') return confirmationError;
    if (type === 'authorization' || type === 'authentication') {
      return new FeishuReplyError('blocked', 'permission_denied', 'Feishu reply permission is unavailable');
    }
    if (type === 'rate_limit' || code === 429) {
      return new FeishuReplyError('retry', 'provider_rejected', 'Feishu temporarily rejected the reply');
    }
    // A recalled or missing target is definitive; a generic validation failure is not.
    if (typeof code === 'number' && (code === 230011 || (Math.floor(code / 100) === 2300
      && typeof message === 'string' && goneMessage.test(message)))) {
      return new FeishuReplyError('gone', 'target_gone', 'Feishu reply target is gone');
    }
    if (type === 'validation') {
      return new FeishuReplyError('rejected', 'provider_rejected', 'Feishu rejected the reply');
    }
  }
  return new FeishuReplyError('unknown', 'command_failed', 'Feishu reply command failed');
}

export function parseFeishuReply(output: string, exitCode: number): Reply {
  if (exitCode === 10) throw confirmationError;
  let result: unknown;
  try { result = JSON.parse(output); }
  catch { result = undefined; }
  if (isRecord(result) && result.ok === false) throw failed(result);
  if (exitCode !== 0) throw failed(result);
  if (!isRecord(result) || ('ok' in result && result.ok !== true)) throw invalidResponse;
  const data = result.ok === true ? result.data : result;
  if (!isRecord(data)) throw invalidResponse;
  const { message_id: messageId, thread_id: threadId } = data;
  if (typeof messageId !== 'string' || !messageIdPattern.test(messageId)) throw invalidResponse;
  if (threadId === undefined) return { messageId };
  if (typeof threadId !== 'string' || !threadIdPattern.test(threadId)) throw invalidResponse;
  return { messageId, threadId };
}

export async function sendFeishu(target: string, text: string, key: string, signal: AbortSignal): Promise<Reply> {
  return sendPost(replyArgs(target, key), text, signal);
}

export async function sendOwnerDM(owner: string, text: string, key: string, signal: AbortSignal): Promise<Reply> {
  if (!/^ou_[A-Za-z0-9]+$/.test(owner) || !/^[0-9a-f]{32}$/.test(key)) throw new Error('Invalid Feishu direct message');
  return sendPost(['im', '+messages-send', '--as', 'bot', '--user-id', owner,
    '--msg-type', 'post', '--content', '-', '--idempotency-key', key], text, signal);
}

async function sendPost(args: string[], text: string, signal: AbortSignal): Promise<Reply> {
  if (signal.aborted) throw new FeishuReplyError('retry', 'aborted', 'Feishu reply aborted before start');
  const stdin = Buffer.from(replyContent(text));
  let started = false;
  let stdout: string;
  let stderr: string;
  let exitCode: number;
  try {
    const child = Bun.spawn(['lark-cli', ...args], {
      stdin, stdout: 'pipe', stderr: 'pipe',
      env: { ...process.env, LARKSUITE_CLI_NO_UPDATE_NOTIFIER: '1', LARKSUITE_CLI_NO_SKILLS_NOTIFIER: '1' },
      signal, timeout: replyTimeoutMs, killSignal: 'SIGKILL',
    });
    started = true;
    [stdout, stderr, exitCode] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  } catch {
    const kind = started ? 'unknown' : 'rejected';
    if (signal.aborted) throw new FeishuReplyError(kind, 'aborted', 'Feishu reply aborted');
    throw new FeishuReplyError(kind, 'command_failed', 'Feishu reply command failed');
  }
  if (exitCode !== 0 && signal.aborted) throw new FeishuReplyError('unknown', 'aborted', 'Feishu reply aborted');
  return parseFeishuReply(exitCode === 0 ? stdout : stderr, exitCode);
}
