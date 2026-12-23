import { expect, test } from 'bun:test';
import { FeishuReplyError, parseFeishuReply, replyArgs, replyContent } from '../../../src/sources/feishu/reply.ts';

const target = 'om_owner_message';
const key = 'a'.repeat(32);
const ok = (data: unknown) => `${JSON.stringify({ ok: true, data })}\n`;

test('replyArgs rejects malformed targets and unstable keys before any spawn', () => {
  for (const bad of ['', 'oc_chat', 'ou_user', 'om_', ' om_x', 'om_x ', 'om_x y', '--reply-in-thread', '-x', 'om_x/y', 'om_x\ny']) {
    expect(() => replyArgs(bad, key)).toThrow('Invalid Feishu reply target');
  }
  for (const bad of ['', 'short', 'g'.repeat(32), 'a'.repeat(31), 'a'.repeat(33), `${key}\n`]) {
    expect(() => replyArgs(target, bad)).toThrow('Invalid Feishu reply key');
  }
});

test('replyArgs accepts provider-style opaque ids with internal underscores and hyphens', () => {
  const args = replyArgs('om_test_root', key);
  expect(args[args.indexOf('--message-id') + 1]).toBe('om_test_root');
  expect(args).toEqual([
    'im', '+messages-reply', '--as', 'bot', '--reply-in-thread', '--message-id', 'om_test_root',
    '--msg-type', 'post', '--content', '-', '--idempotency-key', key,
  ]);
  expect(parseFeishuReply(ok({ message_id: 'om_test_root', thread_id: 'omt_a-b_c' }), 0))
    .toEqual({ messageId: 'om_test_root', threadId: 'omt_a-b_c' });
});

test('parseFeishuReply normalizes both documented success shapes', () => {
  expect(parseFeishuReply(ok({ message_id: 'om_reply', thread_id: 'omt_thread' }), 0))
    .toEqual({ messageId: 'om_reply', threadId: 'omt_thread' });
  const noThread = parseFeishuReply(ok({ message_id: 'om_reply' }), 0);
  expect(noThread).toEqual({ messageId: 'om_reply' });
  expect('threadId' in noThread).toBe(false);
  expect(parseFeishuReply(JSON.stringify({ message_id: 'om_reply', thread_id: 'om_thread' }), 0))
    .toEqual({ messageId: 'om_reply', threadId: 'om_thread' });
});

test('parseFeishuReply fails closed on envelope, exit, and identifier violations', () => {
  const failures: [string, number][] = [
    ['', 0], ['not json', 0], ['[]', 0],
    ['{"ok":false}', 0], ['{"ok":true}', 0], ['{"ok":true,"data":{}}', 0],
    [ok({ message_id: 'oc_chat' }), 0], [ok({}), 0], [ok({ message_id: 'om_reply', thread_id: 7 }), 0],
    [ok({ message_id: 'om_reply', thread_id: 'oc_chat' }), 0],
  ];
  for (const [stdout, exitCode] of failures) expect(() => parseFeishuReply(stdout, exitCode)).toThrow();
  expect(() => parseFeishuReply('{}', 10)).toThrow('confirmation');
  expect(() => parseFeishuReply('', 1)).toThrow('command failed');
});

test('replyContent produces a single safe markdown node for stdin posts', () => {
  const text = '# Title\n- item\n**bold**\n在群里 @ 我';
  expect(JSON.parse(replyContent(text))).toEqual({ zh_cn: { content: [[{ tag: 'md', text }]] } });
});

test('classifies only confirmed recalled or missing targets as gone', () => {
  const gone = [
    { ok: false, error: { type: 'validation', code: 230011, message: 'Message cannot be replied to' } },
    { ok: false, error: { code: 230001, message: 'Message has been recalled' } },
    { ok: false, error: { code: 230099, message: 'Message not found' } },
  ];
  for (const error of gone) {
    try {
      parseFeishuReply(JSON.stringify(error), 1);
      throw new Error('expected Feishu reply error');
    } catch (caught) {
      expect(caught).toBeInstanceOf(FeishuReplyError);
      expect((caught as FeishuReplyError).kind).toBe('gone');
    }
  }
  try {
    parseFeishuReply(JSON.stringify({ ok: false, error: { code: 230099, message: 'temporary timeout' } }), 1);
    throw new Error('expected Feishu reply error');
  } catch (caught) {
    expect(caught).toBeInstanceOf(FeishuReplyError);
    expect((caught as FeishuReplyError).kind).toBe('unknown');
  }
  try {
    parseFeishuReply(JSON.stringify({ ok: false, error: { type: 'authorization', code: 99991679, message: 'missing scope' } }), 1);
    throw new Error('expected Feishu reply error');
  } catch (caught) {
    expect((caught as FeishuReplyError).kind).toBe('blocked');
  }
});

test('treats explicit rate limits as retryable even in a validation envelope', () => {
  const output = JSON.stringify({ ok: false, error: { type: 'validation', code: 429, message: 'rate limited' } });
  try {
    parseFeishuReply(output, 1);
    throw new Error('expected Feishu reply error');
  } catch (caught) {
    expect(caught).toBeInstanceOf(FeishuReplyError);
    expect(caught).toMatchObject({ kind: 'retry', reason: 'provider_rejected' });
  }
});

test('encodes only inert Markdown post content and enforces the shared word limit', () => {
  const input = '**bold**\n![diagram](https://example.net/image.png)\n<at user_id="ou_person"></at> @file @all';
  const content = JSON.parse(replyContent(input)) as { zh_cn: { content: { tag: string; text: string }[][] } };
  const text = content.zh_cn.content[0]![0]!.text;
  expect(content.zh_cn.content[0]![0]!.tag).toBe('md');
  expect(text).toContain('**bold**');
  expect(text).toContain('&#91;diagram&#93;');
  expect(text).toContain('&lt;at');
  expect(text).toContain('&#64;file');
  expect(text).toContain('&#64;all');
  expect(text).not.toMatch(/!\[[^\]]+\]\(/);
  expect(() => replyContent(Array(101).fill('word').join(' '))).toThrow(FeishuReplyError);
});
