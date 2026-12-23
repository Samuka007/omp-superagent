import { expect, test } from 'bun:test';
import { completionTools, isAction, unsubmitted, validateSubmission } from '../../src/app/actions.ts';

const candidate = { stage: 'candidate' } as const;
const inferred = { stage: 'candidate', inferred: true } as const;
const followup = { stage: 'followup' } as const;
const work = { stage: 'work', acknowledged: false, followup: false } as const;
const later = { ...work, acknowledged: true, followup: true };
const report = { stage: 'report' } as const;
const ticketId = '0123456789abcdef0123456789abcdef';
const accept = { kind: 'accept', reason: 'Explicit request', title: 'Summarize', scope: 'Summarize the incident' } as const;
const stop = { kind: 'stop', reason: 'Owner asked to stop', ticketId } as const;

// Punctuation separates Chinese words for DSH's segmenter even without whitespace.
const imLimit = '请。'.repeat(100);
const noteLimit = '请。'.repeat(30);

test('decisions check route fields and keep a follow-up from becoming new work', () => {
  expect(validateSubmission(candidate, 'sa_decide', { ...accept, title: '  Summarize  ' })).toEqual(accept);
  const attach = { kind: 'attach', reason: 'Quoted original request', ticketId } as const;
  expect(validateSubmission(candidate, 'sa_decide', attach)).toEqual(attach);
  expect(() => validateSubmission(followup, 'sa_decide', attach)).toThrow(/follow-up can only stop/);
  expect(() => validateSubmission(followup, 'sa_decide', accept)).toThrow(/follow-up can only stop/);
  expect(validateSubmission(followup, 'sa_decide', stop)).toEqual(stop);
  expect(() => validateSubmission(followup, 'sa_decide', { ...stop, ticketId: `${ticketId}\n` })).toThrow(/32-character/);
  expect(() => validateSubmission(candidate, 'sa_decide', { ...accept, scope: '   ' })).toThrow(/scope.*non-empty/);
});

test('inferred candidates are assessed, not directly accepted', () => {
  const assessment = { decision: 'accept' as const, reason: 'The correction was specified', title: 'Fix button label',
    scope: 'Change Save changes to Save', intent_evidence: 'Use “Save”',
    direction: { implementation_requested: true, target_basis: 'specified' as const, requires_design_decision: false, evidence: 'Use “Save”' },
    rule_assessments: [{ rule_id: 'copy', matched: true, reason: 'Explicit wording change' },
      { rule_id: 'visual', matched: false, reason: 'No styling change' }] };
  expect(validateSubmission(inferred, 'sa_assess', assessment)).toEqual({ kind: 'assessment', ...assessment });
  expect(() => validateSubmission(inferred, 'sa_decide', accept)).toThrow(/sa_assess/);
  expect(() => validateSubmission(inferred, 'sa_decide', stop)).toThrow(/sa_assess/);
  expect(() => validateSubmission(candidate, 'sa_assess', assessment)).toThrow(/sa_decide/);
  expect(() => validateSubmission(followup, 'sa_assess', assessment)).toThrow(/sa_decide/);
  const offTopic = { kind: 'ignore', reason: 'Unrelated discussion' } as const;
  expect(validateSubmission(inferred, 'sa_decide', offTopic)).toEqual(offTopic);
  expect(() => validateSubmission(inferred, 'sa_assess', { ...assessment, direction: { ...assessment.direction, target_basis: 'guess' } }))
    .toThrow(/direction.target_basis/);
  expect(() => validateSubmission(inferred, 'sa_assess', { ...assessment, rule_assessments: [{ rule_id: 'copy', matched: 'true', reason: 'Copy' }] }))
    .toThrow(/rule_assessments.0.matched/);
});

test('provider placeholders are absent only for optional fields', () => {
  const paddedAccept = { ...accept, ticketId: null, acknowledgement: '', note: ' ' };
  const route = completionTools('main').find(tool => tool.name === 'sa_decide')!;
  expect(new Set(route.parameters.required)).toEqual(new Set(['kind', 'reason']));
  expect(route.parameters).toMatchObject({
    type: 'object', additionalProperties: false,
    properties: {
      reason: { type: 'string', minLength: 1, maxLength: 500 },
      ticketId: { type: expect.arrayContaining(['string', 'null']) },
    },
  });
  expect(validateSubmission(candidate, 'sa_decide', paddedAccept)).toEqual(accept);
  const paddedStop = { ...stop, title: null, scope: '', acknowledgement: '', note: null };
  expect(validateSubmission(followup, 'sa_decide', paddedStop)).toEqual(stop);
  expect(() => validateSubmission(followup, 'sa_decide', { ...paddedStop, ticketId: null })).toThrow(/ticketId.*32-character/);
  expect(() => validateSubmission(candidate, 'sa_decide', { ...accept, title: null })).toThrow(/title.*non-empty/);
  const blocked = { kind: 'blocked', text: 'Which branch?' } as const;
  expect(validateSubmission(work, 'sa_report', { ...blocked, purpose: null, question: null })).toEqual(blocked);
  const ignored = { decision: 'ignore' as const, reason: 'No implementation request', rule_assessments: [] };
  expect(validateSubmission(inferred, 'sa_assess', { ...ignored, title: null, scope: '', intent_evidence: null, direction: null }))
    .toEqual({ kind: 'assessment', ...ignored });
  expect(() => validateSubmission(report, 'sa_reply', { text: null })).toThrow(/text/);
});

test('only stage-appropriate tools and object arguments can submit', () => {
  expect(() => validateSubmission(report, 'sa_report', { kind: 'ready', text: 'Done' })).toThrow(/Call sa_reply/);
  expect(() => validateSubmission(work, 'sa_reply', { text: 'Done' })).toThrow(/Call sa_report/);
  expect(() => validateSubmission(candidate, 'sa_ack', { text: 'Working on it' })).toThrow(/Call sa_decide/);
  for (const value of [null, [], 42, '{"text":"Done"}']) {
    expect(() => validateSubmission(report, 'sa_reply', value)).toThrow(/arguments as an object/);
  }
  expect(() => validateSubmission(report, 'sa_reply', { kind: 'reply', text: 'Done' })).toThrow(/kind/);
  expect(() => validateSubmission(report, 'sa_reply', { text: 42 })).toThrow(/text/);
  expect(() => validateSubmission(work, 'sa_report', { kind: 'ack', text: 'Working on it' })).toThrow(/kind/);
});

test('outbound text and routing notes share the DSH word limits', () => {
  expect(() => validateSubmission(report, 'sa_reply', { text: `${imLimit}请。` })).toThrow(/100 words/);
  expect(validateSubmission(report, 'sa_reply', { text: ` ${imLimit} ` })).toEqual({ kind: 'reply', text: imLimit });
  expect(() => validateSubmission(work, 'sa_ack', { text: `${imLimit}请。` })).toThrow(/100 words/);
  expect(validateSubmission(work, 'sa_ack', { text: imLimit })).toEqual({ kind: 'ack', text: imLimit });
  expect(() => validateSubmission(candidate, 'sa_decide', { ...accept, acknowledgement: `${imLimit}请。` })).toThrow(/100 words/);
  expect(validateSubmission(candidate, 'sa_decide', { ...accept, acknowledgement: imLimit })).toEqual({ ...accept, acknowledgement: imLimit });
  const attach = { kind: 'attach', reason: 'Quoted original request', ticketId } as const;
  for (const route of [accept, attach]) {
    expect(() => validateSubmission(candidate, 'sa_decide', { ...route, note: `${noteLimit}请。` })).toThrow(/30 words/);
    expect(validateSubmission(candidate, 'sa_decide', { ...route, note: noteLimit })).toEqual({ ...route, note: noteLimit });
  }
});

test('worker actions keep the turn open, while reports and handbacks can finish it', () => {
  const ack = validateSubmission(work, 'sa_ack', { text: 'Working on it' });
  expect(isAction(ack)).toBe(true);
  expect(() => validateSubmission(later, 'sa_ack', { text: 'Working on it' })).toThrow(/already acknowledged/);
  const progress = { kind: 'progress', text: 'Found two candidates' } as const;
  expect(isAction(validateSubmission(work, 'sa_report', progress))).toBe(true);
  for (const question of ['Which one should I keep?', null] as const) {
    expect(validateSubmission(work, 'sa_report', { ...progress, question })).toEqual({ ...progress, question });
  }
  expect(validateSubmission(work, 'sa_report', { ...progress, question: '   ' })).toEqual(progress);
  expect(() => validateSubmission(work, 'sa_report', { ...progress, question: false })).toThrow(/question/);
  const follow = validateSubmission(work, 'sa_follow', { thread: 'github:42' });
  expect(follow).toEqual({ kind: 'follow', thread: 'github:42' });
  expect(isAction(follow)).toBe(true);
  expect(() => validateSubmission(work, 'sa_follow', { thread: 'github:' })).toThrow(/thread key/);
  const unrelatedInput = { thread: 'github:42', text: 'Different feature' };
  const unrelated = validateSubmission(work, 'sa_unrelated', unrelatedInput);
  expect(unrelated).toEqual({ kind: 'unrelated', ...unrelatedInput });
  expect(isAction(unrelated)).toBe(true);
  expect(() => validateSubmission(work, 'sa_unrelated', { thread: 'github:42', text: ' ' })).toThrow(/text/);
  const handback = { kind: 'handback', text: 'This concerns a different incident' } as const;
  expect(() => validateSubmission(work, 'sa_report', handback)).toThrow(/only a follow-up/);
  expect(validateSubmission(later, 'sa_report', handback)).toEqual(handback);
  const ready = { kind: 'ready', text: 'The service is healthy', purpose: 'result' } as const;
  expect(validateSubmission(later, 'sa_report', ready)).toEqual(ready);
  expect(() => validateSubmission(work, 'sa_report', { ...ready, purpose: 'attention' })).toThrow(/purpose/);
  const blocked = { kind: 'blocked', text: 'Two incompatible deployments', question: 'Which one should I keep?' } as const;
  const dropped = { kind: 'dropped', text: 'The reported defect no longer reproduces' } as const;
  for (const outcome of [ready, blocked, dropped, handback]) {
    expect(validateSubmission(later, 'sa_report', outcome)).toEqual(outcome);
    expect(isAction(outcome)).toBe(false);
  }
});

test('plain assistant text never becomes a routing decision, report, or reply', () => {
  expect(unsubmitted('candidate', JSON.stringify(accept))).toEqual({ kind: 'unavailable', reason: 'No routing decision submitted' });
  expect(unsubmitted('followup', JSON.stringify(stop))).toEqual({ kind: 'ignore', reason: 'No stop submitted' });
  expect(unsubmitted('report', '{"kind":"reply","text":"Hello"}')).toEqual({ kind: 'silent' });
  const plain = '{"kind":"ready","text":"Done"}';
  expect(unsubmitted('work', ` ${plain}\n`)).toEqual({ kind: 'waiting', text: plain });
  expect(unsubmitted('work', ' \n')).toEqual({ kind: 'waiting', text: 'Worker ended without a status report' });
});
