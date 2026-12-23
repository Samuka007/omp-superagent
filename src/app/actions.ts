import { z as zod } from 'zod';
import { IM_WORDS, NOTE_WORDS, wordCount } from '../../../dsh-superagent-prototype/src/infra/text.ts';

export type Stage = 'candidate' | 'followup' | 'work' | 'report';
export type CompletionContext = { stage: Stage; acknowledged?: boolean; followup?: boolean; inferred?: boolean };

const routes = ['accept', 'attach', 'stop', 'ignore', 'unavailable'] as const;
const workerKinds = ['progress', 'ready', 'blocked', 'waiting', 'failed', 'dropped', 'handback'] as const;
const purposes = ['answer', 'result'] as const;
const assessments = ['accept', 'ignore', 'unavailable'] as const;
const targetBases = ['specified', 'existing-standard', 'undetermined'] as const;

type AdmissionDirection = {
  implementation_requested: boolean;
  target_basis: (typeof targetBases)[number];
  requires_design_decision: boolean;
  evidence: string;
};
type RuleAssessment = { rule_id: string; matched: boolean; reason: string };

function directionSchema(z: typeof zod) {
  return z.strictObject({
    implementation_requested: z.boolean(),
    target_basis: z.enum(targetBases),
    requires_design_decision: z.boolean(),
    evidence: z.string().trim().min(1).max(700),
  });
}

function ruleAssessmentSchema(z: typeof zod) {
  return z.strictObject({
    rule_id: z.string().regex(/^[a-zA-Z0-9_-]{1,80}$/),
    matched: z.boolean(),
    reason: z.string().trim().min(1).max(500),
  });
}
/** The shared shape of a native or scripted assessment, before policy checks enabled rules. */
export function assessmentSchema(z: typeof zod) {
  return z.strictObject({
    decision: z.enum(assessments),
    reason: z.string().trim().min(1).max(500),
    title: z.string().trim().max(160).nullish().describe('Acceptance: a short title.'),
    scope: z.string().trim().max(1500).nullish().describe('Acceptance: only the established and matched work.'),
    intent_evidence: z.string().trim().max(700).nullish().describe('Acceptance: source evidence for the requested change and settled target.'),
    direction: directionSchema(z).nullish().describe('Implementation intent, target, open design decisions, and evidence.'),
    rule_assessments: z.array(ruleAssessmentSchema(z)).describe('Exactly one entry per enabled rule, including non-matches.'),
  });
}


/** Domain decisions, worker actions and reports, and replies for the host to deliver. */
export type TurnResult =
  | { kind: 'accept'; title: string; scope: string; reason: string; acknowledgement?: string; note?: string }
  | { kind: 'attach'; ticketId: string; reason: string; note?: string }
  | { kind: 'stop'; ticketId: string; reason: string }
  | { kind: 'ignore'; reason: string }
  | { kind: 'unavailable'; reason: string }
  | { kind: 'reply'; text: string }
  | { kind: 'silent' }
  | { kind: 'ready'; text: string; purpose?: (typeof purposes)[number] }
  | { kind: 'blocked'; text: string; question?: string }
  | { kind: 'waiting'; text: string }
  | { kind: 'failed'; text: string }
  | { kind: 'handback'; text: string }
  | { kind: 'ack'; text: string }
  | { kind: 'progress'; text: string; question?: string | null }
  | { kind: 'dropped'; text: string }
  | { kind: 'follow'; thread: string }
  | { kind: 'unrelated'; thread: string; text: string }
  | { kind: 'assessment'; decision: (typeof assessments)[number]; reason: string; title?: string; scope?: string;
    intent_evidence?: string; direction?: AdmissionDirection; rule_assessments: RuleAssessment[] };

export type DeliveryEvents = { id: string; accepted(): void; read(): void; action(result: TurnResult): void };

/** These actions take effect without ending the model turn. */
export function isAction(result: TurnResult): boolean {
  return result.kind === 'ack' || result.kind === 'progress' || result.kind === 'follow' || result.kind === 'unrelated';
}

export type CompletionToolSpec = {
  name: string; label: string; description: string; parameters: zod.core.JSONSchema.BaseSchema;
};

function tool<S extends zod.ZodType>(label: string, description: string, parameters: S,
  result: (args: zod.output<S>, context: CompletionContext) => TurnResult) {
  return { label, description, parameters, submit(args: unknown, context: CompletionContext): TurnResult {
    const parsed = parameters.safeParse(args);
    if (!parsed.success) {
      const issue = parsed.error.issues[0]!;
      const field = issue.path.join('.');
      throw new Error(field ? `${field}: ${issue.message}` : issue.message);
    }
    return result(parsed.data, context);
  } };
}

function required(value: string | null | undefined, field: string): string {
  if (!value) throw new Error(`Provide ${field} as a non-empty string.`);
  return value;
}

function ticketId(value: string | null | undefined): string {
  if (typeof value !== 'string' || value.length !== 32 || /[^0-9a-f]/.test(value)) {
    throw new Error('Provide ticketId as the exact 32-character lowercase hexadecimal ID of a listed ticket.');
  }
  return value;
}

function tools(z: typeof zod) {
  const text = z.string().trim().min(1);
  const reason = text.max(500);
  const humanText = text.refine(s => wordCount(s) <= IM_WORDS, `At most ${IM_WORDS} words; shorten it without splitting it.`);
  const thread = text.refine(s => {
    const separator = s.indexOf(':');
    return separator > 0 && separator < s.length - 1;
  }, 'Use a thread key of the form <source>:<id>.');
  return {
    sa_decide: tool('Route candidate', 'Route an explicit candidate, stop work on a follow-up, or ignore a candidate that clearly needs no assessment.', z.strictObject({
      kind: z.enum(routes),
      reason,
      ticketId: z.string().nullish().describe('Attach or stop: the exact listed ticket ID.'),
      title: z.string().trim().max(200).nullish().describe('Accept: a short title.'),
      scope: z.string().trim().nullish().describe('Accept: the original request and intended result.'),
      acknowledgement: z.string().trim().refine(s => wordCount(s) <= IM_WORDS, `At most ${IM_WORDS} words.`)
        .nullish().describe('Accept: optional acknowledgement of substantial work, in the requester’s language.'),
      note: z.string().trim().refine(s => wordCount(s) <= NOTE_WORDS, `At most ${NOTE_WORDS} words.`)
        .nullish().describe('Accept or attach: routing context or a human constraint, not implementation advice.'),
    }), (args, context) => {
      const { kind, reason, note } = args;
      if (context.stage === 'followup' && (kind === 'accept' || kind === 'attach')) {
        throw new Error('A follow-up can only stop work at the person’s request, or be ignored or unavailable.');
      }
      if (context.inferred && kind !== 'ignore' && kind !== 'unavailable') {
        throw new Error('Use sa_assess to assess an inferred candidate against the enabled rules.');
      }
      switch (kind) {
        case 'accept': return { kind, reason, title: required(args.title, 'title'), scope: required(args.scope, 'scope'),
          ...(args.acknowledgement && { acknowledgement: args.acknowledgement }), ...(note && { note }) };
        case 'attach': return { kind, reason, ticketId: ticketId(args.ticketId), ...(note && { note }) };
        case 'stop': return { kind, reason, ticketId: ticketId(args.ticketId) };
        default: return { kind, reason };
      }
    }),
    sa_assess: tool('Assess inferred candidate', 'Judge every enabled rule and provide the evidence for the candidate’s scope and direction.',
      assessmentSchema(z), ({ decision, reason, title, scope, intent_evidence, direction, rule_assessments }) => ({
        kind: 'assessment', decision, reason, rule_assessments, ...(title && { title }), ...(scope && { scope }),
        ...(intent_evidence && { intent_evidence }), ...(direction && { direction }),
      })),
    sa_reply: tool('Submit reply', `Submit the user-facing reply for this report (at most ${IM_WORDS} words).`,
      z.strictObject({ text: humanText }), ({ text }) => ({ kind: 'reply', text })),
    sa_ack: tool('Acknowledge request', `Acknowledge substantial human work before starting it, in one specific sentence of at most ${IM_WORDS} words. Continue working after this call.`,
      z.strictObject({ text: humanText }), ({ text }, context) => {
        if (context.acknowledged) throw new Error('This request was already acknowledged; continue the work without another acknowledgement.');
        return { kind: 'ack', text };
      }),
    sa_report: tool('Report work', 'Report progress without ending the turn, or report an outcome: ready, blocked, failed, waiting, dropped, or handback.', z.strictObject({
      kind: z.enum(workerKinds),
      text,
      purpose: z.enum([...purposes, '']).nullish().describe('Ready only: answer a question or deliver a finished result.'),
      question: z.string().trim().max(1000).nullish().describe('Blocked or progress: a concrete question for a person. For progress, null clears it; omission leaves it unchanged.'),
    }), ({ kind, text, purpose, question }, context) => {
      switch (kind) {
        case 'ready': return { kind, text, ...(purpose && { purpose }) };
        case 'blocked': return { kind, text, ...(question && { question }) };
        case 'progress': return { kind, text, ...(question !== undefined && question !== '' && { question }) };
        case 'handback':
          if (!context.followup) throw new Error('Hand back only a follow-up that belongs outside this ticket.');
          return { kind, text };
        default: return { kind, text };
      }
    }),
    sa_follow: tool('Follow related thread', 'Follow a related thread for context only. This does not grant authority to act on it.',
      z.strictObject({ thread }), ({ thread }) => ({ kind: 'follow', thread })),
    sa_unrelated: tool('Mark thread unrelated', 'Stop following an unrelated attached thread. Do not drop this ticket’s original thread.',
      z.strictObject({ thread, text: text.max(300).describe('Why the attached thread is unrelated.') }),
      ({ thread, text }) => ({ kind: 'unrelated', thread, text })),
  };
}

type ToolName = keyof ReturnType<typeof tools>;
const mainTools = ['sa_decide', 'sa_assess', 'sa_reply'] as const;
const workerTools = ['sa_report', 'sa_ack', 'sa_follow', 'sa_unrelated'] as const;
const validators = tools(zod);

function dispatchTools(context: CompletionContext): readonly ToolName[] {
  switch (context.stage) {
    case 'work': return workerTools;
    case 'candidate': return context.inferred ? ['sa_assess', 'sa_decide'] : ['sa_decide'];
    case 'followup': return ['sa_decide'];
    case 'report': return ['sa_reply'];
  }
}

/** Validate a tool call against the trusted dispatch, never assistant text. */
export function validateSubmission(context: CompletionContext, name: string, args: unknown): TurnResult {
  const allowed = dispatchTools(context);
  const selected = allowed.find(tool => tool === name);
  if (!selected) throw new Error(`Call ${allowed.join(' or ')} for this ${context.stage} turn, not ${name}.`);
  if (typeof args !== 'object' || args === null || Array.isArray(args)) {
    throw new Error(`Pass ${name} arguments as an object matching the tool schema.`);
  }
  return validators[selected].submit(args, context);
}

/** An ordinary turn can end without submitting a tool result. */
export function unsubmitted(stage: Stage, text: string): TurnResult {
  switch (stage) {
    case 'candidate': return { kind: 'unavailable', reason: 'No routing decision submitted' };
    case 'followup': return { kind: 'ignore', reason: 'No stop submitted' };
    case 'work': return { kind: 'waiting', text: text.trim() || 'Worker ended without a status report' };
    case 'report': return { kind: 'silent' };
  }
}

/** Project the dispatch validators to the JSON Schema accepted by OMP. */
export function completionTools(role: 'main' | 'worker'): CompletionToolSpec[] {
  return (role === 'main' ? mainTools : workerTools).map(name => {
    const { label, description, parameters } = validators[name];
    return { name, label, description, parameters: zod.toJSONSchema(parameters, { io: 'input' }) };
  });
}
