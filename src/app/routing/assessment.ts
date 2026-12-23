import { UserError, followupOwners, latestReport, type Candidate, type EngineForMainSession, type Repositories,
  type Ticket, type Trigger } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { checkedImText, escapeRegExp, NOTE_WORDS, wordCount } from '../../../../dsh-superagent-prototype/src/infra/text.ts';
import type { TurnResult } from '../actions.ts';
import { groupId, sourceMessages, type MessageView } from '../../sources/trigger.ts';

const samePrincipal = (a: Trigger, b: Trigger) => a.source === b.source && a.actor.source === b.actor.source && a.actor.id === b.actor.id;
const sameGroup = (a: Trigger, b: Trigger) => a.source === b.source && !!groupId(a) && groupId(a) === groupId(b);
const ticketId = /^[0-9a-f]{32}$/;

function visibleTo(ticket: Ticket, origin: Trigger | undefined, trigger: Trigger): origin is Trigger {
  if (!origin) return false;
  // A group's thread is shared by its participants, not with the same person's DM or another group.
  if (groupId(origin) || groupId(trigger)) return sameGroup(origin, trigger);
  const { actor, basis } = ticket.mandate;
  return samePrincipal(origin, trigger) && actor.id === trigger.actor.id && actor.source === trigger.actor.source
    && (basis.source === undefined || basis.source === trigger.source);
}

const normalized = (text: string) => text.normalize('NFKC').trim().replace(/\s+/g, ' ').toLowerCase();
const quoted = /"([^"\n]+)"|“([^”\n]+)”|「([^」\n]+)」|『([^』\n]+)』|`([^`\n]+)`|(?<![\p{L}\p{N}])'([^'\n]+)'(?![\p{L}\p{N}])|^[ \t]*>[ \t]*(\S.*)$/gmu;
const changeJustMade = /\b(?:change|fix|update|patch)\s+(?:you|we)\s+just\s+(?:made|finished|completed)\b|(?:刚才|刚刚)(?:你|我们)?(?:做|完成|改|修)的(?:修改|改动|更新|修复)/iu;
const refersToPrior = /\b(?:continue|revisit|follow[ -]?up|build on|extend)\b|继续|接着|跟进|基于|延续/iu;
const referencePattern = (ref: string, flags = 'u') => new RegExp(`(?<![a-z\\d_-])${escapeRegExp(ref)}(?![a-z\\d_-])`, flags);
const wholeReference = (text: string, ref: string) => referencePattern(ref).test(text);
type Reference = { ticket: Ticket; text: string };

/** Tickets this message names by explicit evidence, in confidence order: an id, a quote, one unambiguous change. */
function referencedTickets(repo: Repositories, trigger: Trigger) {
  const text = trigger.text;
  const search = normalized(text);
  const quotes = [...text.matchAll(quoted)].map(match => ({ text: match[0], value: normalized(match.slice(1).find(Boolean)!) }));
  const ids: Reference[] = [], matches: Reference[] = [], changes: Reference[] = [];
  const change = changeJustMade.exec(search)?.[0];
  const prior = refersToPrior.test(search);
  for (const ticket of repo.tickets.list()) {
    const origin = repo.triggers.get(ticket.origin.triggerId);
    if (!visibleTo(ticket, origin, trigger)) continue;
    const references = [origin.url, ticket.id, origin.id, origin.channel?.address.messageId];
    const named = references.find(ref => ref && wholeReference(text, ref));
    if (named) { ids.push({ ticket, text: named }); continue; }
    const title = normalized(ticket.title);
    const sourceText = quotes.length ? normalized(origin.text) : '';
    const quote = quotes.find(({ value }) => value && (value === title || value === sourceText
      || (wordCount(value) >= 3 && wholeReference(sourceText, value))));
    if (quote) matches.push({ ticket, text: quote.text });
    else if (prior && wordCount(title) >= 2 && wholeReference(search, title)) changes.push({ ticket, text: title });
    else if (change && (ticket.ended?.outcome === 'completed' || latestReport(ticket)?.state === 'ready')) changes.push({ ticket, text: change });
  }
  // Stronger references take precedence, but a tie is not permission to guess.
  if (ids.length) return { refs: ids, evidence: 'id' as const };
  if (matches.length) return { refs: matches, evidence: 'quote' as const };
  return { refs: changes, evidence: 'change' as const };
}

function card(ticket: Ticket) {
  return { id: ticket.id, title: ticket.title, ended: !!ticket.ended, stopped: ticket.ended?.by === 'human' };
}

function visible(repo: Repositories, tickets: readonly Ticket[], trigger: Trigger) {
  return tickets.filter(ticket => visibleTo(ticket, repo.triggers.get(ticket.origin.triggerId), trigger));
}

export function candidateEnvelope(repo: Repositories, candidate: Candidate, view: MessageView = sourceMessages()): object {
  const { evalId, thread, triggers, strength } = candidate;
  const primary = triggers.find(t => t.id === thread.evaluating?.primary) ?? triggers.at(-1)!;
  const related = visible(repo, candidate.tickets, primary);
  const reference = referencedTickets(repo, primary);
  const selected = reference.refs.length === 1 ? reference.refs[0]?.ticket : undefined;
  if (selected && !related.some(ticket => ticket.id === selected.id)) related.push(selected);
  const handbacks = repo.triggers.disposition(primary.id)?.handbacks ?? [];
  const relevant = new Set(related.map(ticket => ticket.id));
  const messages = groupId(primary)
    ? triggers.filter(t => sameGroup(t, primary)).map(t => ({ ...view(t), context: t.id !== primary.id }))
    : strength === 'inferred'
      ? triggers.filter(t => t.source === primary.source).map(t => ({ ...view(t), actor: t.actor, human: t.human }))
      : triggers.filter(t => samePrincipal(t, primary)).map(t => view(t));
  return { type: 'candidate', evalId, thread: thread.key, triggerId: primary.id, strength, messages,
    tickets: related.sort((a, b) => Number(!!a.ended) - Number(!!b.ended)).map(ticket => ({ ...card(ticket),
      ...(ticket.id === selected?.id ? { reference: reference.evidence } : {}),
      ...(handbacks.some(item => item.ticketId === ticket.id) ? { handedBack: true } : {}),
    })),
    handbacks: handbacks.filter(item => relevant.has(item.ticketId)).map(({ ticketId, reason }) => ({ ticketId, reason })),
  };
}

export function followupEnvelope(repo: Repositories, trigger: Trigger, view: MessageView = sourceMessages()) {
  const owners = followupOwners(trigger, repo);
  if (!owners.length) return undefined;
  const tickets = visible(repo, owners.flatMap(id => repo.tickets.get(id) ?? []), trigger);
  if (!tickets.length) return undefined;
  return { type: 'followup', messages: [view(trigger)], tickets: tickets.map(card) };
}

// Match a request, not a fragment taken from arbitrary preceding prose or a quotation.
const latinStop = /^(?:(?:can|could|would) you )?(?:please )?(?:stop|cancel|abort|halt|terminate)(?: (?:it|working|(?:work(?:ing)? on )?(?:(?:this|that|the(?: current)?) (?:task|ticket|work|job|request)|(?:the )?(?:ticket(?: |:\s*))?@ticket)))?(?:,? now)?(?:,? please)?$/u;
const cjkStop = /^(?:麻烦|请)?(?:现在|立即)?(?:停止|取消|终止|中止|停掉|不要继续|别继续|停下)\s*(?:处理|执行|做)?\s*(?:(?:(?:这|那)(?:个|项)?|当前)?(?:工单|任务|工作)|(?:工单\s*:?\s*)?@ticket)?\s*(?:吧|好吗)?$/u;
const courtesy = /^(?:thanks|thank you|ok(?:ay)?|actually|谢谢|好的|那就)[,.!、。]\s*/u;
const politeness = /^(?:(?:can|could|would) you |please |请|麻烦)|好吗$/u;
const possibleRef = /https?:\/\/[^\s<>"“”「」『』`]+|(?<![a-z\d_-])(?:[a-f\d]{32}|[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}|om_[\w-]+)(?![a-z\d_-])/gu;

function stopCommand(command: string): boolean {
  command = command.replace(courtesy, '');
  const clause = command.replace(/\s*[.!?。]+$/u, '');
  return (!command.endsWith('?') || politeness.test(clause)) && (latinStop.test(clause) || cjkStop.test(clause));
}

export function commandText(trigger: Trigger): string {
  const mention = trigger.meta.botMention;
  const text = trigger.text.trimStart();
  return trigger.addressed === 'mention' && typeof mention === 'string' && text.startsWith(mention)
    ? text.slice(mention.length).trimStart() : text;
}

/** A potential stop delays delivery to its worker, but never authorizes a stop. */
export function mayStop(text: string): boolean {
  if (normalized(text).includes('@ticket')) return false;
  return stopCommand(normalized(text.replace(quoted, '@ticket')).replace(possibleRef, '@ticket').replace(changeJustMade, '@ticket'));
}

function stopRequested(text: string, reference?: string): boolean {
  const command = normalized(text);
  if (command.includes('@ticket')) return false;
  if (!reference) return stopCommand(command);
  // An authorized stop must also be recognized by the follow-up delivery gate.
  if (!mayStop(text)) return false;
  const ref = normalized(reference);
  return stopCommand(command.replace(referencePattern(ref, 'gu'), '@ticket')
    .replace(/["'“「『`]@ticket["'”」』`]/gu, '@ticket')
    .replace(/>\s*@ticket/gu, '@ticket'));
}

export function applyRoute(engine: EngineForMainSession, repo: Repositories, triggerId: string, evalId: string | undefined, result: TurnResult): void {
  const candidate = engine.candidate(triggerId);
  if (candidate?.evalId !== evalId || (candidate && candidate.thread.evaluating?.primary !== triggerId)) return;
  const trigger = repo.triggers.get(triggerId);
  if (!trigger) return;
  const owners = evalId === undefined ? followupOwners(trigger, repo) : [];
  if (evalId === undefined && (!owners.length || result.kind !== 'stop')) return;
  const refuse = (reason: string) => {
    if (evalId !== undefined) engine.decide(triggerId, { evalId, kind: 'unavailable', reason });
  };
  const explicit = trigger.human && (!candidate || candidate.strength === 'explicit');
  if (result.kind === 'ignore' || result.kind === 'unavailable') {
    engine.decide(triggerId, { evalId, kind: result.kind, reason: result.reason });
    return;
  }
  if (!explicit) return refuse('Route needs an explicit human request');
  if (result.kind === 'accept') {
    const { title, scope, reason, acknowledgement, note } = result;
    if (!title.trim() || !scope.trim() || candidate?.triggers.some(t =>
      groupId(trigger) ? !sameGroup(t, trigger) : !t.human || !samePrincipal(t, trigger))) {
      return refuse('Accept has no valid scope or has a mixed-author batch');
    }
    if (note !== undefined && wordCount(note) > NOTE_WORDS) return refuse('Routing note is too long');
    if (acknowledgement !== undefined) {
      if (!acknowledgement.trim()) return refuse('Acknowledgement is empty');
      try { checkedImText(acknowledgement); }
      catch { return refuse('Acknowledgement is too long'); }
    }
    engine.decide(triggerId, { kind: 'accept', evalId, title, scope, reason, acknowledgement, ...note ? { note } : {} });
    return;
  }
  if (result.kind !== 'attach' && result.kind !== 'stop') return refuse('Invalid main outcome');
  const target = ticketId.test(result.ticketId) ? repo.tickets.get(result.ticketId) : undefined;
  if (!target || target.ended?.by === 'human' || (owners.length && !owners.includes(target.id))
    || !visibleTo(target, repo.triggers.get(target.origin.triggerId), trigger)) {
    return refuse('Ticket is not eligible for this route');
  }
  const { refs } = referencedTickets(repo, trigger);
  const selected = refs.length === 1 && refs[0]?.ticket.id === target.id ? refs[0] : undefined;
  const handedBack = repo.triggers.disposition(triggerId)?.handbacks?.some(item => item.ticketId === target.id) ?? false;
  if (result.kind === 'attach') {
    if (!selected || handedBack) return refuse('Attach needs an unambiguous reference to an eligible ticket');
    if (result.note !== undefined && wordCount(result.note) > NOTE_WORDS) return refuse('Routing note is too long');
    try { engine.attach(target.id, triggerId, result.note); }
    catch (error) {
      if (!(error instanceof UserError)) throw error;
      return refuse('Engine refused the attachment');
    }
    return;
  }
  if (target.ended || !stopRequested(commandText(trigger), selected?.text)) {
    return refuse('Stop needs an explicit human request for this ticket');
  }
  if (!selected) {
    const peers = visible(repo, owners.length ? owners.flatMap(id => repo.tickets.get(id) ?? []) : candidate?.tickets ?? [], trigger);
    const open = peers.filter(ticket => !ticket.ended);
    if (refs.length || handedBack || open.length !== 1 || open[0]?.id !== target.id) {
      return refuse('Stop needs an explicit human request for this ticket');
    }
  }
  try { engine.decide(triggerId, { evalId, kind: 'stop', ticketId: target.id, reason: result.reason }); }
  catch (error) {
    // A follow-up can lose authorization without having an Eval for us to finish.
    if (!(error instanceof UserError) || (error.code !== 'notAdmissible' && error.code !== 'evalFinished')) throw error;
    if (error.code === 'notAdmissible') refuse('Engine refused the stop');
  }
}
