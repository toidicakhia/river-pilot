import {
  useContext,
  useEffect,
  useRef,
  useState,
  type KeyboardEvent,
  type MouseEvent,
} from 'react';
import {
  displayAudienceLabel,
  formatBytes,
  isRemoteShareHost,
  useShareProviders,
  type ShareAudienceKind,
  type ShareImageLeftOut,
} from './artifactShares';
import { Actions, FileHost } from './hooks';
import { InlineDiff } from './InlineDiff';
import { LeftOutImages } from './ShareImages';
import { fileSummary, keepFocus, PublicLinkFacts } from './SharePublic';
import { focusElsewhereInPane } from './splitView';
import type { Item } from './types';
import { midDraft } from './waiting';

export interface TeamShareRecipient {
  kind: string;
  id: string;
}

export interface TeamShareThreadRef {
  id: string;
  title: string;
}

/** What an approval asks the user to allow. */
export type ApprovalAsk =
  | { kind: 'command'; command: string; description: string; folder: string }
  | { kind: 'edit'; edits: { path: string; before: string; after: string }[] }
  | {
      kind: 'share';
      target: string;
      targetKind: string;
      title: string;
      providerId: string;
      providerLabel: string;
      provider: string;
      audience: string;
      audienceKind: string;
      audienceLabel: string;
      audienceEmails: string[];
      liveSync: boolean;
      sizeLabel?: string;
      shareId?: string;
      updatesExisting?: boolean;
      existingAudienceKind?: ShareAudienceKind | string;
      existingAudienceLabel?: string;
      audienceWidens?: boolean;
      approvalNote?: string;
      imagesLeftOut?: ShareImageLeftOut[];
      /** Return declines. */
      defaultDecline?: boolean;
      /** A public snapshot. The host allows it only with the digest of what is shown here. */
      publicLink?: { confirmLabel: string; digest: string; origin: string; file: string };
    }
  | {
      kind: 'team_share';
      action: 'share' | 'update' | 'resume_writes' | 'warp_assign' | 'warp_spawn';
      shareId?: string;
      targetKind: string;
      targetId: string;
      targetTitle: string;
      audienceKind: string;
      recipients: TeamShareRecipient[];
      permission: string;
      writesPaused: boolean;
      hostIds: string[];
      newlySharedThreads?: TeamShareThreadRef[];
      newThreadTitle?: string;
      callerThread?: string;
      summary?: string;
    }
  | { kind: 'tool'; name: string; fields: [string, string][] }
  /** A request that names no tool. */
  | { kind: 'text'; text: string };

const str = (value: unknown) => (typeof value === 'string' ? value : '');

function record(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

/**
 * The tool call an approval is for. The host writes it into the item's text
 * as the tool's name on one line and its arguments as JSON below; a host that
 * sets `tool` on the item is read from there instead.
 */
function requested(item: Item): { name: string; args: Record<string, unknown> } | undefined {
  if (item.tool) {
    const given = item.tool.arguments;
    const args = record(typeof given === 'string' ? decode(given) : given);
    return args && { name: item.tool.name, args };
  }
  const end = item.text.indexOf('\n');
  if (end < 1) return undefined;
  const args = record(decode(item.text.slice(end + 1)));
  return args && { name: item.text.slice(0, end), args };
}

function decode(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

const TEAM_SHARE_APPROVAL_PREFIX = 'team-share-human-only:';

function isTeamShareApprovalId(id: string | undefined): boolean {
  if (!id) return false;
  if (id.startsWith(TEAM_SHARE_APPROVAL_PREFIX)) return true;
  const colon = id.indexOf(':');
  return colon >= 0 && id.slice(colon + 1).startsWith(TEAM_SHARE_APPROVAL_PREFIX);
}

/**
 * Humanizes a bare snake_case tool identifier (`deploy_site` -> `deploy site`)
 * or only the snake_case prefix before `: `, without corrupting underscores
 * inside titles, emails, or other user data.
 */
function formatToolName(name: string): string {
  if (/^[A-Za-z0-9_]+$/.test(name)) return name.replaceAll('_', ' ');
  const prefixed = /^([A-Za-z0-9_]+)(:\s*)([\s\S]*)$/.exec(name);
  if (prefixed) return `${prefixed[1].replaceAll('_', ' ')}${prefixed[2]}${prefixed[3]}`;
  return name;
}

function parseTeamShareAsk(
  item: Item,
  name: string,
  args: Record<string, unknown>,
): Extract<ApprovalAsk, { kind: 'team_share' }> | undefined {
  const recipients: TeamShareRecipient[] = (Array.isArray(args.acl) ? args.acl : []).flatMap(
    (entry: unknown): TeamShareRecipient[] => {
      const rec = record(entry);
      const id = rec ? str(rec.id).trim() : '';
      return id ? [{ kind: str(rec?.kind), id }] : [];
    },
  );
  const hostIds = (Array.isArray(args.hostIds) ? args.hostIds : []).filter(
    (value): value is string => typeof value === 'string' && value.trim().length > 0,
  );
  const audienceKind = str(args.audienceKind);
  const permission = str(args.permission);
  const writesPaused = args.writesPaused === true;

  if (name === 'team_share' || name.startsWith('team_share:')) {
    const op = str(args.op);
    if (op && op !== 'share' && op !== 'update' && op !== 'pause_writes') return undefined;
    const action = op === 'pause_writes' ? 'resume_writes' : op === 'update' ? 'update' : 'share';
    const shareId = str(args.id);
    const summaryText = name.startsWith('team_share:')
      ? name.slice('team_share:'.length).trim()
      : '';
    return {
      kind: 'team_share',
      action,
      ...(shareId ? { shareId } : {}),
      targetKind: str(args.targetKind),
      targetId: str(args.targetId),
      targetTitle: str(args.targetTitle),
      audienceKind,
      recipients,
      permission,
      writesPaused,
      hostIds,
      ...(summaryText ? { summary: summaryText } : {}),
    };
  }

  if (
    name === 'warp' &&
    (args.op === 'assign' || args.op === 'spawn') &&
    (isTeamShareApprovalId(item.id) ||
      isTeamShareApprovalId(item.request?.id) ||
      (item.request?.reason === 'share' && typeof args.shareId === 'string'))
  ) {
    const shareId = str(args.shareId);
    const newlySharedThreads: TeamShareThreadRef[] = (
      Array.isArray(args.newlySharedThreads) ? args.newlySharedThreads : []
    ).flatMap((entry: unknown): TeamShareThreadRef[] => {
      const rec = record(entry);
      if (!rec) return [];
      const id = str(rec.id);
      const threadTitle = str(rec.title);
      return id || threadTitle ? [{ id, title: threadTitle }] : [];
    });
    const newThreadTitle = str(args.title);
    const callerThread = str(args.callerThread);
    return {
      kind: 'team_share',
      action: args.op === 'assign' ? 'warp_assign' : 'warp_spawn',
      ...(shareId ? { shareId } : {}),
      targetKind: 'warp',
      targetId: str(args.warpId),
      targetTitle: str(args.warpName),
      audienceKind,
      recipients,
      permission,
      writesPaused,
      hostIds,
      ...(args.op === 'assign' ? { newlySharedThreads } : {}),
      ...(args.op === 'spawn' ? { newThreadTitle } : {}),
      ...(callerThread ? { callerThread } : {}),
    };
  }

  return undefined;
}

export function approvalAsk(item: Item): ApprovalAsk {
  const call = requested(item);
  if (!call) return { kind: 'text', text: item.text };
  const { name, args } = call;
  if (name === 'bash' || name === 'shell')
    return {
      kind: 'command',
      command: str(args.command),
      description: str(args.description).trim(),
      folder: str(args.cwd) || str(args.workdir),
    };
  if (name === 'write_file')
    return {
      kind: 'edit',
      edits: [{ path: str(args.path), before: '', after: str(args.content) }],
    };
  if (name === 'edit_file') {
    const more: unknown[] = Array.isArray(args.edits) ? args.edits : [];
    const edits = [args, ...more].flatMap((value) => {
      const edit = record(value);
      return edit && (typeof edit.old_string === 'string' || typeof edit.new_string === 'string')
        ? [
            {
              path: str(edit.path) || str(args.path),
              before: str(edit.old_string),
              after: str(edit.new_string),
            },
          ]
        : [];
    });
    if (edits.length) return { kind: 'edit', edits };
  }
  if (name === 'share_artifact' && args.op === 'publish') {
    // Read ONLY canonical server-enriched camelCase keys emitted by
    // `artifact_shares::enrich_approval_arguments` (never falling back to raw
    // conflicting aliases from agent JSON).
    const targetRef = str(args.targetRef);
    const targetTitle = str(args.title);
    const targetKind = str(args.targetKind);
    const providerId = str(args.provider);
    const providerLabel = str(args.providerLabel);
    const provider = providerLabel || providerId;
    const audienceKind = str(args.audienceKind);
    const audienceLabel = str(args.audienceLabel);
    const audience =
      audienceLabel || audienceKind
        ? displayAudienceLabel(audienceKind || undefined, audienceLabel || undefined)
        : '';
    const rawEmails = Array.isArray(args.audienceEmails) ? args.audienceEmails : [];
    const audienceEmails = rawEmails.filter(
      (value): value is string => typeof value === 'string' && value.trim().length > 0,
    );
    const liveSync = args.liveSync === true;
    const rawSize = args.sizeBytes;
    const sizeLabel =
      typeof rawSize === 'number' && Number.isFinite(rawSize) && rawSize >= 0
        ? formatBytes(rawSize)
        : undefined;
    const shareId = str(args.shareId);
    const updatesExisting = args.updatesExisting === true;
    const existingAudienceKind = str(args.existingAudienceKind);
    const existingAudienceLabel = str(args.existingAudienceLabel);
    const audienceWidens = args.audienceWidens === true;
    const approvalNote = str(args.approvalNote);
    const imagesLeftOut = (Array.isArray(args.imagesLeftOut) ? args.imagesLeftOut : []).flatMap(
      (value: unknown): ShareImageLeftOut[] => {
        const image = record(value);
        return image
          ? [{ name: str(image.name), alt: str(image.alt), reason: str(image.reason) }]
          : [];
      },
    );
    const confirmLabel = str(args.confirmActionLabel);
    const filename = str(args.filename);
    return {
      kind: 'share',
      target: targetRef,
      targetKind,
      title: targetTitle,
      providerId,
      providerLabel,
      provider,
      audience,
      audienceKind,
      audienceLabel,
      audienceEmails,
      liveSync,
      ...(sizeLabel ? { sizeLabel } : {}),
      ...(shareId ? { shareId } : {}),
      ...(updatesExisting ? { updatesExisting } : {}),
      ...(existingAudienceKind ? { existingAudienceKind } : {}),
      ...(existingAudienceLabel ? { existingAudienceLabel } : {}),
      ...(audienceWidens ? { audienceWidens } : {}),
      ...(approvalNote ? { approvalNote } : {}),
      ...(imagesLeftOut.length > 0 ? { imagesLeftOut } : {}),
      ...(args.defaultDecline === true ? { defaultDecline: true } : {}),
      ...(confirmLabel && {
        publicLink: {
          confirmLabel,
          digest: str(args.confirmationDigest),
          origin: str(args.publicViewOrigin),
          file: fileSummary({
            // A file's own path, shown below, ends in its name.
            filename: targetKind === 'file' && targetRef.endsWith(filename) ? '' : filename,
            contentType: str(args.contentType),
            sizeBytes: Number(rawSize) || 0,
          }),
        },
      }),
    };
  }
  const teamShare = parseTeamShareAsk(item, name, args);
  if (teamShare) return teamShare;
  return {
    kind: 'tool',
    name: formatToolName(name),
    fields: Object.entries(args)
      .filter(([, value]) => value !== undefined && value !== null && value !== '')
      .map(([key, value]) => [
        key,
        typeof value === 'string' ? value : JSON.stringify(value, null, 2),
      ]),
  };
}

/** What the header says is being asked for. */
function title(ask: ApprovalAsk): string {
  if (ask.kind === 'command') return 'Approval needed · run a command';
  if (ask.kind === 'edit')
    return ask.edits.some((edit) => edit.before)
      ? 'Approval needed · edit a file'
      : 'Approval needed · write a file';
  if (ask.kind === 'share')
    return ask.publicLink
      ? 'Approval needed · create a public link'
      : 'Approval needed · share artifact';
  if (ask.kind === 'team_share') {
    if (ask.action === 'resume_writes') {
      if (ask.targetKind === 'warp') return 'Approval needed · resume teammate messages on warp';
      if (ask.targetKind === 'thread')
        return 'Approval needed · resume teammate messages on thread';
      return 'Approval needed · resume teammate messages';
    }
    if (ask.action === 'warp_assign') return 'Approval needed · move into shared warp';
    if (ask.action === 'warp_spawn') return 'Approval needed · create thread in shared warp';
    if (ask.action === 'update') {
      if (ask.targetKind === 'warp') return 'Approval needed · update warp share';
      if (ask.targetKind === 'thread') return 'Approval needed · update thread share';
      return 'Approval needed · update team share';
    }
    if (ask.targetKind === 'warp') return 'Approval needed · share warp with teammates';
    if (ask.targetKind === 'thread') return 'Approval needed · share thread with teammates';
    return 'Approval needed · share with teammates';
  }
  if (ask.kind === 'tool') return `Approval needed · ${ask.name}`;
  return 'Approval needed';
}

function teamShareWhy(ask: Extract<ApprovalAsk, { kind: 'team_share' }>): string {
  const audience =
    ask.audienceKind === 'org'
      ? 'everyone in your organization'
      : ask.audienceKind
        ? 'the selected teammates'
        : 'teammates with access to this share';

  if (ask.action === 'resume_writes') {
    const target =
      ask.targetKind === 'warp'
        ? 'shareable threads in this warp'
        : ask.targetKind === 'thread'
          ? 'this thread'
          : 'this share';
    return `Resuming messages lets ${audience} send messages to ${target} again (without user-only permissions). Requires confirmation.`;
  }

  if (ask.action === 'warp_assign' || ask.action === 'warp_spawn') {
    const singleThread = ask.action === 'warp_spawn' || (ask.newlySharedThreads?.length ?? 0) === 1;
    const subject =
      ask.action === 'warp_assign'
        ? singleThread
          ? 'Moving this thread into this shared warp'
          : 'Moving these threads into this shared warp'
        : 'Creating a thread inside this shared warp';
    const pronoun = singleThread ? 'it' : 'them';
    const who =
      ask.audienceKind === 'org'
        ? 'everyone in your organization'
        : ask.audienceKind
          ? 'the selected teammates'
          : 'the teammates this warp is shared with';
    if (ask.permission === 'write') {
      if (ask.writesPaused) {
        return `${subject} lets ${who} read ${pronoun} (teammate messages are currently paused). Requires confirmation.`;
      }
      return `${subject} lets ${who} read and send messages to ${pronoun} (without user-only permissions). Requires confirmation.`;
    }
    if (ask.permission === 'read') {
      return `${subject} lets ${who} read ${pronoun}, without sending messages. Requires confirmation.`;
    }
    return `${subject} exposes ${pronoun} to ${who}. Requires confirmation.`;
  }

  const scope =
    ask.targetKind === 'warp'
      ? 'every shareable thread in this warp, including threads added later'
      : "this thread's conversation, records, and briefs";
  const pronoun = ask.targetKind === 'warp' ? 'them' : 'it';
  if (ask.permission === 'write') {
    if (ask.writesPaused) {
      return `Lets ${audience} read ${scope}; teammate messages are currently paused. Requires confirmation.`;
    }
    return `Lets ${audience} read ${scope} and send messages to ${pronoun} (without user-only permissions). Requires confirmation.`;
  }
  if (ask.permission === 'read') {
    return `Lets ${audience} read ${scope}, without sending messages. Requires confirmation.`;
  }
  return `Sharing a ${ask.targetKind || 'thread or warp'} lets ${audience} read or message it. Requires confirmation.`;
}

/** The daemon capability that allows a request's rule for the rest of its thread. */
export const APPROVE_FOR_THREAD = 'approve_for_thread';

/**
 * What the user reads for each rule that holds a call: why the approval is asked (for some
 * rules, depending on what is asked), what allowing it for the thread is called, and what a
 * thread that holds it does.
 */
const RULES: Record<
  string,
  { why: string | ((ask: ApprovalAsk, item: Item) => string); always?: string; holds?: string }
> = {
  edits: {
    why: 'Settings ask before every file edit.',
    always: 'Always allow edits in this thread',
    holds: 'This thread edits files without asking.',
  },
  shell: {
    why: 'Settings ask before every shell command.',
    always: 'Always allow commands in this thread',
    holds: 'This thread runs commands without asking.',
  },
  restricted_edit: {
    why: (ask) =>
      ask.kind === 'edit'
        ? 'Writing inside .git, to River Pilot configuration, data, state, or credential directories, or to a path that cannot be checked safely always requires confirmation.'
        : 'Opening a workspace inside .git, River Pilot configuration, data, state, or credential directories, or at a path that cannot be checked safely always requires confirmation.',
  },
  external: {
    why: (ask) =>
      ask.kind === 'edit'
        ? 'Writing outside the workspace and thread scratch directory requires confirmation while approvals are on.'
        : 'Committing, creating worktrees, merging pull requests, or opening workspaces outside this repository requires confirmation while approvals are on.',
  },
  remote_spawn: {
    why: 'Spawning a thread on another host requires confirmation while shell approvals are on.',
  },
  sensitive_read: {
    why: 'Reading outside the workspace or in sensitive directories requires confirmation while approvals are on.',
  },
  simulator_device: {
    why: 'First time an agent accesses this simulator. Allowing grants this device across sessions.',
  },
  simulator_action: {
    why: 'Installing apps, launching apps, or opening URLs on a simulator requires permission.',
    always: 'Always allow simulator app/URL actions in this thread',
    holds: 'This thread installs/launches apps and opens URLs on simulators without asking.',
  },
  share: {
    why: (ask, item) =>
      ask.kind === 'team_share'
        ? teamShareWhy(ask)
        : isTeamShareApprovalId(item.id) || isTeamShareApprovalId(item.request?.id)
          ? 'Sharing a thread or warp lets the selected teammates read or message it. Requires confirmation.'
          : ask.kind === 'share' && ask.publicLink
            ? 'An agent wants to share this. Nothing is uploaded unless you create the link.'
            : 'Sharing an artifact publishes it outside River Pilot and requires confirmation.',
  },
};

/** A rule this window knows; a newer daemon's unknown rule shows nothing. */
const ruleOf = (item: Item) =>
  item.request?.reason !== undefined && Object.hasOwn(RULES, item.request.reason)
    ? RULES[item.request.reason]
    : undefined;

/** One line for each rule a thread holds, for where the thread is described. */
export const grantLines = (allowed: string[] = []) =>
  allowed.flatMap((rule) => (Object.hasOwn(RULES, rule) && RULES[rule].holds) || []);

/** The public snapshot an approval would publish, if that is what it is for. */
export const publicLinkOf = (ask: ApprovalAsk) =>
  ask.kind === 'share' ? ask.publicLink : undefined;

type Choice = 'once' | 'thread' | 'declined';
const CHOSEN: Record<Choice, string> = {
  once: 'Allowed once',
  thread: 'Allowed for this thread',
  declined: 'Declined',
};

/** One line naming a request, for the row an answered approval leaves behind. */
function summary(ask: ApprovalAsk): string {
  if (ask.kind === 'command') return ask.command.trim().split('\n')[0];
  if (ask.kind === 'edit') return [...new Set(ask.edits.map((edit) => edit.path))].join(', ');
  if (ask.kind === 'share') return ask.title || ask.target || 'share artifact';
  if (ask.kind === 'team_share')
    return ask.targetTitle || ask.targetId || ask.shareId || 'team share';
  if (ask.kind === 'tool') return ask.name;
  return ask.text.split('\n')[0];
}

function ShareApprovalDetails({
  ask,
  threadId,
  host,
}: {
  ask: Extract<ApprovalAsk, { kind: 'share' }>;
  threadId: string;
  host?: string;
}) {
  const canLookupProviders = !isRemoteShareHost(host);
  const needsLookup = !ask.providerLabel || !ask.audienceKind || !ask.audienceLabel;
  const { providers, loaded, loading } = useShareProviders({
    host,
    threadId,
    enabled: needsLookup && canLookupProviders,
  });
  const matchedProvider = ask.providerId
    ? providers.find((provider) => provider.id === ask.providerId)
    : providers[0];

  const resolvedProvider =
    ask.providerLabel ||
    matchedProvider?.label ||
    ask.providerId ||
    (needsLookup && canLookupProviders && (!loaded || loading) ? 'Checking…' : 'Default provider');
  const resolvedAudienceKind = ask.audienceKind || matchedProvider?.audienceKind || '';
  const resolvedAudienceLabel =
    ask.audienceLabel ||
    (matchedProvider && (!ask.audienceKind || ask.audienceKind === matchedProvider.audienceKind)
      ? matchedProvider.audienceLabel
      : '');
  const resolvedAudience =
    resolvedAudienceLabel || resolvedAudienceKind
      ? displayAudienceLabel(resolvedAudienceKind || undefined, resolvedAudienceLabel || undefined)
      : canLookupProviders
        ? 'Checking…'
        : 'Default audience';
  const isPublicLink = resolvedAudienceKind === 'anyone_with_link';
  const existingAudience =
    ask.existingAudienceLabel || ask.existingAudienceKind
      ? displayAudienceLabel(
          ask.existingAudienceKind || undefined,
          ask.existingAudienceLabel || undefined,
        )
      : '';
  const audienceChanged =
    Boolean(existingAudience) &&
    (ask.existingAudienceKind !== resolvedAudienceKind || existingAudience !== resolvedAudience);

  return (
    <dl className="approval-fields approval-share">
      {(ask.title || ask.target) && (
        <div>
          <dt>Target</dt>
          <dd>
            {ask.title && <span>{ask.title}</span>}
            {ask.target && ask.target !== ask.title && (
              <code className="approval-share-ref">{ask.target}</code>
            )}
            {ask.targetKind && <span className="approval-share-kind">{ask.targetKind}</span>}
          </dd>
        </div>
      )}
      {ask.updatesExisting && (
        <div>
          <dt>Update</dt>
          <dd>
            <span
              className={
                ask.audienceWidens
                  ? 'share-audience-badge share-audience-warning'
                  : 'share-audience-badge'
              }
              data-audience-widens={ask.audienceWidens ? 'true' : 'false'}
            >
              {ask.approvalNote || 'Updates an existing share'}
            </span>
            {audienceChanged && <span className="muted">Previously {existingAudience}</span>}
          </dd>
        </div>
      )}
      <div>
        <dt>Provider</dt>
        <dd>{resolvedProvider}</dd>
      </div>
      <div>
        <dt>Audience</dt>
        <dd>
          <span
            className={
              isPublicLink || ask.audienceWidens
                ? 'share-audience-badge share-audience-warning'
                : 'share-audience-badge'
            }
            data-audience={resolvedAudienceKind || undefined}
          >
            {resolvedAudience}
          </span>
          {ask.audienceEmails.length > 0 && (
            <span className="muted">{ask.audienceEmails.join(', ')}</span>
          )}
        </dd>
      </div>
      <div>
        <dt>Sync</dt>
        <dd>
          {ask.liveSync ? (
            <span className="share-live-pill" data-live-share="true">
              <span className="share-live-dot" aria-hidden="true" />
              <span>Live sync</span>
            </span>
          ) : (
            <span>Snapshot</span>
          )}
        </dd>
      </div>
      {ask.sizeLabel && (
        <div>
          <dt>Size</dt>
          <dd>{ask.sizeLabel}</dd>
        </div>
      )}
      {ask.imagesLeftOut && (
        <div>
          <dt>Images</dt>
          <dd>
            <LeftOutImages images={ask.imagesLeftOut} />
          </dd>
        </div>
      )}
    </dl>
  );
}

function TeamShareApprovalDetails({ ask }: { ask: Extract<ApprovalAsk, { kind: 'team_share' }> }) {
  const isWarpWiden = ask.action === 'warp_assign' || ask.action === 'warp_spawn';
  const showTarget = Boolean(ask.targetTitle || ask.targetId);
  const showAudience = Boolean(ask.audienceKind || ask.recipients.length > 0);
  const showAccess = Boolean(ask.permission || ask.action === 'resume_writes');
  const newlyShared = ask.newlySharedThreads ?? [];
  const hasStructured =
    showTarget ||
    showAudience ||
    showAccess ||
    newlyShared.length > 0 ||
    ask.action === 'warp_spawn' ||
    Boolean(ask.callerThread) ||
    ask.hostIds.length > 0;

  if (!hasStructured && ask.summary) {
    return <p className="approval-text">{ask.summary}</p>;
  }

  const audienceBadgeLabel =
    ask.audienceKind === 'org'
      ? 'Everyone in your organization (Company)'
      : ask.audienceKind === 'emails'
        ? 'Specific teammates'
        : ask.audienceKind === 'peers'
          ? 'Paired teammates'
          : ask.audienceKind;
  const emailRecipients = ask.recipients.filter((r) => r.kind !== 'peer').map((r) => r.id);
  const peerRecipients = ask.recipients.filter((r) => r.kind === 'peer').map((r) => r.id);

  const isWriteActive =
    ask.action === 'resume_writes' || (ask.permission === 'write' && !ask.writesPaused);
  const accessLabel =
    ask.action === 'resume_writes'
      ? 'Read & message (resuming messages)'
      : ask.permission === 'write'
        ? ask.writesPaused
          ? 'Read & message (messages paused)'
          : 'Read & message'
        : ask.permission === 'read'
          ? 'Read-only'
          : ask.permission;

  return (
    <dl className="approval-fields approval-share">
      {showTarget && (
        <div>
          <dt>{isWarpWiden ? 'Shared warp' : 'Target'}</dt>
          <dd>
            {ask.targetTitle && <span>{ask.targetTitle}</span>}
            {ask.targetId && ask.targetId !== ask.targetTitle && (
              <code className="approval-share-ref">{ask.targetId}</code>
            )}
            {ask.targetKind && <span className="approval-share-kind">{ask.targetKind}</span>}
          </dd>
        </div>
      )}
      {ask.action === 'warp_assign' && newlyShared.length > 0 && (
        <div>
          <dt>{newlyShared.length === 1 ? 'Newly shared thread' : 'Newly shared threads'}</dt>
          <dd>
            {newlyShared.map((thread, index) => (
              <span key={`${thread.id}:${index}`}>
                {thread.title && <span>{thread.title}</span>}
                {thread.id && thread.id !== thread.title && (
                  <>
                    {thread.title ? ' ' : ''}
                    <code className="approval-share-ref">{thread.id}</code>
                  </>
                )}
                {index < newlyShared.length - 1 ? ', ' : ''}
              </span>
            ))}
          </dd>
        </div>
      )}
      {ask.action === 'warp_spawn' && (
        <div>
          <dt>New thread</dt>
          <dd>{ask.newThreadTitle || '(untitled thread)'}</dd>
        </div>
      )}
      {showAudience && (
        <div>
          <dt>Audience</dt>
          <dd>
            {audienceBadgeLabel && (
              <span
                className={
                  ask.audienceKind === 'org'
                    ? 'share-audience-badge share-audience-warning'
                    : 'share-audience-badge'
                }
                data-audience={ask.audienceKind || undefined}
              >
                {audienceBadgeLabel}
              </span>
            )}
            {emailRecipients.length > 0 && <span>{emailRecipients.join(', ')}</span>}
            {peerRecipients.map((peerId) => (
              <code key={peerId} className="approval-share-ref">
                {peerId}
              </code>
            ))}
            {(ask.audienceKind === 'emails' || ask.audienceKind === 'peers') &&
              emailRecipients.length === 0 &&
              peerRecipients.length === 0 && <span className="muted">(none)</span>}
          </dd>
        </div>
      )}
      {ask.callerThread && (
        <div>
          <dt>Requested by</dt>
          <dd>
            <code className="approval-share-ref">{ask.callerThread}</code>
          </dd>
        </div>
      )}
      {showAccess && accessLabel && (
        <div>
          <dt>Access</dt>
          <dd>
            <span
              className={
                isWriteActive
                  ? 'share-audience-badge share-audience-warning'
                  : 'share-audience-badge'
              }
              data-permission={
                ask.action === 'resume_writes' ? 'write' : ask.permission || undefined
              }
            >
              {accessLabel}
            </span>
          </dd>
        </div>
      )}
      {ask.hostIds.length > 0 && (
        <div>
          <dt>{ask.hostIds.length === 1 ? 'Host' : 'Hosts'}</dt>
          <dd>
            {ask.hostIds.map((hostId) => (
              <code key={hostId} className="approval-share-ref">
                {hostId}
              </code>
            ))}
          </dd>
        </div>
      )}
    </dl>
  );
}

function Asked({ ask, threadId, host }: { ask: ApprovalAsk; threadId: string; host?: string }) {
  if (ask.kind === 'command')
    return (
      <div className="approval-command">
        {ask.description && <p className="approval-description">{ask.description}</p>}
        <pre>
          <span className="approval-prompt" aria-hidden="true">
            ${' '}
          </span>
          {ask.command}
        </pre>
        {ask.folder && (
          <p className="approval-folder" title={ask.folder}>
            in {ask.folder}
          </p>
        )}
      </div>
    );
  if (ask.kind === 'edit')
    return (
      <div className="approval-edits">
        {ask.edits.map((edit, index) => (
          <InlineDiff
            key={index}
            before={edit.before}
            after={edit.after}
            label={edit.path && <code>{edit.path}</code>}
            limit={12}
          />
        ))}
      </div>
    );
  if (ask.kind === 'share' && ask.publicLink)
    return (
      <PublicLinkFacts
        title={ask.title}
        file={ask.publicLink.file}
        path={ask.targetKind === 'file' ? ask.target : undefined}
        origin={ask.publicLink.origin}
      >
        <LeftOutImages images={ask.imagesLeftOut ?? []} />
      </PublicLinkFacts>
    );
  if (ask.kind === 'share') {
    return <ShareApprovalDetails ask={ask} threadId={threadId} host={host} />;
  }
  if (ask.kind === 'team_share') {
    return <TeamShareApprovalDetails ask={ask} />;
  }
  if (ask.kind === 'tool')
    return (
      <dl className="approval-fields">
        {ask.fields.map(([key, value]) => (
          <div key={key}>
            <dt>{key}</dt>
            <dd>{value}</dd>
          </div>
        ))}
      </dl>
    );
  return <p className="approval-text">{ask.text}</p>;
}

/**
 * The approvals a thread waits on, above the composer, which stays: a waiting
 * thread still takes a message. One is open at a time, the oldest first, so
 * Return answers the one on screen. A choice shows on the frame it is made; if
 * the host refuses it, the request opens again.
 */
export function ApprovalPanel({
  threadId,
  host,
  items,
  fail,
  takeFocus = true,
  forThread = false,
}: {
  threadId: string;
  /** The host owning `threadId`; falls back to `FileHost` context when omitted. */
  host?: string;
  /** The thread's pending approvals, oldest first. */
  items: Item[];
  fail(error: unknown): void;
  /** Whether the thread's daemon can allow a rule for the rest of the thread. */
  forThread?: boolean;
  /** Whether the open approval may take keyboard focus: not in a split's unfocused pane. */
  takeFocus?: boolean;
}) {
  const actions = useContext(Actions);
  const contextHost = useContext(FileHost);
  const effectiveHost = host ?? contextHost ?? undefined;
  const [choices, setChoices] = useState<Record<string, Choice>>({});
  /** The button Return presses: the one that allows, or Decline where that is safer. */
  const initial = useRef<HTMLButtonElement>(null);
  /** Whether the last answer was to a public link's request. */
  const answeredPublic = useRef(false);
  const open = items.find((item) => !(item.id in choices));
  const answered = items.filter((item) => item.id in choices);
  const waiting = items.length - answered.length - 1;
  const openId = open?.id;
  useEffect(() => {
    const button = initial.current;
    // A draft in progress keeps the keyboard: Return there must not allow anything.
    // Checked at each move, not once, since a refused choice reopens a request
    // after the user may have started typing.
    if (!openId || !takeFocus || midDraft() || !button || focusElsewhereInPane(button)) return;
    button.focus({ preventScroll: true });
  }, [openId, takeFocus]);

  function respond(item: Item, choice: Choice) {
    const link = publicLinkOf(approvalAsk(item));
    setChoices((current) => ({ ...current, [item.id]: choice }));
    actions
      .act({
        action: 'approve',
        id: threadId,
        request: item.request?.id ?? item.id,
        allow: choice !== 'declined',
        answers: choice === 'once' && link ? { confirmationDigest: link.digest } : {},
        ...(choice === 'thread' && { for_thread: true as const }),
      })
      .catch((error: unknown) => {
        // The decision model may have answered the same approval a moment
        // before this click; the resolved item arrives by event.
        if (error instanceof Error && /no longer pending/i.test(error.message)) return;
        setChoices((current) =>
          Object.fromEntries(Object.entries(current).filter(([id]) => id !== item.id)),
        );
        fail(error);
      });
  }

  /**
   * The second click of a double-click is for the request that was here before. It answers
   * nothing before or after a public link's, whose buttons are in another order, and
   * leaves the focus where the request starts.
   */
  function answer(event: MouseEvent, item: Item, choice: Choice) {
    const isPublic = Boolean(publicLinkOf(approvalAsk(item)));
    if (event.detail > 1 && (isPublic || answeredPublic.current)) {
      initial.current?.focus({ preventScroll: true });
      return;
    }
    answeredPublic.current = isPublic;
    respond(item, choice);
  }

  const ask = open && approvalAsk(open);
  const rule = open && ruleOf(open);
  const publicLink = ask && publicLinkOf(ask);
  const startsOnDecline = ask?.kind === 'share' && ask.defaultDecline === true;
  const start = {
    ref: initial,
    // Only a fresh Return answers: a held one would answer the queue behind this
    // approval, and Space is what a message begun here would type first.
    onKeyDown: (event: KeyboardEvent) => {
      if ((event.key === 'Enter' && event.repeat) || event.key === ' ') event.preventDefault();
    },
    onKeyUp: (event: KeyboardEvent) => {
      if (event.key === ' ') event.preventDefault();
    },
  };
  // Keyed, so that focus never stays on a button that comes to mean something else.
  const decline = open && (
    <button
      key="decline"
      type="button"
      {...(startsOnDecline && start)}
      onClick={(event) => {
        answer(event, open, 'declined');
      }}
    >
      Decline
      {startsOnDecline && <kbd className="approval-key" aria-hidden="true" />}
    </button>
  );
  const reason = rule && open && ask && (
    <p className="approval-reason">
      {typeof rule.why === 'function' ? rule.why(ask, open) : rule.why}
    </p>
  );
  return (
    <section className="approval-panel" aria-label="Pending approvals">
      {answered.map((item) => (
        <p key={item.id} className="approval-answered">
          <span>
            {choices[item.id] === 'once' && publicLinkOf(approvalAsk(item))
              ? 'Public link allowed'
              : CHOSEN[choices[item.id]]}
          </span>
          <code>{summary(approvalAsk(item))}</code>
        </p>
      ))}
      {open && ask && (
        <div className="approval-card" data-approval={open.id}>
          <h2 className="approval-heading">
            <span className="approval-indicator" aria-hidden="true" />
            {title(ask)}
          </h2>
          {publicLink && reason}
          <Asked ask={ask} threadId={threadId} host={effectiveHost} />
          {!publicLink && reason}
          <div className="approval-actions">
            {startsOnDecline && decline}
            <button
              key={publicLink ? `publish-${open.id}` : 'allow'}
              type="button"
              className={startsOnDecline ? undefined : 'primary'}
              {...(!startsOnDecline && start)}
              {...(publicLink && { onMouseDown: keepFocus })}
              onClick={(event) => {
                answer(event, open, 'once');
              }}
            >
              {publicLink?.confirmLabel ?? 'Allow once'}
              {!startsOnDecline && <kbd className="approval-key" aria-hidden="true" />}
            </button>
            {forThread && rule?.always && (
              <button
                type="button"
                onClick={(event) => {
                  answer(event, open, 'thread');
                }}
              >
                {rule.always}
              </button>
            )}
            {!startsOnDecline && decline}
          </div>
        </div>
      )}
      {waiting > 0 && (
        <p className="approval-waiting">
          {waiting === 1 ? '1 more approval waits' : `${waiting} more approvals wait`} behind this
          one.
        </p>
      )}
    </section>
  );
}

/**
 * What the thread does without asking, each with the way to take it back. A rule shows
 * as taken back on the frame it is clicked; if the host refuses, it shows again.
 */
export function ThreadGrants({
  threadId,
  allowed,
  fail,
}: {
  threadId: string;
  /** The thread's `allowed` rules. */
  allowed: string[];
  fail(error: unknown): void;
}) {
  const actions = useContext(Actions);
  const [revoked, setRevoked] = useState<string[]>([]);
  // A rule the thread is allowed again after a take-back shows again.
  const [seen, setSeen] = useState(allowed);
  if (seen !== allowed) {
    setSeen(allowed);
    setRevoked((current) => current.filter((rule) => allowed.includes(rule)));
  }
  const held = allowed.filter(
    (rule) => Object.hasOwn(RULES, rule) && RULES[rule].holds && !revoked.includes(rule),
  );
  if (!held.length) return null;
  return (
    <ul className="thread-grants" aria-label="Allowed in this thread">
      {held.map((rule) => (
        <li key={rule} data-rule={rule}>
          <span>{RULES[rule].holds}</span>
          <button
            type="button"
            onClick={() => {
              setRevoked((current) => [...current, rule]);
              actions
                .act({ action: 'revoke_grant', id: threadId, rule })
                .catch((error: unknown) => {
                  setRevoked((current) => current.filter((taken) => taken !== rule));
                  fail(error);
                });
            }}
          >
            Ask again
          </button>
        </li>
      ))}
    </ul>
  );
}
