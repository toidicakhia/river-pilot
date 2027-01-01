import {
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
  type MouseEvent,
  type ReactNode,
} from 'react';
import {
  createArtifactShare,
  formatBytes,
  previewArtifactShare,
  refreshPublicShare,
  unavailablePublicShare,
  type ArtifactShare,
  type SharePreview,
  type ShareProviderInfo,
  type ShareTarget,
} from './artifactShares';
import { errorText, reportUnscoped } from './report';
import {
  imageChoices,
  LeftOutImages,
  PersonalPaths,
  ShareImagePicker,
  useSharePreview,
} from './ShareImages';

/*
 * Public snapshots: one fixed copy of an artifact that anyone with its link can open. The
 * user confirms the exact content shown, and the service checks it before there is a link.
 */

/**
 * For a button that publishes: a press the user takes back, by moving off it, must not
 * leave the focus there for the next Return.
 */
export const keepFocus = (event: MouseEvent) => event.preventDefault();

const ONLY_THIS_VERSION = 'Only this version is shared, not later edits.';

/** Why a link is not revoked yet, if it waits for the user, and on which linked computer. */
export const revokeStall = ({ revokeError }: ArtifactShare, computer = '') =>
  revokeError &&
  `${computer && `On ${computer}: `}${revokeError} The link may stay reachable until it’s revoked.`;

/** What is published and what that means, the same for the user's own share and an agent's. */
export function PublicLinkFacts({
  id,
  title,
  file,
  path,
  origin = '',
  children,
}: {
  /** For what the facts describe. */
  id?: string;
  title: string;
  file: string;
  path?: string;
  origin?: string;
  /** What else goes with the file: its images, and what they or the text give away. */
  children?: ReactNode;
}) {
  return (
    <>
      <div className="share-setup-card">
        <div className="share-setup-item share-public-file">
          <strong className="share-setup-label">{title}</strong>
          {file && <span className="share-setup-hint">{file}</span>}
          {path && <code className="share-setup-hint">{path}</code>}
        </div>
      </div>
      {children}
      <ul className="share-public-facts" id={id}>
        <li>Anyone with the link can view it without signing in.</li>
        <li>
          It’s hosted at <strong>{origin.replace(/^https?:\/\//, '')}</strong> and opens only in the
          United States.
        </li>
        <li>{ONLY_THIS_VERSION}</li>
        <li>It goes live once automated safety checks pass.</li>
        <li>
          Revoking turns the link off. The hosted copy is deleted too, unless it must be kept for
          safety or legal reasons. Copies people saved aren’t affected.
        </li>
      </ul>
    </>
  );
}

const TYPES: Record<string, string> = {
  'text/markdown': 'Markdown',
  'text/plain': 'Plain text',
  'text/html': 'Web page',
  'text/csv': 'CSV',
  'application/json': 'JSON',
  'application/pdf': 'PDF',
  'audio/mpeg': 'MP3 audio',
};

/** One line for the file a snapshot is made of. */
export function fileSummary({
  filename,
  contentType = '',
  sizeBytes = 0,
}: Pick<SharePreview, 'filename' | 'contentType' | 'sizeBytes'>): string {
  const mime = contentType.split(';')[0].trim().toLowerCase();
  const [family, format = ''] = mime.split('/');
  const type =
    TYPES[mime] ??
    (['image', 'audio', 'video'].includes(family)
      ? `${format.replace(/\+xml$/, '').toUpperCase()} ${family}`
      : mime);
  return [filename, type, formatBytes(sizeBytes)].filter(Boolean).join(' · ');
}

/**
 * The snapshot as the user would publish it now, images and all, with the digest that
 * names it. There is no digest while what they see is not yet what would be sent.
 */
function usePublicPreview(target: ShareTarget & { title: string }, provider: string) {
  const { host, threadId, targetKind, targetRef, cwd, title } = target;
  const state = useSharePreview(true, { ...target, provider });
  const { preview: first } = state;
  const choices = imageChoices(state);
  // The first answer holds no image, since the user had not seen any.
  const key = first?.images?.length ? JSON.stringify(choices) : '';
  const [read, setRead] = useState<{
    of?: SharePreview;
    key: string;
    preview?: SharePreview;
    error?: string;
  }>();
  useEffect(() => {
    if (!key) return;
    let live = true;
    previewArtifactShare({
      ...{ host, threadId, targetKind, targetRef, cwd, title, provider },
      images: JSON.parse(key),
    }).then(
      (preview) => live && setRead({ of: first, key, preview }),
      (error: unknown) => live && setRead({ of: first, key, error: errorText(error) }),
    );
    return () => {
      live = false;
    };
  }, [cwd, first, host, key, provider, targetKind, targetRef, threadId, title]);
  const chosen = read?.of === first && read?.key === key ? read : undefined;
  return {
    state,
    choices,
    preview: chosen?.preview ?? first,
    digest: (key ? chosen?.preview : first)?.confirmationDigest,
    error: state.error || chosen?.error,
  };
}

/** The last step before a snapshot leaves this computer. Return cancels. */
export function PublicLinkConfirm({
  provider,
  target,
  refusal,
  onRefusal,
  onClose,
}: {
  provider: ShareProviderInfo;
  target: ShareTarget & { title: string };
  /** Why the last try failed. Share holds it, to say it also once this step is gone. */
  refusal: string;
  onRefusal(why: string): void;
  onClose(): void;
}) {
  const { state, choices, preview, digest, error } = usePublicPreview(target, provider.id);
  const [submitting, setSubmitting] = useState(false);
  const facts = useId();
  const cancel = useRef<HTMLButtonElement>(null);
  // Also after a refusal, so that Return does not publish what is yet to be reviewed again.
  useEffect(() => {
    if (!submitting) cancel.current?.focus({ preventScroll: true });
  }, [submitting]);

  async function publish() {
    if (!digest) return;
    setSubmitting(true);
    onRefusal('');
    const refused = () => unavailablePublicShare(target).catch(() => undefined);
    const last = await refused();
    try {
      await createArtifactShare({
        ...target,
        provider: provider.id,
        liveSync: false,
        audienceKind: provider.audienceKind,
        confirmedPaths: preview?.paths,
        images: choices,
        confirmationDigest: digest,
      });
      onClose();
    } catch (problem) {
      const now = await refused();
      // Refused for good, which the offer says: there is nothing to try again here.
      if (now && now.id !== last?.id) return onClose();
      setSubmitting(false);
      onRefusal(errorText(problem));
      // The document may have changed since it was read: show it again, to confirm again.
      state.retry();
    }
  }

  return (
    <>
      <PublicLinkFacts
        id={facts}
        title={preview?.title ?? target.title}
        file={preview ? fileSummary(preview) : error ? '' : 'Checking…'}
        origin={provider.publicPolicy?.publicViewOrigin}
      >
        <ShareImagePicker state={state} disabled={submitting} />
        <LeftOutImages images={preview?.leftOut ?? []} />
        <PersonalPaths paths={preview?.paths ?? []} />
      </PublicLinkFacts>
      {(error || refusal) && (
        <p className="share-error" role="alert">
          {error || refusal}
        </p>
      )}
      <div className="share-public-actions">
        {error && (
          <button type="button" onClick={state.retry}>
            Try again
          </button>
        )}
        <button
          ref={cancel}
          type="button"
          aria-describedby={facts}
          disabled={submitting}
          onClick={onClose}
        >
          Cancel
          <kbd className="approval-key" aria-hidden="true" />
        </button>
        <button
          type="button"
          className="primary"
          disabled={submitting || !digest}
          onMouseDown={keepFocus}
          onClick={(event) => {
            // The second click of a double-click is for what was here before.
            if (event.detail > 1) cancel.current?.focus({ preventScroll: true });
            else void publish();
          }}
        >
          {submitting ? 'Creating link…' : 'Create public link'}
        </button>
      </div>
    </>
  );
}

/** The part of Share that is about the public link, apart from another link's if there is one. */
export function PublicSection({
  isApart,
  isTitled = isApart,
  children,
}: {
  isApart: boolean;
  isTitled?: boolean;
  children: ReactNode;
}) {
  return (
    <section
      className={isApart ? 'share-public share-public-apart' : 'share-public'}
      aria-label="Public link"
    >
      {isTitled && <h3 className="share-popover-title">Public link</h3>}
      {children}
    </section>
  );
}

/**
 * Offers a public snapshot of an artifact that has none, and says if its last one is
 * unavailable, also while the service takes no new ones.
 */
export function PublicLinkOffer({
  target,
  isApart,
  isRevoked,
  onReview,
}: {
  target: ShareTarget;
  isApart: boolean;
  /** The user just revoked the last one, and no other part of Share says so. */
  isRevoked: boolean;
  /** Absent while no service publishes snapshots. */
  onReview?(): void;
}) {
  const { host, threadId, targetKind, targetRef, cwd } = target;
  const [unavailable, setUnavailable] = useState<ArtifactShare>();
  useEffect(() => {
    let live = true;
    unavailablePublicShare({ host, threadId, targetKind, targetRef, cwd }).then(
      (share) => live && setUnavailable(share),
      reportUnscoped,
    );
    return () => {
      live = false;
    };
  }, [cwd, host, targetKind, targetRef, threadId]);
  const notice = unavailable && (unavailable.statusMessage || 'This link is unavailable.');
  if (!onReview && !notice && !isRevoked) return null;
  return (
    <PublicSection isApart={isApart} isTitled>
      {isRevoked && (
        <p className="share-status-note" role="status">
          Public link revoked.
        </p>
      )}
      {notice ? (
        <p role="status">{notice}</p>
      ) : (
        onReview && (
          <p className="share-status-note">
            Let anyone with the link view this version on the web.
          </p>
        )
      )}
      {onReview && (
        <button type="button" onClick={onReview}>
          {notice ? 'Create new public link…' : 'Create public link…'}
        </button>
      )}
    </PublicSection>
  );
}

/** What a snapshot without a link yet waits for. */
export const publicCheckLabel = (share: ArtifactShare) =>
  share.moderationState === 'under_review' ? 'Under review' : 'Running safety checks…';

/** How a public snapshot stands. It has a link to copy and open only once it is published. */
export function PublicLinkStatus({
  share,
  computer,
  children,
  onRevoke,
}: {
  share: ArtifactShare;
  /** The linked computer that shared it, if it was not this one. */
  computer: string;
  /** The link's row, shown once there is a link. */
  children: ReactNode;
  onRevoke(): void;
}) {
  const { id, host, state } = share;
  const threadId = share.threadId ?? undefined;
  const [checking, setChecking] = useState(false);
  // What a check could not confirm is known again once the status moves on.
  const status = `${state} ${share.moderationState}`;
  const [failure, setFailure] = useState({ status, error: '' });
  if (failure.status !== status) setFailure({ status, error: '' });
  const { error } = failure;
  const isRevoking = state === 'pending_revoke';
  const stall = isRevoking && revokeStall(share, computer);
  const isLive = state === 'active';
  /** The status shown is only the last one known. */
  const isUncertain = Boolean(error) && !isRevoking;
  const isReviewed = state === 'submitted_pending' && share.moderationState === 'under_review';
  const check = useCallback(
    () =>
      refreshPublicShare(id, threadId, host).then(
        () => setFailure((last) => ({ ...last, error: '' })),
        (problem: unknown) => setFailure((last) => ({ ...last, error: errorText(problem) })),
      ),
    [host, id, threadId],
  );
  // The computer asks by itself while a check runs, but not for good, and not about a live link.
  useEffect(() => {
    if (!isRevoking) void check();
  }, [check, isRevoking]);

  const [label, note] = isRevoking
    ? stall
      ? ['Not revoked yet', stall]
      : ['Revoking link…', 'The link may stay reachable until this finishes.']
    : isUncertain
      ? ['Status unknown', error]
      : isLive
        ? [
            'Anyone with the link can view',
            share.localChanged
              ? 'This has changed since you shared it. To share the new version, revoke this link and create a new one.'
              : ONLY_THIS_VERSION,
          ]
        : [
            publicCheckLabel(share),
            isReviewed
              ? 'No one can open the link until it’s approved.'
              : 'The link goes live when the checks pass. You can close this.',
          ];
  return (
    <>
      <div className="share-public-status" role="status">
        {stall || isUncertain || isLive || isReviewed ? (
          <span
            className="share-live-dot"
            data-tone={isUncertain ? 'unknown' : stall || isReviewed ? 'review' : 'live'}
            aria-hidden="true"
          />
        ) : (
          <span className="share-spinner" aria-hidden="true" />
        )}
        <strong>{label}</strong>
        <p className="share-status-note">{note}</p>
      </div>
      {isLive && children}
      {!isRevoking && (
        <div className="share-revoke-row">
          <button type="button" className="share-revoke-button" onClick={onRevoke}>
            Revoke
          </button>
          {(state === 'submitted_pending' || isUncertain) && (
            <button
              type="button"
              disabled={checking}
              onClick={() => {
                setChecking(true);
                void check().finally(() => setChecking(false));
              }}
            >
              {checking ? 'Checking…' : 'Check status'}
            </button>
          )}
        </div>
      )}
      {isLive && share.revokeNote && <p className="share-revoke-note">{share.revokeNote}</p>}
    </>
  );
}
