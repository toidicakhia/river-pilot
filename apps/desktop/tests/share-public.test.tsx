// @vitest-environment jsdom
import { act, type ReactNode } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { ApprovalPanel } from '../src/Approval';
import {
  PEER_ARTIFACT_SHARES_CAPABILITY,
  resetArtifactSharesForTest,
  SHARE_PREVIEW_CAPABILITY,
  SHARES_CHANGED_EVENT,
  type ArtifactShare,
  type ShareImage,
} from '../src/artifactShares';
import { copyText } from '../src/clipboard';
import { Actions, DaemonCapabilities } from '../src/hooks';
import { setHostsForTest } from '../src/hosts';
import { ActiveSharesSettings, ShareTrigger } from '../src/SharePopover';
import type { Action, Item, SharePreview, ShareProviderInfo } from '../src/types';

type Input = Record<string, unknown>;
const mocks = vi.hoisted(() => ({
  workflow: vi.fn<(threadId: string, operation: string, input?: object) => Promise<unknown>>(),
  listeners: new Map<string, (event: { payload: unknown }) => void>(),
}));
vi.mock('@tauri-apps/api/core', () => ({ invoke: vi.fn(async () => undefined) }));
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (name: string, handler: (event: { payload: unknown }) => void) => {
    mocks.listeners.set(name, handler);
    return () => mocks.listeners.delete(name);
  }),
  emit: vi.fn(),
}));
vi.mock('../src/api', () => ({
  workflow: mocks.workflow,
  backend: vi.fn(async () => ({})),
  act: vi.fn(async () => undefined),
  isLinkError: () => false,
}));
vi.mock('../src/clipboard', () => ({ copyText: vi.fn(async () => undefined) }));

const capabilities = (liveUpdates: boolean) => ({
  browserUrl: true,
  authGated: false,
  liveUpdates,
  offlineDurable: true,
  supportsEmailAcl: false,
});
const TEAM: ShareProviderInfo = {
  id: 'team',
  label: 'Team',
  audienceKind: 'org',
  audienceLabel: 'Your organization',
  capabilities: capabilities(true),
  status: { kind: 'ready' },
};
const PUBLIC: ShareProviderInfo = {
  id: 'acme-public',
  label: 'Acme · Public link',
  audienceKind: 'anyone_with_link',
  audienceLabel: 'Anyone with the link',
  capabilities: capabilities(false),
  status: { kind: 'ready' },
  publicPolicy: { publishEnabled: true, publicViewOrigin: 'https://view.acme.example' },
};
const snapshot = (overrides: Partial<ArtifactShare>): ArtifactShare => ({
  id: 'public-1',
  host: '',
  threadId: 'thread-1',
  provider: PUBLIC.id,
  providerLabel: PUBLIC.label,
  targetKind: 'brief',
  targetRef: 'brief-1',
  title: 'Lunch rota',
  url: '',
  audienceKind: 'anyone_with_link',
  audienceLabel: 'Anyone with the link',
  audienceEmails: [],
  liveSync: false,
  revision: 1,
  sha256: 'a',
  localChanged: false,
  state: 'submitted_pending',
  moderationState: 'scanning',
  updatedAt: '2026-12-31T10:00:00Z',
  ...overrides,
});
const live = snapshot({
  state: 'active',
  moderationState: 'published',
  url: 'https://view.acme.example/s/1',
});
const refused = snapshot({
  id: 'public-0',
  state: 'revoked',
  moderationState: 'unavailable',
  statusMessage: 'This link is unavailable.',
});
const picture = (sha256: string): ShareImage => ({
  ...{ sha256, name: `${sha256}.png`, alt: sha256, path: `~/${sha256}.png` },
  ...{ elsewhere: false, sizeBytes: 9, thumbnail: 'data:,', isNew: true, picked: true },
});

let container: HTMLDivElement;
let root: Root;
/** What the computer answers, by operation. A test replaces the ones it is about. */
let answers: Record<string, (input: Input) => unknown>;
let providers: ShareProviderInfo[];
/** Every row of the artifact, the last changed first. */
let rows: ArtifactShare[];
let preview: Partial<SharePreview>;

beforeEach(() => {
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true);
  vi.clearAllMocks();
  resetArtifactSharesForTest();
  setHostsForTest({
    self: { id: 'here', name: 'here' },
    hosts: [],
    config: { defaultHost: '', hosts: [] },
  });
  providers = [TEAM, PUBLIC];
  rows = [];
  preview = {};
  answers = {
    // As the daemon does: a window that does not ask for public snapshots sees none.
    share_providers: (input) => ({
      providers: providers.filter((each) => input.publicSnapshots || !each.publicPolicy),
    }),
    share_list: (input) => ({
      shares: rows.filter((row) => input.includeRevoked || row.state !== 'revoked'),
    }),
    share_preview: (input) => ({
      ...{ title: 'Lunch rota', filename: 'lunch-rota.md', contentType: 'text/markdown' },
      ...{ sizeBytes: 2154, leftOut: [], paths: [], images: [] },
      confirmationDigest: `digest of ${JSON.stringify(input.images)}`,
      ...preview,
    }),
    share_create: () => {
      rows = [snapshot({}), ...rows];
      return { share: rows[0] };
    },
    share_refresh: () => ({ share: { ...rows[0], localChanged: false } }),
    share_revoke: () => {
      rows = [];
      return { share: { ...live, state: 'revoked', moderationState: undefined } };
    },
  };
  mocks.workflow.mockImplementation(async (_thread, operation, input) =>
    answers[operation]?.((input ?? {}) as Input),
  );
  container = document.body.appendChild(document.createElement('div'));
  root = createRoot(container);
});
afterEach(async () => {
  await act(async () => root.unmount());
  container.remove();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(Element.prototype, 'scrollIntoView');
});

const render = (node: ReactNode) =>
  act(async () =>
    root.render(<DaemonCapabilities value={[SHARE_PREVIEW_CAPABILITY]}>{node}</DaemonCapabilities>),
  );
const popover = () => document.querySelector<HTMLElement>('.share-popover')!;
const button = (name: string) =>
  [...document.querySelectorAll('button')].find((each) => each.textContent === name);
const names = () => [...popover().querySelectorAll('button')].map((each) => each.textContent);
const click = (name: string) => act(async () => button(name)!.click());
/** The second click of a double-click, whose first one was on what was there before. */
const doubleClick = (name: string) =>
  act(async () =>
    button(name)!.dispatchEvent(new MouseEvent('click', { bubbles: true, detail: 2 })),
  );
const calls = (operation: string) =>
  mocks.workflow.mock.calls.filter((call) => call[1] === operation).map((call) => call[2] as Input);
/** The service moved a snapshot on, and the daemon says so. */
const changed = (next: ArtifactShare[]) =>
  act(async () => {
    rows = next;
    mocks.listeners.get(SHARES_CHANGED_EVENT)!({ payload: { host: 'here' } });
  });
/** The service, or the account, came or went, and the daemon says so. */
const offered = (next: ShareProviderInfo[]) =>
  act(async () => {
    providers = next;
    mocks.listeners.get(SHARES_CHANGED_EVENT)!({
      payload: { host: 'here', providerId: PUBLIC.id },
    });
  });
const alert = () => popover().querySelector('[role="alert"]')?.textContent;
const renderTrigger = () =>
  render(
    <ShareTrigger threadId="thread-1" targetKind="brief" targetRef="brief-1" title="Lunch rota" />,
  );
async function open() {
  await renderTrigger();
  await act(async () =>
    container.querySelector<HTMLButtonElement>('[aria-label="Share"]')!.click(),
  );
}

it('offers a public link beside other ways to share only while its service is on', async () => {
  await open();
  expect(names()).toEqual(['Create link', 'Create public link…']);
  // It is not one more provider to pick for an ordinary link.
  expect(popover().querySelector('[aria-label="Share provider"]')).toBeNull();
  expect(popover().querySelector('.share-public')!.textContent).toContain('Public link');

  providers = [TEAM];
  resetArtifactSharesForTest();
  await act(async () => root.unmount());
  root = createRoot(container);
  await open();
  expect(names()).toEqual(['Create link']);
  expect(popover().querySelector('.share-public')).toBeNull();
});

it('asks what is on offer only once the user opens Share', async () => {
  await renderTrigger();
  expect(calls('share_list')).toHaveLength(1);
  expect(calls('share_providers')).toEqual([]);
  await open();
  // The second is the one the plan's service is asked for, if the user is signed in to it.
  expect(calls('share_providers')).toEqual([{}, { publicSnapshots: true }]);
});

it('lists the other ways to share before the public service answers', async () => {
  let answer!: () => void;
  const listed = answers.share_providers;
  answers.share_providers = (input) =>
    input.publicSnapshots
      ? new Promise((resolve) => (answer = () => resolve(listed(input))))
      : listed(input);
  await open();
  expect(names()).toEqual(['Create link']);
  await act(async () => answer());
  expect(names()).toEqual(['Create link', 'Create public link…']);
});

it('publishes only what was reviewed, on the explicit action, and shows no link until it is checked', async () => {
  await open();
  await click('Create public link…');
  expect(popover().querySelector('h3')!.textContent).toBe('Create a public link?');
  expect(popover().querySelector('.share-public-file')!.textContent).toBe(
    'Lunch rotalunch-rota.md · Markdown · 2.1 KB',
  );
  expect(popover().querySelector('.share-public-facts')!.textContent).toContain(
    'hosted at view.acme.example',
  );
  expect(popover().textContent).not.toContain('Live sync');
  // Return cancels.
  expect(document.activeElement).toBe(button('Cancel'));
  expect(calls('share_create')).toEqual([]);

  await click('Cancel');
  expect(names()).toEqual(['Create link', 'Create public link…']);
  expect(calls('share_create')).toEqual([]);

  await click('Create public link…');
  await click('Create public link');
  expect(calls('share_create')).toEqual([
    expect.objectContaining({
      provider: PUBLIC.id,
      title: 'Lunch rota',
      liveSync: false,
      audienceKind: 'anyone_with_link',
      confirmationDigest: 'digest of true',
    }),
  ]);
  expect(copyText).not.toHaveBeenCalled();
  expect(popover().querySelector('.share-public-status')!.textContent).toContain(
    'Running safety checks…',
  );
  expect(names()).toEqual(['Revoke', 'Check status', 'Other ways to share']);
  expect(popover().querySelector('.share-url-row')).toBeNull();
});

it('binds the confirmation to the images as they are picked now', async () => {
  preview = { images: [picture('one'), picture('two')] };
  await open();
  await click('Create public link…');
  const both = { include: ['one', 'two'], leaveOut: [] };
  const one = { include: ['one'], leaveOut: ['two'] };
  expect(calls('share_preview').at(-1)!.images).toEqual(both);

  // While the new choice is read, there is nothing to publish.
  let read!: (how: () => unknown) => void;
  const answer = answers.share_preview;
  answers.share_preview = () => new Promise((resolve) => (read = (how) => resolve(how())));
  const boxes = () => popover().querySelectorAll<HTMLInputElement>('.share-images input');
  await act(async () => boxes()[1].click());
  expect(button('Create public link')!.disabled).toBe(true);
  await act(async () => read(() => Promise.reject(new Error('offline'))));
  expect(button('Create public link')!.disabled).toBe(true);
  // A retry reads it all again, and keeps the picks.
  answers.share_preview = answer;
  await click('Try again');
  expect(button('Create public link')!.disabled).toBe(false);
  await click('Create public link');
  expect(calls('share_create')).toEqual([
    expect.objectContaining({
      images: one,
      confirmationDigest: `digest of ${JSON.stringify(one)}`,
    }),
  ]);
});

it('asks to review again when the item changed, and does not offer a retry when it was refused', async () => {
  answers.share_create = () => {
    throw new Error(
      'Something changed since you reviewed this. Check it again before creating the link.',
    );
  };
  await open();
  await click('Create public link…');
  preview = { sizeBytes: 9, confirmationDigest: 'another' };
  button('Create public link')!.focus();
  await click('Create public link');
  expect(popover().querySelector('[role="alert"]')!.textContent).toBe(
    'Something changed since you reviewed this. Check it again before creating the link.',
  );
  expect(popover().querySelector('.share-public-file')!.textContent).toContain('9 B');
  // Not left on Create public link, where Return would skip the second look.
  expect(document.activeElement).toBe(button('Cancel'));

  answers.share_create = () => {
    rows = [refused];
    throw new Error('This link is unavailable.');
  };
  await click('Create public link');
  expect(calls('share_create').at(-1)!.confirmationDigest).toBe('another');
  expect(button('Create public link')).toBeUndefined();
  expect(popover().querySelector('.share-public > p')!.textContent).toBe(
    'This link is unavailable.',
  );
  expect(popover().querySelector('[role="alert"]')).toBeNull();
});

it('tells a refusal from an earlier one, however long the links take to list', async () => {
  answers.share_create = () => {
    rows = [refused];
    throw new Error('This link is unavailable.');
  };
  await open();
  await click('Create public link…');
  // The daemon lists what there is once it gets to it, not what there was when it was asked.
  const waiting: (() => void)[] = [];
  const list = answers.share_list;
  answers.share_list = (input) =>
    new Promise((resolve) => waiting.push(() => resolve(list(input))));
  await click('Create public link');
  while (waiting.length) await act(async () => waiting.shift()!());
  expect(calls('share_create')).toHaveLength(1);
  expect(popover().querySelector('h3')!.textContent).toBe('Share');
  expect(popover().querySelector('.share-public')!.textContent).toBe(
    'Public linkThis link is unavailable.Create new public link…',
  );
});

it("keeps another link's failure out of the public confirmation, and shows it after", async () => {
  let fail!: (why: Error) => void;
  answers.share_create = () => new Promise((_, reject) => (fail = reject));
  await open();
  await click('Create link');
  await click('Create public link…');
  await act(async () => fail(new Error('Your team’s service is offline.')));
  expect(popover().querySelector('h3')!.textContent).toBe('Create a public link?');
  expect(popover().querySelector('[role="alert"]')).toBeNull();
  await click('Cancel');
  expect(popover().querySelector('[role="alert"]')!.textContent).toBe(
    'Your team’s service is offline.',
  );
});

it('says why the item cannot be read, and not that it is still being checked', async () => {
  const why = 'This is too large to share. The limit is 32 KB.';
  answers.share_preview = () => Promise.reject(new Error(why));
  providers = [PUBLIC];
  await open();
  await click('Create public link…');
  expect(popover().querySelector('.share-public-file')!.textContent).toBe('Lunch rota');
  expect(popover().querySelector('[role="alert"]')!.textContent).toBe(why);
  expect(button('Create public link')!.disabled).toBe(true);
});

it('says so when the service goes away during the review, until it is back', async () => {
  const shown: (string | null)[] = [];
  // Not in jsdom. The reason is below all the rest of Share, which can be long.
  Element.prototype.scrollIntoView = function (this: Element) {
    shown.push(this.textContent);
  };
  let fail!: (why: Error) => void;
  answers.share_create = () => new Promise((_, reject) => (fail = reject));
  await open();
  await click('Create link');
  await click('Create public link…');
  await act(async () => fail(new Error('Your team’s service is offline.')));
  await offered([TEAM]);
  expect(popover().querySelector('h3')!.textContent).toBe('Share');
  const alerts = [...popover().querySelectorAll('[role="alert"]')].map((each) => each.textContent);
  expect(alerts).toEqual([
    'Your team’s service is offline.',
    'Public links aren’t available right now.',
  ]);
  expect(shown).toEqual(['Public links aren’t available right now.']);
  expect(document.activeElement).toBe(popover());
  await offered([TEAM, PUBLIC]);
  expect(names()).toEqual(['Create link', 'Create public link…']);
  expect(alert()).toBe('Your team’s service is offline.');
  expect(popover().querySelectorAll('[role="alert"]')).toHaveLength(1);

  // The review ends as well when an agent's link is there first, with nothing to say then or later.
  await click('Create public link…');
  await changed([live]);
  await offered([TEAM]);
  expect(popover().querySelector('.share-public-status')).not.toBeNull();
  expect(alert()).toBeUndefined();
});

it('keeps why an upload failed when the service goes away after it, and the focus where it is', async () => {
  answers.share_create = () => {
    throw new Error('Couldn’t confirm that the link was created.');
  };
  await open();
  await click('Create public link…');
  await click('Create public link');
  const composer = container.appendChild(document.createElement('input'));
  composer.focus();
  await offered([TEAM]);
  expect(popover().querySelector('h3')!.textContent).toBe('Share');
  expect(alert()).toBe('Couldn’t confirm that the link was created.');
  expect(document.activeElement).toBe(composer);
});

it('keeps the focus in Share when a failed upload is listed after its error', async () => {
  answers.share_create = () => {
    throw new Error('Couldn’t confirm that the link was created.');
  };
  await open();
  await click('Create public link…');
  await click('Create public link');
  expect(document.activeElement).toBe(button('Cancel'));
  await changed([snapshot({ state: 'pending_revoke' })]);
  expect(popover().querySelector('[role="alert"]')!.textContent).toBe(
    'Couldn’t confirm that the link was created.',
  );
  expect(document.activeElement).toBe(popover());
});

it('says which account a revoke waits for, in Share and in Settings, until it is back', async () => {
  const told =
    'Sign in with the account that created this link. The link may stay reachable until it’s revoked.';
  const stalled: ArtifactShare = {
    ...{ ...live, state: 'pending_revoke' },
    revokeError: 'Sign in with the account that created this link.',
  };
  rows = [live];
  answers.share_revoke = () => {
    rows = [stalled];
    return { share: stalled };
  };
  await open();
  await click('Revoke');
  const status = () => popover().querySelector('.share-public-status')!;
  expect(status().textContent).toBe(`Not revoked yet${told}`);
  expect(status().querySelector('.share-spinner')).toBeNull();
  expect(status().querySelector('.share-live-dot')!.getAttribute('data-tone')).toBe('review');
  const tooltip = () => container.querySelector('[aria-label="Share"]')!.getAttribute('title');
  expect(tooltip()).toBe('Public link — not revoked yet');

  // The account is back, and the computer tries again by itself.
  await changed([{ ...stalled, revokeError: undefined }]);
  expect(tooltip()).toBe('Public link — being revoked');
  expect(status().textContent).toBe(
    'Revoking link…The link may stay reachable until this finishes.',
  );
  await changed([]);
  expect(popover().querySelector('.share-public-status')).toBeNull();
  expect(names()).toContain('Create public link…');

  rows = [stalled];
  await act(async () => root.unmount());
  root = createRoot(container);
  resetArtifactSharesForTest();
  await render(<ActiveSharesSettings fail={vi.fn()} />);
  expect(container.querySelector('.share-pending-revoke-note')!.textContent).toBe(told);
  expect(button('Not revoked yet')!.disabled).toBe(true);
  expect(button('Revoking…')).toBeUndefined();
});

it('says on which linked computer the account to sign in with is', async () => {
  const capabilities = [SHARE_PREVIEW_CAPABILITY, PEER_ARTIFACT_SHARES_CAPABILITY];
  setHostsForTest({
    self: { id: 'here', name: 'here' },
    hosts: [
      {
        id: 'attic',
        name: 'attic-pc',
        state: 'connected',
        daemon: { host: 'attic', capabilities },
      },
    ],
    config: { defaultHost: '', hosts: [] },
  });
  const revokeError = 'Sign in with the account that created this link.';
  const there = { ...live, host: 'attic', state: 'pending_revoke' as const, revokeError };
  answers.share_list = (input) => ({ shares: input.host === 'attic' ? [there] : [] });
  await act(async () =>
    root.render(
      <DaemonCapabilities value={capabilities}>
        <ShareTrigger
          {...{ host: 'attic', threadId: 'thread-1', targetKind: 'brief', targetRef: 'brief-1' }}
          title="Lunch rota"
        />
        <ActiveSharesSettings fail={vi.fn()} />
      </DaemonCapabilities>,
    ),
  );
  await act(async () =>
    container.querySelector<HTMLButtonElement>('[aria-label="Share"]')!.click(),
  );
  const told = `On attic-pc: ${revokeError} The link may stay reachable until it’s revoked.`;
  expect(popover().querySelector('.share-public-status')!.textContent).toBe(
    `Not revoked yet${told}`,
  );
  expect(container.querySelector('.share-pending-revoke-note')!.textContent).toBe(told);
});

it('says why there is no link when the upload fails partway, and does not ask again by itself', async () => {
  const why = 'Couldn’t confirm that the link was created. You can try again once it’s revoked.';
  answers.share_create = () => {
    // The daemon takes back what it cannot vouch for, and lists it meanwhile.
    rows = [snapshot({ state: 'pending_revoke' })];
    mocks.listeners.get(SHARES_CHANGED_EVENT)!({ payload: { host: 'here' } });
    throw new Error(why);
  };
  await open();
  await click('Create public link…');
  await click('Create public link');
  expect(popover().querySelector('.share-public-status')!.textContent).toContain('Revoking link…');
  expect(popover().querySelector('[role="alert"]')!.textContent).toBe(why);
  expect(document.activeElement).toBe(popover());
  await changed([]);
  expect(popover().querySelector('h3')!.textContent).toBe('Share');
  expect(popover().querySelector('[role="alert"]')!.textContent).toBe(why);
  expect(names()).toEqual(['Create link', 'Create public link…']);
  await click('Create public link…');
  expect(popover().querySelector('[role="alert"]')).toBeNull();
});

it('leaves no word of a refusal behind once the user cancels', async () => {
  answers.share_create = () => {
    throw new Error('offline');
  };
  await open();
  await click('Create public link…');
  await click('Create public link');
  expect(popover().querySelector('[role="alert"]')!.textContent).toBe('offline');
  await click('Cancel');
  expect(popover().querySelector('[role="alert"]')).toBeNull();
});

it('does not take the second click of a double-click for a yes', async () => {
  await open();
  await click('Create public link…');
  button('Create public link')!.focus();
  await doubleClick('Create public link');
  expect(calls('share_create')).toEqual([]);
  expect(document.activeElement).toBe(button('Cancel'));
});

it('stops asking about public links when Share closes, though Settings stays open', async () => {
  await render(
    <>
      <ShareTrigger threadId="thread-1" targetKind="brief" targetRef="brief-1" title="Lunch rota" />
      <ActiveSharesSettings fail={vi.fn()} />
    </>,
  );
  const share = () =>
    act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Share"]')!.click());
  const providersChanged = async () => {
    mocks.workflow.mockClear();
    await act(async () =>
      mocks.listeners.get(SHARES_CHANGED_EVENT)!({ payload: { host: 'here', providerId: 'team' } }),
    );
    return calls('share_providers');
  };
  await share();
  expect(await providersChanged()).toContainEqual({ publicSnapshots: true });
  await share();
  expect(await providersChanged()).toEqual([{}]);
});

it('follows a snapshot from its checks to a link, and to none again', async () => {
  rows = [snapshot({})];
  await open();
  // Opening asks once: the daemon stops asking by itself after a while.
  expect(calls('share_refresh')).toEqual([{ id: 'public-1' }]);

  await changed([snapshot({ moderationState: 'under_review' })]);
  expect(popover().querySelector('.share-public-status')!.textContent).toBe(
    'Under reviewNo one can open the link until it’s approved.',
  );
  expect(names()).toEqual(['Revoke', 'Check status', 'Other ways to share']);

  await changed([live]);
  expect(popover().querySelector('.share-public-status')!.textContent).toContain(
    'Anyone with the link can view',
  );
  expect(popover().textContent).toContain('Only this version is shared, not later edits.');
  expect(popover().querySelector('input[type="checkbox"]')).toBeNull();
  expect(popover().querySelector('[aria-label="Open shared link"]')).not.toBeNull();
  await click('Copy link');
  expect(copyText).toHaveBeenCalledWith(live.url);

  // Whatever the reason, one sentence says it, and nothing hints at why.
  await changed([refused]);
  expect(popover().querySelector('.share-url-row')).toBeNull();
  expect(popover().querySelector('.share-public')!.textContent).toBe(
    'Public linkThis link is unavailable.Create new public link…',
  );
});

it('says a snapshot is unavailable also while the service takes no new ones', async () => {
  providers = [TEAM];
  rows = [refused];
  await open();
  expect(popover().querySelector('.share-public')!.textContent).toBe(
    'Public linkThis link is unavailable.',
  );
  // One published since and revoked by the user is no news.
  await act(async () => root.unmount());
  root = createRoot(container);
  resetArtifactSharesForTest();
  rows = [snapshot({ state: 'revoked', moderationState: undefined }), refused];
  await open();
  expect(popover().querySelector('.share-public')).toBeNull();
});

it('offers no public link from a computer that does not say where it is hosted', async () => {
  providers = [TEAM, { ...PUBLIC, publicPolicy: { publishEnabled: true } }];
  await open();
  expect(names()).toEqual(['Create link']);
});

it("shows the service's answer even when the links cannot be listed after it", async () => {
  rows = [snapshot({})];
  await open();
  expect(names()).toContain('Check status');
  answers.share_list = () => Promise.reject(new Error('busy'));
  answers.share_refresh = () => ({ share: live });
  await click('Check status');
  expect(popover().querySelector('.share-public-status')!.textContent).toContain(
    'Anyone with the link can view',
  );

  // An answer from before the user revoked does not bring the link back.
  let answer!: () => void;
  answers.share_refresh = () => new Promise((resolve) => (answer = () => resolve({ share: live })));
  await act(async () =>
    container.querySelector<HTMLButtonElement>('[aria-label="Share"]')!.click(),
  );
  await act(async () =>
    container.querySelector<HTMLButtonElement>('[aria-label="Share"]')!.click(),
  );
  answers.share_revoke = () => ({ share: { ...live, state: 'pending_revoke' } });
  await click('Revoke');
  await act(async () => answer());
  expect(popover().querySelector('.share-public-status')!.textContent).toContain('Revoking link…');
});

it('says a status is not confirmed only until it is, and offers to check it again', async () => {
  rows = [snapshot({})];
  answers.share_refresh = () => {
    throw new Error('offline');
  };
  await open();
  expect(popover().querySelector('.share-public-status')!.textContent).toBe(
    'Status unknownoffline',
  );
  // The daemon asked again by itself, and got an answer.
  await changed([live]);
  expect(popover().querySelector('.share-public-status')!.textContent).toContain(
    'Anyone with the link can view',
  );
  expect(names()).not.toContain('Check status');

  // Opened again while offline: a live link can be checked too, once it is in doubt.
  const trigger = container.querySelector<HTMLButtonElement>('[aria-label="Share"]')!;
  await act(async () => trigger.click());
  await act(async () => trigger.click());
  expect(popover().querySelector('.share-public-status')!.textContent).toContain('Status unknown');
  answers.share_refresh = () => ({ share: live });
  await click('Check status');
  expect(popover().querySelector('.share-public-status')!.textContent).toContain(
    'Anyone with the link can view',
  );
});

it('keeps saying that a live item changed since, which the service does not know', async () => {
  rows = [{ ...live, localChanged: true }];
  let answer!: () => void;
  answers.share_refresh = () => new Promise((resolve) => (answer = () => resolve({ share: live })));
  await open();
  await act(async () => answer());
  expect(popover().textContent).toContain('This has changed since you shared it.');
});

it('shows what the service says when the status is uncertain, and still revokes', async () => {
  rows = [snapshot({ moderationState: 'under_review' })];
  answers.share_refresh = () => {
    throw new Error('Couldn’t check this link. It may be live.');
  };
  await open();
  // Neither "Under review" nor "isn't public" is known any more.
  expect(popover().querySelector('.share-public-status')!.textContent).toBe(
    'Status unknownCouldn’t check this link. It may be live.',
  );
  // The service has not confirmed, so the link is not said to be gone.
  answers.share_revoke = () => {
    rows = [snapshot({ state: 'pending_revoke' })];
    return { share: rows[0] };
  };
  await click('Revoke');
  expect(popover().querySelector('.share-public-status')!.textContent).toBe(
    'Revoking link…The link may stay reachable until this finishes.',
  );
  await changed([]);
  expect(names()).toEqual(['Create link', 'Create public link…']);
});

it('manages a public link apart from another link to the same item', async () => {
  const team = snapshot({
    ...{ id: 'team-1', provider: TEAM.id, providerLabel: TEAM.label, state: 'active' },
    ...{ moderationState: undefined, url: 'https://team.example/1', audienceKind: 'org' },
  });
  rows = [live, team];
  await open();
  const urls = [...popover().querySelectorAll<HTMLInputElement>('.share-url-input')];
  expect(urls.map((input) => input.value)).toEqual([team.url, live.url]);
  await act(async () =>
    popover().querySelector<HTMLButtonElement>('.share-public .share-revoke-button')!.click(),
  );
  expect(calls('share_revoke')).toEqual([{ id: live.id }]);
});

it.each([
  { gone: 'private', says: null },
  { gone: 'public', says: 'Public linkPublic link revoked.' },
])('says in the public part that a link was revoked only if it was $gone', async (each) => {
  // No public service is on, and a second private link stays.
  providers = [TEAM];
  const team = snapshot({
    ...{ id: 'team-1', provider: TEAM.id, state: 'active', moderationState: undefined },
    url: 'https://team.example/1',
  });
  const first = each.gone === 'public' ? live : { ...team, id: 'gist-1', provider: 'gist' };
  rows = [first, team];
  answers.share_revoke = () => {
    rows = [team];
    return { share: { ...first, state: 'revoked', moderationState: undefined } };
  };
  await open();
  const part = each.gone === 'public' ? '.share-public ' : '';
  await act(async () =>
    popover().querySelector<HTMLButtonElement>(`${part}.share-revoke-button`)!.click(),
  );
  expect(calls('share_revoke')).toEqual([{ id: first.id }]);
  expect(popover().querySelector('.share-public')?.textContent ?? null).toBe(each.says);
});

it('lets Settings revoke a snapshot that is still being checked, with nothing to copy', async () => {
  rows = [snapshot({})];
  await render(<ActiveSharesSettings fail={vi.fn()} />);
  const row = container.querySelector('[data-share-state="submitted_pending"]')!;
  expect(row.textContent).toContain('Running safety checks…');
  expect([...row.querySelectorAll('button')].map((each) => each.textContent)).toEqual(['Revoke']);
  await click('Revoke');
  expect(calls('share_revoke')).toEqual([{ id: 'public-1' }]);
  // Settings, whose search also reads this page, never asks the public service.
  expect(calls('share_providers')).toEqual([{}]);
});

/** Presses Return as a browser does: a keydown nothing stops clicks the focused button. */
const pressReturn = (repeat = false) =>
  act(async () => {
    const target = document.activeElement as HTMLElement;
    const init = { key: 'Enter', repeat, bubbles: true, cancelable: true };
    if (target.dispatchEvent(new KeyboardEvent('keydown', init))) target.click();
  });

/** Presses the mouse on a button and lets go elsewhere: a press nothing stops takes the focus. */
const pressAndMoveOff = (name: string) =>
  act(async () => {
    const init = { bubbles: true, cancelable: true };
    if (button(name)!.dispatchEvent(new MouseEvent('mousedown', init))) button(name)!.focus();
  });

it('never publishes on Return, from opening Share to after a refusal', async () => {
  await open();
  // Return on Create public link… opens the confirmation. Still held, it cancels it.
  button('Create public link…')!.focus();
  await pressReturn();
  expect(popover().querySelector('h3')!.textContent).toBe('Create a public link?');
  expect(button('Create public link')!.disabled).toBe(false);
  await pressReturn(true);
  expect(popover().querySelector('h3')!.textContent).toBe('Share');

  await click('Create public link…');
  await pressAndMoveOff('Create public link');
  await pressReturn();
  expect(popover().querySelector('h3')!.textContent).toBe('Share');
  expect(calls('share_create')).toEqual([]);

  // One explicit publish, refused: Return does not try it again.
  answers.share_create = () => {
    throw new Error(
      'Something changed since you reviewed this. Check it again before creating the link.',
    );
  };
  await click('Create public link…');
  button('Create public link')!.focus();
  await click('Create public link');
  expect(calls('share_create')).toHaveLength(1);
  await pressReturn();
  expect(popover().querySelector('h3')!.textContent).toBe('Share');
  expect(calls('share_create')).toHaveLength(1);
});

const DIGEST = 'd'.repeat(64);
/** An agent's request to share, as the daemon writes it. */
const request = (id: string, more: object): Item => ({
  ...{ id, threadId: 'thread-1', kind: 'approval', state: 'pending' },
  text: `share_artifact\n${JSON.stringify({
    ...{ op: 'publish', targetKind: 'file', targetRef: 'notes/rota.md', title: 'Lunch rota' },
    ...{ sizeBytes: 2154, contentType: 'text/markdown', liveSync: false },
    // Every share carries a digest. Only a public snapshot is to be answered with it.
    ...{ audienceKind: 'anyone_with_link', confirmationDigest: DIGEST },
    ...more,
  })}`,
  request: { id: `request-${id}`, question: false, reason: 'share' },
});
const publicRequest = request('public', {
  ...{ provider: PUBLIC.id, providerLabel: PUBLIC.label, filename: 'rota.md' },
  ...{ defaultDecline: true, confirmActionLabel: 'Create public link' },
  publicViewOrigin: 'https://view.acme.example',
});
const gistRequest = request('gist', { provider: 'github-gist', providerLabel: 'GitHub · Gist' });

/** `isSplit` shows them in one of two panes, where a control the user moved to keeps the focus. */
async function ask(items: Item[], isSplit = false) {
  const sent: Action[] = [];
  const dispatch = (action: Action) => (sent.push(action), new Promise(() => {}));
  await act(async () =>
    root.render(
      <Actions.Provider value={{ act: dispatch, answer: vi.fn(), explain: vi.fn() }}>
        <div className="thread-panes" data-split={isSplit || undefined}>
          <div className="thread-pane">
            <ApprovalPanel threadId="thread-1" items={items} fail={vi.fn()} forThread />
          </div>
        </div>
      </Actions.Provider>,
    ),
  );
  return sent;
}
const choices = () =>
  [...container.querySelectorAll('.approval-actions button')].map((each) => each.textContent);

it("starts an agent's public link on Decline, so Return never publishes", async () => {
  const sent = await ask([publicRequest]);
  expect(choices()).toEqual(['Decline', 'Create public link']);
  expect(document.activeElement).toBe(button('Decline'));
  const card = container.querySelector('.approval-card')!.textContent;
  for (const said of ['Lunch rota', 'Markdown · 2.1 KB', 'view.acme.example'])
    expect(card).toContain(said);
  await pressAndMoveOff('Create public link');
  // A held Return is still answering the request before this one.
  await pressReturn(true);
  expect(sent).toEqual([]);
  await pressReturn();
  expect(sent).toEqual([
    { action: 'approve', id: 'thread-1', request: 'request-public', allow: false, answers: {} },
  ]);
});

it('sends the digest of what was shown only from Create public link', async () => {
  const sent = await ask([publicRequest]);
  await click('Create public link');
  expect(sent).toEqual([
    {
      ...{ action: 'approve', id: 'thread-1', request: 'request-public', allow: true },
      answers: { confirmationDigest: DIGEST },
    },
  ]);
});

it.each([false, true])(
  'publishes one request at a time, however the button is held or clicked (split: %s)',
  async (isSplit) => {
    const next = { ...publicRequest, id: 'next', request: { ...publicRequest.request!, id: 'n' } };
    const sent = await ask([publicRequest, next, { ...next, id: 'last' }], isSplit);
    button('Create public link')!.focus();
    await pressReturn();
    await pressReturn(true);
    expect(document.activeElement).toBe(button('Decline'));
    for (const name of ['Create public link', 'Decline']) {
      // A browser focuses the button on the press, before the click.
      button(name)!.focus();
      await doubleClick(name);
      expect(document.activeElement).toBe(button('Decline'));
    }
    expect(sent).toEqual([expect.objectContaining({ request: 'request-public', allow: true })]);
  },
);

it('lets no double-click on Create public link allow what the next request asks', async () => {
  const shell: Item = {
    ...{ id: 'shell', threadId: 'thread-1', kind: 'approval', state: 'pending' },
    text: `bash\n${JSON.stringify({ command: 'npm test' })}`,
    request: { id: 'request-shell', question: false, reason: 'shell' },
  };
  const sent = await ask([publicRequest, shell]);
  await click('Create public link');
  // In the same place on the next card.
  const always = 'Always allow commands in this thread';
  const press = (detail: number) =>
    act(async () =>
      button(always)!.dispatchEvent(new MouseEvent('click', { bubbles: true, detail })),
    );
  await press(2);
  expect(sent).toHaveLength(1);
  await press(1);
  expect(sent[1]).toMatchObject({ request: 'request-shell', allow: true, for_thread: true });
});

it('takes no double-click on an ordinary request for a yes to a public link', async () => {
  const sent = await ask([gistRequest, publicRequest]);
  await click('Allow once');
  await doubleClick('Create public link');
  expect(sent).toEqual([expect.objectContaining({ request: 'request-gist' })]);
  expect(document.activeElement).toBe(button('Decline'));
  await click('Create public link');
  expect(container.querySelector('.approval-panel')!.textContent).toContain('Public link allowed');
});

it('keeps other share approvals as they were: Return allows once, with no digest', async () => {
  const sent = await ask([gistRequest, publicRequest]);
  expect(choices()).toEqual(['Allow once', 'Decline']);
  expect(document.activeElement).toBe(button('Allow once'));
  await pressReturn();
  expect(sent).toEqual([
    { action: 'approve', id: 'thread-1', request: 'request-gist', allow: true, answers: {} },
  ]);
  // The next request is a public one: the focus does not carry an "allow" over to it.
  expect(document.activeElement).toBe(button('Decline'));
  await pressReturn();
  expect(sent[1]).toMatchObject({ request: 'request-public', allow: false });
});
