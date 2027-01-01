// @vitest-environment jsdom
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { invoke } from '@tauri-apps/api/core';
import {
  DRAFT_SAVE_MS,
  adoptDraft,
  clearSent,
  composerDraft,
  discardDraft,
  draftPresenceFor,
  flushDrafts,
  hasComposerDraft,
  loadDrafts,
  handleLegacyFailedSend,
  legacyFailedSends,
  orphanDrafts,
  rememberScroll,
  sendRev,
  sentRev,
  setComposeHosts,
  subscribeComposerDraft,
  updateComposerDraft,
  type StoredDraft,
} from '../src/composerDrafts';
import { saveBeforeExit } from '../src/quit';
import { installReviewedUpdate, type UpdateStatus } from '../src/updateInstall';

vi.mock('@tauri-apps/api/core', () => ({ invoke: vi.fn() }));

/** The compose store as the Rust side keeps it: newest revision wins. */
function store() {
  const disk = new Map<string, StoredDraft>();
  const writes: StoredDraft[] = [];
  const release: (() => void)[] = [];
  let hold = false;
  let broken = false;
  vi.mocked(invoke).mockImplementation(async (command, args) => {
    expect(command).toBe('compose_save_draft');
    const { draft } = args as { draft: StoredDraft };
    if (hold) await new Promise<void>((resolve) => release.push(resolve));
    if (broken) throw new Error('disk full');
    writes.push(draft);
    const saved = disk.get(draft.threadId);
    if (saved && saved.rev > draft.rev) return false;
    disk.set(draft.threadId, draft);
    return true;
  });
  return {
    disk,
    writes,
    hold: () => (hold = true),
    breakDisk: (value: boolean) => (broken = value),
    releaseAll: () => {
      hold = false;
      release.splice(0).forEach((resolve) => resolve());
    },
  };
}

const type = (id: string, text: string) =>
  updateComposerDraft(id, (current) => ({ ...current, text }));
const thread = (draft = '') => ({ id: crypto.randomUUID(), draft });

beforeEach(() => {
  vi.useRealTimers();
  vi.mocked(invoke).mockReset();
});

describe('composer drafts', () => {
  it('writes typing to the local store after a short pause, never to the host', async () => {
    vi.useFakeTimers();
    const disk = store();
    const t = thread();
    composerDraft(t);
    type(t.id, 'h');
    type(t.id, 'hello');
    await vi.advanceTimersByTimeAsync(DRAFT_SAVE_MS - 1);
    expect(disk.writes).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(disk.disk.get(t.id)?.text).toBe('hello');
    expect(disk.writes).toHaveLength(1);
  });

  it('installs an update at once while the host never answers, with the draft on local disk', async () => {
    const disk = store();
    const t = thread();
    composerDraft(t);
    type(t.id, 'typed just before Restart');
    const hostNeverAnswers = vi.fn(() => new Promise<void>(() => {}));
    rememberScroll(t.id, hostNeverAnswers, 120);
    const ready: UpdateStatus = {
      currentBuildId: '260929-deadbeef',
      development: false,
      available: { buildId: '260929-abcdef01', notes: null },
      phase: 'ready',
      received: 100,
      total: 100,
      error: null,
    };
    const install = vi.fn(async () => {});
    const started = performance.now();
    await installReviewedUpdate(ready, { flush: () => saveBeforeExit(flushDrafts), install });
    expect(performance.now() - started).toBeLessThan(1_000);
    expect(hostNeverAnswers).toHaveBeenCalledOnce();
    expect(install).toHaveBeenCalledWith('260929-abcdef01', 'release');
    expect(disk.disk.get(t.id)?.text).toBe('typed just before Restart');
  });

  it('shows what another window typed, unless this one typed later', async () => {
    const disk = store();
    const t = thread();
    const told = vi.fn();
    subscribeComposerDraft(t.id, told);
    expect(hasComposerDraft(t)).toBe(false);
    adoptDraft({ threadId: t.id, text: 'from the other window', attachments: [], rev: sendRev() });
    expect(told).toHaveBeenCalledOnce();
    expect(hasComposerDraft(t)).toBe(true);
    expect(composerDraft(t).text).toBe('from the other window');

    const before = sendRev();
    type(t.id, 'typed here since');
    adoptDraft({ threadId: t.id, text: 'late', attachments: [], rev: before });
    expect(composerDraft(t).text).toBe('typed here since');

    // Sent from the other window: nothing typed here is written over that.
    adoptDraft({ threadId: t.id, text: '', attachments: [], rev: sendRev() });
    expect(composerDraft(t).text).toBe('');
    await flushDrafts(t.id);
    expect(disk.writes).toEqual([]);
  });

  it('keeps in every window and on disk what was typed after the text a send took', async () => {
    const disk = store();
    const t = thread();
    composerDraft(t);
    type(t.id, 'to send');
    const sent = composerDraft(t);
    const rev = sentRev(t.id);
    await flushDrafts(t.id);
    // An earlier save of the text sent, landing late, does not bring it back.
    expect(disk.disk.get(t.id)!.rev).toBeLessThan(rev);

    // Another window types while the send waits for its host, saves, and closes.
    const later = { threadId: t.id, text: 'typed there', attachments: [], rev: sendRev() + 1 };
    expect(later.rev).toBeGreaterThan(rev);
    adoptDraft(later);
    clearSent(t.id, sent, rev);
    expect(composerDraft(t).text).toBe('typed there');

    // In the window that typed it, the send arrives as an older, empty draft.
    const there = thread();
    composerDraft(there);
    adoptDraft({ threadId: there.id, text: 'to send', attachments: [], rev: 5 });
    type(there.id, 'typed there');
    adoptDraft({ threadId: there.id, text: '', attachments: [], rev: 6 });
    expect(composerDraft(there).text).toBe('typed there');
    await flushDrafts(there.id);
    expect(disk.disk.get(there.id)).toMatchObject({ text: 'typed there' });

    // One that shows just the text sent is emptied.
    const same = thread();
    composerDraft(same);
    adoptDraft({ threadId: same.id, text: 'to send', attachments: [], rev: 5 });
    expect(sentRev(same.id)).toBe(6);
    adoptDraft({ threadId: same.id, text: '', attachments: [], rev: 6 });
    expect(composerDraft(same).text).toBe('');
  });

  it('starts from the newest of what it read and what another window told it', async () => {
    const disk = store();
    for (const [told, read] of [
      [1, 2],
      [2, 1],
      [2, 2],
    ]) {
      const t = thread();
      const kept = (rev: number) => ({
        threadId: t.id,
        text: `revision ${rev}`,
        attachments: [],
        rev,
      });
      // Told of an edit while the store was still being read.
      adoptDraft(kept(told!));
      loadDrafts([kept(read!)]);
      expect(composerDraft(t).text).toBe('revision 2');
      // The same edit, told again or late, changes nothing.
      adoptDraft(kept(2));
      adoptDraft(kept(1));
      expect(composerDraft(t).text).toBe('revision 2');
      type(t.id, 'revision 2, and on');
      await flushDrafts(t.id);
      expect(disk.disk.get(t.id)?.text).toBe('revision 2, and on');
    }
  });

  it('prefers the local draft over the one an older build saved on the host', () => {
    const t = thread('host copy');
    loadDrafts([{ threadId: t.id, text: 'typed here', attachments: [], rev: 5 }]);
    expect(composerDraft(t).text).toBe('typed here');
    const legacy = thread('host copy');
    expect(composerDraft(legacy).text).toBe('host copy');
  });

  it('keeps an emptied composer empty across a restart, even with an old host draft', () => {
    const t = thread('sent long ago');
    loadDrafts([{ threadId: t.id, text: '', attachments: [], rev: 9 }]);
    expect(composerDraft(t).text).toBe('');
    expect(hasComposerDraft(t)).toBe(false);
  });

  it('lands out-of-order saves on the newest text', async () => {
    const disk = store();
    const t = thread();
    composerDraft(t);
    type(t.id, 'first');
    disk.hold();
    const leaving = flushDrafts(t.id);
    type(t.id, 'first and more');
    const again = flushDrafts(t.id);
    disk.releaseAll();
    await Promise.all([leaving, again]);
    expect(disk.disk.get(t.id)?.text).toBe('first and more');
    expect(composerDraft(t).text).toBe('first and more');
  });

  it('keeps attachments with the draft until a durable send clears them', async () => {
    const disk = store();
    const t = thread();
    const file = { path: '/attachments/a.txt', name: 'a.txt', mediaType: 'text/plain' };
    composerDraft(t);
    updateComposerDraft(t.id, () => ({ text: 'look', attachments: [file] }));
    await flushDrafts();
    expect(disk.disk.get(t.id)?.attachments).toEqual([file]);
    const sent = composerDraft(t);
    const rev = sendRev();
    expect(rev).toBeGreaterThan(disk.disk.get(t.id)!.rev);
    clearSent(t.id, sent, rev);
    expect(composerDraft(t)).toEqual({ text: '', attachments: [] });
  });

  it('saves pictures linked by name for an older build, and reads them back unlinked', async () => {
    const disk = store();
    const t = thread();
    const path = `/h/attachments/${'a'.repeat(64)}.png`;
    const picture = { path, name: 'Image 1', mediaType: 'image/png' };
    composerDraft(t);
    updateComposerDraft(t.id, () => ({ text: 'Why is Image 1 cut off?', attachments: [picture] }));
    await flushDrafts();
    const saved = disk.disk.get(t.id)!;
    expect(saved.text).toBe(`Why is Image 1 cut off?\n\n[Image 1](<${path}>)`);
    // In memory the composer still holds no link.
    expect(composerDraft(t).text).toBe('Why is Image 1 cut off?');
    const reopened = { ...saved, threadId: crypto.randomUUID() };
    loadDrafts([reopened]);
    expect(composerDraft({ id: reopened.threadId, draft: '' })).toEqual({
      text: 'Why is Image 1 cut off?',
      attachments: [picture],
    });
  });

  it('keeps text typed while the send was being saved', async () => {
    const disk = store();
    const t = thread();
    composerDraft(t);
    type(t.id, 'sent');
    const sent = composerDraft(t);
    const rev = sendRev();
    type(t.id, 'sent and the next thought');
    clearSent(t.id, sent, rev);
    expect(composerDraft(t).text).toBe('sent and the next thought');
    await flushDrafts();
    expect(disk.disk.get(t.id)?.text).toBe('sent and the next thought');
  });

  it('drops an unwritten edit older than the send once the send is durable', async () => {
    const disk = store();
    const t = thread();
    composerDraft(t);
    type(t.id, 'sent within the pause');
    clearSent(t.id, composerDraft(t), sendRev());
    await flushDrafts();
    expect(disk.writes).toEqual([]);
  });

  it('retries the current text after a failed write and reports the failure', async () => {
    const disk = store();
    const t = thread();
    composerDraft(t);
    type(t.id, 'one');
    disk.breakDisk(true);
    await expect(flushDrafts()).rejects.toThrow('disk full');
    type(t.id, 'one two');
    disk.breakDisk(false);
    await flushDrafts();
    expect(disk.disk.get(t.id)?.text).toBe('one two');
  });
});

describe('drafts whose thread disappeared', () => {
  it('offers drafts with content on linked hosts and from before hosts, once the hosts are known', () => {
    const [gone, other, unknown, legacy, empty, live] = Array.from({ length: 6 }, () =>
      crypto.randomUUID(),
    );
    const [linked, unlinked] = [crypto.randomUUID(), crypto.randomUUID()];
    loadDrafts([
      { threadId: gone, text: 'rescue me', attachments: [], rev: 1, host: linked },
      { threadId: other, text: 'out of sight', attachments: [], rev: 1, host: unlinked },
      { threadId: unknown, text: 'host not known when saved', attachments: [], rev: 1, host: '' },
      { threadId: legacy, text: 'saved by an older build', attachments: [], rev: 1, host: 'vm' },
      { threadId: empty, text: '  ', attachments: [], rev: 1, host: linked },
      { threadId: live, text: 'still here', attachments: [], rev: 1, host: linked },
    ]);
    const threads = new Set([live]);
    expect(orphanDrafts(threads).map((draft) => draft.threadId)).not.toContain(gone);
    setComposeHosts([linked]);
    const offered = orphanDrafts(threads).map((draft) => draft.threadId);
    expect(offered).toContain(gone);
    expect(offered).not.toContain(other);
    expect(offered).toContain(unknown);
    expect(offered).toContain(legacy);
    expect(offered).not.toContain(empty);
    expect(offered).not.toContain(live);
  });

  it('keeps a dismissed draft until the store has deleted it, and keeps a newer edit', async () => {
    const id = crypto.randomUUID();
    setComposeHosts(['vm']);
    loadDrafts([{ threadId: id, text: 'dismiss me', attachments: [], rev: 1, host: 'vm' }]);
    let newer = true;
    let deleted: (() => void) | undefined;
    vi.mocked(invoke).mockImplementation(async (command, args) => {
      expect(command).toBe('compose_discard_draft');
      expect(args).toEqual({ threadId: id, rev: 1 });
      if (newer) return false;
      await new Promise<void>((resolve) => (deleted = resolve));
      return true;
    });
    expect(await discardDraft(id, 1)).toBe(false);
    expect(orphanDrafts(new Set()).map((draft) => draft.threadId)).toContain(id);
    newer = false;
    const dismissing = discardDraft(id, 1);
    await vi.waitFor(() => expect(deleted).toBeDefined());
    expect(orphanDrafts(new Set()).map((draft) => draft.threadId)).toContain(id);
    deleted?.();
    expect(await dismissing).toBe(true);
    expect(orphanDrafts(new Set()).map((draft) => draft.threadId)).not.toContain(id);
  });
});

describe('failed sends from an older build', () => {
  it('are listed read-only until dismissed, and their web-storage records stay as they were', () => {
    const here = thread();
    const record = JSON.stringify([
      { item: { id: 'text', text: 'lost send' } },
      {
        item: {
          id: 'file',
          attachments: [{ path: '/a.png', name: 'a.png', mediaType: 'image/png' }],
        },
      },
    ]);
    localStorage.setItem(`river-pilot-failed-sends-${here.id}`, record);
    const listed = legacyFailedSends().filter((send) => send.threadId === here.id);
    expect(listed.map((send) => send.id)).toEqual(['text', 'file']);
    expect(listed[1].attachments.map((attachment) => attachment.name)).toEqual(['a.png']);
    handleLegacyFailedSend('text');
    expect(
      legacyFailedSends()
        .filter((send) => send.threadId === here.id)
        .map((send) => send.id),
    ).toEqual(['file']);
    expect(localStorage.getItem(`river-pilot-failed-sends-${here.id}`)).toBe(record);
  });
});

describe('drafts an older build saved on the host', () => {
  it('seed the composer once and are never written back', async () => {
    const disk = store();
    const old = thread('from an older build');
    expect(composerDraft(old).text).toBe('from an older build');
    type(old.id, '');
    await flushDrafts();
    expect(disk.writes.every((write) => write.threadId === old.id)).toBe(true);
    expect(composerDraft({ ...old, draft: 'from an older build' }).text).toBe('');
  });
});

describe('per-thread composer draft subscriptions', () => {
  it('notifies only the edited thread draft and presence listeners, and reuses empty orphan array', () => {
    const a = thread();
    const b = thread();
    composerDraft(a);
    composerDraft(b);

    const aDraftListener = vi.fn();
    const bDraftListener = vi.fn();
    const aPresenceListener = vi.fn();
    const bPresenceListener = vi.fn();

    const unsubADraft = subscribeComposerDraft(a.id, aDraftListener);
    const unsubBDraft = subscribeComposerDraft(b.id, bDraftListener);
    const unsubAPresence = draftPresenceFor(a.id).subscribe(aPresenceListener);
    const unsubBPresence = draftPresenceFor(b.id).subscribe(bPresenceListener);

    try {
      // Typing in thread A only notifies A's listeners, never B's.
      type(a.id, 'h');
      expect(aDraftListener).toHaveBeenCalledTimes(1);
      expect(bDraftListener).not.toHaveBeenCalled();
      expect(aPresenceListener).toHaveBeenCalledTimes(1);
      expect(bPresenceListener).not.toHaveBeenCalled();

      // Subsequent keystrokes notify A's draft listener but not A's presence listener (still non-empty).
      type(a.id, 'he');
      type(a.id, 'hel');
      expect(aDraftListener).toHaveBeenCalledTimes(3);
      expect(bDraftListener).not.toHaveBeenCalled();
      expect(aPresenceListener).toHaveBeenCalledTimes(1);
      expect(bPresenceListener).not.toHaveBeenCalled();

      // Clearing thread A toggles only A's presence back to false.
      type(a.id, '');
      expect(aPresenceListener).toHaveBeenCalledTimes(2);
      expect(bPresenceListener).not.toHaveBeenCalled();

      // Empty orphanDrafts returns a shared stable array reference.
      const allLive = new Set([...orphanDrafts(new Set()).map((d) => d.threadId), a.id, b.id]);
      const firstEmpty = orphanDrafts(allLive);
      const secondEmpty = orphanDrafts(allLive);
      expect(firstEmpty).toEqual([]);
      expect(secondEmpty).toBe(firstEmpty);
    } finally {
      unsubADraft();
      unsubBDraft();
      unsubAPresence();
      unsubBPresence();
    }
  });
});
