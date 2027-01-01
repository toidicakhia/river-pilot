import { invoke } from '@tauri-apps/api/core';
import { flushDrafts } from './composerDrafts';
import { sendsSettled } from './outbox';
import { saveBeforeExit } from './quit';
import { report } from './report';
import { reloadNow } from './reload';
import { listenHere } from './windowEvents';
import { deferredLeft } from './windowStorage';

/**
 * How long a window that closes, or the quit, waits for what was sent from this
 * window, or attached in it, to be on disk. A message to a thread its host has
 * not made yet waits for that host, which may be away: past this the window
 * comes back, or the user says whether to quit.
 */
const SETTLE_MS = 5_000;

/** Whether what was sent and attached here is on disk within `SETTLE_MS`. */
const settles = (settled: () => Promise<void>) =>
  Promise.race([
    settled().then(() => true),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), SETTLE_MS)),
  ]);

/**
 * Answers the host as this window closes while others stay, and as another
 * window quits the app or deletes local history. A closing window has left the screen already; it ends
 * once what was sent from it is in the outbox and what was typed is on disk,
 * and comes back if that cannot be saved or takes too long. Registered apart from React, so it
 * still answers after a render failure.
 */
export function listenForClose(
  flush: () => Promise<void> = flushDrafts,
  settled: () => Promise<void> = sendsSettled,
  reload: () => void = reloadNow,
) {
  return Promise.all([
    listenHere('river-pilot-close-window', () => {
      void invoke('window_close_heard').catch(() => {});
      void settles(settled)
        .then(async (all) => {
          await saveBeforeExit(flush);
          if (!all)
            throw new Error(
              'This window is still sending a message or attaching a file. Close it again once that is done.',
            );
        })
        .then(
          () => true,
          (error: unknown) => {
            void report(error);
            return false;
          },
        )
        .then((saved) => invoke('window_closed', { saved }))
        .catch((error: unknown) => void report(error));
    }),
    listenHere<number>('river-pilot-save-window', ({ payload: ask }) => {
      void invoke('window_save_heard', { ask }).catch(() => {});
      void settles(settled)
        .then(async (all) => {
          await saveBeforeExit(flush);
          return { unsettled: !all };
        })
        .catch((error: unknown) => {
          void report(error);
          return { error: String(error) };
        })
        .then((answer) => invoke('window_saved', { ask, ...answer }))
        .catch((error: unknown) => void report(error));
    }),
    // Asked last, as it ends: the edits another window takes on.
    listenHere<number>('river-pilot-leave-edits', ({ payload: ask }) => {
      void invoke('window_saved', { ask, left: deferredLeft() }).catch(
        (error: unknown) => void report(error),
      );
    }),
    // What it shows and holds is of the history deleted, so none of it is saved.
    listenHere('river-pilot-history-cleared', () => reload()),
  ]);
}
