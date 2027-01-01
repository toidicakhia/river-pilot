// @vitest-environment jsdom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

const host = vi.hoisted(() => ({
  invoke: vi.fn<(command: string, args?: unknown) => Promise<void>>(() => Promise.resolve()),
  heard: new Map<string, (event: { payload: unknown }) => void>(),
  targets: new Map<string, unknown>(),
}));
vi.mock('@tauri-apps/api/core', () => ({ invoke: host.invoke }));
vi.mock('@tauri-apps/api/event', () => ({
  listen: (name: string, handler: (event: { payload: unknown }) => void, options?: unknown) => {
    host.heard.set(name, handler);
    host.targets.set(name, options);
    return Promise.resolve(() => {});
  },
}));
vi.mock('../src/report', () => ({ report: vi.fn() }));

import { deferredKey } from '../src/state';
import { listenForClose } from '../src/windowClose';

beforeEach(() => {
  host.invoke.mockClear();
  window.__RIVER_PILOT_WINDOW__ = { label: 'window-2', state: {} };
});
afterEach(() => {
  delete window.__RIVER_PILOT_WINDOW__;
});

const answers = () => host.invoke.mock.calls.filter(([command]) => !command.endsWith('_heard'));

it('ends only once what was sent and typed in it is saved', async () => {
  const order: string[] = [];
  let sent!: () => void;
  const sending = new Promise<void>((resolve) => (sent = resolve));
  await listenForClose(
    () => Promise.resolve(void order.push('drafts')),
    () => sending.then(() => void order.push('sends')),
  );
  host.heard.get('river-pilot-close-window')!({ payload: null });
  expect(host.invoke).toHaveBeenCalledWith('window_close_heard');
  await Promise.resolve();
  expect(answers()).toEqual([]);
  sent();
  await vi.waitFor(() => expect(answers()).toEqual([['window_closed', { saved: true }]]));
  expect(order).toEqual(['sends', 'drafts']);
});

it('comes back when what was typed cannot be saved', async () => {
  await listenForClose(
    () => Promise.reject(new Error('disk full')),
    () => Promise.resolve(),
  );
  host.heard.get('river-pilot-close-window')!({ payload: null });
  await vi.waitFor(() => expect(answers()).toEqual([['window_closed', { saved: false }]]));
});

it('comes back, its drafts saved, when something sent has not settled in time', async () => {
  vi.useFakeTimers();
  try {
    const flush = vi.fn(() => Promise.resolve());
    await listenForClose(flush, () => new Promise(() => {}));
    host.heard.get('river-pilot-close-window')!({ payload: null });
    await vi.advanceTimersByTimeAsync(5_000);
    expect(answers()).toEqual([['window_closed', { saved: false }]]);
    expect(flush).toHaveBeenCalledOnce();
  } finally {
    vi.useRealTimers();
  }
});

it('answers the quit of another window with what went wrong', async () => {
  await listenForClose(
    () => Promise.reject(new Error('disk full')),
    () => Promise.resolve(),
  );
  host.heard.get('river-pilot-save-window')!({ payload: 7 });
  await vi.waitFor(() =>
    expect(answers()).toEqual([['window_saved', { ask: 7, error: 'Error: disk full' }]]),
  );
});

it('leaves the edits its host has not answered to another window', async () => {
  const left = '[{"id":"edit"}]';
  sessionStorage.setItem('river-pilot-window', JSON.stringify({ [deferredKey('hub')]: left }));
  vi.resetModules();
  const { listenForClose } = await import('../src/windowClose');
  await listenForClose(
    () => Promise.resolve(),
    () => Promise.resolve(),
  );
  host.heard.get('river-pilot-leave-edits')!({ payload: 4 });
  expect(answers()).toEqual([['window_saved', { ask: 4, left }]]);
  sessionStorage.clear();
});

it('saves for a quit once what was sent has settled, and not before saying it heard', async () => {
  const order: string[] = [];
  await listenForClose(
    () => Promise.resolve(void order.push('drafts')),
    () => Promise.resolve(void order.push('sends')),
  );
  host.heard.get('river-pilot-save-window')!({ payload: 9 });
  expect(host.invoke).toHaveBeenCalledWith('window_save_heard', { ask: 9 });
  await vi.waitFor(() =>
    expect(answers()).toEqual([['window_saved', { ask: 9, unsettled: false }]]),
  );
  expect(order).toEqual(['sends', 'drafts']);
});

it('says so, its drafts saved, when something sent has not settled in time', async () => {
  vi.useFakeTimers();
  try {
    const flush = vi.fn(() => Promise.resolve());
    await listenForClose(flush, () => new Promise(() => {}));
    host.heard.get('river-pilot-save-window')!({ payload: 3 });
    await vi.advanceTimersByTimeAsync(4_999);
    expect(answers()).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(answers()).toEqual([['window_saved', { ask: 3, unsettled: true }]]);
    expect(flush).toHaveBeenCalledOnce();
  } finally {
    vi.useRealTimers();
  }
});

it('hears only what the host sends this window', async () => {
  await listenForClose(
    () => Promise.resolve(),
    () => Promise.resolve(),
  );
  expect(host.targets.get('river-pilot-close-window')).toEqual({ target: 'window-2' });
});
