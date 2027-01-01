// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const listen = vi.hoisted(() => vi.fn());
vi.mock('@tauri-apps/api/event', () => ({ listen }));

import type { NavigationDirection } from '../src/navigation';
import { clearDebugErrors, debugErrors } from '../src/report';
import { attachSwipeEvents, SWIPE_EVENT } from '../src/swipeNavigation';

describe('swipe events from the host', () => {
  beforeEach(() => {
    window.__RIVER_PILOT_WINDOW__ = { label: 'window-2', state: {} };
  });
  afterEach(() => {
    delete window.__RIVER_PILOT_WINDOW__;
    listen.mockReset();
    clearDebugErrors();
  });

  function attach() {
    const went: NavigationDirection[] = [];
    const stop = attachSwipeEvents((direction) => {
      went.push(direction);
      return true;
    });
    return { went, stop };
  }

  /** What the host's word for a swipe calls, once the window listens. */
  async function host() {
    await vi.waitFor(() => expect(listen).toHaveBeenCalledOnce());
    const tell = listen.mock.calls[0][1] as (event: { payload: boolean }) => void;
    return (back: boolean) => tell({ payload: back });
  }

  it('goes one step for each of its own window’s, back or forward, until it is stopped', async () => {
    const unlisten = vi.fn();
    listen.mockResolvedValue(unlisten);
    const { went, stop } = attach();
    const tell = await host();
    expect(listen).toHaveBeenCalledWith(SWIPE_EVENT, expect.any(Function), { target: 'window-2' });
    for (const back of [true, true, false]) tell(back);
    expect(went).toEqual(['back', 'back', 'forward']);
    stop();
    tell(true);
    expect(went).toHaveLength(3);
    await vi.waitFor(() => expect(unlisten).toHaveBeenCalledOnce());
  });

  it('goes nowhere when it is stopped before it listens', async () => {
    let registered!: (unlisten: () => void) => void;
    listen.mockReturnValue(new Promise((resolve) => (registered = resolve)));
    const { went, stop } = attach();
    stop();
    const tell = await host();
    tell(true);
    expect(went).toEqual([]);
    const unlisten = vi.fn();
    registered(unlisten);
    await vi.waitFor(() => expect(unlisten).toHaveBeenCalledOnce());
  });

  it('reports a listener the host refuses, and stops without one', async () => {
    listen.mockRejectedValue(new Error('no listener'));
    const { stop } = attach();
    await vi.waitFor(() => expect(debugErrors()).toHaveLength(1));
    stop();
  });
});
