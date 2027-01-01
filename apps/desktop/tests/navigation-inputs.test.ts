// @vitest-environment jsdom
import { invoke } from '@tauri-apps/api/core';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { runAction } from '../src/keys';
import type { NavigationDirection } from '../src/navigation';
import { attachNavigationInputs, keyboardNavigationDirection } from '../src/navigationInputs';
import { defaultConfig } from '../src/types';

vi.mock('@tauri-apps/api/core', () => ({ invoke: vi.fn(async () => undefined) }));

let go: ReturnType<typeof vi.fn<(direction: NavigationDirection) => boolean>>;
let detach: () => void;

beforeEach(() => {
  go = vi.fn<(direction: NavigationDirection) => boolean>(() => true);
  detach = attachNavigationInputs(window, go, defaultConfig);
});

afterEach(() => {
  detach();
  document.body.replaceChildren();
  vi.restoreAllMocks();
});

function key(options: KeyboardEventInit, target: EventTarget = document.body) {
  const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, ...options });
  target.dispatchEvent(event);
  return event;
}

describe('navigation input mapping', () => {
  it.each([
    ['[', { metaKey: true }, 'back'],
    [']', { metaKey: true }, 'forward'],
    ['[', { ctrlKey: true }, 'back'],
    [']', { ctrlKey: true }, 'forward'],
    ['BrowserBack', {}, 'back'],
    ['BrowserForward', {}, 'forward'],
  ] as const)('maps %s with %j', (value, modifier, direction) => {
    expect(
      keyboardNavigationDirection(
        new KeyboardEvent('keydown', { key: value, ...modifier }),
        defaultConfig,
      ),
    ).toBe(direction);
  });

  it.each([
    { key: 'x' },
    { metaKey: false },
    { shiftKey: true },
    { altKey: true },
    { repeat: true },
    { isComposing: true },
    { keyCode: 229 },
  ])('leaves other keyboard actions alone: %j', (options) => {
    expect(key({ key: '[', metaKey: true, ...options }).defaultPrevented).toBe(false);
    expect(go).not.toHaveBeenCalled();
  });

  it('follows rebound keys', () => {
    const rebound = {
      ...defaultConfig,
      keybindings: {
        bindings: { navigate_back: ['alt+arrowleft'], navigate_forward: [] },
        errors: [],
      },
    };
    const event = (init: KeyboardEventInit) => new KeyboardEvent('keydown', init);
    expect(keyboardNavigationDirection(event({ key: 'ArrowLeft', altKey: true }), rebound)).toBe(
      'back',
    );
    expect(
      keyboardNavigationDirection(event({ key: '[', metaKey: true }), rebound),
    ).toBeUndefined();
    expect(
      keyboardNavigationDirection(event({ key: ']', metaKey: true }), rebound),
    ).toBeUndefined();
  });

  it('keeps a bare navigation key as text in an editor', () => {
    const bare = {
      ...defaultConfig,
      keybindings: { bindings: { navigate_back: ['b'] }, errors: [] },
    };
    const composer = document.createElement('textarea');
    document.body.append(composer);
    const typed = new KeyboardEvent('keydown', { key: 'b', bubbles: true });
    composer.dispatchEvent(typed);
    expect(keyboardNavigationDirection(typed, bare)).toBeUndefined();
    const outside = new KeyboardEvent('keydown', { key: 'b', bubbles: true });
    document.body.dispatchEvent(outside);
    expect(keyboardNavigationDirection(outside, bare)).toBe('back');
  });

  it('handles both keyboard directions and prevents browser history', () => {
    expect(key({ key: '[', metaKey: true }).defaultPrevented).toBe(true);
    expect(key({ key: ']', metaKey: true }).defaultPrevented).toBe(true);
    expect(go.mock.calls).toEqual([['back'], ['forward']]);
  });

  it('has Alt with an arrow before a control that takes arrows, and not in a dialog', () => {
    detach();
    detach = attachNavigationInputs(window, go, {
      ...defaultConfig,
      keybindings: { bindings: { navigate_back: ['alt+arrowleft', 'cmd+['] }, errors: [] },
    });
    const slider = document.createElement('div');
    const taken: string[] = [];
    slider.addEventListener('keydown', (event) => {
      taken.push(event.key);
      event.preventDefault();
    });
    document.body.append(slider);
    key({ key: 'ArrowLeft', altKey: true }, slider);
    expect(go).toHaveBeenCalledExactlyOnceWith('back');
    expect(taken).toEqual([]);

    // The control keeps the plain arrow, and what it does with Control or Command held.
    key({ key: 'ArrowLeft' }, slider);
    key({ key: '[', metaKey: true }, slider);
    expect(taken).toEqual(['ArrowLeft', '[']);
    expect(go).toHaveBeenCalledOnce();

    const dialog = document.createElement('div');
    dialog.setAttribute('role', 'dialog');
    dialog.checkVisibility = () => true;
    dialog.append(slider);
    document.body.append(dialog);
    key({ key: 'ArrowLeft', altKey: true }, slider);
    expect(taken).toHaveLength(3);
    expect(go).toHaveBeenCalledOnce();
  });

  it('respects keys already handled by a child', () => {
    const input = document.createElement('div');
    input.addEventListener('keydown', (event) => event.preventDefault());
    document.body.append(input);
    key({ key: '[', metaKey: true }, input);
    expect(go).not.toHaveBeenCalled();
  });

  it('navigates in both directions while the composer textarea has focus', () => {
    const composer = document.createElement('textarea');
    document.body.append(composer);
    composer.focus();
    expect(document.activeElement).toBe(composer);
    expect(key({ key: '[', metaKey: true }, composer).defaultPrevented).toBe(true);
    expect(key({ key: ']', metaKey: true }, composer).defaultPrevented).toBe(true);
    expect(go.mock.calls).toEqual([['back'], ['forward']]);
  });

  it('preserves bracket commands consumed by a CodeMirror-like editor', () => {
    const editor = document.createElement('div');
    editor.setAttribute('contenteditable', 'plaintext-only');
    const child = document.createElement('span');
    editor.append(child);
    document.body.append(editor);
    editor.addEventListener('keydown', (event) => event.preventDefault());
    expect(key({ key: '[', metaKey: true }, child).defaultPrevented).toBe(true);
    expect(key({ key: ']', metaKey: true }, child).defaultPrevented).toBe(true);
    expect(go).not.toHaveBeenCalled();
  });

  it.each([
    [3, 'back'],
    [4, 'forward'],
  ] as const)('goes with the mouse’s side button %i, %s, and nothing else does', (button, way) => {
    for (const type of ['mousedown', 'mouseup', 'auxclick']) {
      const event = new MouseEvent(type, { bubbles: true, cancelable: true, button });
      document.body.dispatchEvent(event);
      expect(event.defaultPrevented).toBe(true);
    }
    expect(go).toHaveBeenCalledExactlyOnceWith(way);
    const click = new MouseEvent('mouseup', { bubbles: true, cancelable: true, button: 0 });
    document.body.dispatchEvent(click);
    expect(click.defaultPrevented).toBe(false);
    expect(go).toHaveBeenCalledOnce();
  });

  it('takes a side button’s release for a click only after its press', () => {
    const send = (type: string, button: number) => {
      const event = new MouseEvent(type, { bubbles: true, cancelable: true, button });
      document.body.dispatchEvent(event);
      // The web view would step its own history by one it is left.
      expect(event.defaultPrevented).toBe(true);
    };
    send('mouseup', 3);
    send('mousedown', 4);
    send('mouseup', 3);
    expect(go).not.toHaveBeenCalled();
    send('mouseup', 4);
    send('mouseup', 4);
    expect(go).toHaveBeenCalledExactlyOnceWith('forward');
  });

  it('removes its listener on cleanup', () => {
    detach();
    expect(key({ key: '[', metaKey: true }).defaultPrevented).toBe(false);
    for (const type of ['mousedown', 'mouseup'])
      document.body.dispatchEvent(new MouseEvent(type, { bubbles: true, button: 3 }));
    expect(go).not.toHaveBeenCalled();
  });
});

/** The commands usage analytics were told ran, each with how. */
const commandsRun = () =>
  vi
    .mocked(invoke)
    .mock.calls.filter(([command]) => command === 'usage_track')
    .map(([, args]) => (args as { event: { command: string; via: string } }).event)
    .map(({ command, via }) => `${command} ${via}`);

it('reports back and forward where they went somewhere, by key or menu', () => {
  vi.mocked(invoke).mockClear();
  key({ key: '[', metaKey: true });
  runAction('navigate_forward');
  go.mockReturnValue(false);
  key({ key: '[', metaKey: true });
  expect(commandsRun()).toEqual(['navigate_back key', 'navigate_forward menu']);
});
