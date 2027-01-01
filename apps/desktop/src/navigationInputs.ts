import { hasOpenDialog, imeKey, resolve } from './keys';
import { ranVia, trackCommand } from './usage';
import type { NavigationDirection } from './navigation';
import type { Config } from './types';

/** A mouse's side buttons, as `MouseEvent.button` numbers them. */
const MOUSE_BUTTONS: Partial<Record<number, NavigationDirection>> = { 3: 'back', 4: 'forward' };

export function attachNavigationInputs(
  window: Window,
  go: (direction: NavigationDirection) => boolean,
  config: Config,
): () => void {
  /** Whether `event` is a Back or Forward key, which goes. */
  const take = (event: KeyboardEvent) => {
    const direction = keyboardNavigationDirection(event, config);
    if (!direction) return false;
    event.preventDefault();
    // Nowhere to go back or forward to: nothing runs, and nothing counts.
    if (go(direction))
      trackCommand(direction === 'back' ? 'navigate_back' : 'navigate_forward', ranVia(event));
    return true;
  };
  // Alt with an arrow comes to the window first: a control that takes the plain arrow, such as an
  // editor or a slider, takes it with Alt too. With Control or Command the control has its say
  // first, as an editor's `Mod-[` moves the line left. A dialog keeps its keys.
  const first = (event: KeyboardEvent) => {
    if (!event.altKey || event.ctrlKey || event.metaKey || hasOpenDialog()) return;
    if (take(event)) event.stopPropagation();
  };
  // A side button goes on its release. Its default would step the web view's own history, which
  // holds nothing but a preview page's. A release with no press before it is no click: mouse
  // software that sends the press as a swipe (`swipeNavigation.ts`) may let the release through.
  const pressed = new Set<number>();
  const mouse = (event: MouseEvent) => {
    const direction = MOUSE_BUTTONS[event.button];
    if (!direction) return;
    event.preventDefault();
    if (event.type === 'mousedown') pressed.add(event.button);
    if (event.type === 'mouseup' && pressed.delete(event.button)) go(direction);
  };
  const presses = ['mousedown', 'mouseup', 'auxclick'] as const;
  window.addEventListener('keydown', first, true);
  window.addEventListener('keydown', take);
  for (const press of presses) window.addEventListener(press, mouse);
  return () => {
    window.removeEventListener('keydown', first, true);
    window.removeEventListener('keydown', take);
    for (const press of presses) window.removeEventListener(press, mouse);
  };
}

/** The Back and Forward keys some keyboards have. */
const HISTORY_KEYS: Partial<Record<string, NavigationDirection>> = {
  BrowserBack: 'back',
  BrowserForward: 'forward',
};

export function keyboardNavigationDirection(
  event: KeyboardEvent,
  config: Config,
): NavigationDirection | undefined {
  if (event.defaultPrevented || event.repeat || imeKey(event)) return undefined;
  if (HISTORY_KEYS[event.key]) return HISTORY_KEYS[event.key];
  const action = resolve(config, event)?.action;
  if (action === 'navigate_back') return 'back';
  if (action === 'navigate_forward') return 'forward';
  return undefined;
}
