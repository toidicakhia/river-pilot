import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { browser, $, $$ } from '@wdio/globals';
import { before, beforeEach, describe, it } from 'mocha';
import { seedLongTranscript, seedMergedPullRequests, seedResults } from './transcript-fixture.mjs';
import { resizeWindow } from './pane-width.mjs';
import { openView } from './workspace-views.mjs';

async function invoke(command, args = {}) {
  const response = await browser.executeAsync(
    (command, args, done) => {
      window.__TAURI__.core.invoke(command, args).then(
        (value) => done({ value }),
        (error) => done({ error: String(error) }),
      );
    },
    command,
    args,
  );
  if (response.error) throw new Error(response.error);
  return response.value;
}

const act = (action) => invoke('act', { action });
const button = (way) => $(`.title-bar button[aria-label="${way}"]`);
const row = (id) => $(`.thread-row[data-thread="${id}"]`);

async function create(title) {
  const id = randomUUID();
  await invoke('workflow', {
    threadId: id,
    operation: 'create',
    input: { title, cwd: process.env.RIVER_PILOT_TEST_WORKSPACE },
  });
  await row(id).waitForExist();
  return id;
}

/** Waits for `title` to be the thread on screen. */
async function shows(title) {
  await browser.waitUntil(async () => (await $('.title-bar h1').getText()) === title, {
    timeoutMsg: `the window never showed ${title}`,
  });
}

async function open(...titles) {
  for (const title of titles) {
    await row(threads[title]).$('.thread-select').click();
    await shows(title);
  }
}

/** Presses `key` with Control and Command, whichever this platform reads, `times` in one go. */
const press = (key, times = 1) =>
  browser.execute(
    (key, times) => {
      const mac = navigator.platform.includes('Mac');
      for (let i = 0; i < times; i++)
        document.activeElement.dispatchEvent(
          new window.KeyboardEvent('keydown', {
            key,
            metaKey: mac,
            ctrlKey: !mac,
            bubbles: true,
            cancelable: true,
          }),
        );
    },
    key,
    times,
  );

const place = () =>
  browser.execute(
    () => JSON.parse(window.sessionStorage.getItem('river-pilot-navigation')).current.location,
  );

/** Presses the key GDK names `key` as GTK delivers it, which only Linux lets a test do. */
const pressNatively = (key, held) =>
  invoke('test_gdk_input', { input: { kind: 'key', key, ctrl: false, shift: false, ...held } });

/** Presses the mouse's side button GDK numbers `button` over the middle of `selector`. */
const pressSideButton = async (button, selector) => {
  const at = await browser.execute((selector) => {
    const { left, top, width, height } = document.querySelector(selector).getBoundingClientRect();
    return { x: left + width / 2, y: top + height / 2, width: window.innerWidth };
  }, selector);
  await invoke('test_gdk_input', {
    input: { kind: 'drag', x: at.x, y: at.y, toX: at.x, toY: at.y, width: at.width, button },
  });
};

const threads = {};

/** Opens the right-click menu of the sidebar's row for the thread called `title`. */
const openMenu = async (title) => {
  await browser.execute((id) => {
    const row = document.querySelector(`.thread-row[data-thread="${id}"]`);
    row.dispatchEvent(
      new window.MouseEvent('contextmenu', { bubbles: true, clientX: 60, clientY: 60 }),
    );
  }, threads[title]);
  await $('.context-menu').waitForDisplayed();
};

/** Opens `path` beside the thread called `title`, as its agent would. */
const openDocument = (title, path) =>
  invoke('workflow', {
    threadId: threads[title],
    operation: 'ui',
    input: { action: 'open_document', document: path },
  });

/** The chat on screen, once its messages are there. */
const messages = '.messages[data-history-loaded="true"]';

/** Opens the search result for the request of the long thread's `turn`. */
const openMatch = async (turn) => {
  await $('input[aria-label="Search threads"]').setValue(`"Inspect result ${turn}" from:user`);
  await browser.waitUntil(
    async () =>
      (await $('.search-hit mark')
        .getText()
        .catch(() => '')) === `Inspect result ${turn}`,
  );
  await $('.search-hit').click();
  await browser.waitUntil(async () => (await place()).item === `history-${turn}-0`);
  await $(`${messages} [data-item-id="history-${turn}-0"]`).waitForDisplayed();
};

describe('Back and Forward', () => {
  before(async () => {
    await $('.status-bar').waitForExist();
    for (const title of ['Long', 'A', 'B', 'C', 'D']) threads[title] = await create(title);
    seedLongTranscript(threads.Long, 4);
    await browser.refresh();
    await $('.status-bar').waitForExist();
  });

  beforeEach(() => open('A', 'B', 'C', 'D'));

  it('takes every step of a quick run of presses and clicks', async () => {
    await press('[', 2);
    await shows('B');
    await press(']', 2);
    await shows('D');
    await browser.execute(() => {
      const back = document.querySelector('.title-bar button[aria-label="Back"]');
      back.click();
      back.click();
      back.click();
    });
    await shows('A');
  });

  it('returns from a new thread to the one it was started from, and drops it unused', async () => {
    await press('n');
    await shows('New thread');
    await press('[');
    await shows('D');
    // Left unused, the new thread is discarded: Forward has nowhere to go.
    await button('Forward').waitForEnabled({ reverse: true });
  });

  it('passes over a thread deleted since', async () => {
    threads.Gone = await create('Gone');
    await open('Gone', 'B');
    await act({ action: 'delete_thread', id: threads.Gone });
    await browser.waitUntil(
      async () => (await button('Back').getAttribute('title')).startsWith('Back to D'),
      { timeoutMsg: 'Back still names the deleted thread' },
    );
    await press('[');
    await shows('D');
    assert.ok((await button('Forward').getAttribute('title')).startsWith('Forward to B'));
    await press(']');
    await shows('B');
    // A page opened from it stays a place, and is the same page as the one opened before.
    const openPullRequests = async () => {
      await $('[data-destination="prs"]').click();
      await $('.prs-page').waitForDisplayed();
    };
    await openPullRequests();
    threads.Gone = await create('Gone');
    await open('Gone');
    await openPullRequests();
    await act({ action: 'delete_thread', id: threads.Gone });
    await browser.waitUntil(
      async () => (await button('Back').getAttribute('title')).startsWith('Back to B'),
      { timeoutMsg: 'Back would stay on the page it is on' },
    );
  });

  it('leaves the thread behind an open dialog where it is', async () => {
    await browser.execute(() => window.__TAURI__.event.emit('river-pilot-open-settings', null));
    const settings = $('[role="dialog"][aria-label="Settings"]');
    await settings.waitForDisplayed();
    await press('[');
    await browser.execute(() => {
      for (const type of ['mousedown', 'mouseup'])
        document.body.dispatchEvent(
          new window.MouseEvent(type, { button: 3, bubbles: true, cancelable: true }),
        );
    });
    await browser.keys('Escape');
    await settings.waitForExist({ reverse: true });
    await shows('D');
    await press('[');
    await shows('C');
  });

  it('takes each step of a quick run from the place the one before showed', async () => {
    await openView('Instructions');
    await $('#panel-instructions:not([hidden])').waitForDisplayed();
    // The page hides the pane, so the thread's chat looks like its document until Back shows it.
    await $('[data-destination="prs"]').click();
    await $('.prs-page').waitForDisplayed();
    await press('[', 2);
    await browser.waitUntil(async () => {
      const { thread, document, destination } = await place();
      return thread === threads.D && !document && !destination;
    });
    const forward = async () => (await button('Forward').getAttribute('title')) ?? '';
    assert.ok((await forward()).startsWith('Forward to Instructions — D'), await forward());
    await press(']', 2);
    await $('.prs-page').waitForDisplayed();
  });

  it('never takes a step that shows nothing new', async () => {
    threads.E = await create('E');
    await open('E');
    await openView('Instructions');
    await $('#panel-instructions:not([hidden])').waitForDisplayed();
    await $('button[aria-label="Hide right pane"]').click();
    await $('#panel-instructions:not([hidden])').waitForDisplayed({ reverse: true });
    // The document's pane is put away, so the thread's chat before it looks the same.
    await press('[');
    await shows('D');
    await press(']');
    await shows('E');
  });

  it('lists the places to go to on a held or right-clicked button', async () => {
    // The driver's presses are mouse events alone, without the pointer and menu events of a real one.
    const send = (name, ...events) =>
      browser.execute(
        (name, events) => {
          const button = document.querySelector(`.title-bar button[aria-label="${name}"]`);
          for (const type of events)
            button.dispatchEvent(
              new window.MouseEvent(type, {
                bubbles: true,
                cancelable: true,
                button: type === 'contextmenu' ? 2 : 0,
                detail: type === 'click' ? 1 : 0,
              }),
            );
        },
        name,
        events,
      );
    const list = async (name, event = 'contextmenu') => {
      await send(name, event);
      await $('.history-places').waitForDisplayed();
    };
    const places = () =>
      browser.execute(() =>
        [...document.querySelectorAll('.history-places [role="menuitem"]')].map(
          (item) => item.textContent,
        ),
      );
    await list('Back');
    assert.deepEqual((await places()).slice(0, 3), ['C', 'B', 'A']);
    await $('.history-places [role="menuitem"]:nth-child(3)').click();
    await shows('A');
    await $('.history-places').waitForExist({ reverse: true });
    await list('Forward');
    assert.deepEqual((await places()).slice(0, 2), ['B', 'C']);
    await browser.keys('Escape');
    await $('.history-places').waitForExist({ reverse: true });
    await list('Forward', 'pointerdown');
    await send('Forward', 'pointerup', 'click');
    await shows('A');
    await browser.keys('ArrowDown');
    await browser.keys('Enter');
    await shows('B');
    // A step by its key closes the list, which is no longer right.
    await list('Back');
    await press('[');
    await shows('A');
    await $('.history-places').waitForExist({ reverse: true });
  });

  it('goes one step with a mouse’s side button, over the chat and over an HTML page', async function () {
    if (process.platform !== 'linux') this.skip();
    const [BACK, FORWARD] = [8, 9];
    await openMenu('D');
    await pressSideButton(BACK, '.messages');
    await shows('C');
    await $('.context-menu').waitForExist({ reverse: true });
    await pressSideButton(BACK, '.messages');
    await shows('B');
    await pressSideButton(FORWARD, '.messages');
    await shows('C');
    const path = join(process.env.RIVER_PILOT_TEST_WORKSPACE, 'mouse.html');
    await writeFile(path, '<!doctype html><title>Mouse</title><p>A page</p>');
    await openDocument('C', path);
    const frame = '.workspace-panel:not([hidden]) iframe.html-preview';
    await $(frame).waitForDisplayed();
    await pressSideButton(BACK, frame);
    await $(frame).waitForExist({ reverse: true });
    await shows('C');
    assert.equal((await place()).document, undefined);
  });

  it('goes with Alt and an arrow off a Mac, in the message box and in an editor', async function () {
    if (process.platform !== 'linux') this.skip();
    await openMenu('D');
    await pressNatively('Left', { alt: true });
    await shows('C');
    await $('.context-menu').waitForExist({ reverse: true });
    await pressNatively('Right', { alt: true });
    await shows('D');
    const path = join(process.env.RIVER_PILOT_TEST_WORKSPACE, 'notes.txt');
    await writeFile(path, '  one two three\n');
    await openDocument('D', path);
    await $('.cm-content').waitForDisplayed();
    await browser.execute(() => document.querySelector('.cm-content').focus());
    // Ctrl+[ stays the editor's, which moves the line left.
    await pressNatively('bracketleft', { ctrl: true });
    await browser.waitUntil(async () => (await $('.cm-line').getText()) === 'one two three', {
      timeoutMsg: 'Ctrl+[ did not move the line left',
    });
    await pressNatively('Left', { alt: true });
    await $('.cm-content').waitForDisplayed({ reverse: true });
    await shows('D');
  });

  it('goes with its keys from inside an HTML page', async function () {
    if (process.platform !== 'linux') this.skip();
    const path = join(process.env.RIVER_PILOT_TEST_WORKSPACE, 'page.html');
    await writeFile(path, '<!doctype html><title>Page</title><p>A page</p>');
    const selector = '.workspace-panel:not([hidden]) iframe.html-preview';
    for (const [key, held] of [
      ['bracketleft', { ctrl: true }],
      ['Left', { alt: true }],
    ]) {
      await openDocument('D', path);
      await $(selector).waitForDisplayed();
      await browser.execute((selector) => document.querySelector(selector).focus(), selector);
      await pressNatively(key, held);
      await $(selector).waitForExist({ reverse: true });
      await shows('D');
    }
  });

  it('returns to where a thread was being read, between places in it', async () => {
    await open('A', 'Long');
    await $(messages).waitForExist();
    /** The message at the top of the chat, and how far it is scrolled past it. */
    const reading = () =>
      browser.execute((messages) => {
        const viewport = document.querySelector(messages);
        const top = viewport?.getBoundingClientRect().top;
        const row = [
          ...(viewport?.querySelectorAll('.messages-content > [data-item-id]') ?? []),
        ].find((each) => each.getBoundingClientRect().bottom > top);
        return row && { id: row.dataset.itemId, past: top - row.getBoundingClientRect().top };
      }, messages);
    const scrollTo = async (fromEnd) => {
      await browser.execute(
        (messages, fromEnd) => {
          const viewport = document.querySelector(messages);
          viewport.scrollTop = viewport.scrollHeight - fromEnd;
        },
        messages,
        fromEnd,
      );
      // The chat says whether it is at its latest once it has taken the scroll in.
      await $(
        `${messages}${fromEnd ? ':not([data-at-latest])' : '[data-at-latest]'}`,
      ).waitForExist();
      return reading();
    };
    const readsAt = async (expected) => {
      let now;
      await browser
        .waitUntil(
          async () => {
            now = await reading();
            return now?.id === expected.id && Math.abs(now.past - expected.past) <= 2;
          },
          { timeoutMsg: 'the chat never came back to where it was read' },
        )
        .catch((error) => assert.deepEqual(now, expected, error.message));
    };
    const first = await scrollTo(3000);
    await openMatch(150);
    const second = await scrollTo(9000);
    assert.notEqual(first.id, second.id);
    await openMatch(170);
    await press('[');
    await readsAt(second);
    await press('[');
    await readsAt(first);
    await press(']');
    await readsAt(second);
    // A document beside the chat is a step that leaves the chat where it is.
    await openView('Instructions');
    await $('#panel-instructions:not([hidden])').waitForDisplayed();
    const beside = await scrollTo(6000);
    await press('[');
    await $('#panel-instructions:not([hidden])').waitForDisplayed({ reverse: true });
    await readsAt(beside);
    // Away from a result since: Back from a page, and a reload, keep the place and not the result.
    await openMatch(150);
    const away = await scrollTo(7000);
    await $('[data-destination="prs"]').click();
    await $('.prs-page').waitForDisplayed();
    await press('[');
    await readsAt(away);
    await browser.refresh();
    await $(messages).waitForExist();
    await readsAt(away);
    // The chat was in front of the thread's open tab, and is again.
    await open('A');
    await press('[');
    await readsAt(away);
    assert.equal(await $('#panel-instructions:not([hidden])').isDisplayed(), false);
    // A result still on screen on leaving is shown again, wherever the chat is by then.
    await openMatch(150);
    await $('input[aria-label="Search threads"]').setValue('Long');
    await $('.search-title').click();
    await browser.waitUntil(async () => (await place()).item === undefined);
    await scrollTo(0);
    await press('[');
    await browser.waitUntil(
      () => $(`${messages} [data-item-id="history-150-0"]`).isDisplayed({ withinViewport: true }),
      { timeoutMsg: 'the result was never shown again' },
    );
    // Read to its end from a result, it is at its latest.
    await openMatch(170);
    await scrollTo(0);
    await open('A');
    const { back } = JSON.parse(
      await browser.execute(() => window.sessionStorage.getItem('river-pilot-navigation')),
    );
    assert.equal(back.at(-1).view.chat, null);
  });

  it('brings back the chat or the tab that was in front, with tabs in the chat’s place', async () => {
    const start = async (placement) => {
      await browser.execute((placement) => {
        window.localStorage.setItem('river-pilot-pane-start', placement);
      }, placement);
      await browser.refresh();
      await $(`.app[data-pane="${placement}"]`).waitForExist();
      await $(messages).waitForExist();
    };
    await start('takeover');
    const front = (what) =>
      browser.waitUntil(
        () =>
          browser.execute(
            (messages, chat) => !document.querySelector(messages)?.closest('[inert]') === chat,
            messages,
            what === 'chat',
          ),
        { timeoutMsg: `the ${what} never came to the front` },
      );
    await open('Long');
    await openView('Instructions');
    await front('tab');
    await openMatch(150);
    await front('chat');
    await press('[');
    await front('tab');
    await press(']');
    await front('chat');
    // The tab in front again, with the result still on screen behind it.
    await openView('Instructions');
    await front('tab');
    await open('A');
    await press('[');
    await shows('Long');
    await front('tab');
    await openMatch(150);
    await front('chat');
    // From another thread, chosen in the drawer a narrow window keeps the threads in.
    const { width, height } = await browser.getWindowSize();
    await resizeWindow(700, height);
    await $('.title-bar button[title^="Thread list"]').click();
    await $('.app[data-sheet="threads"]').waitForExist();
    await open('A');
    await press('[');
    await shows('Long');
    await front('chat');
    await resizeWindow(width, height);
    // In a split its chat is on screen all along.
    await openMenu('B');
    await $('.context-menu').$('button*=side by side').click();
    await shows('B');
    await press('[');
    await shows('Long');
    await front('chat');
    // The two share one row until they are apart again.
    await $('.split-unsplit').waitForExist();
    await browser.execute(() => document.querySelector('.split-unsplit').click());
    await browser.waitUntil(async () => (await $$('.thread-pane').length) === 1);
    await start('beside');
  });

  it('goes on through a file, which it never puts the cursor into', async () => {
    const path = join(process.env.RIVER_PILOT_TEST_WORKSPACE, 'way.txt');
    await writeFile(path, '    one two three\n');
    // B has no other tab open.
    await open('B');
    await openDocument('B', path);
    const text = '.workspace-panel:not([hidden]) .cm-content';
    await $(text).waitForDisplayed();
    await open('A');
    await press('[');
    await $(text).waitForDisplayed();
    await press('[');
    await $(text).waitForDisplayed({ reverse: true });
    await shows('B');
    await press(']');
    await $(text).waitForDisplayed();
    assert.equal(await $(`${text} .cm-line`).getText(), '    one two three');
    // Nor does leaving a page for its thread.
    await $('[data-destination="prs"]').click();
    await $('.prs-page').waitForDisplayed();
    await open('B');
    await $(text).waitForDisplayed();
    await press('[');
    await $('.prs-page').waitForDisplayed();
    // Nor does opening its thread, which only brings it along.
    await open('A', 'B');
    await $(text).waitForDisplayed();
    await press('[');
    await shows('A');
    await press(']');
    await $(text).waitForDisplayed();
    assert.equal(await $(`${text} .cm-line`).getText(), '    one two three');
    // With the cursor put there, the key is the editor's.
    await $(text).click();
    await press('[');
    await browser.waitUntil(
      async () => (await $(`${text} .cm-line`).getText()) === 'one two three',
    );
  });

  it('opens a page again as it was left', async () => {
    seedMergedPullRequests(threads.A, 90);
    await $('[data-destination="prs"]').click();
    await $('.prs-page').$('button=Merged').click();
    await browser.waitUntil(async () => (await $$('.prs-row').length) === 90);
    const page = () =>
      browser.execute(() => {
        const list = document.querySelector('.prs-list');
        // In a narrow window the list and the details scroll as one.
        const scroller =
          list && window.getComputedStyle(list).overflowY === 'visible' ? list.parentElement : list;
        return {
          state: document.querySelector('.prs-page [aria-pressed="true"]')?.textContent,
          selected: list?.querySelector('[aria-selected="true"] .prs-number')?.textContent,
          top: scroller && Math.round(scroller.scrollTop),
        };
      });
    await $$('.prs-row')[70].click();
    const left = await page();
    assert.ok(left.top > 0, 'the page is long enough to scroll');
    await browser.waitUntil(() =>
      browser.execute(
        (top) =>
          // Kept to a fraction of a pixel, on a screen that has them.
          ['river-pilot-prs-scroll-MERGED', 'river-pilot-prs-columns-scroll-MERGED'].some(
            (key) => Math.round(window.sessionStorage.getItem(key)) === top,
          ),
        left.top,
      ),
    );
    await open('B');
    await press('[');
    let now;
    await browser
      .waitUntil(async () => (now = await page()).top === left.top, {
        timeoutMsg: 'the page never came back to where it was left',
      })
      .catch((error) => assert.deepEqual(now, left, error.message));
    assert.deepEqual(now, left);

    seedResults(threads.A, 80);
    await $('[data-destination="history"]').click();
    const search = '.destination-page [aria-label="Search results"]';
    await $(search).waitForDisplayed();
    await $(search).setValue('Odd');
    await browser.waitUntil(async () => (await $$('.work-entry').length) === 40);
    const log = () =>
      browser.execute(() => document.querySelector('.destination-page > .work-log')?.scrollTop);
    await browser.execute(() => {
      document.querySelector('.destination-page > .work-log').scrollTop = 300;
    });
    await browser.waitUntil(() =>
      browser.execute(() => window.sessionStorage.getItem('river-pilot-history-scroll') === '300'),
    );
    await open('B');
    await press('[');
    await browser.waitUntil(async () => (await log()) === 300, {
      timeoutMsg: 'History never came back to where it was left',
    });
    assert.equal(await $(search).getValue(), 'Odd');
  });

  it('leaves the chats of a split as they are when it moves between them', async () => {
    await openMenu('B');
    await $('.context-menu').$('button*=side by side').click();
    await browser.waitUntil(async () => (await $$('.thread-pane .messages').length) === 2);
    await browser.execute(() => {
      for (const chat of document.querySelectorAll('.thread-pane .messages')) chat.sameChat = true;
    });
    const focused = () => $('.thread-pane[data-focused] .messages').getProperty('sameChat');
    for (const [key, title] of [
      ['[', 'D'],
      [']', 'B'],
    ]) {
      await press(key);
      await shows(title);
      assert.equal(await focused(), true, `the chat of ${title} was made again`);
    }
  });
});
