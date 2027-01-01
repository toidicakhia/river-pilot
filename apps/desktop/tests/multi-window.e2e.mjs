import assert from 'node:assert/strict';
import console from 'node:console';
import { randomUUID } from 'node:crypto';
import { readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { browser, $ } from '@wdio/globals';
import { describe, it } from 'mocha';

// The runner launches the app twice for this spec: the second time on what
// the first left open.
const relaunched = !!process.env.RIVER_PILOT_TEST_RELAUNCH;
const noted = join(process.env.RIVER_PILOT_TEST_ROOT, 'multi-window.json');
const fixture = process.env.RIVER_PILOT_TEST_MODEL_URL.replace(/\/v1$/, '');

async function invoke(command, args = {}) {
  const response = await browser.executeAsync(
    (command, args, done) => {
      window.__TAURI_INTERNALS__.invoke(command, args).then(
        (result) => done({ result }),
        (error) => done({ error: String(error) }),
      );
    },
    command,
    args,
  );
  assert.equal(response.error, undefined, `invoke ${command}: ${response.error}`);
  return response.result;
}

async function create(title, host) {
  const id = randomUUID();
  await invoke('workflow', {
    threadId: id,
    operation: 'create',
    input: {
      title,
      model: 'gpt-5.5',
      ...(host ? { host } : { cwd: process.env.RIVER_PILOT_TEST_WORKSPACE }),
    },
  });
  await $(`.thread-row[data-thread="${id}"]`).waitForExist({ timeout: 15_000 });
  await browser.waitUntil(
    async () => !(await invoke('snapshot')).threads.find((thread) => thread.id === id)?.setup,
    { timeoutMsg: `${title} never finished its workspace setup` },
  );
  return id;
}

/** The app's windows; a browser tab's page is a window of its own to WebDriver. */
const windows = async () =>
  (await browser.getWindowHandles()).filter((label) => /^(main|window-)/.test(label));

/** Does `work` in the window labelled `label`. */
async function within(label, work) {
  await browser.switchToWindow(label);
  return work();
}

async function loaded() {
  const started = Date.now();
  let observation = { state: 'not started' };
  try {
    await browser.waitUntil(
      async () => {
        observation = { state: 'reading title', elapsedMs: Date.now() - started };
        try {
          // getTitle reads in one native evaluation. execute stores its result
          // in the document, so an initial navigation can discard that result.
          const title = await browser.getTitle();
          observation = { state: 'title returned', title, elapsedMs: Date.now() - started };
          if (!title) return false;
          observation = { state: 'executing', title, elapsedMs: Date.now() - started };
          const committed = await browser.execute(
            () => window.performance.getEntriesByName('river-pilot-startup-committed').length > 0,
          );
          observation = { state: 'returned', committed, elapsedMs: Date.now() - started };
          return committed;
        } catch (error) {
          observation = {
            state: 'rejected',
            operation: observation.state,
            error: String(error),
            elapsedMs: Date.now() - started,
          };
          throw error;
        }
      },
      { timeout: 20_000, timeoutMsg: 'The window did not load' },
    );
  } catch (error) {
    // Preserve the failure while distinguishing a false readiness result from
    // a WebDriver command that never answered. afterTest captures the window.
    console.log(
      `Window startup wait: ${JSON.stringify({ elapsedMs: Date.now() - started, observation })}`,
    );
    throw error;
  }
}

const shows = (id) =>
  browser.waitUntil(
    () =>
      browser.execute(
        (id) =>
          document.querySelector('.thread-row.selected')?.dataset.thread === id &&
          !!document.querySelector('[aria-label="Message"]'),
        id,
      ),
    { timeout: 15_000, timeoutMsg: `The window does not show ${id}` },
  );

const reads = (text) =>
  browser.waitUntil(
    () =>
      browser.execute(
        (text) => !!document.querySelector('.messages')?.textContent.includes(text),
        text,
      ),
    { timeout: 15_000, timeoutMsg: `The window does not show “${text}”` },
  );

/** Runs `open` in the window on screen and answers with the one it opened, loaded. */
async function opened(open) {
  const before = await windows();
  await open();
  let label;
  await browser.waitUntil(
    async () => {
      label = (await windows()).find((label) => !before.includes(label));
      return !!label;
    },
    { timeout: 15_000, timeoutMsg: 'No window opened' },
  );
  await browser.switchToWindow(label);
  await loaded();
  return label;
}

const click = (id, options, type = 'click') =>
  browser.execute(
    (id, options, type) =>
      document
        .querySelector(`.thread-row[data-thread="${id}"] .thread-select`)
        .dispatchEvent(
          new window.MouseEvent(type, { bubbles: true, cancelable: true, ...options }),
        ),
    id,
    options,
    type,
  );

const press = (init) =>
  browser.execute(
    (init) =>
      window.dispatchEvent(
        new window.KeyboardEvent('keydown', { bubbles: true, cancelable: true, ...init }),
      ),
    init,
  );

const send = (id, prompt) =>
  invoke('act', { action: { action: 'send', id, prompt, skills: [], attachments: [] } });

async function release(name) {
  await browser.waitUntil(
    async () => (await fetch(`${fixture}/test/gates/window-${name}`, { method: 'POST' })).ok,
    { timeoutMsg: `The reply to ${name} never reached its gate` },
  );
}

/** Closes the window on screen from its title bar, which it leaves before a click could answer. */
const closeWindow = () =>
  browser.execute(() => {
    setTimeout(() => document.querySelector('.window-control.close').click());
  });

const saved = async () =>
  JSON.parse(await readFile(join(process.env.RIVER_PILOT_DATA_DIR, 'windows.json'), 'utf8'));

(relaunched ? describe.skip : describe)('Three windows', () => {
  let here;
  let peer;
  let third;
  let fourth;
  let spare;
  let second;
  let last;

  it('opens a thread, a linked host’s included, in a window of its own', async () => {
    await $('.status-bar').waitForExist();
    here = await create('On this machine');
    third = await create('For the third window');
    fourth = await create('Only in the list');
    peer = await create('On the other machine', 'peer');
    spare = await create('Moved as its window closes', 'peer');
    await click(here);
    await shows(here);

    second = await opened(() => click(peer, { ctrlKey: true }));
    await shows(peer);
    // A new window starts on no other window's thread.
    last = await opened(() => press({ key: 'N', code: 'KeyN', ctrlKey: true, shiftKey: true }));
    assert.notEqual(
      await browser.execute(() => document.querySelector('.thread-row.selected')?.dataset.thread),
      peer,
    );
    await $(`.thread-row[data-thread="${third}"]`).waitForExist();
    await click(third);
    await shows(third);

    assert.deepEqual((await windows()).sort(), ['main', second, last].sort());
    await within('main', () => shows(here));
    await within(second, () => shows(peer));
  });

  it('changes the thread of one window alone', async () => {
    await within('main', async () => {
      await click(fourth);
      await shows(fourth);
    });
    await within(second, () => shows(peer));
    await within(last, () => shows(third));
    // Read back, as a reload does.
    await within(second, async () => {
      await browser.refresh();
      await shows(peer);
    });
    await within('main', async () => {
      await shows(fourth);
      await click(here);
      await shows(here);
    });
  });

  it('opens one thread of a side-by-side pair in a window of its own', async () => {
    await browser.switchToWindow('main');
    const before = (await windows()).sort();
    await browser.execute(
      (left, right) =>
        window.localStorage.setItem(
          'river-pilot-split',
          JSON.stringify({ left, right, focus: 'left', ratio: 0.5 }),
        ),
      here,
      fourth,
    );
    await browser.refresh();
    const pill = `.split-pill[data-pill-thread="${fourth}"]`;
    await $(pill).waitForExist();
    await opened(() =>
      browser.execute(
        (pill) =>
          document
            .querySelector(`${pill} .thread-select`)
            .dispatchEvent(
              new window.MouseEvent('auxclick', { bubbles: true, cancelable: true, button: 1 }),
            ),
        pill,
      ),
    );
    await shows(fourth);
    await closeWindow();
    await browser.waitUntil(async () => (await windows()).length === before.length);
    await browser.switchToWindow('main');
    // The pair stays as it was.
    await $(pill).waitForExist();
    await browser.execute(() => document.querySelector('.split-unsplit').click());
    await $(pill).waitForExist({ reverse: true });
    await click(here);
    await shows(here);
    assert.deepEqual((await windows()).sort(), before);
  });

  it('streams into every window at once', async () => {
    const replies = [
      ['main', here, 'one'],
      [second, peer, 'two'],
      [last, third, 'three'],
    ];
    for (const [label, id, name] of replies)
      await within(label, () => send(id, `window stream fixture ${name}`));
    for (const [label, , name] of replies) await within(label, () => reads(`Streaming to ${name}`));
    for (const [label, , name] of replies)
      await within(label, async () => {
        const text = await $('.messages').getText();
        assert.ok(!text.includes(`finished ${name}`), 'the reply is still held');
        for (const [, , other] of replies)
          if (other !== name) assert.ok(!text.includes(`Streaming to ${other}`));
      });
    for (const [, , name] of replies) await release(name);
    for (const [label, , name] of replies) await within(label, () => reads(`finished ${name}`));
  });

  it('shows what one window changes in the others', async () => {
    const made = await within(last, () => create('Made in the third window'));
    for (const label of ['main', second])
      await within(label, () => $(`.thread-row[data-thread="${made}"]`).waitForExist());

    await within(last, () => $('[aria-label="Message"]').setValue('typed in the third window'));
    await within('main', async () => {
      await click(third);
      await shows(third);
      await browser.waitUntil(
        async () => (await $('[aria-label="Message"]').getValue()) === 'typed in the third window',
        { timeoutMsg: 'The draft did not reach the first window' },
      );
      await $('[aria-label="Message"]').setValue('and finished in the first');
    });
    await within(last, () =>
      browser.waitUntil(
        async () => (await $('[aria-label="Message"]').getValue()) === 'and finished in the first',
        { timeoutMsg: 'The newer draft did not reach the third window' },
      ),
    );
    await within('main', async () => {
      await click(here);
      await shows(here);
    });
  });

  it('leaves an edit its host has not answered to a window that stays', async () => {
    const stall = join(process.env.RIVER_PILOT_TEST_PEER_LINK_CONTROL, 'stall');
    const placement = async () =>
      (await invoke('snapshot')).threads.find((thread) => thread.id === spare)?.placement;
    await browser.switchToWindow('main');
    const staying = (await windows()).sort();
    const closing = await opened(() => click(spare, { button: 1 }, 'auxclick'));
    await shows(spare);
    await writeFile(stall, '');
    try {
      await browser.execute((id) => {
        [...document.querySelectorAll(`.thread-row[data-thread="${id}"] .thread-actions button`)]
          .find((button) => /backlog/i.test(button.getAttribute('aria-label')))
          .click();
      }, spare);
      await browser.waitUntil(
        async () =>
          (await saved()).windows.some(
            ({ label, state }) =>
              label === closing && (state['river-pilot-pending-intents:hub'] ?? '').includes(spare),
          ),
        { timeoutMsg: 'The move was not kept while its host was away' },
      );
      await closeWindow();
      await browser.waitUntil(async () => !(await windows()).includes(closing), {
        timeoutMsg: 'The window with an unanswered edit did not close',
      });
      // The one that took the edit on, and any other, is still there.
      assert.deepEqual((await windows()).sort(), staying);
      await browser.switchToWindow('main');
      assert.equal(await placement(), 'active');
    } finally {
      await rm(stall, { force: true });
    }
    await browser.waitUntil(async () => (await placement()) === 'backlog', {
      timeout: 20_000,
      timeoutMsg: 'The edit was lost with the window it was made in',
    });
  });

  it('closes one window, its last words saved, and leaves the others working', async () => {
    await within(last, async () => {
      await $('[aria-label="Message"]').setValue('typed as it closed');
      await closeWindow();
    });
    await browser.waitUntil(async () => !(await windows()).includes(last), {
      timeoutMsg: 'The window did not close',
    });
    assert.deepEqual((await windows()).sort(), ['main', second].sort());

    await within('main', async () => {
      await shows(here);
      await send(here, 'window stream fixture four');
      await reads('Streaming to four');
      await release('four');
      await reads('finished four');
    });
    await within(second, async () => {
      await shows(peer);
      await send(peer, 'window stream fixture five');
      await reads('Streaming to five');
      await release('five');
      await reads('finished five');
    });
    await within('main', async () => {
      const { drafts } = await invoke('compose_load');
      assert.equal(drafts.find((draft) => draft.threadId === third)?.text, 'typed as it closed');
    });
  });

  it('keeps the windows left open for the next launch', async () => {
    await within(second, () => browser.setWindowSize(1000, 700));
    let kept;
    await browser.waitUntil(
      async () => {
        const { windows } = await saved();
        kept = windows.find((window) => window.label === second);
        return windows.length === 2 && kept?.bounds?.width === 1000 && kept.bounds.height === 700;
      },
      { timeoutMsg: `The windows were not kept: ${JSON.stringify(await saved())}` },
    );
    assert.equal(kept.state['river-pilot-selected'], peer);
    await writeFile(noted, JSON.stringify({ here, peer, second, bounds: kept.bounds }));
    await browser.switchToWindow('main');
  });
});

(relaunched ? describe : describe.skip)('Three windows, launched again', () => {
  it('opens the windows left open, each on its thread and where it was', async () => {
    const { here, peer, second, bounds } = JSON.parse(await readFile(noted, 'utf8'));
    await $('.status-bar').waitForExist();
    assert.deepEqual((await windows()).sort(), ['main', second].sort());
    await within('main', () => shows(here));
    await within(second, async () => {
      await loaded();
      await shows(peer);
      await reads('finished five');
      const { width, height } = await browser.getWindowSize();
      assert.deepEqual({ width, height }, { width: bounds.width, height: bounds.height });
    });
    await browser.switchToWindow('main');
  });
});
