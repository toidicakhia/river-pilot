//! The app's windows. Each shows the whole interface, on the thread it was
//! left at, over the one session this process holds with its daemon; so what
//! the daemon says reaches every window, while a shortcut's, a menu's or a
//! link's request goes to one of them (`tell`, `tell_active`).
//!
//! The first window is `main`, which keeps its layout in web storage as it
//! always has. Any other is `window-<id>`: what it keeps for itself (`State`)
//! comes to this process, which gives it back as the window opens. The open
//! windows, with where they were, are in `windows.json` in the data directory,
//! and open again at the next launch.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tauri::{AppHandle, Emitter, Manager, PhysicalPosition, PhysicalSize, WebviewWindow};
use tokio::sync::oneshot;
use tracing::{debug, error, warn};

/// The label of the first window, the only one builds before this had.
pub const MAIN: &str = "main";
/// What the label of every other window starts with (`capabilities/default.json`).
const PREFIX: &str = "window-";
/// The key a window keeps its thread under (`src/windowStorage.ts`).
const SELECTED: &str = "river-pilot-selected";
/// How long a change to the windows waits for the next before it is written.
const SAVE_AFTER: Duration = Duration::from_millis(300);
/// How long a window that closes, or one asked to save as another quits, has
/// to say it heard before it counts as one that stopped running its code.
const HEAR: Duration = Duration::from_secs(3);
/// How long a window that heard has to save: past what it waits for sends to
/// settle (`windowClose.ts`), only one whose code stopped takes this long.
const SAVE: Duration = Duration::from_secs(30);
/// The least of a window's width that must be on a monitor for it to open
/// where it was, and the height of the strip it is moved by.
const GRAB_WIDTH: i64 = 120;
const GRAB_HEIGHT: i64 = 40;
/// How far a window opened over another is set off from it.
const CASCADE: i32 = 36;

/// Whether the window labelled `label` shows the app, rather than a browser
/// tab's page or a brief being printed.
pub fn is_app(label: &str) -> bool {
    label == MAIN || label.starts_with(PREFIX)
}

/// What a window keeps for itself, by its key in `src/windowStorage.ts`.
pub type State = BTreeMap<String, String>;

/// Where a window is, in physical pixels. The compositor alone knows where a
/// Wayland window is, so there `x` and `y` are absent.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(default)]
pub struct Bounds {
    #[serde(skip_serializing_if = "Option::is_none")]
    x: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    y: Option<i32>,
    width: u32,
    height: u32,
    maximized: bool,
}

/// The part of a monitor a window may cover, in physical pixels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Area {
    x: i32,
    y: i32,
    width: u32,
    height: u32,
}

impl Area {
    fn contains(self, x: i64, y: i64) -> bool {
        let (left, top) = (i64::from(self.x), i64::from(self.y));
        (left..left + i64::from(self.width)).contains(&x)
            && (top..top + i64::from(self.height)).contains(&y)
    }
}

/// One window as `windows.json` keeps it.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(default)]
struct Saved {
    label: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    bounds: Option<Bounds>,
}

/// `windows.json`: the open windows, and the one used last.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(default)]
struct Layout {
    windows: Vec<Saved>,
    active: String,
}

/// A window to open: its label, what it kept, and where it was.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opening {
    pub label: String,
    pub state: State,
    pub bounds: Option<Bounds>,
    /// It opens as `main` in place of one that was closed, and takes on none
    /// of what that one was doing.
    pub promoted: bool,
}

impl Layout {
    /// The windows a launch opens: always `main`, first. Where `main` was
    /// closed and others were not, the first of them opens as `main`.
    fn openings(self) -> Vec<Opening> {
        let mut windows: Vec<Opening> = Vec::new();
        for saved in self.windows {
            if is_app(&saved.label) && !windows.iter().any(|window| window.label == saved.label) {
                windows.push(Opening {
                    label: saved.label,
                    state: saved.state,
                    bounds: saved.bounds,
                    promoted: false,
                });
            }
        }
        match windows.iter().position(|window| window.label == MAIN) {
            Some(at) => windows[..=at].rotate_right(1),
            None => match windows.first_mut() {
                Some(first) => {
                    MAIN.clone_into(&mut first.label);
                    first.promoted = true;
                }
                None => windows.push(Opening {
                    label: MAIN.to_owned(),
                    state: State::new(),
                    bounds: None,
                    promoted: false,
                }),
            },
        }
        windows
    }
}

/// `windows.json` at `path`. A file that does not read opens the one window
/// a first launch does.
fn read(path: &Path) -> Layout {
    let bytes = match fs_err::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Layout::default(),
        Err(error) => {
            error!(%error, "reading the saved windows");
            return Layout::default();
        }
    };
    serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        error!(%error, path = %path.display(), "the saved windows do not read");
        Layout::default()
    })
}

fn write(path: &Path, layout: &Layout) -> Result<()> {
    let temporary = path.with_extension("json.tmp");
    fs_err::write(&temporary, serde_json::to_vec_pretty(layout)?)?;
    fs_err::rename(&temporary, path)?;
    Ok(())
}

/// `bounds` as a window can take them on `monitors`: no larger than the
/// monitor it was on, and moved to the first when so little of its title bar
/// is on any that it could not be dragged back, as after a monitor is
/// unplugged. `monitors` lists the primary one first.
fn fitted(bounds: Bounds, monitors: &[Area]) -> Bounds {
    let Some(first) = monitors.first().copied() else {
        return bounds;
    };
    let (Some(x), Some(y)) = (bounds.x, bounds.y) else {
        return Bounds {
            width: bounds.width.min(first.width),
            height: bounds.height.min(first.height),
            ..bounds
        };
    };
    let (left, top) = (i64::from(x), i64::from(y));
    let grab = GRAB_WIDTH.min(i64::from(bounds.width));
    let reachable = |area: &&Area| {
        let from = left.max(i64::from(area.x));
        let to = (left + i64::from(bounds.width)).min(i64::from(area.x) + i64::from(area.width));
        to - from >= grab
            && area.contains(from, top.max(i64::from(area.y)))
            && top >= i64::from(area.y) - GRAB_HEIGHT
            && top + GRAB_HEIGHT <= i64::from(area.y) + i64::from(area.height)
    };
    match monitors.iter().find(reachable) {
        Some(area) => Bounds {
            width: bounds.width.min(area.width),
            height: bounds.height.min(area.height),
            ..bounds
        },
        None => centered(bounds, first),
    }
}

/// `bounds`, no larger than `area`, in its middle.
fn centered(bounds: Bounds, area: Area) -> Bounds {
    let width = bounds.width.min(area.width);
    let height = bounds.height.min(area.height);
    let middle = |start: i32, whole: u32, part: u32| {
        start.saturating_add(i32::try_from((whole - part) / 2).unwrap_or(0))
    };
    Bounds {
        x: Some(middle(area.x, area.width, width)),
        y: Some(middle(area.y, area.height, height)),
        width,
        height,
        ..bounds
    }
}

/// Where a new window opens, of the size of the one it was opened from: in the
/// middle of the first monitor that shows none of `open`, so a window for each
/// monitor needs no dragging; else set off from the one it was opened from.
fn beside(from: Bounds, open: &[Bounds], monitors: &[Area]) -> Bounds {
    let from = Bounds {
        maximized: false,
        ..from
    };
    let shows = |area: &Area| {
        open.iter().any(|window| {
            let (Some(x), Some(y)) = (window.x, window.y) else {
                return false;
            };
            area.contains(
                i64::from(x) + i64::from(window.width) / 2,
                i64::from(y) + i64::from(window.height) / 2,
            )
        })
    };
    let (Some(x), Some(y)) = (from.x, from.y) else {
        return fitted(from, monitors);
    };
    match monitors.iter().find(|area| !shows(area)) {
        Some(area) => centered(from, *area),
        None => fitted(
            Bounds {
                x: Some(x.saturating_add(CASCADE)),
                y: Some(y.saturating_add(CASCADE)),
                ..from
            },
            monitors,
        ),
    }
}

/// What a window answers something asked of it.
#[derive(Default)]
struct Answer {
    /// Why it could not.
    error: Option<String>,
    /// It is still sending or attaching something that is nowhere else.
    unsettled: bool,
    /// The edits it has had no answer to.
    left: Option<String>,
}

/// Something asked of `window`: who waits to know it heard, and who waits for
/// its answer. Dropped, and so answered by nobody, once that window loads anew
/// or ends.
struct Ask {
    window: String,
    heard: Option<oneshot::Sender<()>>,
    done: oneshot::Sender<Answer>,
}

/// The app's windows, as this process knows them.
pub struct Windows {
    path: PathBuf,
    open: Mutex<Layout>,
    /// The windows' labels, the one used last at the end.
    recent: Mutex<Vec<String>>,
    /// The windows whose interface has loaded, and those that were revealed.
    loaded: Mutex<HashSet<String>>,
    revealed: Mutex<HashSet<String>>,
    /// The windows that follow the rows the daemon streams.
    tailing: Mutex<HashSet<String>>,
    /// The thread each window shows, as it last told the daemon.
    selections: Mutex<HashMap<String, Option<String>>>,
    saving: AtomicBool,
    writing: Mutex<()>,
    /// What was asked of windows and not yet answered, by its number.
    asks: Mutex<HashMap<u64, Ask>>,
    asked: AtomicU64,
    /// The windows asked to close that have not said they heard.
    closing: Mutex<HashSet<String>>,
    /// The windows on their way out, which take on nothing from another.
    ending: Mutex<HashSet<String>>,
    /// Held while one window hands over its edits and ends.
    handing: tokio::sync::Mutex<()>,
    /// What waits for a window to load, by its label.
    waiting: Mutex<HashMap<String, Vec<(String, Value)>>>,
    /// Where each folder a launch named opens, in the order the daemon is
    /// asked for them: the window opened for it, or else the one used last.
    launches: Mutex<VecDeque<Option<String>>>,
    launching: tokio::sync::Mutex<()>,
    /// The window each file watched is shown in, by the watch's token.
    watches: Mutex<HashMap<String, String>>,
    /// The windows that still hold a part of the local history deleted.
    forgets: Mutex<HashSet<String>>,
}

impl Windows {
    /// The windows kept under `root`, and those this launch opens.
    pub fn restore(root: &Path) -> (Self, Vec<Opening>) {
        let path = root.join("windows.json");
        let layout = read(&path);
        let active = layout.active.clone();
        let promoted = !layout.windows.iter().any(|window| window.label == MAIN)
            && layout
                .windows
                .iter()
                .find(|window| is_app(&window.label))
                .is_some_and(|window| window.label == active);
        let openings = layout.openings();
        let mut recent: Vec<String> = openings
            .iter()
            .rev()
            .map(|window| window.label.clone())
            .collect();
        let last = if promoted { MAIN.to_owned() } else { active };
        if let Some(at) = recent.iter().position(|label| *label == last) {
            let last = recent.remove(at);
            recent.push(last);
        }
        let open = Layout {
            active: recent.last().cloned().unwrap_or_default(),
            windows: openings.iter().map(Saved::of).collect(),
        };
        let windows = Self {
            path,
            open: Mutex::new(open),
            recent: Mutex::new(recent),
            loaded: Mutex::default(),
            revealed: Mutex::default(),
            tailing: Mutex::default(),
            selections: Mutex::default(),
            saving: AtomicBool::new(false),
            writing: Mutex::default(),
            asks: Mutex::default(),
            asked: AtomicU64::new(0),
            closing: Mutex::default(),
            ending: Mutex::default(),
            handing: tokio::sync::Mutex::new(()),
            waiting: Mutex::default(),
            launches: Mutex::default(),
            launching: tokio::sync::Mutex::new(()),
            watches: Mutex::default(),
            forgets: Mutex::default(),
        };
        (windows, openings)
    }

    /// The windows there are, those still to open at launch included.
    fn labels(&self) -> Vec<String> {
        let open = self.open.lock();
        open.windows
            .iter()
            .map(|window| window.label.clone())
            .collect()
    }

    fn add(&self, opening: &Opening) {
        self.open.lock().windows.push(Saved::of(opening));
        self.used(&opening.label);
    }

    fn remove(&self, label: &str) {
        self.recent.lock().retain(|recent| recent != label);
        let last = self.recent.lock().last().cloned().unwrap_or_default();
        {
            let mut open = self.open.lock();
            open.windows.retain(|window| window.label != label);
            open.active = last;
        }
        self.loaded.lock().remove(label);
        self.revealed.lock().remove(label);
        self.tailing.lock().remove(label);
        self.selections.lock().remove(label);
        self.closing.lock().remove(label);
        self.ending.lock().remove(label);
        self.forget_asks(label);
        self.waiting.lock().remove(label);
        self.forgets.lock().remove(label);
    }

    /// `label`, an app window or a browser tab's page over one, has the
    /// keyboard: the app window, if it is now the one used last and was not.
    fn came_forward<'a>(&self, label: &'a str) -> Option<&'a str> {
        let window = crate::browser::owner(label);
        if self.is_last(window) || !self.labels().iter().any(|open| open == window) {
            return None;
        }
        self.used(window);
        Some(window)
    }

    /// The window labelled `label` is the one used last.
    fn used(&self, label: &str) {
        let mut recent = self.recent.lock();
        recent.retain(|other| other != label);
        recent.push(label.to_owned());
        drop(recent);
        label.clone_into(&mut self.open.lock().active);
    }

    /// Keeps `value` under `key` for `label`, or drops it; whether that changed anything.
    fn keep(&self, label: &str, key: String, value: Option<String>) -> bool {
        let mut open = self.open.lock();
        let Some(window) = open.windows.iter_mut().find(|window| window.label == label) else {
            return false;
        };
        match value {
            Some(value) => window.state.insert(key, value.clone()) != Some(value),
            None => window.state.remove(&key).is_some(),
        }
    }

    fn write(&self) {
        // One at a time, each of the layout as it then is: they share a
        // temporary file, and an older one must not land last.
        let _writing = self.writing.lock();
        let layout = self.open.lock().clone();
        if let Err(error) = write(&self.path, &layout) {
            error!(error = %format!("{error:#}"), "saving the open windows");
        }
    }

    pub fn is_loaded(&self, label: &str) -> bool {
        self.loaded.lock().contains(label)
    }

    pub fn any_loaded(&self) -> bool {
        !self.loaded.lock().is_empty()
    }

    pub fn any_revealed(&self) -> bool {
        !self.revealed.lock().is_empty()
    }

    pub fn is_revealed(&self, label: &str) -> bool {
        self.revealed.lock().contains(label)
    }

    pub fn set_revealed(&self, label: &str) {
        self.revealed.lock().insert(label.to_owned());
    }

    /// Whether `label` is the window used last.
    pub fn is_last(&self, label: &str) -> bool {
        self.recent.lock().last().is_some_and(|last| last == label)
    }

    pub fn set_loaded(&self, label: &str, loaded: bool) {
        if loaded {
            self.loaded.lock().insert(label.to_owned());
        } else {
            self.loaded.lock().remove(label);
            self.tailing.lock().remove(label);
            self.forget_asks(label);
        }
    }

    /// Keeps `event` until `label` loads; gives it back if it has.
    fn hold(&self, label: &str, event: &str, payload: Value) -> Option<Value> {
        let mut waiting = self.waiting.lock();
        if self.is_loaded(label) {
            return Some(payload);
        }
        waiting
            .entry(label.to_owned())
            .or_default()
            .push((event.to_owned(), payload));
        None
    }

    /// The window opened for the folder the daemon opened next, which may not
    /// be built yet; none once it closed, or where none was opened for it.
    fn launch_destination(&self) -> Option<String> {
        let label = self.launches.lock().pop_front().flatten()?;
        self.labels().contains(&label).then_some(label)
    }

    /// `label` has loaded, and hears from now on; what waited for that.
    fn release(&self, label: &str) -> Vec<(String, Value)> {
        let mut waiting = self.waiting.lock();
        self.set_loaded(label, true);
        waiting.remove(label).unwrap_or_default()
    }

    /// `label` watches a file by `token`; false, watching nothing, once that
    /// window has closed.
    pub fn watches(&self, label: &str, token: &str) -> bool {
        let mut watches = self.watches.lock();
        let open = self.labels().iter().any(|open| open == label);
        if open {
            watches.insert(token.to_owned(), label.to_owned());
        }
        open
    }

    pub fn is_watching(&self, token: &str) -> bool {
        self.watches.lock().contains_key(token)
    }

    pub fn unwatches(&self, token: &str) {
        self.watches.lock().remove(token);
    }

    /// The tokens of the files `label` watched, which it no longer does.
    fn take_watches(&self, label: &str) -> Vec<String> {
        let mut watches = self.watches.lock();
        let (gone, kept) = watches.drain().partition(|(_, window)| window == label);
        *watches = kept;
        let gone: HashMap<String, String> = gone;
        gone.into_keys().collect()
    }

    fn forget_asks(&self, label: &str) {
        self.asks.lock().retain(|_, ask| ask.window != label);
    }

    /// `label` follows the rows the daemon streams from now on; whether another
    /// window does already.
    pub fn joins_tail(&self, label: &str) -> bool {
        let mut tailing = self.tailing.lock();
        tailing.insert(label.to_owned());
        tailing.len() > 1
    }

    /// Asks the window labelled `label` something, by the number its answer names.
    fn ask(&self, label: &str) -> (u64, oneshot::Receiver<()>, oneshot::Receiver<Answer>) {
        let ask = self.asked.fetch_add(1, Ordering::Relaxed) + 1;
        let (heard, hears) = oneshot::channel();
        let (done, finishes) = oneshot::channel();
        self.asks.lock().insert(
            ask,
            Ask {
                window: label.to_owned(),
                heard: Some(heard),
                done,
            },
        );
        (ask, hears, finishes)
    }

    /// Remembers that `label` shows `thread`; whether the daemon should hear it
    /// now. It knows of one thread on screen, which it marks read and holds
    /// the alerts of: the thread of the window used last.
    pub fn selects(&self, label: &str, thread: Option<String>) -> bool {
        self.selections.lock().insert(label.to_owned(), thread);
        self.is_last(label)
    }

    /// The thread `label` shows, if it said.
    fn selection(&self, label: &str) -> Option<Option<String>> {
        self.selections.lock().get(label).cloned()
    }
}

impl Saved {
    fn of(opening: &Opening) -> Self {
        Self {
            label: opening.label.clone(),
            // `main` keeps its own in web storage.
            state: if opening.label == MAIN {
                State::new()
            } else {
                opening.state.clone()
            },
            bounds: opening.bounds,
        }
    }
}

/// Every open window of the app, the one used last first.
fn all(app: &AppHandle) -> Vec<WebviewWindow> {
    let recent = app
        .try_state::<Windows>()
        .map(|windows| windows.recent.lock().clone())
        .unwrap_or_default();
    recent
        .iter()
        .rev()
        .filter_map(|label| app.get_webview_window(label))
        .collect()
}

/// The window used last, which a menu, the tray or a link acts on: one on
/// screen before one that was closed to the tray.
pub fn active(app: &AppHandle) -> Option<WebviewWindow> {
    let windows = all(app);
    windows
        .iter()
        .find(|window| window.is_visible().unwrap_or(false))
        .or_else(|| windows.first())
        .cloned()
}

/// Sends `event` to the window labelled `label` alone. Only a listener that
/// names its own window as the target keeps to that (`src/windowEvents.ts`):
/// Tauri gives one that names none every window's events.
pub fn tell<P: Serialize + Clone>(app: &AppHandle, label: &str, event: &str, payload: P) {
    if let Err(error) = app.emit_to(label, event, payload) {
        error!(%error, event, label, "telling a window");
    }
}

/// Sends `event` to the window used last alone.
pub fn tell_active<P: Serialize + Clone>(app: &AppHandle, event: &str, payload: P) {
    if let Some(window) = active(app) {
        tell(app, window.label(), event, payload);
    }
}

/// Sends `event` to the window labelled `label` once it has loaded.
fn tell_loaded(app: &AppHandle, label: &str, event: &str, payload: Value) {
    let held = app.state::<Windows>().hold(label, event, payload);
    if let Some(payload) = held {
        tell(app, label, event, payload);
    }
}

/// The window labelled `label` has loaded.
pub fn loaded(app: &AppHandle, label: &str) {
    for (event, payload) in app.state::<Windows>().release(label) {
        tell(app, label, &event, payload);
    }
}

/// Opens the folder a launch named, `path`, in the window labelled `label`, or
/// else in the one used last.
pub async fn open_project(app: &AppHandle, path: &Path, label: Option<String>) {
    let windows = app.state::<Windows>();
    let _launching = windows.launching.lock().await;
    windows.launches.lock().push_back(label);
    let result = app
        .state::<crate::app::Hub>()
        .0
        .request(river_pilot_core::session::Request::Backend {
            method: "open_project".to_owned(),
            params: serde_json::json!({ "path": path }),
        })
        .await;
    if let Err(error) = result {
        windows.launches.lock().pop_back();
        error!(path = %path.display(), error = %format!("{error:#}"), "opening the launch project");
    }
}

/// The daemon opened the folder a launch named.
pub fn project_opened(app: &AppHandle, event: &str, payload: Value) {
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    let label = windows
        .launch_destination()
        .or_else(|| active(app).map(|window| window.label().to_owned()));
    if let Some(label) = label {
        tell_loaded(app, &label, event, payload);
    }
}

/// Sends `event` to every window of the app but `label`.
pub fn tell_others<P: Serialize + Clone>(app: &AppHandle, label: &str, event: &str, payload: P) {
    for window in all(app) {
        if window.label() != label {
            tell(app, window.label(), event, payload.clone());
        }
    }
}

/// Writes `windows.json` soon, once for the changes until then.
fn save_soon(app: &AppHandle) {
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    if windows.saving.swap(true, Ordering::AcqRel) {
        return;
    }
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(SAVE_AFTER).await;
        let saved = tokio::task::spawn_blocking(move || {
            let windows = app.state::<Windows>();
            windows.saving.store(false, Ordering::Release);
            windows.write();
        })
        .await;
        if let Err(error) = saved {
            error!(%error, "saving the open windows");
        }
    });
}

/// Writes `windows.json` now, as the app quits: every window open is one the
/// next launch opens.
pub fn save_now(app: &AppHandle) {
    if let Some(windows) = app.try_state::<Windows>() {
        windows.write();
    }
}

/// Whether this session places its windows itself, and reports every window
/// at the origin: a Wayland one. Read on the main thread, as the first window
/// shows (`place`).
#[cfg(target_os = "linux")]
static COMPOSITOR_PLACES: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

#[cfg(target_os = "linux")]
fn compositor_places(_window: &WebviewWindow) -> bool {
    COMPOSITOR_PLACES.get().copied().unwrap_or(false)
}

#[cfg(not(target_os = "linux"))]
fn compositor_places(_window: &WebviewWindow) -> bool {
    false
}

/// Where `window` is. A maximized or full-screen window keeps the bounds it
/// had before, `last`, which it goes back to.
fn bounds(window: &WebviewWindow, last: Option<Bounds>) -> Option<Bounds> {
    let maximized = window.is_maximized().unwrap_or(false);
    if (maximized || window.is_fullscreen().unwrap_or(false))
        && let Some(last) = last
    {
        return Some(Bounds { maximized, ..last });
    }
    let size = window.inner_size().ok()?;
    if size.width == 0 || size.height == 0 {
        return last;
    }
    let position = if compositor_places(window) {
        None
    } else {
        window.outer_position().ok()
    };
    Some(Bounds {
        x: position.map(|position| position.x),
        y: position.map(|position| position.y),
        width: size.width,
        height: size.height,
        maximized,
    })
}

/// The monitors' work areas, the primary one first.
fn areas(window: &WebviewWindow) -> Vec<Area> {
    let primary = window.primary_monitor().ok().flatten();
    let primary = primary.as_ref().map(|monitor| *monitor.position());
    let mut monitors = window.available_monitors().unwrap_or_default();
    monitors.sort_by_key(|monitor| {
        let at = *monitor.position();
        (Some(at) != primary, at.x, at.y)
    });
    monitors
        .iter()
        .map(|monitor| {
            let area = monitor.work_area();
            Area {
                x: area.position.x,
                y: area.position.y,
                width: area.size.width,
                height: area.size.height,
            }
        })
        .collect()
}

/// Puts `window` at `bounds`. The window manager may still place it elsewhere.
fn put(window: &WebviewWindow, bounds: Bounds) {
    let mut placed = window.set_size(PhysicalSize::new(bounds.width, bounds.height));
    if let (Some(x), Some(y)) = (bounds.x, bounds.y) {
        placed = placed.and_then(|()| window.set_position(PhysicalPosition::new(x, y)));
    }
    if bounds.maximized {
        placed = placed.and_then(|()| window.maximize());
    }
    if let Err(error) = placed {
        warn!(%error, label = window.label(), "placing a window");
    }
}

/// Puts a window about to be shown where it was, on the monitors there are now.
pub fn place(window: &WebviewWindow) {
    #[cfg(target_os = "linux")]
    COMPOSITOR_PLACES.get_or_init(|| {
        use gtk::prelude::{DisplayExtManual, WidgetExt};
        window
            .gtk_window()
            .is_ok_and(|window| window.display().backend().is_wayland())
    });
    let app = window.app_handle();
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    let saved = windows
        .open
        .lock()
        .windows
        .iter()
        .find(|saved| saved.label == window.label())
        .and_then(|saved| saved.bounds);
    if let Some(bounds) = saved.filter(|bounds| bounds.width > 0 && bounds.height > 0) {
        put(window, fitted(bounds, &areas(window)));
    }
}

/// The window labelled `label` was moved or resized.
pub fn moved(app: &AppHandle, label: &str) {
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    // Until it is shown a window is where it was built, not where it was left.
    if !windows.is_revealed(label) {
        return;
    }
    let Some(window) = app.get_webview_window(label) else {
        return;
    };
    if !window.is_visible().unwrap_or(false) || window.is_minimized().unwrap_or(false) {
        return;
    }
    let last = windows
        .open
        .lock()
        .windows
        .iter()
        .find(|saved| saved.label == label)
        .and_then(|saved| saved.bounds);
    let now = bounds(&window, last);
    if now == last {
        return;
    }
    if let Some(saved) = windows
        .open
        .lock()
        .windows
        .iter_mut()
        .find(|saved| saved.label == label)
    {
        saved.bounds = now;
    }
    save_soon(app);
}

/// The window labelled `label`, or the one whose browser tab's page that is,
/// came forward: what acts on one window acts on it, and its thread is the one
/// the daemon takes to be on screen.
pub fn focused(app: &AppHandle, label: &str) {
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    let Some(label) = windows.came_forward(label) else {
        return;
    };
    save_soon(app);
    show_selection(app, label);
    #[cfg(target_os = "macos")]
    crate::app::show_menus(app, label);
}

/// Has a window that shows `thread` be the one acted on, if one does: a click
/// on an alert of it then goes to the monitor it is on already.
pub fn prefer(app: &AppHandle, thread: &str) {
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    let shown = all(app).into_iter().find(|window| {
        windows
            .selection(window.label())
            .flatten()
            .is_some_and(|shown| shown == thread)
            && window.is_visible().unwrap_or(false)
    });
    if let Some(window) = shown {
        focused(app, window.label());
    }
}

/// Tells the daemon that the thread `label` shows is the one on screen.
fn show_selection(app: &AppHandle, label: &str) {
    let Some(id) = app.state::<Windows>().selection(label) else {
        return;
    };
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        let Some(hub) = app.try_state::<crate::app::Hub>() else {
            return;
        };
        let action = river_pilot_core::action::Action::SelectThread { id };
        if let Err(error) = hub
            .0
            .request(river_pilot_core::session::Request::Act { action })
            .await
        {
            debug!(error = %format!("{error:#}"), "telling the daemon which window came forward");
        }
    });
}

/// Opens another window, on `thread` if given. With every window closed to the
/// tray, the one used last comes back instead: that is the one missing.
/// Returns the label of the window it opens.
pub fn open(app: &AppHandle, thread: Option<String>) -> Option<String> {
    let windows = app.try_state::<Windows>()?;
    let from = active(app)?;
    let visible = from.is_visible().unwrap_or(false);
    if !visible && thread.is_none() {
        crate::app::focus(app);
        return None;
    }
    let shown: Vec<Bounds> = all(app)
        .iter()
        .filter(|window| window.is_visible().unwrap_or(false))
        .filter_map(|window| bounds(window, None))
        .collect();
    let opening = Opening {
        label: format!("{PREFIX}{}", uuid::Uuid::new_v4().simple()),
        state: thread
            .map(|thread| State::from([(SELECTED.to_owned(), thread)]))
            .unwrap_or_default(),
        bounds: bounds(&from, None).map(|from_bounds| beside(from_bounds, &shown, &areas(&from))),
        promoted: false,
    };
    let label = opening.label.clone();
    windows.add(&opening);
    save_soon(app);
    crate::app::open_window(app, opening);
    Some(label)
}

/// Forgets a window that could not be built.
pub fn failed(app: &AppHandle, label: &str) {
    if let Some(windows) = app.try_state::<Windows>() {
        windows.remove(label);
        save_soon(app);
    }
}

/// Opens a window of its own, on `thread` if given.
#[tauri::command]
pub async fn new_window(app: AppHandle, thread: Option<String>) {
    open(&app, thread);
}

/// Keeps `value` under `key` for the window that calls, or drops it.
#[tauri::command]
pub fn window_keep(window: WebviewWindow, key: String, value: Option<String>) {
    let app = window.app_handle();
    if app.state::<Windows>().keep(window.label(), key, value) {
        save_soon(app);
    }
}

/// Local history was deleted, from the window labelled `label`: what every
/// window kept names it, and any other window still shows it, so it loads anew.
pub fn forget_history(app: &AppHandle, label: &str) {
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    for window in &mut windows.open.lock().windows {
        window.state.clear();
    }
    for window in all(app) {
        if window.label() != label {
            windows.forgets.lock().insert(window.label().to_owned());
        }
    }
    windows.write();
    tell_others(app, label, "river-pilot-history-cleared", ());
}

/// Whether the window that calls loads after `forget_history`, once.
#[tauri::command]
pub fn window_forgets(window: WebviewWindow, windows: tauri::State<'_, Windows>) -> bool {
    windows.forgets.lock().remove(window.label())
}

/// Whether closing `label` leaves another window on screen, so that it closes
/// for good rather than to the tray.
pub fn others_visible(app: &AppHandle, label: &str) -> bool {
    all(app)
        .iter()
        .any(|window| window.label() != label && window.is_visible().unwrap_or(false))
}

/// Closes one of several windows. It leaves the screen at once, saves what was
/// typed in it, and then ends (`window_closed`); one that cannot save comes back.
pub fn close(app: &AppHandle, label: &str) {
    let Some(windows) = app.try_state::<Windows>() else {
        return;
    };
    let Some(window) = app.get_webview_window(label) else {
        return;
    };
    crate::browser::set_hidden(app, label, true);
    if let Err(error) = window.hide() {
        error!(%error, label, "hiding a window that closes");
    }
    if !windows.is_loaded(label) {
        end(app, label);
        return;
    }
    windows.closing.lock().insert(label.to_owned());
    windows.ending.lock().insert(label.to_owned());
    tell(app, label, "river-pilot-close-window", ());
    let (app, label) = (app.clone(), label.to_owned());
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(HEAR).await;
        if app.state::<Windows>().closing.lock().remove(&label) {
            warn!(label, "a window that closes did not answer");
            come_back(&app, &label);
        }
    });
}

fn come_back(app: &AppHandle, label: &str) {
    if let Some(windows) = app.try_state::<Windows>() {
        windows.ending.lock().remove(label);
    }
    let Some(window) = app.get_webview_window(label) else {
        return;
    };
    if let Err(error) = window.show() {
        error!(%error, label, "showing a window that could not close");
    }
    crate::browser::set_hidden(app, label, false);
}

/// The window that calls heard that it closes and is saving.
#[tauri::command]
pub fn window_close_heard(window: WebviewWindow) {
    window
        .app_handle()
        .state::<Windows>()
        .closing
        .lock()
        .remove(window.label());
}

/// The window that calls has saved what was typed in it (`saved`) and ends, or
/// could not and comes back. Another window takes on the edits it has had no
/// answer to first; with none to take them, it comes back too.
#[tauri::command]
pub async fn window_closed(app: AppHandle, window: WebviewWindow, saved: bool) {
    let label = window.label();
    let windows = app.state::<Windows>();
    let _handing = windows.handing.lock().await;
    // Another may have closed to the tray meanwhile: this one is then the last.
    if saved && all(&app).len() > 1 && hand_over(&app, label).await {
        end(&app, label);
    } else {
        come_back(&app, label);
    }
}

/// Asks `label` for `event`'s answer, for as long as `HEAR`.
async fn answer<P: Serialize + Clone>(
    app: &AppHandle,
    label: &str,
    event: &str,
    payload: impl FnOnce(u64) -> P,
) -> Option<Answer> {
    let windows = app.state::<Windows>();
    let (ask, _, done) = windows.ask(label);
    tell(app, label, event, payload(ask));
    let answered = tokio::time::timeout(HEAR, done).await;
    windows.asks.lock().remove(&ask);
    answered.ok()?.ok()
}

/// Has a window that stays take on the edits `label` leaves; whether none are
/// left behind. Called with `handing` held, so what `label` leaves is all it
/// ever takes on.
async fn hand_over(app: &AppHandle, label: &str) -> bool {
    let Some(Answer { left, .. }) = answer(app, label, "river-pilot-leave-edits", |ask| ask).await
    else {
        return false;
    };
    let Some(left) = left else {
        return true;
    };
    let windows = app.state::<Windows>();
    let Some(to) = all(app).into_iter().find(|window| {
        windows.is_loaded(window.label()) && !windows.ending.lock().contains(window.label())
    }) else {
        return false;
    };
    answer(
        app,
        to.label(),
        "river-pilot-adopt-edits",
        |ask| serde_json::json!({ "ask": ask, "left": left }),
    )
    .await
    .is_some_and(|answer| answer.error.is_none())
}

/// Ends the window labelled `label`, with its browser tabs' pages.
fn end(app: &AppHandle, label: &str) {
    crate::browser::forget_window(app, label);
    if let Some(windows) = app.try_state::<Windows>() {
        // Gone first, so it can watch nothing more.
        windows.remove(label);
        for token in windows.take_watches(label) {
            crate::app::unwatch(app, token);
        }
    }
    let (handle, gone) = (app.clone(), label.to_owned());
    tauri::async_runtime::spawn(async move {
        crate::update::release_restart(&handle, &gone, None).await;
    });
    crate::app::forget_window(app, label);
    let next = active(app).map(|window| window.label().to_owned());
    if let Some(next) = next {
        show_selection(app, &next);
        #[cfg(target_os = "macos")]
        crate::app::show_menus(app, &next);
    }
    if let Some(window) = app.get_webview_window(label)
        && let Err(error) = retire(&window)
    {
        error!(error = %format!("{error:#}"), label, "closing a window");
    }
    save_soon(app);
}

/// Takes a window that ended off the screen for good. macOS's full screen and
/// Edit menu hold on to the first window, so there it stays, off screen, until
/// the app quits: its interface is unloaded, or it would go on reading files
/// and writing drafts for a window that is closed.
fn retire(window: &WebviewWindow) -> Result<()> {
    if cfg!(target_os = "macos") && window.label() == MAIN {
        window.navigate("about:blank".parse()?)?;
    } else {
        window.destroy()?;
    }
    Ok(())
}

/// Why quitting may lose something a window holds.
#[derive(Clone, Copy)]
enum AtRisk {
    /// It stopped answering.
    Silent,
    /// It is still sending a message or attaching a file.
    Unsettled,
}

/// Has every loaded window but `label` save what was typed in it, as the app
/// is about to quit. One that says it cannot stops the quit and comes forward.
/// Where one no longer answers, or has yet to send something, the user says
/// whether to quit without it.
pub async fn save_others(app: &AppHandle, label: &str) -> Result<()> {
    let Some(windows) = app.try_state::<Windows>() else {
        return Ok(());
    };
    let mut waits = Vec::new();
    for window in all(app) {
        if window.label() == label || !windows.is_loaded(window.label()) {
            continue;
        }
        let (ask, heard, done) = windows.ask(window.label());
        tell(app, window.label(), "river-pilot-save-window", ask);
        waits.push((ask, window, heard, done));
    }
    let deadline = tokio::time::Instant::now() + HEAR;
    let mut failed = None;
    let mut at_risk = None;
    for (ask, window, heard, done) in waits {
        let hears = matches!(tokio::time::timeout_at(deadline, heard).await, Ok(Ok(())));
        let answered = if hears {
            tokio::time::timeout(SAVE, done).await.ok()
        } else {
            None
        };
        windows.asks.lock().remove(&ask);
        match answered {
            Some(Ok(Answer {
                error: Some(error), ..
            })) => failed = Some((window, error)),
            Some(Ok(Answer {
                unsettled: true, ..
            })) => {
                at_risk = at_risk.or(Some(AtRisk::Unsettled));
            }
            Some(Ok(_)) => {}
            Some(Err(_)) | None => {
                warn!(label = window.label(), "a window did not answer the quit");
                at_risk = Some(AtRisk::Silent);
            }
        }
    }
    if let Some((window, error)) = failed {
        if let Err(error) = window.show().and_then(|()| window.set_focus()) {
            error!(%error, "showing the window that could not save");
        }
        return Err(anyhow::anyhow!(error))
            .context("Another window could not save what was typed in it");
    }
    if let Some(risk) = at_risk {
        anyhow::ensure!(
            quit_anyway(app, risk).await,
            "Another window holds something that is not saved"
        );
    }
    Ok(())
}

/// Asks whether to quit without what a window holds that is not on disk.
async fn quit_anyway(app: &AppHandle, risk: AtRisk) -> bool {
    use tauri_plugin_dialog::{DialogExt, MessageDialogButtons, MessageDialogKind};
    if river_pilot_core::agent::hands_off() {
        return false;
    }
    let message = match risk {
        AtRisk::Silent => {
            "Another River Pilot window did not answer, so River Pilot could not save what was typed in it.\n\nQuit anyway? Text typed there since a draft was last saved will be lost."
        }
        AtRisk::Unsettled => {
            "Another River Pilot window is still sending a message or attaching a file.\n\nQuit anyway? What it has not finished will be lost."
        }
    };
    let (answer, answered) = oneshot::channel();
    app.dialog()
        .message(message)
        .title("Quit")
        .kind(MessageDialogKind::Warning)
        .buttons(MessageDialogButtons::OkCancelCustom(
            "Quit Anyway".to_owned(),
            "Cancel".to_owned(),
        ))
        .show(move |confirmed| {
            let _ = answer.send(confirmed);
        });
    answered.await.unwrap_or(false)
}

/// The window that calls heard what `ask` asks of it, and is doing it.
#[tauri::command]
pub fn window_save_heard(windows: tauri::State<'_, Windows>, ask: u64) {
    let heard = windows
        .asks
        .lock()
        .get_mut(&ask)
        .and_then(|ask| ask.heard.take());
    if let Some(heard) = heard {
        let _ = heard.send(());
    }
}

/// Every window there is. Any other label but the first window's is of one that
/// is gone, and is never used again.
#[tauri::command]
pub fn window_labels(windows: tauri::State<'_, Windows>) -> Vec<String> {
    windows.labels()
}

/// A window's answer to `ask` (`Answer`).
#[tauri::command]
pub fn window_saved(
    windows: tauri::State<'_, Windows>,
    ask: u64,
    error: Option<String>,
    unsettled: Option<bool>,
    left: Option<String>,
) {
    if let Some(ask) = windows.asks.lock().remove(&ask) {
        let _ = ask.done.send(Answer {
            error,
            unsettled: unsettled.unwrap_or(false),
            left,
        });
    }
}

/// The windows' browser tabs, by the window that shows them.
#[derive(Default)]
pub struct PerWindow<T>(Mutex<HashMap<String, Arc<T>>>);

impl<T> PerWindow<T> {
    /// What belongs to `label`, made by `make` the first time.
    pub fn of(&self, label: &str, make: impl FnOnce() -> T) -> Arc<T> {
        self.0
            .lock()
            .entry(label.to_owned())
            .or_insert_with(|| Arc::new(make()))
            .clone()
    }

    pub fn remove(&self, label: &str) -> Option<Arc<T>> {
        self.0.lock().remove(label)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEFT: Area = Area {
        x: -1920,
        y: 0,
        width: 1920,
        height: 1080,
    };
    const MIDDLE: Area = Area {
        x: 0,
        y: 0,
        width: 2560,
        height: 1440,
    };
    const RIGHT: Area = Area {
        x: 2560,
        y: 0,
        width: 1920,
        height: 1080,
    };

    fn at(x: i32, y: i32, width: u32, height: u32) -> Bounds {
        Bounds {
            x: Some(x),
            y: Some(y),
            width,
            height,
            maximized: false,
        }
    }

    fn saved(label: &str, thread: &str) -> Saved {
        Saved {
            label: label.to_owned(),
            state: State::from([(SELECTED.to_owned(), thread.to_owned())]),
            bounds: None,
        }
    }

    #[test]
    fn a_window_opens_where_it_was_on_each_monitor() {
        for bounds in [
            at(-1800, 40, 1440, 920),
            at(100, 100, 1440, 920),
            at(2600, 0, 1800, 1080),
        ] {
            assert_eq!(fitted(bounds, &[MIDDLE, LEFT, RIGHT]), bounds);
        }
    }

    #[test]
    fn a_window_of_an_unplugged_monitor_opens_on_the_primary_one() {
        let moved = fitted(at(2600, 40, 1440, 920), &[MIDDLE, LEFT]);
        assert_eq!(moved, at(560, 260, 1440, 920));
        // Its title bar above every monitor is as far out of reach.
        assert_eq!(
            fitted(at(100, -900, 1440, 920), &[MIDDLE]),
            at(560, 260, 1440, 920)
        );
    }

    #[test]
    fn a_window_is_no_larger_than_its_monitor() {
        assert_eq!(
            fitted(at(2560, 0, 2560, 1440), &[MIDDLE, RIGHT]),
            at(2560, 0, 1920, 1080)
        );
        let sized = Bounds {
            width: 4000,
            height: 3000,
            ..Bounds::default()
        };
        let sized = fitted(sized, &[RIGHT]);
        assert_eq!((sized.x, sized.width, sized.height), (None, 1920, 1080));
    }

    #[test]
    fn new_windows_fill_the_monitors_before_they_overlap() {
        let monitors = [MIDDLE, LEFT, RIGHT];
        let first = at(560, 260, 1440, 920);
        let second = beside(first, &[first], &monitors);
        assert_eq!(second, at(-1680, 80, 1440, 920));
        let third = beside(first, &[first, second], &monitors);
        assert_eq!(third, at(2800, 80, 1440, 920));
        assert_eq!(
            beside(first, &[first, second, third], &monitors),
            at(596, 296, 1440, 920)
        );
    }

    #[test]
    fn a_launch_opens_main_first_and_every_other_window_as_it_was() {
        let layout = Layout {
            windows: vec![
                saved("window-a", "a"),
                saved(MAIN, ""),
                saved("window-b", "b"),
                saved("window-b", "twice"),
                saved("browser-x", "not a window of the app"),
            ],
            active: "window-b".to_owned(),
        };
        let labels: Vec<String> = layout
            .openings()
            .into_iter()
            .map(|window| window.label)
            .collect();
        assert_eq!(labels, [MAIN, "window-a", "window-b"]);
        assert_eq!(Layout::default().openings().len(), 1);
    }

    #[test]
    fn without_main_the_first_window_opens_as_main_with_what_it_kept() -> Result<()> {
        let root = tempfile::tempdir()?;
        write(
            &root.path().join("windows.json"),
            &Layout {
                windows: vec![saved("window-a", "a"), saved("window-b", "b")],
                active: "window-a".to_owned(),
            },
        )?;
        let (windows, openings) = Windows::restore(root.path());
        assert_eq!(openings[0].label, MAIN);
        assert_eq!(openings[0].state[SELECTED], "a");
        assert_eq!(openings[1].label, "window-b");
        assert_eq!(windows.recent.lock().last().map(String::as_str), Some(MAIN));
        Ok(())
    }

    #[test]
    fn a_window_keeps_its_own_thread_and_a_closed_one_is_forgotten() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        for (label, thread) in [("window-a", "a"), ("window-b", "b")] {
            windows.add(&Opening {
                label: label.to_owned(),
                state: State::new(),
                bounds: Some(at(1, 2, 3, 4)),
                promoted: false,
            });
            assert!(windows.keep(label, SELECTED.to_owned(), Some(thread.to_owned())));
            assert!(!windows.keep(label, SELECTED.to_owned(), Some(thread.to_owned())));
        }
        windows.remove("window-a");
        windows.write();
        let (_, openings) = Windows::restore(root.path());
        assert_eq!(openings.len(), 2);
        assert_eq!(openings[1].state[SELECTED], "b");
        assert_eq!(openings[1].bounds, Some(at(1, 2, 3, 4)));
        Ok(())
    }

    #[test]
    fn a_file_that_does_not_read_opens_one_window() -> Result<()> {
        let root = tempfile::tempdir()?;
        fs_err::write(root.path().join("windows.json"), b"{\"windows\": [")?;
        let (_, openings) = Windows::restore(root.path());
        assert_eq!(openings.len(), 1);
        assert_eq!(openings[0].label, MAIN);
        Ok(())
    }

    #[test]
    fn a_window_joins_the_stream_another_follows_until_it_loads_again() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        assert!(!windows.joins_tail(MAIN));
        assert!(!windows.joins_tail(MAIN));
        // Before either has said it loaded.
        assert!(windows.joins_tail("window-a"));
        windows.set_loaded(MAIN, false);
        assert!(!windows.joins_tail("window-a"));
        windows.remove("window-a");
        assert!(!windows.joins_tail(MAIN));
        Ok(())
    }

    #[test]
    fn what_was_asked_of_a_window_ends_with_the_page_that_heard_it() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        let (_, _, mut reloaded) = windows.ask("window-a");
        let (_, _, mut closed) = windows.ask("window-b");
        let (_, _, mut stays) = windows.ask(MAIN);
        windows.set_loaded("window-a", false);
        windows.remove("window-b");
        for gone in [&mut reloaded, &mut closed] {
            assert_eq!(
                gone.try_recv().err(),
                Some(oneshot::error::TryRecvError::Closed)
            );
        }
        assert_eq!(
            stays.try_recv().err(),
            Some(oneshot::error::TryRecvError::Empty)
        );
        Ok(())
    }

    #[test]
    fn writes_at_once_leave_a_layout_that_reads() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        std::thread::scope(|scope| {
            for each in 0..4 {
                let windows = &windows;
                scope.spawn(move || {
                    for turn in 0..50 {
                        let value = "x".repeat(each * 1000 + turn);
                        windows.keep(MAIN, SELECTED.to_owned(), Some(value));
                        windows.write();
                    }
                });
            }
        });
        let kept: Layout =
            serde_json::from_slice(&fs_err::read(root.path().join("windows.json"))?)?;
        assert_eq!(kept, *windows.open.lock());
        Ok(())
    }

    #[test]
    fn what_is_sent_to_a_window_waits_for_it_to_load() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        let project = serde_json::json!({ "threads": ["a"] });
        assert_eq!(windows.hold("window-a", "open", project.clone()), None);
        windows.set_loaded(MAIN, true);
        assert_eq!(
            windows.hold(MAIN, "open", project.clone()),
            Some(project.clone())
        );
        assert_eq!(
            windows.release("window-a"),
            [("open".to_owned(), project.clone())]
        );
        assert_eq!(windows.release("window-a"), []);
        assert_eq!(
            windows.hold("window-a", "open", project.clone()),
            Some(project)
        );
        Ok(())
    }

    #[test]
    fn the_keyboard_in_a_browser_page_is_in_the_window_it_is_over() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        windows.add(&Opening {
            label: "window-a".to_owned(),
            state: State::new(),
            bounds: None,
            promoted: false,
        });
        assert_eq!(windows.came_forward("window-a"), None);
        // From the second window straight into a page over the first, and back.
        assert_eq!(windows.came_forward("browser-tab"), Some(MAIN));
        assert!(windows.is_last(MAIN));
        assert_eq!(windows.came_forward(MAIN), None);
        assert_eq!(
            windows.came_forward("browser-window-a:tab"),
            Some("window-a")
        );
        // A page that outlives its window for a moment brings back nothing.
        windows.remove("window-a");
        assert_eq!(windows.came_forward("browser-window-a:tab"), None);
        assert!(windows.is_last(MAIN));
        Ok(())
    }

    #[test]
    fn a_launch_goes_to_its_window_before_that_is_built() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        for label in ["window-a", "window-b"] {
            // Known from here on; its web view is built later.
            windows.add(&Opening {
                label: label.to_owned(),
                state: State::new(),
                bounds: None,
                promoted: false,
            });
        }
        windows.launches.lock().extend([
            Some("window-a".to_owned()),
            None,
            Some("window-b".to_owned()),
        ]);
        windows.remove("window-b");
        let project = serde_json::json!({ "threads": ["a"] });
        let to = windows.launch_destination();
        assert_eq!(to.as_deref(), Some("window-a"));
        assert_eq!(windows.hold("window-a", "open", project.clone()), None);
        assert_eq!(windows.release("window-a"), [("open".to_owned(), project)]);
        // One opened no window for itself, and one's has closed.
        assert_eq!(windows.launch_destination(), None);
        assert_eq!(windows.launch_destination(), None);
        assert!(windows.launches.lock().is_empty());
        Ok(())
    }

    #[test]
    fn the_files_a_window_watched_are_its_own() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        windows.add(&Opening {
            label: "window-a".to_owned(),
            state: State::new(),
            bounds: None,
            promoted: false,
        });
        assert!(windows.watches(MAIN, "one"));
        assert!(windows.watches("window-a", "two"));
        assert!(windows.watches("window-a", "three"));
        windows.unwatches("three");
        assert_eq!(windows.take_watches("window-a"), ["two"]);
        assert!(!windows.is_watching("two"));
        assert!(windows.is_watching("one"));
        // One that closed, as its link to a host comes back, watches no more.
        windows.remove(MAIN);
        assert_eq!(windows.take_watches(MAIN), ["one"]);
        assert!(!windows.watches(MAIN, "one"));
        assert!(!windows.is_watching("one"));
        Ok(())
    }

    #[test]
    fn the_daemon_hears_only_the_thread_of_the_window_used_last() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (windows, _) = Windows::restore(root.path());
        assert!(windows.selects(MAIN, Some("a".to_owned())));
        windows.add(&Opening {
            label: "window-b".to_owned(),
            state: State::new(),
            bounds: None,
            promoted: false,
        });
        assert!(windows.selects("window-b", Some("b".to_owned())));
        assert!(!windows.selects(MAIN, Some("c".to_owned())));
        windows.used(MAIN);
        assert_eq!(windows.selection(MAIN), Some(Some("c".to_owned())));
        assert!(windows.selects(MAIN, None));
        Ok(())
    }
}
