use std::collections::HashSet;

use parking_lot::Mutex;
use tauri::{AppHandle, Manager};
use tokio::sync::watch;

/// Whether the app has the keyboard, and the windows that do: going from one
/// to another, the one left may say so after the one entered.
struct FocusEvents {
    focused: watch::Sender<bool>,
    windows: Mutex<HashSet<String>>,
}

pub fn start(app: &AppHandle) {
    let (sender, _) = watch::channel(river_pilot_core::agent::test_mode());
    app.manage(FocusEvents {
        focused: sender,
        windows: Mutex::default(),
    });
}

pub fn is_focused(app: &AppHandle) -> bool {
    *app.state::<FocusEvents>().focused.borrow()
}

/// The window labelled `window` gained or lost the keyboard, or was closed;
/// whether the app has it now.
pub fn focused(app: &AppHandle, window: &str, focused: bool) -> bool {
    let events = app.state::<FocusEvents>();
    let mut windows = events.windows.lock();
    if focused {
        windows.insert(window.to_owned());
    } else {
        windows.remove(window);
    }
    let any = !windows.is_empty();
    events.focused.send_replace(any);
    any
}
