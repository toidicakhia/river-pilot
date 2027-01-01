//! The Mac's own swipe event (`NSEventTypeSwipe`), by which browsers go back
//! and forward. A trackpad sends it for three fingers, where "Swipe between
//! pages" is set to them, and a mouse's software sends it for the side
//! buttons, as a pair of which one names the direction. WebKit hands it to no
//! page, and does nothing with it in the window's web view, whose own
//! back-forward gesture is off (`app.rs`). So River Pilot hears it before the
//! web view does and tells the window, which goes Back or Forward
//! (`swipeNavigation.ts`). A two-finger swipe is scrolling instead, which the
//! window hears by itself. A browser tab's page is a window of its own, and
//! steps its own history by the event (`browser.rs`).

use std::{cell::RefCell, collections::HashMap, panic::AssertUnwindSafe, ptr::NonNull};

use anyhow::{Context, Result};
use block2::RcBlock;
use objc2::{MainThreadMarker, rc::Retained, runtime::AnyObject};
use objc2_app_kit::{NSApplication, NSEvent, NSEventMask, NSEventType, NSWindow};
use tauri::Manager;
use tracing::error;

/// The event the window takes (`swipeNavigation.ts`): whether the swipe goes back.
const EVENT: &str = "river-pilot-swipe";

thread_local! {
    /// What hears the swipes over each app window, by its label. On the main thread, where
    /// AppKit calls it.
    static HEARD: RefCell<HashMap<String, Swipes>> = RefCell::default();
}

/// Tells `window` of each swipe over it, until `forget`. Call on the main thread.
pub fn forward(window: &tauri::WebviewWindow) -> Result<()> {
    let mtm = MainThreadMarker::new().context("Swipes are heard on the main thread")?;
    let ns_window = window.ns_window().context("Reaching the NSWindow")?;
    // SAFETY: `ns_window` is the live app window, an NSWindow, on the main thread.
    let number = unsafe { &*ns_window.cast::<NSWindow>() }.windowNumber();
    let (app, label) = (window.app_handle().clone(), window.label().to_owned());
    let swipes = Swipes::over(mtm, number, move |back| {
        crate::windows::tell(&app, &label, EVENT, back);
    })?;
    HEARD.with_borrow_mut(|heard| heard.insert(window.label().to_owned(), swipes));
    Ok(())
}

/// Hears no more swipes over the window labelled `label`, which ends.
pub fn forget(app: &tauri::AppHandle, label: &str) {
    let gone = label.to_owned();
    let forgotten =
        app.run_on_main_thread(move || drop(HEARD.with_borrow_mut(|heard| heard.remove(&gone))));
    if let Err(error) = forgotten {
        error!(%error, label, "letting go of a window's swipes");
    }
}

/// Hears the swipes over one window until it is dropped.
pub struct Swipes(Retained<AnyObject>);

impl Swipes {
    /// Hands every swipe the app is sent to `hearing`.
    pub fn over(mtm: MainThreadMarker, number: isize, go: impl Fn(bool) + 'static) -> Result<Self> {
        let hear = RcBlock::new(hearing(mtm, number, go));
        // SAFETY: the block returns the event it was handed, or null.
        let monitor = unsafe {
            NSEvent::addLocalMonitorForEventsMatchingMask_handler(NSEventMask::Swipe, &hear)
        };
        monitor
            .map(Self)
            .context("AppKit gave no monitor for swipes")
    }
}

/// Calls `go` with whether it goes back for each sideways swipe over the window numbered
/// `number`, and answers null: the swipe goes no further. Any other event is answered with
/// itself and goes on as it came, and so does a swipe while a dialog of the Mac's own, such as a
/// file picker, has the window or the app.
pub fn hearing(
    mtm: MainThreadMarker,
    number: isize,
    go: impl Fn(bool) + 'static,
) -> impl Fn(NonNull<NSEvent>) -> *mut NSEvent + 'static {
    move |event| {
        // A panic may not unwind into AppKit: it is caught here, and the event goes on.
        let taken = std::panic::catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: AppKit hands the monitor a live event, alive for this call.
            let swipe = unsafe { event.as_ref() };
            let back = goes_back(swipe)
                .filter(|_| swipe.windowNumber() == number && !under_dialog(swipe, mtm));
            back.map(&go).is_some()
        }));
        match taken {
            Ok(true) => std::ptr::null_mut(),
            Ok(false) => event.as_ptr(),
            Err(payload) => {
                // Dropping it runs its destructor, which can panic in turn.
                std::mem::forget(payload);
                event.as_ptr()
            }
        }
    }
}

impl Drop for Swipes {
    fn drop(&mut self) {
        // SAFETY: the monitor AppKit gave `over`, removed once.
        unsafe { NSEvent::removeMonitor(&self.0) };
    }
}

/// Whether `event` goes back (a swipe left, as AppKit names it) or forward; `None` for one that
/// goes neither way, such as a swipe up, or the start or end that names no direction.
fn goes_back(event: &NSEvent) -> Option<bool> {
    // AppKit raises for `deltaX` asked of some other events.
    let x = (event.r#type() == NSEventType::Swipe).then(|| event.deltaX())?;
    (x != 0.0).then_some(x > 0.0)
}

/// Whether a dialog of the Mac's own keeps the window under `swipe`: AppKit holds back a click
/// or a key there, but not what a monitor hears.
fn under_dialog(swipe: &NSEvent, mtm: MainThreadMarker) -> bool {
    NSApplication::sharedApplication(mtm)
        .modalWindow()
        .is_some()
        || swipe
            .window(mtm)
            .is_some_and(|window| window.attachedSheet().is_some())
}
