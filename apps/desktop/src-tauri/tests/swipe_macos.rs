//! Swipe events sent to real AppKit windows, as a mouse's software makes them for its side
//! buttons. `harness = false`: AppKit wants the main thread. The app is not activated.

fn main() {
    #[cfg(target_os = "macos")]
    macos::entry();
}

#[cfg(target_os = "macos")]
mod macos {
    use std::{cell::RefCell, ptr::NonNull, rc::Rc};

    use objc2::{MainThreadMarker, MainThreadOnly, rc::Retained};
    use objc2_app_kit::{
        NSApplication, NSApplicationActivationPolicy, NSBackingStoreType, NSEvent, NSEventType,
        NSWindow, NSWindowStyleMask,
    };
    use objc2_core_graphics::{CGEvent, CGEventField, CGEventType, CGScrollEventUnit};
    use objc2_foundation::{NSPoint, NSRect, NSSize};
    use river_pilot_lib::swipe::{Swipes, hearing};

    const TEST: &str = "a_swipe_over_its_window_goes_one_step_and_every_other_event_goes_on";

    /// The part of the test harness's arguments `cargo test` and `cargo nextest` use.
    pub fn entry() {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let exact = args.iter().any(|arg| arg == "--exact");
        let matches = |filter: &str| {
            if exact {
                TEST == filter
            } else {
                TEST.contains(filter)
            }
        };
        let mut filters = Vec::new();
        let mut arguments = args.iter().map(String::as_str);
        while let Some(arg) = arguments.next() {
            match arg {
                "--ignored" => return,
                "--skip" => {
                    if arguments.next().is_some_and(matches) {
                        return;
                    }
                }
                "--format" | "--color" | "--test-threads" | "--logfile" => {
                    arguments.next();
                }
                filter if !filter.starts_with('-') => filters.push(filter),
                _ => {}
            }
        }
        if !filters.is_empty() && !filters.into_iter().any(matches) {
            return;
        }
        if args.iter().any(|arg| arg == "--list") {
            println!("{TEST}: test");
        } else {
            run();
        }
    }

    // `IOHIDEventTypes.h` and the private fields of a gesture `CGEvent`.
    const GESTURE: CGEventType = CGEventType(29);
    const HID_KIND: CGEventField = CGEventField(110);
    const NAVIGATION_SWIPE: i64 = 16;
    const PHASE: CGEventField = CGEventField(132);
    const BEGAN: i64 = 1;
    const ENDED: i64 = 4;
    const DIRECTION: CGEventField = CGEventField(115);
    const UP: i64 = 1;
    const LEFT: i64 = 4;
    const RIGHT: i64 = 8;
    /// The number of the window an event is for, which the window server fills in.
    const WINDOW: CGEventField = CGEventField(51);

    fn swipe(window: &NSWindow, phase: i64, direction: Option<i64>) -> Retained<NSEvent> {
        let event = CGEvent::new(None).expect("a CGEvent");
        // The type first: the fields are a gesture's.
        CGEvent::set_type(Some(&event), GESTURE);
        let number = window.windowNumber() as i64;
        for (field, value) in [
            (HID_KIND, NAVIGATION_SWIPE),
            (PHASE, phase),
            (WINDOW, number),
        ] {
            CGEvent::set_integer_value_field(Some(&event), field, value);
        }
        if let Some(direction) = direction {
            CGEvent::set_integer_value_field(Some(&event), DIRECTION, direction);
        }
        let event = NSEvent::eventWithCGEvent(&event).expect("AppKit reads the gesture");
        assert_eq!(event.r#type(), NSEventType::Swipe);
        assert_eq!(event.windowNumber(), window.windowNumber());
        event
    }

    /// A step of a two-finger swipe to the right, which is scrolling: the page hears it itself.
    fn scroll(window: &NSWindow) -> Retained<NSEvent> {
        let event = CGEvent::new_scroll_wheel_event2(None, CGScrollEventUnit::Pixel, 2, 0, 200, 0)
            .expect("a scroll event");
        let number = window.windowNumber() as i64;
        CGEvent::set_integer_value_field(Some(&event), WINDOW, number);
        let event = NSEvent::eventWithCGEvent(&event).expect("AppKit reads the scroll");
        assert_eq!(event.r#type(), NSEventType::ScrollWheel);
        event
    }

    fn window(mtm: MainThreadMarker) -> Retained<NSWindow> {
        // SAFETY: kept alive on the main thread, never closed by hand.
        unsafe {
            NSWindow::initWithContentRect_styleMask_backing_defer(
                NSWindow::alloc(mtm),
                NSRect::new(NSPoint::new(0., 0.), NSSize::new(400., 300.)),
                NSWindowStyleMask::Titled,
                NSBackingStoreType::Buffered,
                false,
            )
        }
    }

    fn run() {
        let mtm = MainThreadMarker::new().expect("the main thread");
        let app = NSApplication::sharedApplication(mtm);
        app.setActivationPolicy(NSApplicationActivationPolicy::Prohibited);
        app.finishLaunching();
        let (ours, other, dialog) = (window(mtm), window(mtm), window(mtm));
        let told = Rc::new(RefCell::new(Vec::new()));
        let tell = {
            let told = told.clone();
            move |back| told.borrow_mut().push(back)
        };
        // A side button's press as mouse software sends it: a start and an end, one of which
        // names the direction. Which one differs between programs.
        let press = |window: &NSWindow, direction| {
            [
                swipe(window, BEGAN, Some(direction)),
                swipe(window, ENDED, None),
            ]
        };
        let press_at_end = |window: &NSWindow, direction| {
            [
                swipe(window, BEGAN, None),
                swipe(window, ENDED, Some(direction)),
            ]
        };

        // What is told of `events`, and how many of them go on.
        let hear = hearing(mtm, ours.windowNumber(), tell.clone());
        let heard = |events: &[Retained<NSEvent>]| {
            told.borrow_mut().clear();
            let on = events
                .iter()
                .map(|event| NonNull::from(&**event))
                .filter(|event| hear(*event) == event.as_ptr())
                .count();
            (told.borrow().clone(), on)
        };
        assert_eq!(heard(&press(&ours, LEFT)), (vec![true], 1), "Back");
        assert_eq!(heard(&press(&ours, RIGHT)), (vec![false], 1), "Forward");
        assert_eq!(heard(&press_at_end(&ours, LEFT)), (vec![true], 1));
        assert_eq!(heard(&press_at_end(&ours, RIGHT)), (vec![false], 1));
        // Everything else goes on as it came: a browser tab steps its page by the event.
        assert_eq!(heard(&press(&other, LEFT)), (vec![], 2), "another's");
        assert_eq!(heard(&press(&ours, UP)), (vec![], 2), "a swipe up");
        assert_eq!(heard(&[scroll(&ours)]), (vec![], 1), "two fingers");
        // A dialog of the Mac's own keeps the window under it.
        ours.beginSheet_completionHandler(&dialog, None);
        assert!(ours.attachedSheet().is_some());
        assert_eq!(heard(&press(&ours, LEFT)), (vec![], 2), "under a sheet");
        ours.endSheet(&dialog);
        assert!(ours.attachedSheet().is_none());
        let session = app.beginModalSessionForWindow(&dialog);
        assert!(app.modalWindow().is_some());
        assert_eq!(heard(&press(&ours, LEFT)), (vec![], 2), "beside a dialog");
        // SAFETY: the session begun above, ended once.
        unsafe { app.endModalSession(session) };
        assert_eq!(heard(&press(&ours, LEFT)), (vec![true], 1), "after it");
        // A panic in what is told may not unwind into AppKit: the event goes on.
        let panics = hearing(mtm, ours.windowNumber(), |_| panic!("on purpose"));
        let back = swipe(&ours, BEGAN, Some(LEFT));
        let back = NonNull::from(&*back);
        assert_eq!(panics(back), back.as_ptr());

        // The same through AppKit, as events are sent to the app, until it is let go.
        let sent = |events: &[Retained<NSEvent>]| {
            told.borrow_mut().clear();
            for event in events {
                app.sendEvent(event);
            }
            told.borrow().clone()
        };
        let swipes = Swipes::over(mtm, ours.windowNumber(), tell).expect("a monitor");
        assert_eq!(sent(&press(&ours, LEFT)), [true]);
        assert_eq!(sent(&press(&ours, RIGHT)), [false]);
        assert_eq!(sent(&[scroll(&ours)]), [false; 0]);
        drop(swipes);
        assert_eq!(sent(&press(&ours, LEFT)), [false; 0], "let go");
    }
}
