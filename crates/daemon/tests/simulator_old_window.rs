#![cfg(unix)]
//! While a window from before the simulator lifecycle is connected (its hello
//! does not name `simulator_lifecycle`), the daemon shuts nothing down on its
//! own, for as long as that window's connection lasts: here a window that
//! quits, which alone booted the emulator, leaves it on.
#![allow(
    clippy::disallowed_methods,
    reason = "tests start the programs they test directly"
)]

use anyhow::{Result, ensure};
use river_pilot_daemon::run;
use serde_json::json;

mod common;
mod simulator;

use simulator::{DEVICE, FakeEmulator, Machine, Window, adb, started, until};

#[tokio::test(flavor = "multi_thread")]
async fn an_old_window_holds_off_shutdowns_while_it_is_connected() -> Result<()> {
    let booted_by = format!("pane:{}", uuid::Uuid::new_v4());
    // SAFETY: this is the only test in this binary and nothing has read the environment yet.
    let mut machine = unsafe { Machine::owned_by(&[booted_by.as_str()])? };
    // The emulator: a stdin-bound process of its own, so a shutdown made by mistake ends at once
    // and teardown never depends on `TempDir::drop` removing `machine.home`.
    let emulator = FakeEmulator::start(&mut machine)?;
    let daemon = started(&machine.dirs).await?;
    let old = Window::open(
        &machine.dirs,
        &[river_pilot_core::session::HOSTS_CAPABILITY],
    )
    .await?;
    let mut window = machine.window().await?;
    // The window that booted it quits: nobody owns the emulator any more.
    window
        .call(
            1,
            json!({"request": "simulator_lifecycle", "op": "window_exit", "owner": booted_by}),
        )
        .await?;
    until("let go of the emulator", || !machine.record.exists()).await?;
    // The device's lock, which the letting go held until it was done: whatever it did to the
    // emulator is done once another window's attach to it is answered.
    let other = format!("pane:{}", uuid::Uuid::new_v4());
    window
        .call(
            2,
            json!({"request": "simulator_lifecycle", "op": "attach", "udid": DEVICE, "owner": other, "generation": 1}),
        )
        .await?;
    ensure!(
        !adb(&machine.log).contains("emu kill") && !emulator.ended(),
        "shut down the emulator while a window from before the lifecycle was connected: {}",
        adb(&machine.log)
    );
    drop(old);
    drop(window);
    river_pilot_harness::stop_signal::report_from_this_process(
        rustix::process::Signal::TERM.as_raw(),
    )?;
    ensure!(
        simulator::stopped(daemon).await? == run::Stopped::Done,
        "the daemon did not stop"
    );
    emulator.stop()?;
    drop(machine);
    Ok(())
}
