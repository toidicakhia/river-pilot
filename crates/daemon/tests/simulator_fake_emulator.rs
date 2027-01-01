#![cfg(unix)]
//! Regression tests for `simulator::FakeEmulator`: teardown must not depend on
//! `TempDir::drop` removing a directory, and a process that ignores stdin EOF
//! must hit the bounded teardown timeout, be killed with `SIGKILL`, and fail
//! with a clear error instead of hanging forever.
#![allow(
    clippy::disallowed_methods,
    reason = "tests start the fake emulator commands directly"
)]

use std::process::Command;
use std::time::Duration;

use anyhow::{Result, ensure};

mod common;
mod simulator;

use simulator::FakeEmulator;

#[test]
fn stdin_bound_emulator_exits_on_stop_without_removing_any_directory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let emulator = FakeEmulator::spawn_command(Command::new("/bin/cat"))?;
    let pid = emulator.pid();
    ensure!(!emulator.ended(), "emulator exited before stop");
    emulator.stop()?;
    ensure!(
        dir.path().is_dir(),
        "directory still exists; teardown did not depend on removing it"
    );
    let pid = rustix::process::Pid::from_raw(i32::try_from(pid)?)
        .expect("spawned child PID must be positive");
    ensure!(
        rustix::process::test_kill_process(pid) == Err(rustix::io::Errno::SRCH),
        "fake emulator process should be gone and reaped after stop"
    );
    Ok(())
}

#[test]
fn stubborn_emulator_hits_bounded_timeout_kills_and_reports_error() -> Result<()> {
    // `/bin/sleep` never reads stdin, so closing stdin does not stop it.
    let mut command = Command::new("/bin/sleep");
    command.arg("60");
    let mut emulator = FakeEmulator::spawn_command(command)?;
    let pid = emulator.pid();
    let error = emulator
        .stop_within(Duration::from_millis(100))
        .expect_err("stubborn process must fail the bounded teardown wait");
    let message = format!("{error:#}");
    ensure!(
        message.contains("did not exit within") && message.contains("SIGKILL"),
        "unexpected error message: {message}"
    );
    ensure!(
        emulator.ended(),
        "stubborn process must be reaped after SIGKILL"
    );
    let pid = rustix::process::Pid::from_raw(i32::try_from(pid)?)
        .expect("spawned child PID must be positive");
    ensure!(
        rustix::process::test_kill_process(pid) == Err(rustix::io::Errno::SRCH),
        "stubborn process should be gone and reaped after SIGKILL"
    );
    Ok(())
}
