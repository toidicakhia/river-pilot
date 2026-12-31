//! Windows counterpart to `isolation.rs`.
//!
//! Linux uses per-command `systemd --user` memory-limited cgroup scopes;
//! macOS and Windows have no systemd user manager and instead isolate child
//! process trees via `river-pilot-process` (Win32 Job Objects on Windows).

use std::{
    ffi::OsStr,
    path::PathBuf,
    sync::{Arc, OnceLock},
};

use anyhow::Result;
use tokio::process::Command;
use tracing::{info, warn};

static SHARED: OnceLock<Option<Arc<Isolation>>> = OnceLock::new();

/// Memory isolation handle on Windows: every tool command's Job Object gets a
/// job-wide memory limit of 90% of physical RAM, so an out-of-memory command
/// ends its own job (via `river-pilot-process`) rather than the daemon.
#[derive(Debug)]
pub struct Isolation {
    memory_max: u64,
}

fn physical_memory() -> Option<u64> {
    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};
    // SAFETY: zero-initializing POD Win32 struct and setting `dwLength`.
    let mut status: MEMORYSTATUSEX = unsafe { std::mem::zeroed() };
    status.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
    if unsafe { GlobalMemoryStatusEx(&raw mut status) } != 0 && status.ullTotalPhys > 0 {
        Some(status.ullTotalPhys)
    } else {
        None
    }
}

impl Isolation {
    pub async fn command(&self, program: &OsStr) -> Result<(Command, String)> {
        #[expect(
            clippy::disallowed_methods,
            reason = "tool machinery: the Windows tool command, whose Job Object gets the memory limit at spawn"
        )]
        let command = crate::environment::command(program).await?;
        Ok((command, String::new()))
    }

    pub async fn oom_killed(&self, _unit: &str) -> Result<bool> {
        Ok(false)
    }

    pub fn oom_message(&self) -> String {
        String::new()
    }

    /// Job Object memory limit passed to `GroupChild::adopt_with_memory_limit`.
    pub(crate) fn memory_limit(&self) -> Option<u64> {
        Some(self.memory_max)
    }
}

/// Drop guard matching the Unix `ScopeGuard` API (unused when `shared()` is `None`).
pub struct ScopeGuard;

impl ScopeGuard {
    pub fn new(_isolation: Arc<Isolation>, _unit: String) -> Self {
        Self
    }

    pub fn disarm(&self) {}
}

/// Token permitting access to a service manager (no-op on Windows).
#[derive(Clone, Debug)]
pub struct Manager(());

/// Environment variable used by Unix isolation tests.
pub const TEST_HOME: &str = "RIVER_PILOT_TEST_HOME";

/// Where tool commands run for a daemon (`for_the_daemon` vs test `none`).
#[derive(Debug)]
pub struct ToolIsolation(Option<Manager>);

impl ToolIsolation {
    pub fn for_the_daemon() -> Self {
        Self(Some(Manager(())))
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn none() -> Self {
        Self(None)
    }

    pub fn into_manager(self) -> Option<Manager> {
        self.0
    }
}

pub fn init(_key: &str, _manager: Manager) -> Result<()> {
    let isolation = physical_memory().map(|total| {
        let memory_max = (total / 10).saturating_mul(9).max(256 * 1024 * 1024);
        info!(
            memory_max,
            "tool commands run in Job Objects with a memory limit"
        );
        Arc::new(Isolation { memory_max })
    });
    if isolation.is_none() {
        warn!(
            "tool commands run without a Job Object memory limit: physical memory could not be read"
        );
    }
    let _ = SHARED.set(isolation);
    Ok(())
}

pub fn shared() -> Option<Arc<Isolation>> {
    SHARED.get().cloned().flatten()
}

pub fn sweep_command_slices() {}

/// No-op on Windows (Linux uses this to register flavor-specific executable
/// and systemd unit names for cgroup scope cleanup).
pub fn register_flavor_programs(_programs: &[&'static str], _units: &[&'static str]) {}

pub fn user_runtime_dir() -> PathBuf {
    std::env::var_os("RIVER_PILOT_TEST_USER_RUNTIME_DIR")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
}

pub fn sweep_dropin(_unit: &str) -> Result<PathBuf> {
    anyhow::bail!("systemd drop-ins are unavailable on Windows")
}
