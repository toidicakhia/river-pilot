//! Opt-in filesystem-write and network confinement for shell tool commands.
//!
//! On Linux the sandbox writes only beneath the workspace, the thread's
//! private `TMPDIR`, and the executor's captures directory (plus the standard
//! `/dev` sinks), using a Landlock ruleset applied by `pre_exec` or by a small
//! helper mode of the same executable when systemd scopes own the command.
//! `bubblewrap` is used instead when it is installed. On macOS a Seatbelt
//! profile is passed to `/usr/bin/sandbox-exec`. Windows has no implementation
//! yet; enabling the sandbox there fails the shell call with a clear message.

use std::{ffi::OsString, path::PathBuf};

use anyhow::Result;

/// Settings for `LocalExecutor::with_shell_sandbox`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShellSandbox {
    /// Block TCP connect/bind (Linux Landlock ABI 4+) or all network
    /// (macOS Seatbelt, bubblewrap `--unshare-net`).
    pub deny_network: bool,
}

/// The argument that runs this executable as the Linux Landlock helper.
#[cfg(target_os = "linux")]
pub const HELPER_FLAG: &str = "--river-pilot-shell-sandbox";

/// What `prepare` produced for one shell command.
pub(crate) enum Prepared {
    None,
    /// Wrap the command with `program args... --` before its own argv.
    #[cfg_attr(not(any(target_os = "linux", target_os = "macos")), allow(dead_code))]
    Wrap {
        program: PathBuf,
        args: Vec<OsString>,
        env: Vec<(OsString, OsString)>,
    },
    /// A pre-built Landlock ruleset applied in the child's `pre_exec`.
    #[cfg(target_os = "linux")]
    Landlock(std::sync::Arc<std::os::unix::io::OwnedFd>),
}

/// Builds the sandbox for a shell command rooted at `cwd`. `isolated` is true
/// when systemd scopes own the process, where `pre_exec` on the launcher would
/// only restrict `systemd-run` itself.
pub(crate) fn prepare(
    cwd: &std::path::Path,
    tmpdir: Option<&std::path::Path>,
    captures: &std::path::Path,
    sandbox: Option<ShellSandbox>,
    isolated: bool,
) -> Result<Prepared> {
    let Some(sandbox) = sandbox else {
        return Ok(Prepared::None);
    };
    #[cfg(target_os = "linux")]
    {
        prepare_linux(cwd, tmpdir, captures, sandbox, isolated)
    }
    #[cfg(target_os = "macos")]
    {
        let _ = isolated;
        prepare_macos(cwd, tmpdir, captures, sandbox)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (cwd, tmpdir, captures, sandbox, isolated);
        anyhow::bail!("the shell sandbox is not supported on Windows yet")
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn allowed_roots(
    cwd: &std::path::Path,
    tmpdir: Option<&std::path::Path>,
    captures: &std::path::Path,
) -> Vec<PathBuf> {
    let workspace = crate::policy::workspace_root(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let mut roots = vec![workspace];
    if let Some(tmpdir) = tmpdir {
        roots.push(tmpdir.to_path_buf());
    }
    if captures.exists() {
        roots.push(captures.to_path_buf());
    }
    roots.sort();
    roots.dedup();
    roots
}

#[cfg(target_os = "linux")]
fn bwrap_on_path() -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    river_pilot_process::program::find(std::ffi::OsStr::new("bwrap"), &path)
}

#[cfg(target_os = "linux")]
const HELPER_ALLOW_ENV: &str = "RIVER_PILOT_SHELL_SANDBOX_ALLOW";
#[cfg(target_os = "linux")]
const HELPER_DENY_NET_ENV: &str = "RIVER_PILOT_SHELL_SANDBOX_DENY_NET";

#[cfg(target_os = "linux")]
fn prepare_linux(
    cwd: &std::path::Path,
    tmpdir: Option<&std::path::Path>,
    captures: &std::path::Path,
    sandbox: ShellSandbox,
    isolated: bool,
) -> Result<Prepared> {
    let roots = allowed_roots(cwd, tmpdir, captures);
    if let Some(bwrap) = bwrap_on_path() {
        let mut args: Vec<OsString> = vec![
            "--die-with-parent".into(),
            "--ro-bind".into(),
            "/".into(),
            "/".into(),
            "--proc".into(),
            "/proc".into(),
            "--dev".into(),
            "/dev".into(),
        ];
        if sandbox.deny_network {
            args.push("--unshare-net".into());
        }
        for root in &roots {
            args.push("--bind".into());
            args.push(root.as_os_str().to_os_string());
            args.push(root.as_os_str().to_os_string());
        }
        args.push("--".into());
        return Ok(Prepared::Wrap {
            program: bwrap,
            args,
            env: Vec::new(),
        });
    }
    if crate::tool_parent::program().is_some() {
        let mut env = vec![(
            OsString::from(HELPER_ALLOW_ENV),
            OsString::from(
                roots
                    .iter()
                    .map(|root| root.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
        )];
        if sandbox.deny_network {
            env.push((OsString::from(HELPER_DENY_NET_ENV), OsString::from("1")));
        }
        return Ok(Prepared::Wrap {
            program: std::env::current_exe()?,
            args: vec![OsString::from(HELPER_FLAG), OsString::from("--")],
            env,
        });
    }
    if isolated {
        anyhow::bail!(
            "shell sandbox: install bubblewrap (`bwrap`) or run under River Pilot's tool parent to confine systemd-scoped commands"
        );
    }
    let ruleset = build_linux_ruleset(&roots, sandbox.deny_network)?;
    Ok(Prepared::Landlock(std::sync::Arc::new(ruleset)))
}

#[cfg(target_os = "linux")]
fn build_linux_ruleset(
    roots: &[PathBuf],
    deny_network: bool,
) -> Result<std::os::unix::io::OwnedFd> {
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::io::{AsRawFd as _, FromRawFd as _};
    const WRITE_FILE: u64 = 1 << 1;
    const REMOVE_DIR: u64 = 1 << 4;
    const REMOVE_FILE: u64 = 1 << 5;
    const MAKE_CHAR: u64 = 1 << 6;
    const MAKE_DIR: u64 = 1 << 7;
    const MAKE_REG: u64 = 1 << 8;
    const MAKE_SOCK: u64 = 1 << 9;
    const MAKE_FIFO: u64 = 1 << 10;
    const MAKE_BLOCK: u64 = 1 << 11;
    const MAKE_SYM: u64 = 1 << 12;
    const REFER: u64 = 1 << 13;
    const TRUNCATE: u64 = 1 << 14;
    const NET_BIND_TCP: u64 = 1 << 0;
    const NET_CONNECT_TCP: u64 = 1 << 1;
    const RULE_PATH_BENEATH: u32 = 1;

    let abi = crate::environment::linux_landlock_abi_version()
        .ok_or_else(|| anyhow::anyhow!("Landlock is not supported by this Linux kernel"))?;
    let mut fs = WRITE_FILE
        | REMOVE_DIR
        | REMOVE_FILE
        | MAKE_CHAR
        | MAKE_DIR
        | MAKE_REG
        | MAKE_SOCK
        | MAKE_FIFO
        | MAKE_BLOCK
        | MAKE_SYM;
    if abi >= 2 {
        fs |= REFER;
    }
    if abi >= 3 {
        fs |= TRUNCATE;
    }
    let net = if deny_network {
        if abi < 4 {
            anyhow::bail!("denyNetwork needs Linux Landlock ABI 4 or newer");
        }
        NET_BIND_TCP | NET_CONNECT_TCP
    } else {
        0
    };
    #[repr(C)]
    struct RulesetAttr {
        handled_access_fs: u64,
        handled_access_net: u64,
    }
    #[repr(C, packed)]
    struct PathBeneath {
        allowed_access: u64,
        parent_fd: i32,
    }
    let attr = RulesetAttr {
        handled_access_fs: fs,
        handled_access_net: net,
    };
    let size = if abi >= 4 {
        std::mem::size_of::<RulesetAttr>()
    } else {
        std::mem::size_of::<u64>()
    };
    // SAFETY: pointer and size describe the stack attribute struct; the
    // syscall creates a new ruleset fd on success.
    let raw = unsafe {
        nix::libc::syscall(
            nix::libc::SYS_landlock_create_ruleset,
            (&raw const attr).cast::<nix::libc::c_void>(),
            size,
            0u32,
        ) as i32
    };
    if raw < 0 {
        return Err(std::io::Error::last_os_error())
            .map_err(|error| anyhow::anyhow!("creating a Landlock ruleset: {error}"));
    }
    // SAFETY: `raw` is a fresh fd returned by `landlock_create_ruleset`.
    let ruleset = unsafe { std::os::unix::io::OwnedFd::from_raw_fd(raw) };

    let mut paths: Vec<PathBuf> = roots.to_vec();
    for dev in [
        "/dev/null",
        "/dev/zero",
        "/dev/full",
        "/dev/random",
        "/dev/urandom",
        "/dev/tty",
    ] {
        let path = PathBuf::from(dev);
        if path.exists() {
            paths.push(path);
        }
    }
    for path in paths {
        let resolved = std::fs::canonicalize(&path).unwrap_or(path);
        let is_dir = resolved.is_dir();
        let cpath = std::ffi::CString::new(resolved.as_os_str().as_bytes())
            .map_err(|_| anyhow::anyhow!("shell sandbox path contains NUL"))?;
        // SAFETY: `cpath` is a valid NUL-terminated path; `open` returns a
        // fresh O_PATH descriptor.
        let fd =
            unsafe { nix::libc::open(cpath.as_ptr(), nix::libc::O_PATH | nix::libc::O_CLOEXEC) };
        if fd < 0 {
            continue;
        }
        let allowed = if is_dir {
            fs
        } else if abi >= 3 {
            WRITE_FILE | TRUNCATE
        } else {
            WRITE_FILE
        };
        let rule = PathBeneath {
            allowed_access: allowed,
            parent_fd: fd,
        };
        // SAFETY: `ruleset` is a valid ruleset fd, the rule struct is stack
        // allocated, and `fd` is an open O_PATH descriptor closed right after.
        let rc = unsafe {
            nix::libc::syscall(
                nix::libc::SYS_landlock_add_rule,
                ruleset.as_raw_fd(),
                RULE_PATH_BENEATH,
                (&raw const rule).cast::<nix::libc::c_void>(),
                0u32,
            )
        };
        // SAFETY: `fd` was opened just above and is not used after this.
        unsafe { nix::libc::close(fd) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error())
                .map_err(|error| anyhow::anyhow!("adding a Landlock rule: {error}"));
        }
    }
    Ok(ruleset)
}

/// Applies a prepared Landlock ruleset in a child between fork and exec.
#[cfg(target_os = "linux")]
pub(crate) fn apply_pre_exec(ruleset: &std::os::unix::io::OwnedFd) -> std::io::Result<()> {
    use std::os::unix::io::AsRawFd as _;
    crate::environment::apply_linux_landlock_restrict_self(ruleset.as_raw_fd())
}

/// Runs this executable as the Linux Landlock helper and `exec`s the target.
/// The environment lists allowed roots separated by newlines.
#[cfg(target_os = "linux")]
pub(crate) fn run_helper() -> i32 {
    use std::os::unix::process::CommandExt as _;
    let result = (|| -> Result<()> {
        let mut args = std::env::args_os().skip(2);
        if args.next().as_deref() != Some(std::ffi::OsStr::new("--")) {
            anyhow::bail!("missing -- before the sandboxed command");
        }
        let target = args
            .next()
            .ok_or_else(|| anyhow::anyhow!("missing sandboxed command"))?;
        let target_args: Vec<OsString> = args.collect();
        let roots: Vec<PathBuf> = std::env::var_os(HELPER_ALLOW_ENV)
            .map(|value| {
                value
                    .to_string_lossy()
                    .split('\n')
                    .filter(|line| !line.is_empty())
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default();
        let deny_network = std::env::var_os(HELPER_DENY_NET_ENV).is_some();
        let ruleset = build_linux_ruleset(&roots, deny_network)?;
        apply_pre_exec(&ruleset)?;
        drop(ruleset);
        #[expect(
            clippy::disallowed_methods,
            reason = "tool machinery: the sandbox helper execs the validated shell target it was started for"
        )]
        let mut command = std::process::Command::new(&target);
        command
            .args(target_args)
            .env_remove(HELPER_ALLOW_ENV)
            .env_remove(HELPER_DENY_NET_ENV);
        let error = command.exec();
        Err(anyhow::anyhow!(
            "exec `{}` failed: {error}",
            std::path::Path::new(&target).display()
        ))
    })();
    match result {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("river-pilot shell sandbox: {error:#}");
            126
        }
    }
}

#[cfg(target_os = "macos")]
fn prepare_macos(
    cwd: &std::path::Path,
    tmpdir: Option<&std::path::Path>,
    captures: &std::path::Path,
    sandbox: ShellSandbox,
) -> Result<Prepared> {
    let program = PathBuf::from("/usr/bin/sandbox-exec");
    if !program.is_file() {
        anyhow::bail!("shell sandbox: /usr/bin/sandbox-exec is unavailable");
    }
    let roots = allowed_roots(cwd, tmpdir, captures);
    let escape = |path: &std::path::Path| {
        path.to_string_lossy()
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
    };
    let mut profile = String::from("(version 1)\n(allow default)\n(deny file-write*)\n");
    for root in &roots {
        profile.push_str(&format!(
            "(allow file-write* (subpath \"{}\"))\n",
            escape(root)
        ));
    }
    for path in [
        "/dev/null",
        "/dev/zero",
        "/dev/full",
        "/dev/random",
        "/dev/urandom",
        "/dev/tty",
    ] {
        profile.push_str(&format!(
            "(allow file-write* (literal \"{}\"))\n",
            escape(std::path::Path::new(path))
        ));
    }
    if sandbox.deny_network {
        profile.push_str("(deny network*)\n");
    }
    Ok(Prepared::Wrap {
        program,
        args: vec![
            OsString::from("-p"),
            OsString::from(profile),
            OsString::from("--"),
        ],
        env: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn allowed_roots_include_workspace_tmpdir_and_existing_captures() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        let tmp = dir.path().join("tmp");
        let captures = dir.path().join("captures");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&tmp).unwrap();
        let roots = allowed_roots(&workspace, Some(&tmp), &captures);
        assert_eq!(roots, vec![tmp.clone(), workspace.clone()]);
        std::fs::create_dir_all(&captures).unwrap();
        let roots = allowed_roots(&workspace, Some(&tmp), &captures);
        assert!(roots.contains(&captures));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn linux_sandbox_denies_writes_outside_the_workspace() -> anyhow::Result<()> {
        if crate::environment::linux_landlock_abi_version().is_none() {
            return Ok(());
        }
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        let outside = dir.path().join("outside");
        let tmp = dir.path().join("tmp");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::create_dir_all(&tmp).unwrap();
        let executor =
            crate::ops::LocalExecutor::new(dir.path().join("captures"), Vec::new(), Vec::new())
                .with_thread_tmpdir({
                    let tmp = tmp.clone();
                    move || {
                        std::fs::create_dir_all(&tmp)?;
                        Ok(tmp.clone())
                    }
                })
                .with_shell_sandbox(Some(ShellSandbox {
                    deny_network: false,
                }));
        let run = |cmd: String| {
            let executor = &executor;
            let workspace = workspace.clone();
            async move {
                executor
                    .run(
                        &workspace,
                        "sandbox-test",
                        crate::tools::Operation::Shell {
                            command: cmd,
                            max_output: 10_000,
                            timeout_secs: 30,
                        },
                    )
                    .await
            }
        };
        let inside = run("echo ok > inside.txt && cat inside.txt".to_owned()).await;
        assert!(!inside.is_error, "{}", inside.output);
        assert!(inside.output.contains("ok"));
        let outside_write = run(format!(
            "echo no > {}",
            outside.join("blocked.txt").display()
        ))
        .await;
        assert!(outside_write.is_error, "{}", outside_write.output);
        assert!(!outside.exists() || !outside.join("blocked.txt").exists());
        Ok(())
    }
}
