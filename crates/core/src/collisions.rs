//! Warns threads in one warp (or siblings under one parent) when they edit the
//! same workspace-relative file, so conflicts surface before merge time.
//!
//! File touches are normalized to the repository's common Git directory and
//! path relative to the workspace root, so sibling worktrees compare equal.
//! A pair is warned once per path; the warning is a peer message from the
//! other thread, with no authorization attached.

use std::path::Path;

use crate::{app::Core, delegation::PeerKind, model::Thread};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileCollision {
    /// The other thread that touched the same path.
    pub other: String,
    /// The workspace-relative path shown in the warning.
    pub path: String,
}

/// The comparison key and display path for `path` edited by `thread`.
pub(crate) fn touch_key(thread: &Thread, path: &str) -> (String, String) {
    let cwd = Path::new(&thread.cwd);
    let absolute = {
        let path = Path::new(path);
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            cwd.join(path)
        }
    };
    let scope = river_pilot_harness::policy::workspace_scope(cwd).ok();
    let root = scope
        .as_ref()
        .map(|scope| scope.root.clone())
        .unwrap_or_else(|| cwd.to_path_buf());
    let repo = scope
        .as_ref()
        .and_then(|scope| {
            scope
                .git_dirs
                .iter()
                .rev()
                .find(|dir| dir.join("objects").is_dir())
        })
        .cloned()
        .unwrap_or_else(|| root.clone());
    let relative = absolute.strip_prefix(&root).unwrap_or(&absolute);
    let shown = relative.to_string_lossy().replace('\\', "/");
    let key = format!("{}:{}", repo.display(), shown);
    (key, shown)
}

/// Delivers one warning to each side of every newly detected collision.
/// Runs after the store lock that recorded the edit was released.
pub(crate) fn notify(core: &Core, thread_id: &str, collisions: Vec<FileCollision>) {
    let core = core.clone();
    let thread_id = thread_id.to_owned();
    core.runtime().spawn(async move {
        let mut events = Vec::new();
        {
            let mut store = core.state.store.lock();
            let Ok(my_thread) = store.thread(&thread_id) else {
                return;
            };
            if my_thread.placement == crate::model::Placement::Retired {
                return;
            }
            for collision in collisions {
                let Ok(other_thread) = store.thread(&collision.other) else {
                    continue;
                };
                if other_thread.placement == crate::model::Placement::Retired {
                    continue;
                }
                let mine = format!(
                    "File collision: `{}` was also edited by [@{}](thread:{}). Coordinate before editing it further.",
                    collision.path, other_thread.title, other_thread.id
                );
                if let Ok(event) = store.post_peer(
                    &thread_id,
                    &other_thread.id,
                    None,
                    PeerKind::Message,
                    &mine,
                ) {
                    events.push((thread_id.clone(), event));
                }
                let theirs = format!(
                    "File collision: `{}` was also edited by [@{}](thread:{}). Coordinate before editing it further.",
                    collision.path, my_thread.title, my_thread.id
                );
                if let Ok(event) = store.post_peer(
                    &other_thread.id,
                    &thread_id,
                    None,
                    PeerKind::Message,
                    &theirs,
                ) {
                    events.push((other_thread.id.clone(), event));
                }
            }
        }
        for (recipient, event) in events {
            crate::delegation::emit_peers(&core, &recipient, std::slice::from_ref(&event));
            if let Err(error) = core.state.agent.wake_peer(&core, &recipient) {
                crate::errors::internal(
                    &core,
                    Some(&recipient),
                    "Waking a thread about a file collision failed",
                    &error,
                );
            }
        }
    });
}
