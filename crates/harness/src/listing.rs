//! Read-only workspace listing tools: `glob` and `list_dir`.
//!
//! Both run in-process, respect ignore files (via the `ignore` crate), skip
//! River Pilot's own sign-in/key files, and never follow symbolic links.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, bail};
use globset::{GlobBuilder, GlobMatcher};
use ignore::WalkBuilder;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::own_credentials::Own;

pub const DEFAULT_GLOB_RESULTS: usize = 200;
pub const MAX_GLOB_RESULTS: usize = 5000;
pub const DEFAULT_LIST_DIR_RESULTS: usize = 500;
pub const MAX_LIST_DIR_RESULTS: usize = 5000;

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GlobArgs {
    /// Glob pattern relative to the searched directory, such as `**/*.rs` or `src/**/*.ts`. Defaults to `**/*`.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Directory to search from, relative to the workspace or absolute. Defaults to the workspace.
    #[serde(default)]
    pub path: Option<String>,
    /// Maximum matching paths to return. Defaults to 200, capped at 5000.
    #[serde(default)]
    pub max_results: Option<usize>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ListDirArgs {
    /// Directory to list, relative to the workspace or absolute. Defaults to the workspace.
    #[serde(default)]
    pub path: Option<String>,
    /// Maximum entries to return. Defaults to 500, capped at 5000.
    #[serde(default)]
    pub max_results: Option<usize>,
}

#[derive(Serialize)]
struct GlobResult {
    root: String,
    pattern: String,
    paths: Vec<String>,
    truncated: bool,
}

#[derive(Serialize)]
struct ListDirResult {
    root: String,
    path: String,
    entries: Vec<Entry>,
    truncated: bool,
}

#[derive(Serialize)]
struct Entry {
    name: String,
    kind: &'static str,
}

pub async fn glob(cwd: &Path, args: GlobArgs, confined: Option<PathBuf>) -> Result<String> {
    let cwd = cwd.to_path_buf();
    tokio::task::spawn_blocking(move || glob_blocking(&cwd, args, confined.as_deref()))
        .await
        .context("glob task failed")?
}

pub async fn list_dir(cwd: &Path, args: ListDirArgs, confined: Option<PathBuf>) -> Result<String> {
    let cwd = cwd.to_path_buf();
    tokio::task::spawn_blocking(move || list_dir_blocking(&cwd, args, confined.as_deref()))
        .await
        .context("list_dir task failed")?
}

fn pattern(args: &GlobArgs) -> Result<(String, GlobMatcher)> {
    let raw = args
        .pattern
        .as_deref()
        .map(str::trim)
        .filter(|pattern| !pattern.is_empty())
        .unwrap_or("**/*")
        .to_owned();
    let glob = GlobBuilder::new(&raw)
        .literal_separator(true)
        .backslash_escape(false)
        .build()
        .with_context(|| format!("invalid glob pattern {raw:?}"))?;
    Ok((raw, glob.compile_matcher()))
}

fn start_dir(cwd: &Path, path: Option<&str>) -> Result<PathBuf> {
    let start = match path.map(str::trim).filter(|path| !path.is_empty()) {
        Some(path) => {
            let candidate = Path::new(path);
            if candidate.is_absolute() {
                candidate.to_path_buf()
            } else {
                cwd.join(candidate)
            }
        }
        None => cwd.to_path_buf(),
    };
    let resolved =
        std::fs::canonicalize(&start).with_context(|| format!("resolving {}", start.display()))?;
    if !resolved.is_dir() {
        bail!("{} is not a directory", start.display());
    }
    Ok(resolved)
}

fn own_ok(own: &Own, path: &Path, confined: Option<&Path>) -> bool {
    if own.holds(path) {
        return false;
    }
    if let Some(root) = confined {
        // Confined sessions never see symlinks, which could lead outside the
        // pinned workspace root.
        if std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink()) {
            return false;
        }
        match std::fs::canonicalize(path) {
            Ok(real) => real.starts_with(root),
            Err(_) => false,
        }
    } else {
        true
    }
}

fn display_path(path: &Path, cwd: &Path, cwd_real: &Path) -> String {
    if let Ok(relative) = path.strip_prefix(cwd_real) {
        return relative.to_string_lossy().replace('\\', "/");
    }
    if let Ok(relative) = path.strip_prefix(cwd) {
        return relative.to_string_lossy().replace('\\', "/");
    }
    path.to_string_lossy().replace('\\', "/")
}

fn glob_blocking(cwd: &Path, args: GlobArgs, confined: Option<&Path>) -> Result<String> {
    let cwd_real = std::fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let start = start_dir(cwd, args.path.as_deref())?;
    let (pattern, matcher) = pattern(&args)?;
    let max_results = args
        .max_results
        .unwrap_or(DEFAULT_GLOB_RESULTS)
        .clamp(1, MAX_GLOB_RESULTS);
    let own = Arc::new(Own::on_this_computer());
    let mut builder = WalkBuilder::new(&start);
    builder
        .standard_filters(true)
        .hidden(false)
        .follow_links(false)
        .require_git(false)
        .sort_by_file_path(|a, b| a.cmp(b))
        .filter_entry(|entry| entry.file_name() != ".git");
    let mut paths = Vec::new();
    let mut truncated = false;
    for result in builder.build() {
        let entry = match result {
            Ok(entry) => entry,
            Err(error) => {
                debug!(error = %error, "skipping unreadable path during glob");
                continue;
            }
        };
        if entry.depth() == 0 {
            continue;
        }
        let path = entry.path();
        if !own_ok(&own, path, confined) {
            continue;
        }
        let relative = path.strip_prefix(&start).unwrap_or(path);
        let candidate = relative.to_string_lossy().replace('\\', "/");
        if !matcher.is_match(&candidate) {
            continue;
        }
        if paths.len() == max_results {
            truncated = true;
            break;
        }
        let mut shown = display_path(path, cwd, &cwd_real);
        if entry.file_type().is_some_and(|kind| kind.is_dir()) && !shown.ends_with('/') {
            shown.push('/');
        }
        paths.push(shown);
    }
    let output = GlobResult {
        root: cwd.to_string_lossy().into_owned(),
        pattern,
        paths,
        truncated,
    };
    debug!(matches = output.paths.len(), truncated, "completed glob");
    Ok(serde_json::to_string(&output)?)
}

fn list_dir_blocking(cwd: &Path, args: ListDirArgs, confined: Option<&Path>) -> Result<String> {
    let cwd_real = std::fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let start = start_dir(cwd, args.path.as_deref())?;
    let max_results = args
        .max_results
        .unwrap_or(DEFAULT_LIST_DIR_RESULTS)
        .clamp(1, MAX_LIST_DIR_RESULTS);
    let own = Own::on_this_computer();
    let mut entries: Vec<(String, &'static str)> = Vec::new();
    let mut truncated = false;
    for entry in
        std::fs::read_dir(&start).with_context(|| format!("listing {}", start.display()))?
    {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                debug!(error = %error, "skipping unreadable directory entry");
                continue;
            }
        };
        let path = entry.path();
        if !own_ok(&own, &path, confined) {
            continue;
        }
        let kind = match entry.file_type() {
            Ok(kind) if kind.is_dir() => "dir",
            Ok(kind) if kind.is_symlink() => "symlink",
            Ok(_) => "file",
            Err(_) => continue,
        };
        if entries.len() == max_results {
            truncated = true;
            break;
        }
        entries.push((entry.file_name().to_string_lossy().into_owned(), kind));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let entries: Vec<Entry> = entries
        .into_iter()
        .map(|(name, kind)| Entry { name, kind })
        .collect();
    let output = ListDirResult {
        root: cwd.to_string_lossy().into_owned(),
        path: display_path(&start, cwd, &cwd_real),
        entries,
        truncated,
    };
    Ok(serde_json::to_string(&output)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    async fn glob_result(root: &Path, value: Value) -> Result<Value> {
        let args: GlobArgs = serde_json::from_value(value)?;
        Ok(serde_json::from_str(&glob(root, args, None).await?)?)
    }

    async fn list_result(root: &Path, value: Value) -> Result<Value> {
        let args: ListDirArgs = serde_json::from_value(value)?;
        Ok(serde_json::from_str(&list_dir(root, args, None).await?)?)
    }

    #[tokio::test]
    async fn glob_matches_paths_respects_ignore_and_skips_git() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs_err::write(dir.path().join(".gitignore"), "ignored.rs\n")?;
        fs_err::create_dir_all(dir.path().join("src/nested"))?;
        fs_err::write(dir.path().join("root.rs"), "fn a() {}")?;
        fs_err::write(dir.path().join("src/lib.rs"), "fn b() {}")?;
        fs_err::write(dir.path().join("src/nested/deep.rs"), "fn c() {}")?;
        fs_err::write(dir.path().join("ignored.rs"), "ignored")?;
        fs_err::write(dir.path().join("notes.txt"), "text")?;
        fs_err::create_dir_all(dir.path().join(".git"))?;
        fs_err::write(dir.path().join(".git/private.rs"), "secret")?;
        let found = glob_result(dir.path(), json!({"pattern": "**/*.rs"})).await?;
        assert_eq!(found["truncated"], false);
        assert_eq!(
            found["paths"],
            json!(["root.rs", "src/lib.rs", "src/nested/deep.rs"])
        );

        let limited =
            glob_result(dir.path(), json!({"pattern": "**/*.rs", "max_results": 2})).await?;
        assert_eq!(limited["truncated"], true);
        assert_eq!(limited["paths"].as_array().unwrap().len(), 2);

        let scoped =
            glob_result(dir.path(), json!({"pattern": "*.rs", "path": "src/nested"})).await?;
        assert_eq!(scoped["paths"], json!(["src/nested/deep.rs"]));
        assert!(
            glob_result(dir.path(), json!({"pattern": "["}))
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid glob pattern")
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_dir_returns_sorted_typed_entries_with_a_limit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs_err::create_dir(dir.path().join("src"))?;
        fs_err::write(dir.path().join("b.txt"), "b")?;
        fs_err::write(dir.path().join("a.txt"), "a")?;
        let listed = list_result(dir.path(), json!({})).await?;
        assert_eq!(listed["truncated"], false);
        assert_eq!(
            listed["entries"],
            json!([
                {"name":"a.txt","kind":"file"},
                {"name":"b.txt","kind":"file"},
                {"name":"src","kind":"dir"}
            ])
        );
        let limited = list_result(dir.path(), json!({"max_results": 2})).await?;
        assert_eq!(limited["truncated"], true);
        assert_eq!(limited["entries"].as_array().unwrap().len(), 2);
        let sub = list_result(dir.path(), json!({"path": "src"})).await?;
        assert_eq!(sub["path"], "src");
        assert!(
            list_result(dir.path(), json!({"path": "a.txt"}))
                .await
                .is_err()
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confined_listing_refuses_symlinks_and_paths_outside_the_root() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        fs_err::write(outside.path().join("secret.txt"), "secret")?;
        fs_err::write(dir.path().join("ok.txt"), "ok")?;
        std::os::unix::fs::symlink(outside.path(), dir.path().join("link"))?;
        let args: ListDirArgs = serde_json::from_value(json!({}))?;
        let output: Value = serde_json::from_str(
            &list_dir(dir.path(), args, Some(dir.path().to_path_buf())).await?,
        )?;
        assert_eq!(output["entries"], json!([{"name":"ok.txt","kind":"file"}]));
        let args: GlobArgs = serde_json::from_value(json!({"pattern": "**/*"}))?;
        let output: Value =
            serde_json::from_str(&glob(dir.path(), args, Some(dir.path().to_path_buf())).await?)?;
        assert_eq!(output["paths"], json!(["ok.txt"]));
        Ok(())
    }
}
