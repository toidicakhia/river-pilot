//! Where a Linux daemon finds its channel's build: the channel's GitHub
//! release in [`release::REPOSITORY`], fetched directly over HTTPS (falling
//! back to `GITHUB_TOKEN` or `gh` only when accessing a private repository).
//! The transport is not trusted: every archive is checked against the updater
//! signature in the channel's manifest, and the installer against its own
//! signature.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Cursor, Read},
    path::Path,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use flate2::read::GzDecoder;
use serde::Deserialize;

use crate::{
    release,
    state::{Build, BuildId, Channel, Target},
};

/// Remote Linux daemon platforms published as standalone signed archives on
/// every release (`scripts/build-linux-assets.sh`).
pub const REMOTE_LINUX_PLATFORMS: &[&str] = &["linux-x86_64", "linux-aarch64"];

const DAEMON_SIG_MAX_BYTES: u64 = 64 * 1024;
const DAEMON_ARCHIVE_MAX_BYTES: u64 = 256 * 1024 * 1024;
const DAEMON_BIN_MAX_BYTES: u64 = 256 * 1024 * 1024;
const DAEMON_NOTICES_MAX_BYTES: u64 = 16 * 1024 * 1024;
const DAEMON_META_MAX_BYTES: u64 = 1024;
const DAEMON_ARCHIVE_DECOMPRESSED_MAX_BYTES: u64 =
    DAEMON_BIN_MAX_BYTES + DAEMON_NOTICES_MAX_BYTES + 2 * 1024 * 1024;
const ELF_TYPE_EXEC: u16 = 2;
const ELF_TYPE_DYN: u16 = 3;
const ELF_MACHINE_X86_64: u16 = 0x003E;
const ELF_MACHINE_AARCH64: u16 = 0x00B7;

#[cfg(test)]
pub const INSTALLER: &str = if cfg!(target_os = "windows") {
    "river-pilot-installer-windows-x86_64.exe"
} else if cfg!(target_arch = "x86_64") {
    "river-pilot-installer-linux-x86_64"
} else {
    "river-pilot-installer-linux-aarch64"
};

/// The daemon build a channel's pointer publishes, with its updater signature.
#[derive(Debug)]
pub struct Release {
    pub build: Build,
    /// Optional monotonic UTC Unix epoch build timestamp (seconds), absent on
    /// legacy releases published before this field was added.
    pub build_timestamp: Option<u64>,
    /// The link level of the desktop published with this build.
    pub link_level: Option<u32>,
    /// Optional direct public download URL tried first (zero GitHub API calls).
    direct_archive: Option<String>,
    /// The archive's release asset, as `release::asset_path` gives it, or empty
    /// when served from a registered [`crate::flavor::DaemonMirror`] or direct URL.
    archive: String,
    signature: String,
    from_mirror: bool,
}

#[cfg(all(test, unix))]
impl Release {
    pub fn unsigned(build: Build) -> Self {
        Self {
            build,
            build_timestamp: None,
            link_level: Some(2),
            direct_archive: None,
            archive: String::new(),
            signature: String::new(),
            from_mirror: false,
        }
    }

    pub fn unsigned_with_timestamp(build: Build, build_timestamp: Option<u64>) -> Self {
        Self {
            build_timestamp: build_timestamp.filter(|&ts| ts > 0),
            ..Self::unsigned(build)
        }
    }
}

pub fn published(channel: Channel) -> Result<Release> {
    published_for(channel, None)
}

pub fn published_for(
    channel: Channel,
    installed: Option<&crate::state::BuildId>,
) -> Result<Release> {
    if let Some(mirror) = crate::flavor::daemon_mirror() {
        match mirror.published(channel) {
            Ok(found) => {
                return Ok(Release {
                    build: found.build,
                    build_timestamp: found.build_timestamp.filter(|&ts| ts > 0),
                    link_level: found.link_level,
                    direct_archive: None,
                    archive: String::new(),
                    signature: found.signature,
                    from_mirror: true,
                });
            }
            Err(error) => {
                tracing::warn!(
                    error = %format!("{error:#}"),
                    "daemon mirror unavailable; falling back to GitHub releases"
                );
            }
        }
    }
    let pointer =
        crate::cdn_pointer::verify_against_github(release::pointer(channel)?, installed, || {
            release::pointer_from_github(channel)
        })?;
    // Steady-state CDN check: when the installed build already matches the
    // signed CDN pointer, return immediately without fetching `latest.json`
    // from GitHub so steady-state daemon polls make zero GitHub requests.
    if pointer.from_cdn && installed == Some(&pointer.build) {
        return Ok(Release {
            build: Build {
                id: pointer.build,
                channel,
            },
            build_timestamp: pointer.build_timestamp,
            link_level: None,
            direct_archive: None,
            archive: String::new(),
            signature: String::new(),
            from_mirror: false,
        });
    }
    let bytes = release::manifest_bytes(&pointer, channel).with_context(|| {
        format!(
            "Reading the River Pilot {} manifest for {}",
            channel.name(),
            pointer.build
        )
    })?;
    let mut release = parse_manifest(&bytes, channel)
        .with_context(|| format!("Parsing the River Pilot {} manifest", pointer.build))?;
    ensure!(
        release.build.id == pointer.build,
        "The {} channel points at {} but its manifest describes {}",
        channel.name(),
        pointer.build,
        release.build.id
    );
    if let (Some(pointer_ts), Some(manifest_ts)) =
        (pointer.build_timestamp, release.build_timestamp)
    {
        ensure!(
            pointer_ts == manifest_ts,
            "The {} channel pointer for {} records build_timestamp {pointer_ts} but its manifest records {manifest_ts}",
            channel.name(),
            pointer.build
        );
    }
    release.build_timestamp = release.build_timestamp.or(pointer.build_timestamp);
    Ok(release)
}

/// Downloads the daemon archive into `directory` and returns its verified bytes.
pub fn download(
    release: &Release,
    directory: &Path,
    progress: &mut dyn FnMut(u64),
) -> Result<Vec<u8>> {
    if release.from_mirror
        && let Some(mirror) = crate::flavor::daemon_mirror()
    {
        let mirror_release = crate::flavor::MirrorRelease {
            build: release.build.clone(),
            build_timestamp: release.build_timestamp,
            link_level: release.link_level,
            signature: release.signature.clone(),
        };
        let bytes = mirror.download_archive(&mirror_release, directory, progress)?;
        release::verify(&bytes, &release.signature).with_context(|| {
            format!(
                "Verifying {} {}",
                crate::flavor::current().daemon_name,
                release.build.id
            )
        })?;
        return Ok(bytes);
    }
    fs_err::create_dir_all(directory)?;
    let path = directory.join(format!(
        "{}.{}.tar.gz",
        release.build.id,
        std::process::id()
    ));
    let daemon_name = crate::flavor::current().daemon_name;
    let api_path = (!release.archive.is_empty()).then_some(release.archive.as_str());
    let bytes = release::download_asset_sources(
        release.direct_archive.as_deref(),
        api_path,
        &path,
        &format!("{daemon_name} {}", release.build.id),
        &mut |received, _| progress(received),
    )
    .with_context(|| format!("Downloading {daemon_name} {}", release.build.id))?;
    release::verify(&bytes, &release.signature)
        .with_context(|| format!("Verifying {daemon_name} {}", release.build.id))?;
    Ok(bytes)
}

/// Downloads the installer published beside `build` and returns its verified bytes.
pub fn download_installer(build: &Build, directory: &Path) -> Result<Vec<u8>> {
    const INSTALLER_SIG_MAX_BYTES: u64 = 64 * 1024;
    const INSTALLER_BIN_MAX_BYTES: u64 = 256 * 1024 * 1024;
    const INSTALLER_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(15 * 60);

    if let Some(mirror) = crate::flavor::daemon_mirror() {
        match mirror.download_installer(build, directory) {
            Ok(bytes) => return Ok(bytes),
            Err(error) => {
                tracing::warn!(
                    error = %format!("{error:#}"),
                    "daemon mirror installer download failed; falling back to GitHub releases"
                );
            }
        }
    }
    let tag = release_tag(build);
    let installer = crate::flavor::current().linux_installer_asset();
    let sig_name = format!("{installer}.sig");

    // Fast path: direct public CDN downloads (zero GitHub REST API calls).
    if let Some(signature) = release::try_direct_release_file(
        &tag,
        &sig_name,
        release::API_TIMEOUT,
        INSTALLER_SIG_MAX_BYTES,
        &mut |_, _| {},
    )
    .with_context(|| format!("Downloading {sig_name} from {tag}"))?
        && let Some(bytes) = release::try_direct_release_file(
            &tag,
            installer,
            INSTALLER_DOWNLOAD_TIMEOUT,
            INSTALLER_BIN_MAX_BYTES,
            &mut |_, _| {},
        )
        .with_context(|| format!("Downloading {installer} from {tag}"))?
    {
        release::verify(&bytes, &String::from_utf8_lossy(&signature)).with_context(|| {
            format!(
                "Verifying {} {}",
                crate::flavor::current().installer_name,
                build.id
            )
        })?;
        return Ok(bytes);
    }

    // Fallback for private repositories: resolve asset IDs via GitHub API
    // (direct HTTPS with token / optional `gh` CLI).
    let assets = release::assets(&tag)?;
    let asset = |name: &str| {
        assets
            .get(name)
            .with_context(|| format!("The {tag} release has no {name}"))
    };
    let signature = release::asset(asset(&sig_name)?)
        .with_context(|| format!("Downloading {sig_name} from {tag}"))?;
    fs_err::create_dir_all(directory)?;
    let path = directory.join(format!("{installer}.{}.{}", build.id, std::process::id()));
    let bytes = release::download_asset_sources(
        None,
        Some(asset(installer)?),
        &path,
        &format!("{installer} from {tag}"),
        &mut |_, _| {},
    )
    .with_context(|| format!("Downloading {installer} from {tag}"))?;
    release::verify(&bytes, &String::from_utf8_lossy(&signature)).with_context(|| {
        format!(
            "Verifying {} {}",
            crate::flavor::current().installer_name,
            build.id
        )
    })?;
    Ok(bytes)
}

/// The standalone release archive filename for a remote Linux daemon on
/// `platform` (for example `river-pilot-daemon-linux-x86_64.tar.gz`).
///
/// Fails closed for any platform outside [`REMOTE_LINUX_PLATFORMS`].
pub fn daemon_archive_asset(platform: &str) -> Result<String> {
    daemon_archive_asset_for(crate::flavor::current().daemon_name, platform)
}

fn daemon_archive_asset_for(daemon_name: &str, platform: &str) -> Result<String> {
    ensure!(
        REMOTE_LINUX_PLATFORMS.contains(&platform),
        "Unsupported remote daemon platform {platform:?}; expected one of {}",
        REMOTE_LINUX_PLATFORMS.join(", ")
    );
    Ok(format!("{daemon_name}-{platform}.tar.gz"))
}

/// Downloads and minisign-verifies the standalone Linux daemon archive for
/// `build` and `platform` strictly from `build`'s pinned release tag.
///
/// Fails closed if `platform` is unsupported, the release or signature asset
/// cannot be fetched from the pinned repository, or the minisign signature
/// does not verify against the updater key pinned in this build. Sends no user
/// data — only the fixed release tag and platform asset path.
pub fn download_daemon_archive(
    build: &Build,
    platform: &str,
    progress: &mut dyn FnMut(u64, Option<u64>),
) -> Result<Vec<u8>> {
    let flavor = crate::flavor::current();
    let tag = flavor.build_release_tag(build);
    download_daemon_archive_with(
        &release::Transport::production(),
        release::repository(),
        &tag,
        flavor.daemon_name,
        build,
        platform,
        progress,
        release::verify,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper injects transport, repo, tag, flavor daemon name, and verifier for hermetic loopback tests"
)]
fn download_daemon_archive_with(
    transport: &release::Transport,
    repo: &str,
    tag: &str,
    daemon_name: &str,
    build: &Build,
    platform: &str,
    progress: &mut dyn FnMut(u64, Option<u64>),
    verify_sig: impl Fn(&[u8], &str) -> Result<()>,
) -> Result<Vec<u8>> {
    let archive_name = daemon_archive_asset_for(daemon_name, platform)?;
    let sig_name = format!("{archive_name}.sig");

    // Fast path: direct public GitHub Releases download from the pinned tag
    // URL (zero GitHub REST API calls, no server-supplied URLs, no user data).
    if let Some(signature) = release::try_direct_release_file_with(
        transport,
        repo,
        tag,
        &sig_name,
        release::API_TIMEOUT,
        DAEMON_SIG_MAX_BYTES,
        &mut |_, _| {},
    )
    .with_context(|| format!("Downloading {sig_name} from {tag}"))?
        && let Some(bytes) = release::try_direct_release_file_with(
            transport,
            repo,
            tag,
            &archive_name,
            release::DOWNLOAD_TIMEOUT,
            DAEMON_ARCHIVE_MAX_BYTES,
            progress,
        )
        .with_context(|| format!("Downloading {archive_name} from {tag}"))?
    {
        verify_sig(&bytes, &String::from_utf8_lossy(&signature))
            .with_context(|| format!("Verifying {archive_name} for {}", build.id))?;
        return Ok(bytes);
    }

    // Fallback for private repositories: resolve asset paths strictly on the
    // pinned repository and tag, never trusting arbitrary URLs.
    let assets = release::assets_with(transport, repo, tag)?;
    let asset = |name: &str| {
        assets
            .get(name)
            .with_context(|| format!("The {tag} release has no {name}"))
    };
    let signature = release::fetch_asset_bytes_with(
        transport,
        repo,
        None,
        Some(asset(&sig_name)?),
        &format!("{sig_name} from {tag}"),
        release::API_TIMEOUT,
        DAEMON_SIG_MAX_BYTES,
    )
    .with_context(|| format!("Downloading {sig_name} from {tag}"))?;
    let scratch = tempfile::tempdir().context("Creating temporary download directory")?;
    let temp_path = scratch.path().join(format!("{archive_name}.part"));
    let bytes = release::download_asset_with(
        transport,
        repo,
        None,
        Some(asset(&archive_name)?),
        &temp_path,
        &format!("{archive_name} from {tag}"),
        release::DOWNLOAD_TIMEOUT,
        DAEMON_ARCHIVE_MAX_BYTES,
        progress,
    )
    .with_context(|| format!("Downloading {archive_name} from {tag}"))?;
    verify_sig(&bytes, &String::from_utf8_lossy(&signature))
        .with_context(|| format!("Verifying {archive_name} for {}", build.id))?;
    Ok(bytes)
}

/// Strictly validates and extracts the Linux daemon ELF executable from a
/// signature-verified `.tar.gz` archive.
///
/// Rejects path traversal, symlinks/hardlinks, directories, unexpected or
/// duplicate entries, oversized entries, missing or mismatched `build-id`, and
/// ELF headers that do not match `platform`.
pub fn extract_verified_daemon_binary(
    archive_bytes: &[u8],
    expected_build: &BuildId,
    platform: &str,
) -> Result<Vec<u8>> {
    extract_verified_daemon_binary_for(
        archive_bytes,
        expected_build,
        platform,
        crate::flavor::current().daemon_name,
    )
}

fn extract_verified_daemon_binary_for(
    archive_bytes: &[u8],
    expected_build: &BuildId,
    platform: &str,
    daemon_name: &str,
) -> Result<Vec<u8>> {
    let expected_machine = match platform {
        "linux-x86_64" => ELF_MACHINE_X86_64,
        "linux-aarch64" => ELF_MACHINE_AARCH64,
        _ => bail!(
            "Unsupported remote daemon platform {platform:?}; expected one of {}",
            REMOTE_LINUX_PLATFORMS.join(", ")
        ),
    };

    let decompressed =
        GzDecoder::new(Cursor::new(archive_bytes)).take(DAEMON_ARCHIVE_DECOMPRESSED_MAX_BYTES);
    let mut archive = tar::Archive::new(decompressed);
    let mut seen = BTreeSet::new();
    let mut binary: Option<Vec<u8>> = None;
    let mut archive_build: Option<BuildId> = None;

    for entry in archive
        .entries()
        .context("Reading the remote daemon archive")?
    {
        let entry = entry.context("Reading a remote daemon archive entry")?;
        let entry_type = entry.header().entry_type();
        ensure!(
            entry_type.is_file(),
            "Refusing non-file entry ({entry_type:?}) in {daemon_name} archive"
        );
        let declared_size = entry
            .header()
            .size()
            .context("Reading entry size in remote daemon archive")?;
        let raw_path = entry
            .path()
            .context("Reading path in remote daemon archive")?;
        let name = raw_path
            .to_str()
            .with_context(|| format!("Non-UTF-8 path in {daemon_name} archive"))?
            .to_owned();
        ensure!(
            !name.is_empty()
                && !name.contains('/')
                && !name.contains('\\')
                && !name.starts_with('.'),
            "Refusing unsafe path {name:?} in {daemon_name} archive"
        );
        ensure!(
            seen.insert(name.clone()),
            "Duplicate entry {name:?} in {daemon_name} archive"
        );

        if name == daemon_name {
            ensure!(
                declared_size <= DAEMON_BIN_MAX_BYTES,
                "Archive entry {name} exceeds maximum allowed size ({DAEMON_BIN_MAX_BYTES} bytes)"
            );
            let bytes = read_bounded(entry, DAEMON_BIN_MAX_BYTES, &name)?;
            ensure!(
                !bytes.is_empty(),
                "Empty {daemon_name} binary in {expected_build} archive"
            );
            binary = Some(bytes);
        } else if name == crate::daemon::BUILD_ID {
            ensure!(
                declared_size <= DAEMON_META_MAX_BYTES,
                "Archive entry {name} exceeds maximum allowed size ({DAEMON_META_MAX_BYTES} bytes)"
            );
            let bytes = read_bounded(entry, DAEMON_META_MAX_BYTES, &name)?;
            let text = String::from_utf8(bytes)
                .with_context(|| format!("Non-UTF-8 {name} in {daemon_name} archive"))?;
            archive_build = Some(BuildId::parse(text.trim())?);
        } else if name == crate::daemon::BUILD_TIMESTAMP {
            ensure!(
                declared_size <= DAEMON_META_MAX_BYTES,
                "Archive entry {name} exceeds maximum allowed size ({DAEMON_META_MAX_BYTES} bytes)"
            );
            let _ = read_bounded(entry, DAEMON_META_MAX_BYTES, &name)?;
        } else if name == "THIRD-PARTY-NOTICES.txt" {
            ensure!(
                declared_size <= DAEMON_NOTICES_MAX_BYTES,
                "Archive entry {name} exceeds maximum allowed size ({DAEMON_NOTICES_MAX_BYTES} bytes)"
            );
            let _ = read_bounded(entry, DAEMON_NOTICES_MAX_BYTES, &name)?;
        } else {
            bail!("Unexpected entry {name:?} in {daemon_name} archive");
        }
    }

    let found_build =
        archive_build.with_context(|| format!("The {daemon_name} archive carries no build-id"))?;
    ensure!(
        found_build == *expected_build,
        "The {daemon_name} archive carries build {found_build}, expected {expected_build}"
    );
    let binary = binary.with_context(|| {
        format!("The {daemon_name} {expected_build} archive has no {daemon_name} binary")
    })?;
    verify_linux_elf_header(&binary, expected_machine, platform, daemon_name)?;
    Ok(binary)
}

fn read_bounded(reader: impl Read, max_bytes: u64, label: &str) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    reader
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut out)
        .with_context(|| format!("Reading {label} from archive"))?;
    ensure!(
        (out.len() as u64) <= max_bytes,
        "Archive entry {label} exceeds maximum allowed size ({max_bytes} bytes)"
    );
    Ok(out)
}

fn verify_linux_elf_header(
    bytes: &[u8],
    expected_machine: u16,
    platform: &str,
    daemon_name: &str,
) -> Result<()> {
    ensure!(
        bytes.len() >= 64 && &bytes[0..4] == b"\x7fELF",
        "{daemon_name} for {platform} is not a valid 64-bit ELF executable"
    );
    ensure!(
        bytes[4] == 2 && bytes[5] == 1,
        "{daemon_name} for {platform} is not a 64-bit little-endian ELF executable"
    );
    let elf_type = u16::from_le_bytes([bytes[16], bytes[17]]);
    ensure!(
        matches!(elf_type, ELF_TYPE_EXEC | ELF_TYPE_DYN),
        "{daemon_name} ELF type 0x{elf_type:04x} is not an executable or PIE binary"
    );
    let machine = u16::from_le_bytes([bytes[18], bytes[19]]);
    ensure!(
        machine == expected_machine,
        "{daemon_name} ELF machine 0x{machine:04x} does not match {platform} (expected 0x{expected_machine:04x})"
    );
    Ok(())
}

/// The tag of the release that publishes `build`'s files, as
/// `scripts/release.sh` creates it.
fn release_tag(build: &Build) -> String {
    crate::flavor::current().build_release_tag(build)
}

fn parse_manifest(bytes: &[u8], channel: Channel) -> Result<Release> {
    #[derive(Deserialize)]
    struct Archive {
        signature: String,
        url: String,
        #[serde(default)]
        download_url: Option<String>,
    }
    #[derive(Deserialize)]
    struct Body {
        version: String,
        build_id: String,
        #[serde(default)]
        build_timestamp: Option<u64>,
        #[serde(default)]
        link_level: Option<u32>,
        platforms: BTreeMap<String, Archive>,
    }
    let repo = release::repository();
    let body: Body = serde_json::from_slice(bytes)?;
    let build = Build::from_version(&body.version)?;
    ensure!(
        body.build_id == build.id.as_str(),
        "Version {} names build {} but build_id is {}",
        body.version,
        build.id,
        body.build_id
    );
    ensure!(
        build.channel == channel,
        "The {} channel published a {} build",
        channel.name(),
        build.channel.name()
    );
    let platform = Target::Daemon.platform();
    let archive = body.platforms.get(platform).with_context(|| {
        format!(
            "River Pilot {} has no {platform} build; it publishes {:?}",
            build.id,
            body.platforms.keys().collect::<Vec<_>>()
        )
    })?;
    let (mut direct_archive, api_archive) = match release::parse_asset_target(&archive.url, repo)? {
        release::AssetTarget::Api(path) => (None, path),
        release::AssetTarget::Direct(url) => (Some(url), String::new()),
    };
    if let Some(download_url) = archive.download_url.as_deref() {
        direct_archive = Some(release::validate_direct_download_url(download_url, repo)?);
    } else if direct_archive.is_none() {
        direct_archive = release::default_direct_archive_url(&build, platform);
    }
    Ok(Release {
        build,
        build_timestamp: body.build_timestamp.filter(|&ts| ts > 0),
        link_level: body.link_level,
        direct_archive,
        archive: api_archive,
        signature: archive.signature.clone(),
        from_mirror: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::BuildId;

    const MANIFEST: &str = r#"{
        "version": "0.0.0+261002-bbbbbbbb.main",
        "build_id": "261002-bbbbbbbb",
        "notes": "notes",
        "platforms": {
            "darwin-aarch64": {
                "url": "https://api.github.com/repos/riverai-org/river-pilot/releases/assets/11",
                "signature": "mac"
            },
            "linux-aarch64": {
                "url": "https://api.github.com/repos/riverai-org/river-pilot/releases/assets/22",
                "signature": "linux-aarch64"
            },
            "linux-x86_64": {
                "url": "https://api.github.com/repos/riverai-org/river-pilot/releases/assets/23",
                "signature": "linux-x86_64"
            },
            "windows-x86_64": {
                "url": "https://api.github.com/repos/riverai-org/river-pilot/releases/assets/24",
                "signature": "windows-x86_64"
            }
        }
    }"#;

    #[test]
    fn the_manifest_names_the_build_and_carries_the_daemon_archive_and_signature() {
        let release = parse_manifest(MANIFEST.as_bytes(), Channel::Main).unwrap();
        let (asset, signature, installer) = if cfg!(target_os = "windows") {
            (
                "24",
                "windows-x86_64",
                "river-pilot-installer-windows-x86_64.exe",
            )
        } else if cfg!(target_arch = "x86_64") {
            ("23", "linux-x86_64", "river-pilot-installer-linux-x86_64")
        } else {
            ("22", "linux-aarch64", "river-pilot-installer-linux-aarch64")
        };
        assert_eq!(Target::Daemon.platform(), signature);
        assert_eq!(INSTALLER, installer);
        assert_eq!(
            release.build,
            Build {
                id: BuildId::parse("261002-bbbbbbbb").unwrap(),
                channel: Channel::Main,
            }
        );
        assert_eq!(release.signature, signature);
        assert_eq!(
            release.archive,
            format!("repos/riverai-org/river-pilot/releases/assets/{asset}")
        );
        assert_eq!(
            release_tag(&release.build),
            "river-pilot/main-261002-bbbbbbbb"
        );
    }

    #[test]
    fn each_channel_reads_its_own_builds() {
        let error = parse_manifest(MANIFEST.as_bytes(), Channel::Release)
            .unwrap_err()
            .to_string();
        assert!(error.contains("published a main build"), "{error}");
        let release = Build {
            id: BuildId::parse("261002-bbbbbbbb").unwrap(),
            channel: Channel::Release,
        };
        assert_eq!(release_tag(&release), "river-pilot/261002-bbbbbbbb");
    }

    #[test]
    fn a_manifest_whose_build_id_disagrees_with_its_version_is_rejected() {
        let forged = MANIFEST.replace(
            r#""build_id": "261002-bbbbbbbb""#,
            r#""build_id": "261003-cccccccc""#,
        );
        assert!(parse_manifest(forged.as_bytes(), Channel::Main).is_err());
    }

    #[test]
    fn a_manifest_without_the_daemon_names_what_it_publishes() {
        let platform = Target::Daemon.platform();
        let without_daemon = MANIFEST.replace(platform, "linux-riscv64");
        let error = parse_manifest(without_daemon.as_bytes(), Channel::Main)
            .unwrap_err()
            .to_string();
        assert!(error.contains(&format!("no {platform} build")), "{error}");
        assert!(error.contains("linux-riscv64"), "{error}");
    }

    #[test]
    fn credentials_only_go_to_our_asset_api() {
        let elsewhere = MANIFEST.replace(
            "https://api.github.com/repos/riverai-org/river-pilot/releases/assets/",
            "https://example.com/assets/",
        );
        assert!(parse_manifest(elsewhere.as_bytes(), Channel::Main).is_err());
    }

    #[test]
    fn manifest_parses_optional_build_timestamp() {
        let legacy = parse_manifest(MANIFEST.as_bytes(), Channel::Main).unwrap();
        assert_eq!(legacy.build_timestamp, None);

        let with_ts = MANIFEST.replace(
            r#""build_id": "261002-bbbbbbbb","#,
            r#""build_id": "261002-bbbbbbbb", "build_timestamp": 1790980000,"#,
        );
        let parsed = parse_manifest(with_ts.as_bytes(), Channel::Main).unwrap();
        assert_eq!(parsed.build_timestamp, Some(1_790_980_000));
    }

    // Real offline minisign-signed test archive fixture (ELF64 LE x86_64
    // header + build-id 261231-c0f2653b + build-timestamp + notices), signed
    // with an ephemeral test keypair so tests exercise real cryptographic
    // verification with zero external binaries required.
    const TEST_ARCHIVE_B64: &str = "H4sIAAAAAAAC/+3WTWvCMBzH8VRvvoq9gUj+SZvoRRhamSBuaC8e7cMgYK3UOLz51u12kNExvMzK6O9zycMlp2+S6GW2nPC352W05ovXaDYOV313cuwviYr2/a+xUh+FoG/zz30i5Wv2JFgDjge3KavjWTvtCmeT7NBj0Erx0W5TbtN7nnGzf1nrXxgVEPpvgtQkFfFEvEsdqBj3QCv7dzbPqg7y/WP6J1V7/4XREv03gcxwYNRQS4X026i0H1nJ93ZbOJ5usrzY3ad/EwS/9k/i5//fGPTfhHM4n3Y877rushGiAAAAAAAAAAAAAAAA+Mcu1zYHDAAoAAA=";
    const TEST_TRUSTED_PUB_B64: &str = "dW50cnVzdGVkIGNvbW1lbnQ6IG1pbmlzaWduIHB1YmxpYyBrZXkgRDcyNUY4OTVCQkI4NzczMQpSV1F4ZDdpN2xmZ2wxd1ZhQ3JBempZWlhZMWd2MTdidHdiOHZhbmI2QXNXOXlSU3FQM2NOeTN2cQo=";
    const TEST_TRUSTED_SIG_B64: &str = "dW50cnVzdGVkIGNvbW1lbnQ6IHRlc3QKUlVReGQ3aTdsZmdsMSt5ZHhiN1JEMEpSZnJOWXNUZzg4WVNtU2xqWTk0NFJMODFqRC91WWtOTmJEV3Bnd3JJc2dLZVJjSkZaWllsM0ZvZ3hYWmFrV3VkeFFIcGJrUnYzYVEwPQp0cnVzdGVkIGNvbW1lbnQ6IHRpbWVzdGFtcDoxNzk4NzM5NjIzCWZpbGU6ZGFlbW9uLnRhci5negloYXNoZWQKY3hSbWtYeUVQcno2dFlXZHNsMEtrb09GRlZQVDR3Qmh4WEhyTXFmbU9WeldBcUVSL2pyYVVaYVVsSWhXWFBQUXJncUdTdThxTW9EejBXanhia2xGQ2c9PQo=";
    const TEST_ATTACKER_SIG_B64: &str = "dW50cnVzdGVkIGNvbW1lbnQ6IHRlc3QKUlVRQmd1Z1doUkNDamJyaHk2b1ZKZ2JsRGtwSjQ0cEQzS2pKekNWVytIYUZYS2NuRU5tZENhRktEWHVvYndXQm1lRjdTYXFxMmFabjhobFZNaWVTdVhocjc2OGRBWUp6blF3PQp0cnVzdGVkIGNvbW1lbnQ6IHRpbWVzdGFtcDoxNzk4NzM5NjIzCWZpbGU6ZGFlbW9uLnRhci5negloYXNoZWQKRE9hdXdsUE1nbjBOM2QyTW05ZzVtbzBzRDkyNUFCZnBGNnpMdkEyRWhTRElZeHpvUlhIamY2d1JKcDFsSXpXRko3VExOc2x6bGlPQ3N3SlhCcGFJQ2c9PQo=";

    fn make_elf(machine: u16) -> Vec<u8> {
        let mut elf = vec![0u8; 64];
        elf[0..4].copy_from_slice(b"\x7fELF");
        elf[4] = 2; // ELFCLASS64
        elf[5] = 1; // ELFDATA2LSB
        elf[6] = 1; // EV_CURRENT
        elf[16..18].copy_from_slice(&3u16.to_le_bytes());
        elf[18..20].copy_from_slice(&machine.to_le_bytes());
        elf
    }

    fn build_tar_gz(entries: &[(&str, tar::EntryType, &[u8], Option<&str>)]) -> Vec<u8> {
        let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut builder = tar::Builder::new(encoder);
        for (path, kind, data, link_target) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(*kind);
            header.set_mode(0o755);
            header.set_size(data.len() as u64);
            header.set_cksum();
            if let Some(target) = link_target {
                builder.append_link(&mut header, path, target).unwrap();
            } else {
                builder
                    .append_data(&mut header, path, Cursor::new(*data))
                    .unwrap();
            }
        }
        builder.into_inner().unwrap().finish().unwrap()
    }

    type RecordedRequest = (String, Vec<(String, String)>);
    type RecordedRequests = std::sync::Arc<std::sync::Mutex<Vec<RecordedRequest>>>;

    struct HttpStub {
        origin: String,
        requests: RecordedRequests,
        _shutdown: tokio::sync::oneshot::Sender<()>,
        _thread: std::thread::JoinHandle<()>,
    }

    impl HttpStub {
        fn start(
            handler: impl Fn(&str) -> (u16, Vec<(String, String)>, Vec<u8>) + Send + Sync + 'static,
        ) -> Self {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let (addr_tx, addr_rx) = std::sync::mpsc::channel();
            let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();
            let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let requests_bg = std::sync::Arc::clone(&requests);
            let handler = std::sync::Arc::new(handler);
            let thread = std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    addr_tx.send(listener.local_addr().unwrap()).unwrap();
                    loop {
                        tokio::select! {
                            _ = &mut shutdown_rx => break,
                            accepted = listener.accept() => {
                                let Ok((mut socket, _)) = accepted else { break };
                                let requests = std::sync::Arc::clone(&requests_bg);
                                let handler = std::sync::Arc::clone(&handler);
                                tokio::spawn(async move {
                                    let mut buf = vec![0u8; 8192];
                                    let n = socket.read(&mut buf).await.unwrap_or(0);
                                    let raw = String::from_utf8_lossy(&buf[..n]);
                                    let mut lines = raw.split("\r\n");
                                    let first = lines.next().unwrap_or("");
                                    let path = first.split_whitespace().nth(1).unwrap_or("/").to_owned();
                                    let headers: Vec<(String, String)> = lines
                                        .take_while(|line| !line.is_empty())
                                        .filter_map(|line| {
                                            let (k, v) = line.split_once(':')?;
                                            Some((k.trim().to_ascii_lowercase(), v.trim().to_owned()))
                                        })
                                        .collect();
                                    requests.lock().unwrap().push((path.clone(), headers));
                                    let (status, extra_headers, body) = handler(&path);
                                    let mut head = format!(
                                        "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n",
                                        body.len()
                                    );
                                    for (k, v) in extra_headers {
                                        head.push_str(&format!("{k}: {v}\r\n"));
                                    }
                                    head.push_str("\r\n");
                                    let _ = socket.write_all(head.as_bytes()).await;
                                    let _ = socket.write_all(&body).await;
                                });
                            }
                        }
                    }
                });
            });
            let addr = addr_rx.recv().unwrap();
            Self {
                origin: format!("http://{addr}"),
                requests,
                _shutdown: shutdown_tx,
                _thread: thread,
            }
        }
    }

    fn loopback_transport(github_origin: &str, api_origin: &str) -> release::Transport {
        release::Transport {
            github_origin: github_origin.to_owned(),
            api_origin: api_origin.to_owned(),
            https_only: false,
            extra_allowed_hosts: vec!["127.0.0.1".to_owned()],
            token: None,
            gh_binary: None,
            max_metadata_bytes: release::MAX_METADATA_BYTES,
            max_archive_bytes: release::MAX_ARCHIVE_BYTES,
        }
    }

    #[test]
    fn download_daemon_archive_verifies_minisign_pinned_url_and_sends_no_user_data() {
        use base64::{Engine, engine::general_purpose::STANDARD};

        let archive_bytes = STANDARD.decode(TEST_ARCHIVE_B64).unwrap();
        let archive_clone = archive_bytes.clone();
        let github = HttpStub::start(move |path| match path {
            "/riverai-org/river-pilot/releases/download/river-pilot/261231-c0f2653b/river-pilot-daemon-linux-x86_64.tar.gz.sig" => {
                (200, vec![], TEST_TRUSTED_SIG_B64.as_bytes().to_vec())
            }
            "/riverai-org/river-pilot/releases/download/river-pilot/261231-c0f2653b/river-pilot-daemon-linux-x86_64.tar.gz" => {
                (200, vec![], archive_clone.clone())
            }
            other => (404, vec![], format!("unexpected {other}").into_bytes()),
        });
        let api =
            HttpStub::start(|other| (404, vec![], format!("unexpected api {other}").into_bytes()));
        let transport = loopback_transport(&github.origin, &api.origin);
        let build = Build {
            id: BuildId::parse("261231-c0f2653b").unwrap(),
            channel: Channel::Release,
        };
        let mut saw_progress = 0u64;
        let fetched = download_daemon_archive_with(
            &transport,
            "riverai-org/river-pilot",
            "river-pilot/261231-c0f2653b",
            "river-pilot-daemon",
            &build,
            "linux-x86_64",
            &mut |received, _| saw_progress = received,
            |bytes, sig| {
                crate::cdn_pointer::verify_detached_minisign(
                    bytes,
                    sig,
                    &[TEST_TRUSTED_PUB_B64],
                    false,
                )
            },
        )
        .unwrap();
        assert_eq!(fetched, archive_bytes);
        assert_eq!(saw_progress, archive_bytes.len() as u64);

        // Extract and verify ELF64 x86_64 binary + build-id.
        let elf = extract_verified_daemon_binary(&fetched, &build.id, "linux-x86_64").unwrap();
        assert_eq!(&elf[0..4], b"\x7fELF");
        assert_eq!(u16::from_le_bytes([elf[18], elf[19]]), ELF_MACHINE_X86_64);

        // Zero API calls on direct public download, and zero user data in HTTP headers.
        assert!(api.requests.lock().unwrap().is_empty());
        let reqs = github.requests.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        for (path, headers) in reqs.iter() {
            assert!(
                path.starts_with(
                    "/riverai-org/river-pilot/releases/download/river-pilot/261231-c0f2653b/river-pilot-daemon-linux-x86_64.tar.gz"
                ),
                "unexpected path {path}"
            );
            for (name, value) in headers {
                assert!(
                    matches!(name.as_str(), "host" | "user-agent" | "accept"),
                    "unexpected request header {name}: {value}"
                );
                if name == "user-agent" {
                    assert_eq!(value, release::USER_AGENT_VALUE);
                }
            }
        }
    }

    #[test]
    fn download_daemon_archive_fails_closed_on_tampered_bytes_attacker_sig_or_bad_redirect() {
        use base64::{Engine, engine::general_purpose::STANDARD};

        let mut tampered = STANDARD.decode(TEST_ARCHIVE_B64).unwrap();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        let archive_ok = STANDARD.decode(TEST_ARCHIVE_B64).unwrap();

        // 1. Tampered archive bytes fail cryptographic verification.
        let tampered_clone = tampered.clone();
        let github_tampered = HttpStub::start(move |path| {
            if path.ends_with(".sig") {
                (200, vec![], TEST_TRUSTED_SIG_B64.as_bytes().to_vec())
            } else {
                (200, vec![], tampered_clone.clone())
            }
        });
        let api = HttpStub::start(|_| (404, vec![], Vec::new()));
        let build = Build {
            id: BuildId::parse("261231-c0f2653b").unwrap(),
            channel: Channel::Release,
        };
        let err = download_daemon_archive_with(
            &loopback_transport(&github_tampered.origin, &api.origin),
            "riverai-org/river-pilot",
            "river-pilot/261231-c0f2653b",
            "river-pilot-daemon",
            &build,
            "linux-x86_64",
            &mut |_, _| {},
            |bytes, sig| {
                crate::cdn_pointer::verify_detached_minisign(
                    bytes,
                    sig,
                    &[TEST_TRUSTED_PUB_B64],
                    false,
                )
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("Verifying"), "{err}");

        // 2. Signature from an untrusted attacker key fails closed.
        let archive_clone = archive_ok.clone();
        let github_attacker = HttpStub::start(move |path| {
            if path.ends_with(".sig") {
                (200, vec![], TEST_ATTACKER_SIG_B64.as_bytes().to_vec())
            } else {
                (200, vec![], archive_clone.clone())
            }
        });
        assert!(
            download_daemon_archive_with(
                &loopback_transport(&github_attacker.origin, &api.origin),
                "riverai-org/river-pilot",
                "river-pilot/261231-c0f2653b",
                "river-pilot-daemon",
                &build,
                "linux-x86_64",
                &mut |_, _| {},
                |bytes, sig| {
                    crate::cdn_pointer::verify_detached_minisign(
                        bytes,
                        sig,
                        &[TEST_TRUSTED_PUB_B64],
                        false,
                    )
                },
            )
            .is_err()
        );

        // 3. Redirect to a non-GitHub host is rejected before downloading.
        let github_redirect = HttpStub::start(|_| {
            (
                302,
                vec![(
                    "Location".to_owned(),
                    "https://evil.example.com/river-pilot-daemon.tar.gz.sig".to_owned(),
                )],
                Vec::new(),
            )
        });
        let redirect_err = download_daemon_archive_with(
            &loopback_transport(&github_redirect.origin, &api.origin),
            "riverai-org/river-pilot",
            "river-pilot/261231-c0f2653b",
            "river-pilot-daemon",
            &build,
            "linux-x86_64",
            &mut |_, _| {},
            |_, _| Ok(()),
        )
        .unwrap_err();
        assert!(
            format!("{redirect_err:#}").contains("evil.example.com")
                || format!("{redirect_err:#}").contains("Refusing"),
            "{redirect_err:#}"
        );

        // 4. Unsupported platforms are rejected before any HTTP call.
        assert!(daemon_archive_asset("darwin-aarch64").is_err());
        assert!(daemon_archive_asset("../linux-x86_64").is_err());
    }

    #[test]
    fn extract_verified_daemon_binary_enforces_build_id_elf_arch_and_strict_entries() {
        let build_id = BuildId::parse("261231-c0f2653b").unwrap();
        let x86 = make_elf(ELF_MACHINE_X86_64);
        let arm = make_elf(ELF_MACHINE_AARCH64);

        // Valid aarch64 archive extracts cleanly.
        let valid_arm = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            ("river-pilot-daemon", tar::EntryType::Regular, &arm, None),
        ]);
        let extracted =
            extract_verified_daemon_binary(&valid_arm, &build_id, "linux-aarch64").unwrap();
        assert_eq!(extracted, arm);

        // Wrong ELF architecture fails closed.
        let err = extract_verified_daemon_binary(&valid_arm, &build_id, "linux-x86_64")
            .unwrap_err()
            .to_string();
        assert!(err.contains("ELF machine"), "{err}");

        // Wrong build-id fails closed.
        let wrong_build = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261230-aaaaaaaa\n",
                None,
            ),
            ("river-pilot-daemon", tar::EntryType::Regular, &x86, None),
        ]);
        let err = extract_verified_daemon_binary(&wrong_build, &build_id, "linux-x86_64")
            .unwrap_err()
            .to_string();
        assert!(err.contains("261230-aaaaaaaa"), "{err}");

        // Symlink entry fails closed.
        let with_symlink = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            (
                "river-pilot-daemon",
                tar::EntryType::Symlink,
                &[],
                Some("/bin/sh"),
            ),
        ]);
        assert!(extract_verified_daemon_binary(&with_symlink, &build_id, "linux-x86_64").is_err());

        // Unexpected entry fails closed.
        let with_extra = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            ("river-pilot-daemon", tar::EntryType::Regular, &x86, None),
            (
                "malicious.sh",
                tar::EntryType::Regular,
                b"#!/bin/sh\n",
                None,
            ),
        ]);
        let err = extract_verified_daemon_binary(&with_extra, &build_id, "linux-x86_64")
            .unwrap_err()
            .to_string();
        assert!(err.contains("Unexpected entry"), "{err}");

        // Subdirectory/traversal entry fails closed.
        let with_subdir = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            (
                "sub/river-pilot-daemon",
                tar::EntryType::Regular,
                &x86,
                None,
            ),
        ]);
        assert!(extract_verified_daemon_binary(&with_subdir, &build_id, "linux-x86_64").is_err());

        // Hardlink entry fails closed.
        let with_hardlink = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            (
                "river-pilot-daemon",
                tar::EntryType::Link,
                &[],
                Some("build-id"),
            ),
        ]);
        assert!(extract_verified_daemon_binary(&with_hardlink, &build_id, "linux-x86_64").is_err());

        // Duplicate entry fails closed.
        let with_dup = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            ("river-pilot-daemon", tar::EntryType::Regular, &x86, None),
        ]);
        let err = extract_verified_daemon_binary(&with_dup, &build_id, "linux-x86_64")
            .unwrap_err()
            .to_string();
        assert!(err.contains("Duplicate entry"), "{err}");

        // Oversized metadata entry (build-timestamp) fails closed.
        let oversized_ts = vec![b'9'; (DAEMON_META_MAX_BYTES as usize) + 1];
        let with_oversized_ts = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            (
                "build-timestamp",
                tar::EntryType::Regular,
                &oversized_ts,
                None,
            ),
            ("river-pilot-daemon", tar::EntryType::Regular, &x86, None),
        ]);
        let err = extract_verified_daemon_binary(&with_oversized_ts, &build_id, "linux-x86_64")
            .unwrap_err()
            .to_string();
        assert!(err.contains("exceeds maximum allowed size"), "{err}");

        // Relocatable ELF (ET_REL = 1) and truncated (< 64-byte) ELF fail closed.
        let mut reloc = make_elf(ELF_MACHINE_X86_64);
        reloc[16..18].copy_from_slice(&1u16.to_le_bytes());
        let with_reloc = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            ("river-pilot-daemon", tar::EntryType::Regular, &reloc, None),
        ]);
        let err = extract_verified_daemon_binary(&with_reloc, &build_id, "linux-x86_64")
            .unwrap_err()
            .to_string();
        assert!(err.contains("ELF type"), "{err}");

        let truncated = x86[..32].to_vec();
        let with_trunc = build_tar_gz(&[
            (
                "build-id",
                tar::EntryType::Regular,
                b"261231-c0f2653b\n",
                None,
            ),
            (
                "river-pilot-daemon",
                tar::EntryType::Regular,
                &truncated,
                None,
            ),
        ]);
        assert!(extract_verified_daemon_binary(&with_trunc, &build_id, "linux-x86_64").is_err());
    }
}
