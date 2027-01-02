//! The installer Settings → Hosts runs through this daemon
//! (`river_pilot_core::host_install`): `install::check` and `install::install`,
//! the very steps `river-pilot daemon install <host>` prints, each change to them
//! handed to the window as `StepView`s instead of printed.

use std::{path::PathBuf, sync::Arc};

use anyhow::Result;
use river_pilot_core::{
    config::Config,
    host_install::{Show, Stoppable, Work},
};
use serde_json::{Value, json};

use crate::{
    install::{INSTALL_STEPS, install_labels},
    ssh::Target,
    steps::Steps,
};

type Targets = dyn Fn(&str) -> Result<Target> + Send + Sync;
type Sources = dyn Fn() -> Result<crate::install::Source> + Send + Sync;

pub struct Installer {
    target: Arc<Targets>,
    source: Arc<Sources>,
    /// Whether the builds it installs are this published desktop's own
    /// (`install::Guard::ThisDesktop`).
    published: bool,
}

impl Installer {
    /// This machine's: a host is reached as its links reach it
    /// (`Target::for_host`), with the daemon builds its app carries or fetches
    /// on demand (`install::source`).
    pub fn new() -> Self {
        Self {
            target: Arc::new(Target::for_host),
            source: Arc::new(crate::install::source),
            published: crate::install::bundled_builds_published(),
        }
    }

    /// An installer that reaches each host through `target` and installs
    /// the builds in `binaries`.
    pub fn with(
        target: impl Fn(&str) -> Result<Target> + Send + Sync + 'static,
        binaries: impl Fn() -> Result<PathBuf> + Send + Sync + 'static,
    ) -> Self {
        Self {
            target: Arc::new(target),
            source: Arc::new(move || binaries().map(crate::install::Source::Directory)),
            published: false,
        }
    }

    /// This installer, for a desktop that `published` or not (a
    /// development build, as `with` makes).
    pub fn published(self, published: bool) -> Self {
        Self { published, ..self }
    }
}

impl Default for Installer {
    fn default() -> Self {
        Self::new()
    }
}

impl river_pilot_core::host_install::Installer for Installer {
    fn check(&self, host: &str, show: Show) -> Work {
        let (host, target, source) = (host.to_owned(), self.target.clone(), self.source.clone());
        Box::pin(async move {
            let (target, source) = (target(&host)?, source()?);
            let [connecting, ..] = install_labels(&host);
            let steps = view(1, &[connecting], show);
            let found = crate::install::check_with_source(&target, &source, &steps).await?;
            Ok(serde_json::to_value(found)?)
        })
    }

    fn install(&self, host: &str, config: Config, show: Show, stoppable: Arc<Stoppable>) -> Work {
        let (host, target, source) = (host.to_owned(), self.target.clone(), self.source.clone());
        let guard = crate::install::Guard::ThisDesktop {
            published: self.published,
        };
        Box::pin(async move {
            let (target, source) = (target(&host)?, source()?);
            let steps = view(INSTALL_STEPS, &install_labels(&host), show);
            let installed = crate::install::install_with_source(
                &target, &source, &config, guard, &steps, &stoppable,
            )
            .await?;
            Ok(json!({
                "platform": installed.platform,
                "build": installed.hash,
                "uploaded": installed.uploaded,
                "configWritten": installed.config_written,
                "hostId": installed.host_id,
                "status": installed.status,
            }))
        })
    }
}

/// Steps that hand each change to `show`.
fn view(total: usize, planned: &[String], show: Show) -> Steps {
    Steps::view(
        total,
        planned,
        Box::new(move |steps| show(serde_json::to_value(steps).unwrap_or(Value::Null))),
    )
}
