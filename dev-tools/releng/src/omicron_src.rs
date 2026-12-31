// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The omicron source files voxel needs to run a TUF repo on emulated
//! hardware. They are included in the v2 repo as an extra target.

use anyhow::{Context, Result};
use camino::Utf8Path;
use fs_err as fs;

pub(crate) const TARGET_NAME: &str = "extra/omicron-src.tar";

const FILES: [&str; 3] = [
    "sled-agent/src/config.rs",
    "sled-hardware/src/lib.rs",
    "tools/install_runner_prerequisites.sh",
];

/// Write a tar of `FILES`, as they are in `workspace`, to `dest`.
pub(crate) fn write_tar(workspace: &Utf8Path, dest: &Utf8Path) -> Result<()> {
    let mut builder = tar::Builder::new(fs::File::create(dest)?);
    builder.mode(tar::HeaderMode::Deterministic);
    for file in FILES {
        builder
            .append_path_with_name(workspace.join(file), file)
            .with_context(|| format!("adding {file} to {dest}"))?;
    }
    builder.into_inner().with_context(|| format!("finishing {dest}"))?;
    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn tar_has_the_workspace_files() {
        let dir = camino_tempfile::tempdir().unwrap();
        let path = dir.path().join("omicron-src.tar");
        write_tar(&crate::WORKSPACE_DIR, &path).unwrap();

        let unpacked = dir.path().join("unpacked");
        tar::Archive::new(fs::File::open(&path).unwrap())
            .unpack(&unpacked)
            .unwrap();
        for file in FILES {
            assert_eq!(
                fs::read(unpacked.join(file)).unwrap(),
                fs::read(crate::WORKSPACE_DIR.join(file)).unwrap(),
                "{file}"
            );
        }
    }
}
