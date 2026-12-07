// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Expunge precheck types for version `EXPUNGE_PRECHECK_CONTROL_PLANE`.

use crate::Unrepresentable;
use crate::v2026_11_24_00;
use crate::v2026_11_24_00::expunge_precheck::DistributedStoragePrecheck;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Result of checking whether it'd be dangerous to expunge a working sled or
/// physical disk
///
/// If `ok` is `true`, no check found any risks. Otherwise, each check lists the
/// risks that it found.
// The fields are not `pub` so that code outside this crate can't construct a
// value whose `ok` disagrees with the checks' risks.  Use
// `ExpungePrecheck::new()` to construct one and the accessor methods to read
// it.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct ExpungePrecheck {
    /// Whether all checks passed
    ///
    /// This is `true` if and only if none of the checks below found any
    /// risks.
    pub(crate) ok: bool,
    /// Whether data in distributed storage that was stored on expunged
    /// physical disks has been fully re-replicated
    pub(crate) distributed_storage: DistributedStoragePrecheck,
    /// Whether the control plane has finished recovering from previous
    /// expungements
    pub(crate) control_plane: ControlPlanePrecheck,
}

/// Result of the check that the control plane has finished recovering from
/// previous expungements
///
/// This check passes when the system has accounted for all expunged sleds and
/// physical disks, has finished deploying replacements for any control plane
/// components that were lost, and those replacements are working.
///
/// This check may report risks while the system deploys control plane
/// components for reasons other than repair, such as to a newly added sled or
/// physical disk or as part of a self-service update.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct ControlPlanePrecheck {
    /// Human-readable descriptions of risks found by this check
    ///
    /// If this list is empty, this check passed.
    pub risks: Vec<String>,
}

// Response-only type: convert from new to old.
impl TryFrom<ExpungePrecheck>
    for v2026_11_24_00::expunge_precheck::ExpungePrecheck
{
    type Error = Unrepresentable;

    fn try_from(new: ExpungePrecheck) -> Result<Self, Unrepresentable> {
        // Destructure the whole struct so that adding a field causes a compile
        // error here.
        let ExpungePrecheck { ok, distributed_storage, control_plane } = new;

        // The older version has no place for the control plane check.  If that
        // check found risks, then an older client would see an incomplete
        // result, and possibly `ok: true` when it may not be safe to expunge
        // anything.  Fail instead so that the client is told to upgrade.
        if !control_plane.risks.is_empty() {
            return Err(Unrepresentable {
                what: "risks found by the control plane check",
            });
        }

        // With no control plane risks, `ok` reflects only the distributed
        // storage check, which the older version does include.
        Ok(Self { ok, distributed_storage })
    }
}
