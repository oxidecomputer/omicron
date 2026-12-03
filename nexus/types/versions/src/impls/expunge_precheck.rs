// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::latest::expunge_precheck::ControlPlanePrecheck;
use crate::latest::expunge_precheck::DistributedStoragePrecheck;
use crate::latest::expunge_precheck::ExpungePrecheck;

impl ExpungePrecheck {
    /// Assembles an `ExpungePrecheck` from the results of each check.
    ///
    /// This computes `ok` from the checks' risks. Callers should use this
    /// rather than constructing an `ExpungePrecheck` directly so that `ok` is
    /// always consistent with the checks.
    pub fn new(
        distributed_storage: DistributedStoragePrecheck,
        control_plane: ControlPlanePrecheck,
    ) -> Self {
        let ok = distributed_storage.risks.is_empty()
            && control_plane.risks.is_empty();
        ExpungePrecheck { ok, distributed_storage, control_plane }
    }

    /// Returns whether all checks passed (none found any risks)
    pub fn ok(&self) -> bool {
        self.ok
    }

    /// Returns the result of the distributed storage check
    pub fn distributed_storage(&self) -> &DistributedStoragePrecheck {
        &self.distributed_storage
    }

    /// Returns the result of the control plane check
    pub fn control_plane(&self) -> &ControlPlanePrecheck {
        &self.control_plane
    }
}
