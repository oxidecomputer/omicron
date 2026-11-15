// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Types for system-level networking.

use dpd_types::network;
use omicron_common::api::external::Vni;

pub use sled_agent_types_versions::latest::system_networking::*;

const _: () = assert!(Vni::MAX_VNI == network::Vni::MAX_VNI);

pub fn to_dpd_vni(vni: Vni) -> network::Vni {
    network::Vni::try_from(vni.as_u32())
        .expect("omicron and dpd VNIs share the same 24-bit bound")
}
