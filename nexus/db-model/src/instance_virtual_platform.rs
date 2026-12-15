// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::impl_enum_type;
use crate::vmm_virtual_platform::VmmVirtualPlatform;
use nexus_types::external_api::instance as instance_api;
use serde::{Deserialize, Serialize};

impl_enum_type!(
    InstanceVirtualPlatformEnum:

    /// An `InstanceVirtualPlatform` is a symbolic selector for some specific
    /// `VmmVirtualPlatform`.
    #[derive(
        Copy,
        Clone,
        Debug,
        PartialEq,
        AsExpression,
        FromSqlRow,
        Serialize,
        Deserialize
    )]
    pub enum InstanceVirtualPlatform;

    GenericV0P0 => b"generic_v0_p0"
    GenericV0Latest => b"generic_v0_latest"
    GenericV1P0 => b"generic_v1_p0"
    GenericV1P1 => b"generic_v1_p1"
    GenericV1Latest => b"generic_v1_latest"
);

impl InstanceVirtualPlatform {
    pub fn name(&self) -> &'static str {
        match self {
            InstanceVirtualPlatform::GenericV0P0 => "generic_v0_p0",
            InstanceVirtualPlatform::GenericV0Latest => "generic_v0_latest",
            InstanceVirtualPlatform::GenericV1P0 => "generic_v1_p0",
            InstanceVirtualPlatform::GenericV1P1 => "generic_v1_p1",
            InstanceVirtualPlatform::GenericV1Latest => "generic_v1_latest",
        }
    }
}

impl From<instance_api::InstanceVirtualPlatform> for InstanceVirtualPlatform {
    fn from(value: instance_api::InstanceVirtualPlatform) -> Self {
        use instance_api::InstanceVirtualPlatform as ApiPlatform;
        match value {
            ApiPlatform::GenericV0P0 => Self::GenericV0P0,
            ApiPlatform::GenericV0Latest => Self::GenericV0Latest,
            ApiPlatform::GenericV1P0 => Self::GenericV1P0,
            ApiPlatform::GenericV1P1 => Self::GenericV1P1,
            ApiPlatform::GenericV1Latest => Self::GenericV1Latest,
        }
    }
}

impl From<InstanceVirtualPlatform> for instance_api::InstanceVirtualPlatform {
    fn from(value: InstanceVirtualPlatform) -> Self {
        match value {
            InstanceVirtualPlatform::GenericV0P0 => Self::GenericV0P0,
            InstanceVirtualPlatform::GenericV0Latest => Self::GenericV0Latest,
            InstanceVirtualPlatform::GenericV1P0 => Self::GenericV1P0,
            InstanceVirtualPlatform::GenericV1P1 => Self::GenericV1P1,
            InstanceVirtualPlatform::GenericV1Latest => Self::GenericV1Latest,
        }
    }
}

/// An InstanceVirtualPlatform is an instance's request for how the VM should be
/// shaped and what features it can have, as is a VmmVirtualPlatform. The
/// difference between these is that a a VmmVirtualPlatform describes a specific
/// virtual platform at some revision, while an InstanceVirtualPlatform can be a
/// looser request for whichever revision of a platform is compatible with the
/// request.
///
/// Concretely, an InstanceVirtualPlatform's `GenericV0Latest` means "some
/// `GenericV0P<X>`", whatever is the most recent. It's even possible that "most
/// recent" changes across an instance's stop/start, such as if rack software
/// has been updated! That "pick a version of this platform that will do"
/// behavior happens.. here.
impl InstanceVirtualPlatform {
    pub fn select_vmm_platform(&self) -> VmmVirtualPlatform {
        match self {
            InstanceVirtualPlatform::GenericV0P0 => {
                VmmVirtualPlatform::GenericV0P0
            }
            InstanceVirtualPlatform::GenericV0Latest => {
                VmmVirtualPlatform::GenericV0P0
            }
            InstanceVirtualPlatform::GenericV1P0 => {
                VmmVirtualPlatform::GenericV1P0
            }
            InstanceVirtualPlatform::GenericV1P1 => {
                VmmVirtualPlatform::GenericV1P1
            }
            InstanceVirtualPlatform::GenericV1Latest => {
                VmmVirtualPlatform::GenericV1P1
            }
        }
    }
}
