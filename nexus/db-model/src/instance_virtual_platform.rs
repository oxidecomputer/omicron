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

    InitialV1 => b"initial_v1"
    InitialLatest => b"initial_latest"
    GenericV1 => b"generic_v1"
    GenericLatest => b"generic_latest"
);

impl InstanceVirtualPlatform {
    pub fn name(&self) -> &'static str {
        match self {
            InstanceVirtualPlatform::InitialV1 => "initial_v1",
            InstanceVirtualPlatform::InitialLatest => "initial_latest",
            InstanceVirtualPlatform::GenericV1 => "generic_v1",
            InstanceVirtualPlatform::GenericLatest => "generic_latest",
        }
    }
}

impl From<instance_api::InstanceVirtualPlatform> for InstanceVirtualPlatform {
    fn from(value: instance_api::InstanceVirtualPlatform) -> Self {
        use instance_api::InstanceVirtualPlatform as ApiPlatform;
        match value {
            ApiPlatform::InitialV1 => Self::InitialV1,
            ApiPlatform::InitialLatest => Self::InitialLatest,
            ApiPlatform::GenericV1 => Self::GenericV1,
            ApiPlatform::GenericLatest => Self::GenericLatest,
        }
    }
}

impl From<InstanceVirtualPlatform> for instance_api::InstanceVirtualPlatform {
    fn from(value: InstanceVirtualPlatform) -> Self {
        match value {
            InstanceVirtualPlatform::InitialV1 => Self::InitialV1,
            InstanceVirtualPlatform::InitialLatest => Self::InitialLatest,
            InstanceVirtualPlatform::GenericV1 => Self::GenericV1,
            InstanceVirtualPlatform::GenericLatest => Self::GenericLatest,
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
/// Concretely, an InstanceVirtualPlatform's `Generic` means "any version of
/// Generic will do" and lets us pick the latest `Generic`, including
/// potentially across instance reboots! That "pick a version of this platform
/// that will do" behavior happens.. here.
impl InstanceVirtualPlatform {
    pub fn select_vmm_platform(&self) -> VmmVirtualPlatform {
        match self {
            InstanceVirtualPlatform::InitialV1 => VmmVirtualPlatform::InitialV1,
            InstanceVirtualPlatform::InitialLatest => {
                VmmVirtualPlatform::InitialV1
            }
            InstanceVirtualPlatform::GenericV1 => VmmVirtualPlatform::GenericV1,
            InstanceVirtualPlatform::GenericLatest => {
                VmmVirtualPlatform::GenericV1
            }
        }
    }
}
