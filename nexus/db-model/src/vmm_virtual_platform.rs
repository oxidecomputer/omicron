// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::impl_enum_type;
use crate::instance_virtual_platform::InstanceVirtualPlatform as DbInstanceVirtualPlatform;
use serde::{Deserialize, Serialize};

use std::fmt::{Display, Formatter, Result};

impl_enum_type!(
    VmmVirtualPlatformEnum:

    /// A `VmmVirtualPlatform` is the "actual" platform to use when
    /// instantiating a virtual platform.
    ///
    /// This is in contrast to an `InstanceVirtualPlatform`, which is only a
    /// symbolic selector for a `VmmVirtualPlatform`.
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
    pub enum VmmVirtualPlatform;

    GenericV0P0 => b"generic_v0_p0"
    GenericV1P0 => b"generic_v1_p0"
    GenericV1P1 => b"generic_v1_p1"
);

// The explicit virtual platforms described by `VmmVirtualPlatform` are a subset
// of the virtual platforms that might be described in the API, so we should
// always be able to go from this to an API type.
impl From<VmmVirtualPlatform> for DbInstanceVirtualPlatform {
    fn from(value: VmmVirtualPlatform) -> Self {
        match value {
            VmmVirtualPlatform::GenericV0P0 => Self::GenericV0P0,
            VmmVirtualPlatform::GenericV1P0 => Self::GenericV1P0,
            VmmVirtualPlatform::GenericV1P1 => Self::GenericV1P1,
        }
    }
}

impl VmmVirtualPlatform {
    pub fn name(&self) -> &'static str {
        match self {
            VmmVirtualPlatform::GenericV0P0 => "generic_v0_p0",
            VmmVirtualPlatform::GenericV1P0 => "generic_v1_p0",
            VmmVirtualPlatform::GenericV1P1 => "generic_v1_p1",
        }
    }
}

impl Display for VmmVirtualPlatform {
    fn fmt(&self, f: &mut Formatter) -> Result {
        write!(f, "{}", self.name())
    }
}
