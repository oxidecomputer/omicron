// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Conversions between omicron types and those exported by versioned
//! switch zone APIs.
//!
//! This is for conversions that don't fit neatly into a version crate
//! `impls` module. For example, glueing together types from
//! dpd-client and omicron_common.

/// Different APIs have their own VNI definitions, all of which
/// must be 24 bits per RFC 8926. This simplifies conversions
/// between such types.
pub trait VniType: Sized {
    /// Returns the VNI in big endian bytes.
    fn to_be_bytes(self) -> [u8; 3];

    /// Constructs the VNI from big endian bytes.
    fn from_be_bytes(bits: [u8; 3]) -> Self;

    /// Converts self into another type that also implements [`VniType`].
    fn into_vni<T: VniType>(self) -> T {
        T::from_be_bytes(self.to_be_bytes())
    }
}

impl VniType for dpd_client::Vni {
    fn to_be_bytes(self) -> [u8; 3] {
        const _: () = assert!(dpd_client::Vni::MAX_VNI.to_be_bytes()[0] == 0);
        let [_, a, b, c] = self.as_u32().to_be_bytes();
        [a, b, c]
    }

    fn from_be_bytes([a, b, c]: [u8; 3]) -> Self {
        const _: () = assert!(dpd_client::Vni::MAX_VNI == 0xFF_FFFF);
        dpd_client::Vni::new(u32::from_be_bytes([0, a, b, c])).unwrap()
    }
}

impl VniType for omicron_common::api::external::Vni {
    fn to_be_bytes(self) -> [u8; 3] {
        const _: () = assert!(
            omicron_common::api::external::Vni::MAX_VNI.to_be_bytes()[0] == 0
        );
        let [_, a, b, c] = self.as_u32().to_be_bytes();
        [a, b, c]
    }

    fn from_be_bytes([a, b, c]: [u8; 3]) -> Self {
        const _: () =
            assert!(omicron_common::api::external::Vni::MAX_VNI == 0xFF_FFFF);
        omicron_common::api::external::Vni::try_from(u32::from_be_bytes([
            0, a, b, c,
        ]))
        .unwrap()
    }
}
