// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Versioned types for the wicketd commissioning API.
//!
//! # Adding a new API version
//!
//! When adding a new API version N with added or changed types:
//!
//! 1. Create `<version_name>/mod.rs`, where `<version_name>` is the lowercase
//!    form of the new version's identifier, as defined in the API trait's
//!    `api_versions!` macro.
//!
//! 2. Add to the end of this list:
//!
//!    ```rust,ignore
//!    #[path = "<version_name>/mod.rs"]
//!    pub mod vN;
//!    ```
//!
//! 3. Add your types to the new module, mirroring the module structure from
//!    earlier versions.
//!
//! 4. Update `latest.rs` with new and updated types from the new version.
//!
//! For more information, see RFD 619.
//!
//! Note: `wicket-cli-types` uses fixed identifiers from this crate. See the
//! comment in its `lib.rs` for more information.

mod impls;
pub mod latest;
#[path = "initial/mod.rs"]
pub mod v1;
#[path = "full_service_ip_pool_details/mod.rs"]
pub mod v2;
#[path = "bgp_peer_src_addr/mod.rs"]
pub mod v3;
#[path = "update_elapsed/mod.rs"]
pub mod v4;
#[path = "multirack_join/mod.rs"]
pub mod v5;
#[path = "update_progress_repository/mod.rs"]
pub mod v6;
#[path = "trust_quorum_members/mod.rs"]
pub mod v7;
#[path = "abort_update/mod.rs"]
pub mod v8;
