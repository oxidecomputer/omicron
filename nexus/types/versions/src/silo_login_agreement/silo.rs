// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::num::NonZeroU32;

use omicron_common::api::external::Nullable;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::v2025_11_20_00;

/// View of silo authentication settings
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct SiloAuthSettings {
    pub silo_id: Uuid,

    /// Maximum lifetime of a device token in seconds. If set to null, users
    /// will be able to create tokens that do not expire.
    pub device_token_max_ttl_seconds: Option<u32>,

    /// Agreement text to display on local login pages. Users must agree before
    /// proceeding. Not intended to be shown on SAML login pages, as we expect
    /// the identity provider's login page to provide this text.
    pub agreement_text: Option<String>,
}

impl From<SiloAuthSettings> for v2025_11_20_00::silo::SiloAuthSettings {
    fn from(s: SiloAuthSettings) -> Self {
        Self {
            silo_id: s.silo_id,
            device_token_max_ttl_seconds: s.device_token_max_ttl_seconds,
        }
    }
}

/// Updateable properties of a silo's settings.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct SiloAuthSettingsUpdate {
    /// Maximum lifetime of a device token in seconds. If set to null, users
    /// will be able to create tokens that do not expire.
    pub device_token_max_ttl_seconds: Nullable<NonZeroU32>,

    /// Agreement text to display on local login pages. Users must agree before
    /// proceeding. Not intended to be shown on SAML login pages, as we expect
    /// the identity provider's login page to provide this text.
    pub agreement_text: Nullable<String>,
}

impl From<v2025_11_20_00::silo::SiloAuthSettingsUpdate>
    for SiloAuthSettingsUpdate
{
    fn from(s: v2025_11_20_00::silo::SiloAuthSettingsUpdate) -> Self {
        Self {
            device_token_max_ttl_seconds: s.device_token_max_ttl_seconds,
            agreement_text: None.into(),
        }
    }
}

/// Login agreement for a silo.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct SiloLoginAgreement {
    /// Agreement text to display on local login pages. Users must agree before
    /// proceeding. Not intended to be shown on SAML login pages, as we expect
    /// the identity provider's login page to provide this text.
    pub agreement_text: Option<String>,
}
