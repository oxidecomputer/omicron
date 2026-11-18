// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Types for the Nexus external API.
//!
//! Types are organized by semantic domain. Each module re-exports the latest
//! versions of types from `nexus_types_versions::latest`.

pub mod affinity;
pub mod alert;
pub mod asset;
pub mod audit;
pub mod bfd;
pub mod certificate;
pub mod console;
pub mod device;
pub mod disk;
pub mod expunge_precheck;
pub mod external_ip;
pub mod external_subnet;
pub mod floating_ip;
pub mod hardware;
pub mod headers;
pub mod identity_provider;
pub mod image;
pub mod instance;
pub mod internet_gateway;
pub mod ip_pool;
pub mod metrics;
pub mod multicast;
pub mod multirack;
pub mod networking;
pub mod oxql;
pub mod path_params;
pub mod physical_disk;
pub mod policy;
pub mod probe;
pub mod problem;
pub mod project;
pub mod rack;
pub mod saml;
pub mod scim;
pub mod silo;
pub mod sled;
pub mod snapshot;
pub mod ssh_key;
pub mod subnet_pool;
pub mod support_bundle;
pub mod switch;
pub mod system;
pub mod system_networking;
pub mod timeseries;
pub mod update;
pub mod user;
pub mod vpc;
pub mod wicket_ssh_auth;
