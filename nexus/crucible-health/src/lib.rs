// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Helpers to decide whether Crucible Upstairs and Volumes are healthy.
//!
//! This crate is a set of pure functions (other than logging) so it can be used
//! within both Nexus and omdb.

use slog::Logger;
use slog::error;
use std::collections::VecDeque;
use std::net::SocketAddrV6;
use uuid::Uuid;

/// From a VolumeInfo, collect all the Upstairs' health for Nexus to get a
/// picture of the health of the whole Volume.
#[derive(Clone, Debug)]
pub struct VolumeHealth {
    all_upstairs_health: Vec<UpstairsHealth>,
}

impl VolumeHealth {
    pub fn all_upstairs_healthy(&self) -> bool {
        self.all_upstairs_health.iter().all(|upstairs_health| {
            matches!(upstairs_health, UpstairsHealth::Healthy { .. })
        })
    }

    pub fn unhealthy_upstairs(&self) -> Vec<&UpstairsHealthDegradedDetails> {
        self.all_upstairs_health
            .iter()
            .filter_map(|upstairs_health| match upstairs_health {
                UpstairsHealth::Healthy { .. } => None,

                UpstairsHealth::Degraded(details) => Some(details),
            })
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum UpstairsHealth {
    Healthy { upstairs_id: Uuid },

    Degraded(UpstairsHealthDegradedDetails),
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpstairsHealthDegradedDetails {
    pub upstairs_id: Uuid,
    pub reason: UpstairsDegradedReason,
}

#[derive(Clone, Debug, PartialEq)]
pub enum UpstairsDegradedReason {
    /// This Upstairs is not active
    NotActive,

    /// Not all three downstairs are present in the region set.
    ReducedRedundancy,

    /// Three downstairs are present but one or more is degraded.
    DownstairsDegraded,

    /// The Upstairs is in an unexpected or impossible state
    InvalidState { message: String },
}

impl std::fmt::Display for UpstairsDegradedReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UpstairsDegradedReason::NotActive => {
                write!(f, "upstairs is not active")
            }

            UpstairsDegradedReason::ReducedRedundancy => {
                write!(f, "operating at reduced redundancy")
            }

            UpstairsDegradedReason::DownstairsDegraded => {
                write!(f, "one or more downstairs is degraded")
            }

            UpstairsDegradedReason::InvalidState { message } => {
                write!(f, "invalid state: {message}")
            }
        }
    }
}

// Crucible can return a `VolumeInfo` that describes the state of the entire
// Volume in a tree structure. Both Propolis (from `propolis_client::types`) and
// the Crucible Pantry (from `crucible_pantry_client::types`) export this type
// from their import of the `crucible-client-types` crate, meaning two versions
// could exist that Nexus could read. Do the simplest thing: write two versions
// of the function that reads each type returns an `UpstairsHealth`. These
// functions currently are the same, but in the future may temporarily look
// different if Propolis and the Crucible Pantry import different
// `crucible-client-types` versions. These types should eventually be derived
// from the same `crucible-client-types` version though as that is equivalent to
// both imports being up to date.

/// Return whether Nexus should consider a VolumeInfo::Upstairs healthy, using
/// fields from that object.
fn propolis_client_single_upstairs_health(
    state: &propolis_client::types::UpstairsInfoStatus,
    upstairs_id: Uuid,
    read_only: bool,
    reconcile_in_progress: bool,
    live_repair_in_progress: bool,
    targets: &[propolis_client::types::DownstairsInfo],
) -> UpstairsHealth {
    use propolis_client::types::DownstairsInfoStatus;
    use propolis_client::types::UpstairsInfoStatus;

    // Separate from the state of the Downstairs themselves, the Upstairs could
    // be preparing for reconciliation or live repair: check those here.
    if reconcile_in_progress || live_repair_in_progress {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::DownstairsDegraded,
        });
    }

    match state {
        UpstairsInfoStatus::Initializing
        | UpstairsInfoStatus::GoActive
        | UpstairsInfoStatus::Deactivating
        | UpstairsInfoStatus::Disabled => {
            return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::NotActive,
            });
        }

        UpstairsInfoStatus::Active => {
            // ok!
        }
    }

    let mut num_downstairs_active = 0;

    if targets.len() != 3 {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::InvalidState {
                message: format!(
                    "number of targets is {} instead of 3",
                    targets.len(),
                ),
            },
        });
    }

    for target in targets {
        match target.state {
            DownstairsInfoStatus::Connecting { .. } => {
                // Read-only Upstairs can start with only one downstairs
                // connected. Read-write Upstairs currently need all three to be
                // present.
                if !read_only {
                    return UpstairsHealth::Degraded(
                        UpstairsHealthDegradedDetails {
                            upstairs_id,
                            reason: UpstairsDegradedReason::ReducedRedundancy,
                        },
                    );
                }
            }

            DownstairsInfoStatus::Active => {
                // ok!
                num_downstairs_active += 1;
            }

            DownstairsInfoStatus::LiveRepair => {
                // note: should never see this status when read_only!

                return UpstairsHealth::Degraded(
                    UpstairsHealthDegradedDetails {
                        upstairs_id,
                        reason: UpstairsDegradedReason::DownstairsDegraded,
                    },
                );
            }

            DownstairsInfoStatus::Stopping => {
                // Read-only Upstairs can start with only one downstairs
                // connected. Read-write Upstairs currently need all three to be
                // present.
                if !read_only {
                    return UpstairsHealth::Degraded(
                        UpstairsHealthDegradedDetails {
                            upstairs_id,
                            reason: UpstairsDegradedReason::ReducedRedundancy,
                        },
                    );
                }
            }
        }
    }

    if read_only && num_downstairs_active == 0 {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::ReducedRedundancy,
        });
    }

    if !read_only && num_downstairs_active != 3 {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::ReducedRedundancy,
        });
    }

    UpstairsHealth::Healthy { upstairs_id }
}

/// Given a [`propolis_client::types::VolumeInfo`], return if the Upstairs for a
/// particular Downstairs should be considered healthy by Nexus. Returns None if
/// no Upstairs targets the downstairs_addr argument.
pub fn propolis_client_upstairs_health(
    log: &Logger,
    info: &propolis_client::types::VolumeInfo,
    downstairs_addr: SocketAddrV6,
) -> Option<UpstairsHealth> {
    use propolis_client::types::VolumeInfo;

    let mut parts: VecDeque<&VolumeInfo> = VecDeque::new();
    parts.push_back(info);

    while let Some(part) = parts.pop_front() {
        match part {
            VolumeInfo::Volume { sub_volumes, read_only_parent } => {
                for sub_volume in sub_volumes {
                    parts.push_back(sub_volume);
                }

                if let Some(read_only_parent) = read_only_parent {
                    parts.push_back(read_only_parent);
                }
            }

            VolumeInfo::Upstairs {
                state,
                block_size: _,
                upstairs_id,
                session_id: _,
                generation: _,
                read_only,
                encrypted: _,
                reconcile_in_progress,
                live_repair_in_progress,
                targets,
            } => {
                // If this Upstairs does not target the requested downstairs,
                // then continue searching.
                let mut found_downstairs = false;

                for downstairs_info in targets {
                    let Some(target_addr) = &downstairs_info.target_addr else {
                        continue;
                    };

                    let parsed_target_addr: SocketAddrV6 = match target_addr
                        .parse()
                    {
                        Ok(v) => v,
                        Err(e) => {
                            error!(log, "could not parse {target_addr}: {e}",);

                            continue;
                        }
                    };

                    if parsed_target_addr == downstairs_addr {
                        found_downstairs = true;
                        break;
                    }
                }

                if !found_downstairs {
                    continue;
                }

                return Some(propolis_client_single_upstairs_health(
                    state,
                    *upstairs_id,
                    *read_only,
                    *reconcile_in_progress,
                    *live_repair_in_progress,
                    &targets,
                ));
            }
        }
    }

    None
}

/// Given a [`propolis_client::types::VolumeInfo`], should this Volume be
/// considered healthy by Nexus?
pub fn propolis_client_volume_health(
    info: &propolis_client::types::VolumeInfo,
) -> VolumeHealth {
    use propolis_client::types::VolumeInfo;

    let mut volume_health = VolumeHealth { all_upstairs_health: vec![] };

    let mut parts: VecDeque<&VolumeInfo> = VecDeque::new();
    parts.push_back(info);

    while let Some(part) = parts.pop_front() {
        match part {
            VolumeInfo::Volume { sub_volumes, read_only_parent } => {
                for sub_volume in sub_volumes {
                    parts.push_back(sub_volume);
                }

                if let Some(read_only_parent) = read_only_parent {
                    parts.push_back(read_only_parent);
                }
            }

            VolumeInfo::Upstairs {
                state,
                block_size: _,
                upstairs_id,
                session_id: _,
                generation: _,
                read_only,
                encrypted: _,
                reconcile_in_progress,
                live_repair_in_progress,
                targets,
            } => {
                volume_health.all_upstairs_health.push(
                    propolis_client_single_upstairs_health(
                        state,
                        *upstairs_id,
                        *read_only,
                        *reconcile_in_progress,
                        *live_repair_in_progress,
                        &targets,
                    ),
                );
            }
        }
    }

    volume_health
}

/// Return whether Nexus should consider a VolumeInfo::Upstairs healthy, using
/// fields from that object.
fn crucible_pantry_client_single_upstairs_health(
    state: &crucible_pantry_client::types::UpstairsInfoStatus,
    upstairs_id: Uuid,
    read_only: bool,
    reconcile_in_progress: bool,
    live_repair_in_progress: bool,
    targets: &[crucible_pantry_client::types::DownstairsInfo],
) -> UpstairsHealth {
    use crucible_pantry_client::types::DownstairsInfoStatus;
    use crucible_pantry_client::types::UpstairsInfoStatus;

    // Separate from the state of the Downstairs themselves, the Upstairs could
    // be preparing for reconciliation or live repair: check those here.
    if reconcile_in_progress || live_repair_in_progress {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::DownstairsDegraded,
        });
    }

    match state {
        UpstairsInfoStatus::Initializing
        | UpstairsInfoStatus::GoActive
        | UpstairsInfoStatus::Deactivating
        | UpstairsInfoStatus::Disabled => {
            return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::NotActive,
            });
        }

        UpstairsInfoStatus::Active => {
            // ok!
        }
    }

    let mut num_downstairs_active = 0;

    if targets.len() != 3 {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::InvalidState {
                message: format!(
                    "number of targets is {} instead of 3",
                    targets.len(),
                ),
            },
        });
    }

    for target in targets {
        match target.state {
            DownstairsInfoStatus::Connecting { .. } => {
                // Read-only Upstairs can start with only one downstairs
                // connected. Read-write Upstairs currently need all three to be
                // present.
                if !read_only {
                    return UpstairsHealth::Degraded(
                        UpstairsHealthDegradedDetails {
                            upstairs_id,
                            reason: UpstairsDegradedReason::ReducedRedundancy,
                        },
                    );
                }
            }

            DownstairsInfoStatus::Active => {
                // ok!
                num_downstairs_active += 1;
            }

            DownstairsInfoStatus::LiveRepair => {
                // note: should never see this status when read_only!

                return UpstairsHealth::Degraded(
                    UpstairsHealthDegradedDetails {
                        upstairs_id,
                        reason: UpstairsDegradedReason::DownstairsDegraded,
                    },
                );
            }

            DownstairsInfoStatus::Stopping => {
                // Read-only Upstairs can start with only one downstairs
                // connected. Read-write Upstairs currently need all three to be
                // present.
                if !read_only {
                    return UpstairsHealth::Degraded(
                        UpstairsHealthDegradedDetails {
                            upstairs_id,
                            reason: UpstairsDegradedReason::ReducedRedundancy,
                        },
                    );
                }
            }
        }
    }

    if read_only && num_downstairs_active == 0 {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::ReducedRedundancy,
        });
    }

    if !read_only && num_downstairs_active != 3 {
        return UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
            upstairs_id,
            reason: UpstairsDegradedReason::ReducedRedundancy,
        });
    }

    UpstairsHealth::Healthy { upstairs_id }
}

/// Given a [`crucible_pantry_client::types::VolumeInfo`], return if the
/// Upstairs for a particular Downstairs should be considered healthy by Nexus.
/// Returns None if no Upstairs targets the downstairs_addr argument.
pub fn crucible_pantry_client_upstairs_health(
    log: &Logger,
    info: &crucible_pantry_client::types::VolumeInfo,
    downstairs_addr: SocketAddrV6,
) -> Option<UpstairsHealth> {
    use crucible_pantry_client::types::VolumeInfo;

    let mut parts: VecDeque<&VolumeInfo> = VecDeque::new();
    parts.push_back(info);

    while let Some(part) = parts.pop_front() {
        match part {
            VolumeInfo::Volume { sub_volumes, read_only_parent } => {
                for sub_volume in sub_volumes {
                    parts.push_back(sub_volume);
                }

                if let Some(read_only_parent) = read_only_parent {
                    parts.push_back(read_only_parent);
                }
            }

            VolumeInfo::Upstairs {
                state,
                block_size: _,
                upstairs_id,
                session_id: _,
                generation: _,
                read_only,
                encrypted: _,
                reconcile_in_progress,
                live_repair_in_progress,
                targets,
            } => {
                // If this Upstairs does not target the requested downstairs,
                // then continue searching.
                let mut found_downstairs = false;

                for downstairs_info in targets {
                    let Some(target_addr) = &downstairs_info.target_addr else {
                        continue;
                    };

                    let parsed_target_addr: SocketAddrV6 = match target_addr
                        .parse()
                    {
                        Ok(v) => v,
                        Err(e) => {
                            error!(log, "could not parse {target_addr}: {e}",);

                            continue;
                        }
                    };

                    if parsed_target_addr == downstairs_addr {
                        found_downstairs = true;
                        break;
                    }
                }

                if !found_downstairs {
                    continue;
                }

                return Some(crucible_pantry_client_single_upstairs_health(
                    state,
                    *upstairs_id,
                    *read_only,
                    *reconcile_in_progress,
                    *live_repair_in_progress,
                    &targets,
                ));
            }
        }
    }

    None
}

/// Given a [`crucible_pantry_client::types::VolumeInfo`], should this Volume be
/// considered healthy by Nexus?
pub fn crucible_pantry_client_volume_health(
    info: &crucible_pantry_client::types::VolumeInfo,
) -> VolumeHealth {
    use crucible_pantry_client::types::VolumeInfo;

    let mut volume_health = VolumeHealth { all_upstairs_health: vec![] };

    let mut parts: VecDeque<&VolumeInfo> = VecDeque::new();
    parts.push_back(info);

    while let Some(part) = parts.pop_front() {
        match part {
            VolumeInfo::Volume { sub_volumes, read_only_parent } => {
                for sub_volume in sub_volumes {
                    parts.push_back(sub_volume);
                }

                if let Some(read_only_parent) = read_only_parent {
                    parts.push_back(read_only_parent);
                }
            }

            VolumeInfo::Upstairs {
                state,
                block_size: _,
                upstairs_id,
                session_id: _,
                generation: _,
                read_only,
                encrypted: _,
                reconcile_in_progress,
                live_repair_in_progress,
                targets,
            } => {
                volume_health.all_upstairs_health.push(
                    crucible_pantry_client_single_upstairs_health(
                        state,
                        *upstairs_id,
                        *read_only,
                        *reconcile_in_progress,
                        *live_repair_in_progress,
                        &targets,
                    ),
                );
            }
        }
    }

    volume_health
}

#[cfg(test)]
mod test {
    use super::*;

    use propolis_client::types::DownstairsInfo;
    use propolis_client::types::DownstairsInfoConnectionMode;
    use propolis_client::types::DownstairsInfoNegotiationStatus;
    use propolis_client::types::DownstairsInfoStatus;
    use propolis_client::types::UpstairsInfoStatus;
    use propolis_client::types::VolumeInfo;

    /// For a read/write Upstairs, if all three downstairs are active, then the
    /// Upstairs should be considered healthy
    #[test]
    fn single_upstairs_health_rw_basic() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(upstairs_health, UpstairsHealth::Healthy { upstairs_id });
    }

    /// For a read/write Upstairs, if all downstairs are active but less than
    /// three are present, then the Upstairs should be considered unhealthy
    #[test]
    fn single_upstairs_health_rw_only_two_present_and_active() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::InvalidState {
                    message: String::from(
                        "number of targets is 2 instead of 3"
                    ),
                },
            }),
        );
    }

    /// For a read/write Upstairs, if any downstairs are stopping, then the
    /// Upstairs should be considered unhealthy
    #[test]
    fn single_upstairs_health_rw_one_stopping() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Stopping,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::ReducedRedundancy,
            }),
        );
    }

    /// For a read/write Upstairs, if any downstairs are in live repair, then
    /// the Upstairs should be considered unhealthy, even if
    /// `live_repair_in_progress` is false.
    #[test]
    fn single_upstairs_health_rw_one_live_repair() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::LiveRepair,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::DownstairsDegraded,
            }),
        );
    }

    /// For a read/write Upstairs, if any two downstairs are in live repair,
    /// then the Upstairs should be considered unhealthy, even if
    /// `live_repair_in_progress` is false.
    #[test]
    fn single_upstairs_health_rw_two_live_repair() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::LiveRepair,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::LiveRepair,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::DownstairsDegraded,
            }),
        );
    }

    /// For a read/write Upstairs, if none of the downstairs are in live repair,
    /// but the Upstairs indicates that one is in progress, then the Upstairs
    /// should be considered unhealthy.
    #[test]
    fn single_upstairs_health_rw_live_repair_in_progress() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            true,  // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::DownstairsDegraded,
            }),
        );
    }

    /// For a read/write Upstairs, if one of the downstairs was replaced, then
    /// the Upstairs should be considered unhealthy.
    #[test]
    fn single_upstairs_health_rw_replace() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: None,
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: None,
                    state: DownstairsInfoStatus::Connecting {
                        state: DownstairsInfoNegotiationStatus::LiveRepairReady,
                        mode: DownstairsInfoConnectionMode::Replaced,
                    },
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::ReducedRedundancy,
            }),
        );

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            false, // reconcile_in_progress
            true,  // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::LiveRepair,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::DownstairsDegraded,
            }),
        );
    }

    /// For a read/write Upstairs, if all the downstairs are in reconciliation,
    /// then the Upstairs should be considered unhealthy.
    #[test]
    fn single_upstairs_health_rw_reconciliation() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            false, // read_only
            true,  // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::101]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::101]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Connecting {
                        state: DownstairsInfoNegotiationStatus::Reconcile,
                        mode: DownstairsInfoConnectionMode::New,
                    },
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Connecting {
                        state: DownstairsInfoNegotiationStatus::Reconcile,
                        mode: DownstairsInfoConnectionMode::New,
                    },
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Connecting {
                        state: DownstairsInfoNegotiationStatus::Reconcile,
                        mode: DownstairsInfoConnectionMode::New,
                    },
                },
            ],
        );

        assert_eq!(
            upstairs_health,
            UpstairsHealth::Degraded(UpstairsHealthDegradedDetails {
                upstairs_id,
                reason: UpstairsDegradedReason::DownstairsDegraded,
            }),
        );
    }

    /// For a read-only Upstairs, if any of the three downstairs are active,
    /// then the Upstairs should be considered healthy
    #[test]
    fn single_upstairs_health_ro_basic() {
        let upstairs_id = Uuid::new_v4();

        let upstairs_health = propolis_client_single_upstairs_health(
            &UpstairsInfoStatus::Active,
            upstairs_id,
            true,  // read_only
            false, // reconcile_in_progress
            false, // live_repair_in_progress
            &[
                DownstairsInfo {
                    region_id: None,
                    target_addr: None,
                    repair_addr: None,
                    state: DownstairsInfoStatus::Connecting {
                        state: DownstairsInfoNegotiationStatus::WaitConnect,
                        mode: DownstairsInfoConnectionMode::New,
                    },
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::201]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::201]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Connecting {
                        state: DownstairsInfoNegotiationStatus::WaitConnect,
                        mode: DownstairsInfoConnectionMode::Offline,
                    },
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(
                        "[fd00:1122:3344::301]:17000".parse().unwrap(),
                    ),
                    repair_addr: Some(
                        "[fd00:1122:3344::301]:21000".parse().unwrap(),
                    ),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        );

        assert_eq!(upstairs_health, UpstairsHealth::Healthy { upstairs_id });
    }

    /// Ensure that `propolis_client_upstairs_health` can find the requested
    /// Upstairs for a paricular Downstairs when in various spots of the
    /// VolumeInfo tree.
    #[test]
    fn upstairs_health_search() {
        let log = slog::Logger::root(slog::Discard, slog::o!());

        let upstairs_id = Uuid::new_v4();

        let target_upstairs = VolumeInfo::Upstairs {
            state: UpstairsInfoStatus::Active,
            block_size: Some(512),
            upstairs_id,
            session_id: Uuid::new_v4(),
            generation: 12345,
            read_only: false,
            encrypted: true,
            reconcile_in_progress: false,
            live_repair_in_progress: false,
            targets: vec![
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::101]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::101]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::201]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::201]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::301]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::301]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        };

        let random_upstairs_1 = VolumeInfo::Upstairs {
            state: UpstairsInfoStatus::Active,
            block_size: Some(512),
            upstairs_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            generation: 12345,
            read_only: false,
            encrypted: true,
            reconcile_in_progress: false,
            live_repair_in_progress: false,
            targets: vec![
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::501]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::501]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::601]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::601]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::701]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::701]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        };

        let random_upstairs_2 = VolumeInfo::Upstairs {
            state: UpstairsInfoStatus::Active,
            block_size: Some(512),
            upstairs_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            generation: 12345,
            read_only: false,
            encrypted: true,
            reconcile_in_progress: false,
            live_repair_in_progress: false,
            targets: vec![
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::801]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::801]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::901]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::901]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
                DownstairsInfo {
                    region_id: Some(Uuid::new_v4()),
                    target_addr: Some(String::from(
                        "[fd00:1122:3344::a01]:10000",
                    )),
                    repair_addr: Some(String::from(
                        "[fd00:1122:3344::a01]:14000",
                    )),
                    state: DownstairsInfoStatus::Active,
                },
            ],
        };

        // The Upstairs we are searching for is in a sub volume

        let maybe_upstairs_health = propolis_client_upstairs_health(
            &log,
            &VolumeInfo::Volume {
                sub_volumes: vec![
                    random_upstairs_1.clone(),
                    target_upstairs.clone(),
                ],

                read_only_parent: None,
            },
            "[fd00:1122:3344::301]:10000".parse().unwrap(),
        );

        assert_eq!(
            maybe_upstairs_health,
            Some(UpstairsHealth::Healthy { upstairs_id }),
        );

        // The Upstairs we are searching for is in a read-only parent

        let maybe_upstairs_health = propolis_client_upstairs_health(
            &log,
            &VolumeInfo::Volume {
                sub_volumes: vec![
                    random_upstairs_1.clone(),
                    random_upstairs_2.clone(),
                ],

                read_only_parent: Some(Box::new(target_upstairs.clone())),
            },
            "[fd00:1122:3344::301]:10000".parse().unwrap(),
        );

        assert_eq!(
            maybe_upstairs_health,
            Some(UpstairsHealth::Healthy { upstairs_id }),
        );

        // The Upstairs we are searching for is buried in the hierarchy

        let maybe_upstairs_health = propolis_client_upstairs_health(
            &log,
            &VolumeInfo::Volume {
                sub_volumes: vec![
                    VolumeInfo::Volume {
                        sub_volumes: vec![
                            random_upstairs_1.clone(),
                            random_upstairs_2.clone(),
                        ],

                        read_only_parent: Some(Box::new(
                            random_upstairs_2.clone(),
                        )),
                    },
                    VolumeInfo::Volume {
                        sub_volumes: vec![VolumeInfo::Volume {
                            sub_volumes: vec![random_upstairs_1.clone()],
                            read_only_parent: Some(Box::new(
                                VolumeInfo::Volume {
                                    sub_volumes: vec![target_upstairs.clone()],
                                    read_only_parent: None,
                                },
                            )),
                        }],

                        read_only_parent: Some(Box::new(
                            random_upstairs_2.clone(),
                        )),
                    },
                ],

                read_only_parent: Some(Box::new(random_upstairs_1)),
            },
            "[fd00:1122:3344::101]:10000".parse().unwrap(),
        );

        assert_eq!(
            maybe_upstairs_health,
            Some(UpstairsHealth::Healthy { upstairs_id }),
        );

        // The Upstairs we are searching for not present

        let maybe_upstairs_health = propolis_client_upstairs_health(
            &log,
            &VolumeInfo::Volume {
                sub_volumes: vec![],

                read_only_parent: Some(Box::new(target_upstairs.clone())),
            },
            "[fd00:1122:3344::401]:10000".parse().unwrap(),
        );

        assert_eq!(maybe_upstairs_health, None);
    }
}
