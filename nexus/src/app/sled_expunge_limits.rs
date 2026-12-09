// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Limits checked before expunging a sled
//!
//! Expunging a sled also expunges its physical disks.  The system then repairs
//! every Crucible region and region snapshot that was stored on those disks by
//! making a new copy elsewhere.  In the past, repairing many of these at once
//! has overloaded the control plane (see omicron#8520).  To keep operators
//! from doing this by accident, the expunge operation refuses to proceed when
//! the sled's disks hold more of these resources than a fixed limit.  The
//! operator can raise the limit, but should only do so at the direction of
//! Oxide support.
//!
//! These limits are not the same as the expunge precheck, and the expunge
//! operation does not run the precheck.  The precheck reports whether repairs
//! from earlier expungements are still in progress.  That is useful when
//! removing a working sled, but when a sled has failed, waiting does not make
//! its data any safer.  The limits here apply in both cases because the risk
//! of overload does not depend on why the sled is being expunged.

use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::datastore::PhysicalDiskCrucibleResourcesMap;
use omicron_common::api::external::Error;
use omicron_uuid_kinds::SledUuid;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::fmt;

/// Default maximum number of Crucible regions and region snapshots that may
/// be stored on the in-service physical disks of a sled being expunged
const DEFAULT_MAX_CRUCIBLE_RESOURCES: u64 = 50;

impl super::Nexus {
    /// Checks that expunging the given sled would not start more Crucible
    /// repairs than allowed.
    ///
    /// `max_crucible_resources` is the limit supplied by the operator, if
    /// any.  If it is `None`, `DEFAULT_MAX_CRUCIBLE_RESOURCES` is used.
    ///
    /// This check is not atomic with the expungement itself.  Two concurrent
    /// requests to expunge different sleds could both pass it.  The limit is
    /// meant to protect against operator mistakes, not to be a strict bound.
    // Nothing calls this yet.  The external API endpoint for expunging a sled
    // will.
    #[expect(dead_code)]
    pub(super) async fn sled_expunge_check_limits(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
        max_crucible_resources: Option<u32>,
    ) -> Result<(), Error> {
        let resources = self
            .db_datastore
            .crucible_resources_on_sled_disks(opctx, sled_id)
            .await?;
        let limit = CrucibleResourceLimit::new(max_crucible_resources);
        check_crucible_resources(sled_id, &resources, limit)?;

        let total = resources.total();
        if total > DEFAULT_MAX_CRUCIBLE_RESOURCES {
            warn!(
                opctx.log,
                "sled exceeds the default limit on Crucible resources for \
                 expungement, but proceeding because the operator raised the \
                 limit";
                "sled_id" => %sled_id,
                "total" => total,
                "default_limit" => DEFAULT_MAX_CRUCIBLE_RESOURCES,
                "limit" => limit.max,
            );
        }

        Ok(())
    }
}

/// Maximum number of Crucible resources that an expungement may affect
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CrucibleResourceLimit {
    max: u64,
    overridden: bool,
}

impl CrucibleResourceLimit {
    /// Returns the limit described by the operator's override, if any.
    fn new(max_override: Option<u32>) -> CrucibleResourceLimit {
        match max_override {
            None => CrucibleResourceLimit::default(),
            Some(max) => {
                CrucibleResourceLimit { max: u64::from(max), overridden: true }
            }
        }
    }
}

impl fmt::Display for CrucibleResourceLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let CrucibleResourceLimit { max, overridden } = self;
        let which = if *overridden { "requested" } else { "default" };
        write!(f, "{which} limit of {max}")
    }
}

impl Default for CrucibleResourceLimit {
    fn default() -> Self {
        CrucibleResourceLimit {
            max: DEFAULT_MAX_CRUCIBLE_RESOURCES,
            overridden: false,
        }
    }
}

/// Checks that `resources` (the Crucible resources on a sled's in-service
/// physical disks) do not exceed `limit`
fn check_crucible_resources(
    sled_id: SledUuid,
    resources: &PhysicalDiskCrucibleResourcesMap,
    limit: CrucibleResourceLimit,
) -> Result<(), SledExpungeLimitError> {
    let total = resources.total();
    if total > limit.max {
        return Err(SledExpungeLimitError::TooManyCrucibleResources {
            sled_id,
            total,
            limit,
        });
    }
    Ok(())
}

/// Reasons that a sled cannot be expunged right now
#[derive(Debug, thiserror::Error)]
enum SledExpungeLimitError {
    #[error(
        "the physical disks on sled {sled_id} hold {total} Crucible regions \
         and region snapshots, which exceeds the {limit}.  Repairing this \
         many at once risks overloading the control plane.  Contact Oxide \
         support for help expunging this sled."
    )]
    TooManyCrucibleResources {
        sled_id: SledUuid,
        total: u64,
        limit: CrucibleResourceLimit,
    },
}

impl From<SledExpungeLimitError> for Error {
    fn from(error: SledExpungeLimitError) -> Self {
        Error::invalid_request(format!(
            "sled cannot be expunged: {}",
            InlineErrorChain::new(&error)
        ))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use omicron_uuid_kinds::PhysicalDiskUuid;

    /// Returns resources spread across two physical disks, totaling `total`
    fn resources_totaling(total: u64) -> PhysicalDiskCrucibleResourcesMap {
        let mut resources = PhysicalDiskCrucibleResourcesMap::default();
        let half = total / 2;
        resources.add_read_write_regions(
            PhysicalDiskUuid::new_v4(),
            String::from("serial1"),
            half,
        );
        resources.add_region_snapshots(
            PhysicalDiskUuid::new_v4(),
            String::from("serial2"),
            total - half,
        );
        assert_eq!(resources.total(), total);
        resources
    }

    #[test]
    fn test_check_crucible_resources() {
        let sled_id = SledUuid::new_v4();
        let default = CrucibleResourceLimit::new(None);
        assert_eq!(default.max, DEFAULT_MAX_CRUCIBLE_RESOURCES);
        assert!(!default.overridden);

        // A sled with no resources, or exactly as many as the limit, passes.
        check_crucible_resources(sled_id, &resources_totaling(0), default)
            .expect("no resources is within the default limit");
        check_crucible_resources(
            sled_id,
            &resources_totaling(DEFAULT_MAX_CRUCIBLE_RESOURCES),
            default,
        )
        .expect("resources equal to the limit are within it");

        // One more than the limit fails.  The message reports the count and
        // the limit.
        let too_many = resources_totaling(DEFAULT_MAX_CRUCIBLE_RESOURCES + 1);
        let error = check_crucible_resources(sled_id, &too_many, default)
            .expect_err("resources over the default limit");
        let message = Error::from(error).to_string();
        assert!(message.contains(&sled_id.to_string()), "{message}");
        assert!(
            message.contains(&format!(
                "hold {} Crucible",
                DEFAULT_MAX_CRUCIBLE_RESOURCES + 1
            )),
            "{message}"
        );
        assert!(
            message.contains(&format!(
                "default limit of {DEFAULT_MAX_CRUCIBLE_RESOURCES}"
            )),
            "{message}"
        );

        // Raising the limit allows it.
        let raised = CrucibleResourceLimit::new(Some(
            u32::try_from(DEFAULT_MAX_CRUCIBLE_RESOURCES + 1).unwrap(),
        ));
        assert!(raised.overridden);
        check_crucible_resources(sled_id, &too_many, raised)
            .expect("resources within the raised limit");

        // The operator can also lower the limit.  The message says that the
        // limit was requested rather than the default.
        let lowered = CrucibleResourceLimit::new(Some(0));
        check_crucible_resources(sled_id, &resources_totaling(0), lowered)
            .expect("no resources is within a limit of zero");
        let error =
            check_crucible_resources(sled_id, &resources_totaling(1), lowered)
                .expect_err("resources over a limit of zero");
        let message = Error::from(error).to_string();
        assert!(message.contains("requested limit of 0"), "{message}");
    }
}
