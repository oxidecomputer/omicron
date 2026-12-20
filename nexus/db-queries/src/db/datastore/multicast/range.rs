// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Validation of multicast IP pool ranges using `dpd-types`.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use dpd_types::mcast::{
    ExternalMulticastIpError, IPV4_SSM_SUBNET, is_ssm_address,
    validate_external_multicast_ipv4, validate_external_multicast_ipv6,
};

use omicron_common::address::IpRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MulticastRange {
    range: IpRange,
    kind: MulticastRangeKind,
}

impl MulticastRange {
    pub fn new(range: &IpRange) -> Result<Self, MulticastRangeError> {
        if range.first_address() > range.last_address() {
            return Err(MulticastRangeError::Reversed {
                first: range.first_address(),
                last: range.last_address(),
            });
        }
        let kind = match range {
            IpRange::V4(range) => multicast_ipv4_range_kind(
                range.first_address(),
                range.last_address(),
            ),
            IpRange::V6(range) => multicast_ipv6_range_kind(
                range.first_address(),
                range.last_address(),
            ),
        }?;
        Ok(Self { range: *range, kind })
    }

    pub(crate) fn range(&self) -> &IpRange {
        &self.range
    }

    pub(crate) fn kind(&self) -> MulticastRangeKind {
        self.kind
    }
}

/// The address kind, ASM or SSM, shared by all addresses within a multicast
/// range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MulticastRangeKind {
    Asm,
    Ssm,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MulticastRangeError {
    #[error("IP range contains an invalid address")]
    Address(#[from] ExternalMulticastIpError),
    #[error(
        "IP range cannot span both ASM and SSM address spaces \
         (range starts in {} space, but {at} is {})",
        MulticastRangeKind::of(*at).other(),
        MulticastRangeKind::of(*at)
    )]
    Mixed { at: IpAddr },
    #[error(
        "IP range first address {first} must not be greater than its last \
         address {last}"
    )]
    Reversed { first: IpAddr, last: IpAddr },
}

impl MulticastRangeKind {
    pub(crate) fn of(address: IpAddr) -> Self {
        if is_ssm_address(address) { Self::Ssm } else { Self::Asm }
    }

    fn combine(self, other: Self) -> Option<Self> {
        (self == other).then_some(self)
    }

    fn other(self) -> Self {
        match self {
            Self::Asm => Self::Ssm,
            Self::Ssm => Self::Asm,
        }
    }
}

impl fmt::Display for MulticastRangeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Asm => f.write_str("ASM"),
            Self::Ssm => f.write_str("SSM"),
        }
    }
}

/// Validate the inclusive IPv4 range using [`validate_external_multicast_ipv4`]
/// and return its kind (ASM or SSM).
fn multicast_ipv4_range_kind(
    first: Ipv4Addr,
    last: Ipv4Addr,
) -> Result<MulticastRangeKind, MulticastRangeError> {
    validate_external_multicast_ipv4(first)?;
    validate_external_multicast_ipv4(last)?;
    let ssm_first = IPV4_SSM_SUBNET.first_addr();
    if first < ssm_first && ssm_first <= last {
        return Err(MulticastRangeError::Mixed { at: ssm_first.into() });
    }
    let after_ssm = Ipv4Addr::from(u32::from(IPV4_SSM_SUBNET.last_addr()) + 1);
    MulticastRangeKind::of(first.into())
        .combine(MulticastRangeKind::of(last.into()))
        .ok_or(MulticastRangeError::Mixed { at: after_ssm.into() })
}

/// Validate the inclusive IPv6 range using [`validate_external_multicast_ipv6`]
/// and return its kind (ASM or SSM).
fn multicast_ipv6_range_kind(
    first: Ipv6Addr,
    last: Ipv6Addr,
) -> Result<MulticastRangeKind, MulticastRangeError> {
    validate_external_multicast_ipv6(first)?;
    validate_external_multicast_ipv6(last)?;
    let kind = MulticastRangeKind::of(IpAddr::V6(first));
    // Keep flags and scope fixed within each chunk. If the embedded RP flag
    // is set, keep the second segment fixed too (where the RP interface ID
    // and prefix length are stored). The network prefix can still vary
    // within the chunk.
    let chunk = |fst: Ipv6Addr| {
        let mut segments = fst.segments();
        let embedded_rp =
            segments[0] & (IPV6_FLAG_EMBEDDED_RP << IPV6_FLAGS_SHIFT) != 0;
        let prefix_segments = if embedded_rp { 2 } else { 1 };
        segments[prefix_segments..].fill(u16::MAX);
        (fst, Ipv6Addr::from(segments).min(last))
    };
    // Each chunk after the first starts with zeros past the fixed prefix. We
    // reject its first address if the embedded RP flag is set (zero RP prefix)
    // or if all flag bits are zero (reserved base address `ff0X::`).
    // In either case, we check at most two chunks.
    //
    // If the range starts in SSM and spans multiple chunks, the prefix length
    // goes from 0 (SSM) to 1 (ASM) within the first chunk. We return `Mixed`
    // unless the range includes the null address for the starting `/32`.
    //
    // For other ASM ranges, we check at most 14 chunks, one per scope
    // accepted by `dpd-types` (3 through 0xf) and the chunk we reject
    // when the scope wraps around to 0.
    std::iter::successors(Some(chunk(first)), |&(_, end)| {
        (end < last).then(|| chunk(Ipv6Addr::from(u128::from(end) + 1)))
    })
    .try_for_each(|(chunk_first, chunk_last)| {
        let chunk_kind =
            multicast_ipv6_chunk_kind(kind, chunk_first, chunk_last)?;
        (chunk_kind == kind)
            .then_some(())
            .ok_or(MulticastRangeError::Mixed { at: chunk_first.into() })
    })?;
    Ok(kind)
}

fn multicast_ipv6_embedded_rp_chunk_kind(
    first: Ipv6Addr,
    last: Ipv6Addr,
) -> Result<MulticastRangeKind, MulticastRangeError> {
    // The chunk's first address detects a zero RP prefix. The remaining
    // invalid RP regions begin at fe80 and ff00, while per-address
    // validation applies the plen mask.
    let [flags_and_scope, rp_fields, ..] = first.segments();
    [IPV6_RP_LINK_LOCAL_PREFIX, IPV6_RP_MULTICAST_PREFIX]
        .into_iter()
        .map(|prefix| {
            Ipv6Addr::new(flags_and_scope, rp_fields, prefix, 0, 0, 0, 0, 0)
        })
        .filter(|candidate| first <= *candidate && *candidate <= last)
        .try_for_each(validate_external_multicast_ipv6)?;
    Ok(MulticastRangeKind::Asm)
}

fn multicast_ipv6_ssm_prefix_chunk_kind(
    expected_range_kind: MulticastRangeKind,
    first: Ipv6Addr,
    last: Ipv6Addr,
) -> Result<MulticastRangeKind, MulticastRangeError> {
    let [flags_and_scope, first_segment, ..] = first.segments();
    let last_segment = last.segments()[1];
    let segment_step = IPV6_PREFIX_BASED_PLEN_MASK + 1;
    let Some(first_ssm_segment) = first_segment
        .checked_next_multiple_of(segment_step)
        .filter(|segment| *segment <= last_segment)
    else {
        return Ok(MulticastRangeKind::Asm);
    };

    if expected_range_kind == MulticastRangeKind::Ssm
        && first_ssm_segment == first_segment
    {
        let [group_id_high, group_id_low] = IPV6_SSM_NULL_GROUP_ID;
        let ssm_null = Ipv6Addr::from([
            flags_and_scope,
            first_segment,
            0,
            0,
            0,
            0,
            group_id_high,
            group_id_low,
        ]);
        if first <= ssm_null && ssm_null <= last {
            validate_external_multicast_ipv6(ssm_null)?;
        }
    }

    if first_segment == last_segment {
        return Ok(MulticastRangeKind::Ssm);
    }
    let boundary = if first_ssm_segment == first_segment {
        first_segment + 1
    } else {
        first_ssm_segment
    };
    let at = if MulticastRangeKind::of(first.into()) == expected_range_kind {
        Ipv6Addr::from([flags_and_scope, boundary, 0, 0, 0, 0, 0, 0])
    } else {
        first
    };
    Err(MulticastRangeError::Mixed { at: at.into() })
}

fn multicast_ipv6_chunk_kind(
    expected_range_kind: MulticastRangeKind,
    first: Ipv6Addr,
    last: Ipv6Addr,
) -> Result<MulticastRangeKind, MulticastRangeError> {
    validate_external_multicast_ipv6(first)?;
    let flags_and_scope = first.segments()[0];
    // Probe with plen zero because the chunk can contain multiple prefix
    // lengths.
    let ssm_probe = Ipv6Addr::new(flags_and_scope, 0, 0, 0, 0, 0, 0, 0);
    if flags_and_scope & (IPV6_FLAG_EMBEDDED_RP << IPV6_FLAGS_SHIFT) != 0 {
        multicast_ipv6_embedded_rp_chunk_kind(first, last)
    } else if is_ssm_address(ssm_probe.into()) {
        multicast_ipv6_ssm_prefix_chunk_kind(expected_range_kind, first, last)
    } else {
        Ok(MulticastRangeKind::Asm)
    }
}

// Flags field: the nibble above scope, where R marks an embedded RP
// (RFC 4291 §2.7, RFC 3956 §3).
const IPV6_FLAGS_SHIFT: u16 = 4;
const IPV6_FLAG_EMBEDDED_RP: u16 = 0x4;

// Prefix length in the low octet of the second segment (RFC 3306 §4).
const IPV6_PREFIX_BASED_PLEN_MASK: u16 = 0xff;

// SSM null group ID (RFC 4607 §4.3).
const IPV6_SSM_NULL_GROUP_ID: [u16; 2] = [0x4000, 0];

// First segments of fe80::/10 and ff00::/8, where a derived RP becomes
// unusable (RFC 3956 §4).
const IPV6_RP_LINK_LOCAL_PREFIX: u16 = 0xfe80;
const IPV6_RP_MULTICAST_PREFIX: u16 = 0xff00;

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    use dpd_types::mcast::{
        ExternalMulticastIp, IPV4_SSM_SUBNET, validate_external_multicast_ipv6,
    };
    use dpd_types_versions::testing::{
        ipv4_asm_group_strategy, ipv4_ssm_group_strategy, usable_scope_strategy,
    };
    use proptest::prelude::*;
    use test_strategy::proptest;

    use omicron_common::address::{IpRange, Ipv4Range, Ipv6Range};

    use super::{
        IPV6_FLAG_EMBEDDED_RP, IPV6_FLAGS_SHIFT, IPV6_PREFIX_BASED_PLEN_MASK,
        IPV6_RP_LINK_LOCAL_PREFIX, IPV6_RP_MULTICAST_PREFIX,
        IPV6_SSM_NULL_GROUP_ID, MulticastRange, MulticastRangeError,
        MulticastRangeKind, multicast_ipv6_range_kind,
    };

    #[test]
    fn test_ipv6_constants_match_dpd_types_validation() {
        let assert_rejected = |addr: Ipv6Addr| {
            assert!(
                validate_external_multicast_ipv6(addr).is_err(),
                "dpd-types should reject {addr}"
            );
        };
        let assert_accepted = |addr: Ipv6Addr| {
            if let Err(err) = validate_external_multicast_ipv6(addr) {
                panic!("dpd-types should accept {addr}, got {err:?}");
            }
        };

        let [group_id_high, group_id_low] = IPV6_SSM_NULL_GROUP_ID;
        let ssm = |segment: u16, low: u16| {
            Ipv6Addr::new(0xff3e, segment, 0, 0, 0, 0, group_id_high, low)
        };
        assert_rejected(ssm(0, group_id_low));
        assert_accepted(ssm(0, group_id_low + 1));
        assert_rejected(ssm(IPV6_PREFIX_BASED_PLEN_MASK + 1, group_id_low));
        assert_accepted(ssm(1, group_id_low));

        let flags_and_scope =
            0xff0e | ((IPV6_FLAG_EMBEDDED_RP | 0x3) << IPV6_FLAGS_SHIFT);
        let rp = |prefix: u16| {
            Ipv6Addr::new(flags_and_scope, 0x0140, prefix, 0, 0, 0, 0, 0)
        };
        for prefix in [IPV6_RP_LINK_LOCAL_PREFIX, IPV6_RP_MULTICAST_PREFIX] {
            assert_rejected(rp(prefix));
            assert_accepted(rp(prefix - 1));
        }
    }

    #[test]
    fn test_multicast_range_plen_round_up_at_segment_max() {
        // The second segment is ffff, and rounding up to the next zero
        // plen octet must not overflow.
        let first: Ipv6Addr = "ff3e:ffff::1".parse().unwrap();
        let last: Ipv6Addr =
            "ff3e:ffff:ffff:ffff:ffff:ffff:ffff:ffff".parse().unwrap();
        assert_eq!(
            multicast_ipv6_range_kind(first, last),
            Ok(MulticastRangeKind::Asm),
            "{first} through {last}",
        );
    }

    /// Check a range one address at a time.
    ///
    /// Returns the range kind when every address passes
    /// `ExternalMulticastIp::new` and all addresses within the range share
    /// one kind, or `None`.
    fn per_address_range_kind(
        mut addrs: impl Iterator<Item = IpAddr>,
    ) -> Option<MulticastRangeKind> {
        let first = addrs.next()?;
        let kind = |addr| {
            ExternalMulticastIp::new(addr).ok().map(|group| {
                if group.is_ssm() {
                    MulticastRangeKind::Ssm
                } else {
                    MulticastRangeKind::Asm
                }
            })
        };
        let first_kind = kind(first)?;
        addrs.all(|addr| kind(addr) == Some(first_kind)).then_some(first_kind)
    }

    /// Check that `addrs` contains an address that accounts for `error`.
    ///
    /// As with [`per_address_range_kind`], we check addresses one at a time.
    /// For the `Address` variant, some address must fail
    /// `ExternalMulticastIp::new` with the same error. For the `Mixed`
    /// variant, `at` must be the first address whose kind differs from the
    /// first address in `addrs`, and all addresses before `at` must be valid.
    /// `at` itself may be invalid (e.g., `232.0.0.0`).
    fn error_matches_addresses(
        error: &MulticastRangeError,
        mut addrs: impl Iterator<Item = IpAddr>,
    ) -> bool {
        match error {
            MulticastRangeError::Address(expected) => addrs.any(|addr| {
                ExternalMulticastIp::new(addr).err().as_ref() == Some(expected)
            }),
            MulticastRangeError::Mixed { at } => {
                let Some(first) = addrs.next() else {
                    return false;
                };
                if ExternalMulticastIp::new(first).is_err() {
                    return false;
                }
                let first_kind = MulticastRangeKind::of(first);
                addrs
                    .find(|addr| {
                        ExternalMulticastIp::new(*addr).is_err()
                            || MulticastRangeKind::of(*addr) != first_kind
                    })
                    .is_some_and(|addr| {
                        addr == *at
                            && MulticastRangeKind::of(addr) != first_kind
                    })
            }
            MulticastRangeError::Reversed { .. } => false,
        }
    }

    #[test]
    fn test_multicast_range_rejects_reversed_endpoints() {
        let v4 = IpRange::V4(Ipv4Range {
            first: Ipv4Addr::new(224, 1, 0, 10),
            last: Ipv4Addr::new(224, 1, 0, 1),
        });
        let v6 = IpRange::V6(Ipv6Range {
            first: "ff0e::a".parse().unwrap(),
            last: "ff0e::1".parse().unwrap(),
        });
        for range in [v4, v6] {
            assert_eq!(
                MulticastRange::new(&range),
                Err(MulticastRangeError::Reversed {
                    first: range.first_address(),
                    last: range.last_address(),
                }),
                "{range:?}"
            );
        }
    }

    // Sample starts near policy boundaries. The per-address check covers
    // at most 256 addresses.
    fn range_v4_start_strategy() -> impl Strategy<Value = u32> {
        prop_oneof![
            any::<u32>(),
            0xe000_0000u32..=0xefff_ffff,
            (
                proptest::sample::select(vec![
                    0xe000_0000u32,
                    0xe000_0100,
                    0xe800_0000,
                    0xe900_0000,
                    0xf000_0000,
                    u32::MAX,
                ]),
                0u8..=8,
            )
                .prop_map(|(boundary, offset)| {
                    boundary.saturating_sub(u32::from(offset))
                }),
        ]
    }

    fn range_v6_start_strategy() -> impl Strategy<Value = u128> {
        // Reserved base addresses, scope edges, SSM null groups, and
        // embedded-RP prefix edges.
        let boundaries =
            [
                "ff04::",
                "ff04:0:0:1::",
                "ff06::",
                "ff16::",
                "ff3e::4000:0",
                "ffbe:1000::4000:0",
                "ff3e:1::",
                "ff3e:2::",
                "ff3e:100::",
                "ff7e:140:2001:db9::",
                "ff7e:140:fe80::",
                "ff7e:140:ff00::",
                "ff7e:107:ff00::",
                "ff7e:108:fe80::",
                "ff7e:10a:fe80::",
                "ff7e:109:fe80::",
                "ff7e:104:1000::",
                "ff7e:140::",
                "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
            ]
            .into_iter()
            .map(|addr| {
                u128::from(addr.parse::<Ipv6Addr>().unwrap_or_else(|err| {
                    panic!("failed to parse {addr}: {err}")
                }))
            })
            .collect::<Vec<_>>();
        // Embedded-RP groups (RFC 3956) at or just before an all-zero RP
        // prefix, fe80::, or ff00::. Subtracting the offset from an
        // all-zero RP prefix borrows into plen and RIID, or into scope and
        // flags when both equal zero. The plen value spans 0 through 65, one
        // past each end of the valid 1 to 64 range.
        let embedded_rp = (
            0u16..=0xf,
            0u16..=0xf,
            0u16..=65,
            proptest::sample::select(vec![0u16, 0xfe80, 0xff00]),
            0u8..=8,
        )
            .prop_map(|(scope, riid, plen, rp, offset)| {
                let addr = Ipv6Addr::new(
                    0xff70 | scope,
                    (riid << 8) | plen,
                    rp,
                    0,
                    0,
                    0,
                    0,
                    0,
                );
                u128::from(addr).saturating_sub(u128::from(offset))
            });

        // SSM groups (ff3x and ffbx) at or just before group ID 0 or the
        // null group ID, across every value of the reserved byte.
        let ssm = (
            proptest::sample::select(vec![0xff30u16, 0xffb0]),
            0u16..=0xf,
            any::<u8>(),
            any::<bool>(),
            0u8..=8,
        )
            .prop_map(|(flags, scope, segment, null, offset)| {
                let group_high = if null { 0x4000 } else { 0 };
                let addr = Ipv6Addr::new(
                    flags | scope,
                    u16::from(segment) << 8,
                    0,
                    0,
                    0,
                    0,
                    group_high,
                    0,
                );
                u128::from(addr).saturating_sub(u128::from(offset))
            });
        prop_oneof![
            any::<u128>().prop_map(|bits| (0xff_u128 << 120) | (bits >> 8)),
            (proptest::sample::select(boundaries), 0u8..=8).prop_map(
                |(boundary, offset)| {
                    boundary.saturating_sub(u128::from(offset))
                }
            ),
            embedded_rp,
            ssm,
        ]
    }

    fn range_width_strategy() -> impl Strategy<Value = u128> {
        (0u32..=127, any::<u128>()).prop_map(|(shift, width)| width >> shift)
    }

    fn valid_wide_v6_range_strategy()
    -> impl Strategy<Value = (u128, u128, MulticastRangeKind)> {
        let parse =
            |addr: &str| {
                u128::from(addr.parse::<Ipv6Addr>().unwrap_or_else(|err| {
                    panic!("failed to parse {addr}: {err}")
                }))
            };
        let windows = [
            (
                "ff0e::1",
                "ff0e:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
                MulticastRangeKind::Asm,
            ),
            (
                "ff3e::4000:1",
                "ff3e::ffff:ffff:ffff:ffff:ffff:ffff",
                MulticastRangeKind::Ssm,
            ),
            (
                "ffbe:1000::4000:1",
                "ffbe:1000:ffff:ffff:ffff:ffff:ffff:ffff",
                MulticastRangeKind::Ssm,
            ),
            (
                "ff7e:140:2001:db8::",
                "ff7e:140:2001:db9:ffff:ffff:ffff:ffff",
                MulticastRangeKind::Asm,
            ),
        ]
        .into_iter()
        .map(|(first, last, kind)| (parse(first), parse(last), kind))
        .collect::<Vec<_>>();
        let within_chunk = proptest::sample::select(windows).prop_flat_map(
            |(first, last, kind)| {
                (first..=last - 256).prop_flat_map(move |first| {
                    (Just(first), first + 256..=last, Just(kind))
                })
            },
        );
        let across_chunks = (
            parse("ff15::1")..=parse("ff15:ffff:ffff:ffff:ffff:ffff:ffff:ffff"),
            parse("ff16::")..=parse("ff16:ffff:ffff:ffff:ffff:ffff:ffff:ffff"),
        )
            .prop_map(|(first, last)| (first, last, MulticastRangeKind::Asm));
        prop_oneof![within_chunk, across_chunks]
    }

    /// Generate `(first, invalid, last)`, where `first` and `last` are valid
    /// and `invalid` is the lowest address in the range that
    /// `ExternalMulticastIp::new` rejects.
    fn wide_v6_range_containing_invalid_address_strategy()
    -> impl Strategy<Value = (u128, u128, u128)> {
        let bits = |segs: [u16; 8]| u128::from(Ipv6Addr::from(segs));
        let around = move |invalid: [u16; 8], before: u16, after: u64| {
            let invalid = bits(invalid);
            (invalid - u128::from(before), invalid, invalid + u128::from(after))
        };
        let ssm_flags = proptest::sample::select(vec![0xff30u16, 0xffb0]);
        let embedded_rp_flags =
            proptest::sample::select(vec![0xff70u16, 0xfff0]);

        let ssm_null = (
            ssm_flags,
            usable_scope_strategy(),
            any::<u8>(),
            256u16..=u16::MAX,
            256u64..=u64::MAX,
        )
            .prop_map(
                move |(flags, scope, reserved, before, after)| {
                    let segs0 = flags | u16::from(scope);
                    let segs1 = u16::from(reserved) << 8;
                    around([segs0, segs1, 0, 0, 0, 0, 0x4000, 0], before, after)
                },
            );

        let reserved_base = (5u16..=0xf, 256u16..=u16::MAX, 256u64..=u64::MAX)
            .prop_map(move |(scope, before, after)| {
                around([0xff00 | scope, 0, 0, 0, 0, 0, 0, 0], before, after)
            });

        // Flags 1 and 9 follow flags 0 and 8, all valid, so the range runs
        // from scope f through reserved scope 0 into scope 3.
        let reserved_scope = (
            proptest::sample::select(vec![0x1u16, 0x9]),
            1u64..=u64::MAX,
            1u64..=u64::MAX,
        )
            .prop_map(move |(flags, before, after)| {
                let segs0 = 0xff00 | (flags << 4);
                let invalid = bits([segs0, 0, 0, 0, 0, 0, 0, 0]);
                let last = bits([segs0 | 0x3, 0, 0, 0, 0, 0, 0, 0])
                    + u128::from(after);
                (invalid - u128::from(before), invalid, last)
            });

        let scope_wrap = (
            proptest::sample::select(vec![0x1u16, 0x9]),
            usable_scope_strategy(),
            usable_scope_strategy(),
            1u64..=u64::MAX,
            1u16..=u16::MAX,
        )
            .prop_map(
                move |(flags, first_scope, last_scope, low, group)| {
                    let first = bits([
                        0xff00 | (flags << 4) | u16::from(first_scope),
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                    ]) + u128::from(low);
                    let invalid = bits([
                        0xff00 | ((flags + 1) << 4),
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                    ]);
                    let last = bits([
                        0xff00 | ((flags + 2) << 4) | u16::from(last_scope),
                        1,
                        0,
                        0,
                        0,
                        0,
                        0,
                        group,
                    ]);
                    (first, invalid, last)
                },
            );

        // The derived RP crosses fe80::/10. A plen of at least 10 keeps
        // fe7f and fec0 usable on either side.
        let rp_link_local = (
            embedded_rp_flags.clone(),
            usable_scope_strategy(),
            1u16..=0xf,
            10u16..=64,
            any::<[u16; 5]>(),
            any::<[u16; 5]>(),
        )
            .prop_map(move |(flags, scope, riid, plen, low, high)| {
                let segs0 = flags | u16::from(scope);
                let segs1 = (riid << 8) | plen;
                let with = |rp: u16, tail: [u16; 5]| {
                    let [a, b, c, d, e] = tail;
                    bits([segs0, segs1, rp, a, b, c, d, e])
                };
                (with(0xfe7f, low), with(0xfe80, [0; 5]), with(0xfec0, high))
            });

        // The range crosses into the next plen, where an all-zero prefix
        // yields an unusable RP. A plen of 4 through 8 keeps the 2001 prefix
        // usable and masks fe80 and ff00 to usable RPs in the first chunk.
        let rp_zero_prefix = (
            embedded_rp_flags,
            usable_scope_strategy(),
            1u16..=0xf,
            4u16..=8,
            any::<[u16; 5]>(),
            any::<[u16; 5]>(),
        )
            .prop_map(move |(flags, scope, riid, plen, low, high)| {
                let segs0 = flags | u16::from(scope);
                let with = |plen: u16, rp: u16, tail: [u16; 5]| {
                    let [a, b, c, d, e] = tail;
                    bits([segs0, (riid << 8) | plen, rp, a, b, c, d, e])
                };
                (
                    with(plen - 1, 0x2001, low),
                    with(plen, 0, [0; 5]),
                    with(plen, 0x2001, high),
                )
            });

        prop_oneof![
            ssm_null,
            reserved_base,
            reserved_scope,
            scope_wrap,
            rp_link_local,
            rp_zero_prefix,
        ]
    }

    fn v6_range_kind(first: u128, last: u128) -> Option<MulticastRangeKind> {
        multicast_ipv6_range_kind(Ipv6Addr::from(first), Ipv6Addr::from(last))
            .ok()
    }

    // `MulticastRange::new` accepts an IPv4 range iff `ExternalMulticastIp::new`
    // accepts every address and all share the same kind. An accepted range
    // has the original bounds and that kind.
    #[proptest]
    fn prop_range_v4_kind_matches_per_address(
        #[strategy(range_v4_start_strategy())] first: u32,
        width: u8,
    ) {
        let last = first.saturating_add(u32::from(width));
        let range = IpRange::V4(
            Ipv4Range::new(Ipv4Addr::from(first), Ipv4Addr::from(last))
                .unwrap(),
        );
        let addrs = (first..=last).map(|bits| IpAddr::V4(Ipv4Addr::from(bits)));
        let expected =
            per_address_range_kind(addrs.clone()).map(|kind| (&range, kind));
        let actual = MulticastRange::new(&range);
        let accepted = actual
            .as_ref()
            .ok()
            .map(|checked| (checked.range(), checked.kind()));
        prop_assert_eq!(accepted, expected, "{:?}", actual);
        if let Err(err) = &actual {
            prop_assert!(
                error_matches_addresses(err, addrs),
                "{err:?} matches no address in the range",
            );
        }
    }

    // The same check for IPv6 ranges of up to 256 addresses.
    #[proptest]
    fn prop_range_v6_kind_matches_per_address(
        #[strategy(range_v6_start_strategy())] first: u128,
        width: u8,
    ) {
        let last = first.saturating_add(u128::from(width));
        let range = IpRange::V6(
            Ipv6Range::new(Ipv6Addr::from(first), Ipv6Addr::from(last))
                .unwrap(),
        );
        let addrs = (first..=last).map(|bits| IpAddr::V6(Ipv6Addr::from(bits)));
        let expected =
            per_address_range_kind(addrs.clone()).map(|kind| (&range, kind));
        let actual = MulticastRange::new(&range);
        let accepted = actual
            .as_ref()
            .ok()
            .map(|checked| (checked.range(), checked.kind()));
        prop_assert_eq!(accepted, expected, "{:?}", actual);
        if let Err(err) = &actual {
            prop_assert!(
                error_matches_addresses(err, addrs),
                "{err:?} matches no address in the range",
            );
        }
    }

    // A range is accepted iff both halves of a split are accepted with the
    // same kind. Validation returns their common kind for the full range.
    // This covers ranges too wide to check iteratively address by address.
    #[proptest]
    fn prop_range_v6_kind_splits_consistently(
        #[strategy(range_v6_start_strategy())] first: u128,
        #[strategy(range_width_strategy())] width: u128,
        split: u128,
    ) {
        let last = first.saturating_add(width);
        if first < last {
            let middle = first + split % (last - first);
            let expected = v6_range_kind(first, middle)
                .zip(v6_range_kind(middle + 1, last))
                .and_then(|(head, tail)| head.combine(tail));
            prop_assert_eq!(
                v6_range_kind(first, last),
                expected,
                "{} through {} split after {}",
                Ipv6Addr::from(first),
                Ipv6Addr::from(last),
                Ipv6Addr::from(middle),
            );
        }
    }

    #[proptest]
    fn prop_valid_wide_v6_ranges_are_accepted(
        #[strategy(valid_wide_v6_range_strategy())] range: (
            u128,
            u128,
            MulticastRangeKind,
        ),
        offset: u128,
    ) {
        let (first, last, kind) = range;
        prop_assert_eq!(
            multicast_ipv6_range_kind(
                Ipv6Addr::from(first),
                Ipv6Addr::from(last),
            ),
            Ok(kind),
            "{} through {}",
            Ipv6Addr::from(first),
            Ipv6Addr::from(last),
        );
        let sample = first + offset % (last - first + 1);
        for bits in [first, sample, last] {
            let addr = IpAddr::V6(Ipv6Addr::from(bits));
            prop_assert_eq!(
                ExternalMulticastIp::new(addr).map(|group| group.is_ssm()),
                Ok(kind == MulticastRangeKind::Ssm),
                "{}",
                addr,
            );
        }
    }

    #[proptest]
    fn prop_wide_v6_ranges_reject_contained_invalid_address(
        #[strategy(wide_v6_range_containing_invalid_address_strategy())]
        range: (u128, u128, u128),
    ) {
        let (first, invalid, last) = range;
        for bits in [first, last] {
            let addr = IpAddr::V6(Ipv6Addr::from(bits));
            prop_assert!(
                ExternalMulticastIp::new(addr).is_ok(),
                "{addr} should be valid",
            );
        }
        let invalid = IpAddr::V6(Ipv6Addr::from(invalid));
        let expected = ExternalMulticastIp::new(invalid)
            .expect_err("generated invalid address should be rejected");
        prop_assert_eq!(
            multicast_ipv6_range_kind(
                Ipv6Addr::from(first),
                Ipv6Addr::from(last),
            ),
            Err(MulticastRangeError::Address(expected)),
            "{} through {} contains {}",
            Ipv6Addr::from(first),
            Ipv6Addr::from(last),
            invalid,
        );
    }

    // With valid endpoints, a range that starts below 232/8 and ends in
    // or beyond it is `Mixed` at 232.0.0.0, the SSM null address.
    #[proptest]
    fn prop_wide_v4_ranges_into_ssm_are_mixed(
        #[strategy(ipv4_asm_group_strategy().prop_filter(
            "below 232/8",
            |addr| *addr < IPV4_SSM_SUBNET.first_addr(),
        ))]
        first: Ipv4Addr,
        #[strategy(prop_oneof![
            ipv4_ssm_group_strategy(),
            ipv4_asm_group_strategy().prop_filter(
                "above 232/8",
                |addr| *addr > IPV4_SSM_SUBNET.last_addr(),
            ),
        ])]
        last: Ipv4Addr,
    ) {
        let ssm_first = IpAddr::V4(IPV4_SSM_SUBNET.first_addr());
        let range = IpRange::V4(Ipv4Range::new(first, last).unwrap());
        prop_assert_eq!(
            MulticastRange::new(&range).err(),
            Some(MulticastRangeError::Mixed { at: ssm_first }),
            "{} through {}",
            first,
            last,
        );
    }
}
