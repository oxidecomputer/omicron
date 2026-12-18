-- Restrict underlay NAT targets to Oxide's ff04::/64 allocation, as validated
-- by UnderlayMulticastIpv6 in dpd-types. RFC 7346 §2 defines the enclosing
-- scope.
--
-- Note: existing rows already satisfy the narrower check because Nexus has
-- only allocated underlay groups from ff04::/64.
ALTER TABLE omicron.public.underlay_multicast_group
    ADD CONSTRAINT IF NOT EXISTS underlay_ipv6_admin_scoped CHECK (
        family(multicast_ip) = 6 AND multicast_ip << 'ff04::/64'
    );
