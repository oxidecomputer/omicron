// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::DataStore;
use crate::context::OpContext;
use crate::db::datastore::UpdatePrecondition;
use crate::db::datastore::address_lot::{
    ReserveBlockError, ReserveBlockTxnError,
};
use crate::db::model::{
    LldpLinkConfig, Name, SwitchInterfaceConfig, SwitchLinkFec,
    SwitchLinkSpeed, SwitchPort, SwitchPortAddressConfig,
    SwitchPortBgpPeerConfig, SwitchPortConfig, SwitchPortLinkConfig,
    SwitchPortRouteConfig, SwitchPortSettings, SwitchPortSettingsGroups,
    SwitchVlanInterfaceConfig, TxEqConfig,
};
use crate::db::pagination::paginated;
use async_bb8_diesel::{AsyncRunQueryDsl, Connection};
use diesel::{
    CombineDsl, ExpressionMethods, JoinOnDsl, NullableExpressionMethods,
    OptionalExtension, PgConnection, PgExpressionMethods, QueryDsl,
    SelectableHelper,
};
use diesel_dtrace::DTraceConnection;
use iddqd::IdHashItem;
use iddqd::IdHashMap;
use iddqd::id_hash_map;
use iddqd::id_upcast;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_model::{
    AddressLot, AddressLotBlock, BfdSession, BgpAnnouncement, BgpConfig,
    DbSwitchInterfaceKind, DbSwitchSlot, DbTypedUuid, INFRA_LOT, NETWORK_KEY,
    RouterPeerTypeDbRepresentation, SqlU16, SwitchPortBgpPeerConfigAllowExport,
    SwitchPortBgpPeerConfigAllowImport, SwitchPortBgpPeerConfigCommunity,
    to_db_typed_uuid,
};
use nexus_types::external_api::networking;
use nexus_types::identity::Resource;
use omicron_common::api::external::http_pagination::PaginatedBy;
use omicron_common::api::external::{
    self, CreateResult, DataPageParams, DeleteResult, Error, ListResultVec,
    LookupResult, NameOrId, ResourceType, UpdateResult,
};
use omicron_uuid_kinds::BgpAnnounceSetUuid;
use omicron_uuid_kinds::BgpConfigUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SwitchPortSettingsKind;
use omicron_uuid_kinds::SwitchPortSettingsUuid;
use ref_cast::RefCast;
use serde::{Deserialize, Serialize};
use sled_agent_types::early_networking::ImportExportPolicy;
use sled_agent_types::early_networking::RouterPeerType;
use sled_agent_types::early_networking::SwitchSlot;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::hash_map;
use std::net::IpAddr;
use uuid::Uuid;

/// This is a wrapper around [`networking::BgpPeer`], with three additions:
///
/// * [`BgpPeerFromDb::bgp_config_id`] is guaranteed to be an ID, unlike the
///   inner [`networking::BgpPeer::bgp_config`] which might be an ID or might be
///   a [`Name`].
/// * Adds [`BgpPeerFromDb::port_settings_id`] and
///   [`BgpPeerFromDb::interface_name`], which don't exist in the inner
///   [`networking::BgpPeer`].
#[derive(Clone, Debug)]
pub struct BgpPeerFromDb {
    port_settings_id: SwitchPortSettingsUuid,
    bgp_config_id: BgpConfigUuid,
    interface_name: external::Name,
    inner: networking::BgpPeer,
}

impl From<BgpPeerFromDb> for networking::BgpPeer {
    fn from(value: BgpPeerFromDb) -> Self {
        value.inner
    }
}

impl BgpPeerFromDb {
    pub fn port_settings_id(&self) -> SwitchPortSettingsUuid {
        self.port_settings_id
    }

    pub fn bgp_config_id(&self) -> BgpConfigUuid {
        self.bgp_config_id
    }

    pub fn as_bgp_peer(&self) -> &networking::BgpPeer {
        &self.inner
    }

    pub fn interface_name(&self) -> &external::Name {
        &self.interface_name
    }
}

// Helper to build a `BgpPeerFromDb`. This is a struct instead of a function so
// we get named arguments, particularly for the import/export policy values that
// have the same type.
struct BgpPeerFromDbBuilder<'a> {
    peer_config: &'a SwitchPortBgpPeerConfig,
    communities: Vec<u32>,
    allowed_import: ImportExportPolicy,
    allowed_export: ImportExportPolicy,
}

impl BgpPeerFromDbBuilder<'_> {
    fn build<E>(self) -> Result<BgpPeerFromDb, E>
    where
        E: SwitchPortSettingsInternalError,
    {
        let Self {
            peer_config: p,
            communities,
            allowed_import,
            allowed_export,
        } = self;

        // This only fails if we have invalid data in the database.
        let addr = p.peer_type().map_err(|err| {
            E::internal_error(InlineErrorChain::new(&err).to_string())
        })?;

        Ok(BgpPeerFromDb {
            port_settings_id: p.port_settings_id.into(),
            bgp_config_id: p.bgp_config_id(),
            interface_name: p.interface_name.clone().into(),
            inner: networking::BgpPeer {
                bgp_config: p.bgp_config_id().into_untyped_uuid().into(),
                addr,
                hold_time: p.hold_time.into(),
                idle_hold_time: p.idle_hold_time.into(),
                delay_open: p.delay_open.into(),
                connect_retry: p.connect_retry.into(),
                keepalive: p.keepalive.into(),
                remote_asn: p.remote_asn.map(From::from),
                min_ttl: p.min_ttl.map(From::from),
                md5_auth_key: p.md5_auth_key.clone(),
                multi_exit_discriminator: p
                    .multi_exit_discriminator
                    .map(From::from),
                local_pref: p.local_pref.map(From::from),
                enforce_first_as: p.enforce_first_as,
                vlan_id: p.vlan_id.map(From::from),
                communities,
                allowed_import,
                allowed_export,
            },
        })
    }
}

#[derive(Clone, Debug)]
pub struct SwitchPortSettingsCombinedResult {
    pub settings: SwitchPortSettings,
    pub groups: Vec<SwitchPortSettingsGroups>,
    pub port: SwitchPortConfig,
    pub links: Vec<LinkConfigCombinedResult>,
    pub link_lldp: Vec<LldpLinkConfig>,
    pub tx_eq: Vec<TxEqConfig>,
    pub interfaces: Vec<SwitchInterfaceConfig>,
    pub vlan_interfaces: Vec<SwitchVlanInterfaceConfig>,
    pub routes: Vec<SwitchPortRouteConfig>,
    pub bgp_peers: Vec<BgpPeerFromDb>,
    pub addresses: Vec<networking::SwitchPortAddressView>,
}

impl SwitchPortSettingsCombinedResult {
    fn new(settings: SwitchPortSettings, port: SwitchPortConfig) -> Self {
        SwitchPortSettingsCombinedResult {
            settings,
            port,
            groups: Vec::new(),
            links: Vec::new(),
            link_lldp: Vec::new(),
            tx_eq: Vec::new(),
            interfaces: Vec::new(),
            vlan_interfaces: Vec::new(),
            routes: Vec::new(),
            bgp_peers: Vec::new(),
            addresses: Vec::new(),
        }
    }
}

impl TryFrom<SwitchPortSettingsCombinedResult>
    for networking::SwitchPortSettings
{
    type Error = Error;

    fn try_from(
        result: SwitchPortSettingsCombinedResult,
    ) -> Result<Self, Self::Error> {
        // We expect the db to hold exactly one `vlan_interface` row for any
        // `interface` that has kind `Vlan`. Build up a map of all the vlan
        // interface rows; we'll then prune through that map as we loop over all
        // the interfaces and check that it's empty when we're done.
        //
        // We expect to find exactly 1 entry for every `Vlan` interface and
        // nothing extra; anything else is some kind of internal inconsistency.
        let mut vlan_by_interface = BTreeMap::new();
        for vlan_iface in result.vlan_interfaces {
            let SwitchVlanInterfaceConfig { interface_config_id, vid } =
                vlan_iface;
            vlan_by_interface.insert(interface_config_id, vid);
        }

        let mut interfaces = Vec::with_capacity(result.interfaces.len());
        for iface in result.interfaces {
            let kind = match iface.kind {
                DbSwitchInterfaceKind::Primary => {
                    networking::SwitchInterfaceKind::Primary
                }
                DbSwitchInterfaceKind::Loopback => {
                    networking::SwitchInterfaceKind::Loopback
                }
                DbSwitchInterfaceKind::Vlan => {
                    let Some(vid) = vlan_by_interface.remove(&iface.id) else {
                        return Err(external::Error::internal_error(format!(
                            "switch port settings has inconsistent data: \
                             interface {iface:?} has type vlan, but \
                             vlan_interfaces does not have matching interface: \
                             {vlan_by_interface:?}"
                        )));
                    };
                    networking::SwitchInterfaceKind::Vlan(
                        networking::SwitchVlanInterface { vid: *vid },
                    )
                }
            };

            interfaces.push(networking::SwitchInterfaceConfig {
                port_settings_id: iface.port_settings_id.into_untyped_uuid(),
                id: iface.id,
                interface_name: iface.interface_name.into(),
                v6_enabled: iface.v6_enabled,
                kind,
            });
        }

        if !vlan_by_interface.is_empty() {
            return Err(external::Error::internal_error(format!(
                "switch port settings has inconsistent data: \
                 `vlan_interfaces` references interface IDs that do not have \
                 a matching vlan interface: leftover vlan values: \
                 {vlan_by_interface:?}, assembled interfaces: {interfaces:?}"
            )));
        }

        Ok(networking::SwitchPortSettings {
            identity: result.settings.identity(),
            port: result.port.into(),
            groups: result.groups.into_iter().map(Into::into).collect(),
            links: result.links.into_iter().map(Into::into).collect(),
            interfaces,
            routes: result.routes.into_iter().map(Into::into).collect(),
            bgp_peers: result.bgp_peers.into_iter().map(Into::into).collect(),
            addresses: result.addresses,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct LinkConfigCombinedResult {
    pub port_settings_id: SwitchPortSettingsUuid,
    pub link_name: Name,
    pub mtu: SqlU16,
    pub fec: Option<SwitchLinkFec>,
    pub speed: SwitchLinkSpeed,
    pub autoneg: bool,
    pub lldp_link_config: Option<LldpLinkConfig>,
    pub tx_eq_config: Option<TxEqConfig>,
}

impl From<LinkConfigCombinedResult> for networking::SwitchPortLinkConfig {
    fn from(value: LinkConfigCombinedResult) -> Self {
        Self {
            port_settings_id: value.port_settings_id.into_untyped_uuid(),
            link_name: value.link_name.into(),
            mtu: *value.mtu,
            fec: value.fec.map(Into::into),
            speed: value.speed.into(),
            autoneg: value.autoneg,
            lldp_link_config: value.lldp_link_config.map(Into::into),
            tx_eq_config: value.tx_eq_config.map(Into::into),
        }
    }
}

/// A snapshot of database records needed to build the bootstore rack network
/// config.
pub struct SwitchConfigData {
    /// Each switch port that has applied settings, paired with those settings.
    pub applied_ports: Vec<(SwitchPort, SwitchPortSettingsCombinedResult)>,
    /// Every BGP config referenced by a peer on an applied port, keyed by its
    /// id.
    pub bgp_configs: IdHashMap<BgpConfigWithAnnouncements>,
    /// The blocks of the infrastructure address lot.
    pub infra_blocks: Vec<AddressLotBlock>,
    /// The configured BFD sessions.
    pub bfd_sessions: Vec<BfdSession>,
    /// The rack's bootstore generation for `NETWORK_KEY`.
    pub bootstore_generation: i64,
}

/// A BGP config, together with the announcements of the announce set it
/// references.
pub struct BgpConfigWithAnnouncements {
    pub config: BgpConfig,
    pub announcements: Vec<BgpAnnouncement>,
}

impl IdHashItem for BgpConfigWithAnnouncements {
    type Key<'a> = BgpConfigUuid;
    fn key(&self) -> Self::Key<'_> {
        self.config.id()
    }
    id_upcast!();
}

impl DataStore {
    pub async fn switch_port_settings_exist(
        &self,
        opctx: &OpContext,
        name: Name,
    ) -> LookupResult<SwitchPortSettingsUuid> {
        use nexus_db_schema::schema::switch_port_settings::{
            self, dsl as port_settings_dsl,
        };

        let pool = self.pool_connection_authorized(opctx).await?;

        port_settings_dsl::switch_port_settings
            .filter(switch_port_settings::time_deleted.is_null())
            .filter(switch_port_settings::name.eq(name))
            .select(switch_port_settings::id)
            .limit(1)
            .first_async::<DbTypedUuid<SwitchPortSettingsKind>>(&*pool)
            .await
            .map(Into::into)
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn switch_ports_using_settings(
        &self,
        opctx: &OpContext,
        switch_port_settings_id: SwitchPortSettingsUuid,
    ) -> LookupResult<Vec<(Uuid, Name)>> {
        use nexus_db_schema::schema::switch_port::{self, dsl};

        let pool = self.pool_connection_authorized(opctx).await?;

        dsl::switch_port
            .filter(
                switch_port::port_settings_id
                    .eq(to_db_typed_uuid(switch_port_settings_id)),
            )
            .select((switch_port::id, switch_port::port_name))
            .load_async(&*pool)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    // Until the rest of multirack is implemented, we don't want to expose
    // `allow_ddm_traffic` in the external API. That's why it's passed
    // separately from `params`.
    //
    // There is a more detailed comment in `switch_port_settings_update` where
    // this value gets used.
    pub async fn switch_port_settings_create(
        &self,
        opctx: &OpContext,
        params: &networking::SwitchPortSettingsCreate,
        id: Option<SwitchPortSettingsUuid>,
        allow_ddm_traffic: bool,
    ) -> CreateResult<SwitchPortSettingsCombinedResult> {
        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;

        // TODO https://github.com/oxidecomputer/omicron/issues/2811
        // Audit external networking database transaction usage
        self.transaction_retry_wrapper("switch_port_settings_create")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    do_switch_port_settings_create(
                        &conn,
                        id,
                        params,
                        allow_ddm_traffic,
                        err,
                    )
                    .await
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    Error::from(err)
                } else {
                    public_error_from_diesel(
                        e,
                        ErrorHandler::Conflict(
                            ResourceType::SwitchPortSettings,
                            params.identity.name.as_str(),
                        ),
                    )
                }
            })
    }

    pub async fn switch_port_settings_delete(
        &self,
        opctx: &OpContext,
        params: &networking::SwitchPortSettingsSelector,
    ) -> DeleteResult {
        let conn = self.pool_connection_authorized(opctx).await?;

        let selector = match &params.port_settings {
            None => return Err(Error::invalid_request("name or id required")),
            Some(name_or_id) => name_or_id,
        };

        let err = OptionalError::new();

        // TODO https://github.com/oxidecomputer/omicron/issues/2811
        // Audit external networking database transaction usage
        self.transaction_retry_wrapper("switch_port_settings_delete")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    do_switch_port_settings_delete(&conn, &selector, err, PortAssignmentHandling::Clear).await
                }
        })
        .await
        .map_err(|e| {
            if let Some(err) = err.take() {
                match err {
                    SwitchPortSettingsDeleteError::SwitchPortSettingsNotFound => {
                        Error::invalid_request("port settings not found")
                    }
                }
            } else {
                let name = match &params.port_settings {
                    Some(name_or_id) => name_or_id.to_string(),
                    None => String::new(),
                };
                public_error_from_diesel(
                    e,
                    ErrorHandler::Conflict(
                        ResourceType::SwitchPortSettings,
                        &name,
                    ),
                )
            }
        })
    }

    pub async fn switch_port_settings_update(
        &self,
        opctx: &OpContext,
        params: &networking::SwitchPortSettingsCreate,
        id: SwitchPortSettingsUuid,
    ) -> UpdateResult<SwitchPortSettingsCombinedResult> {
        let delete_err = OptionalError::new();
        let create_err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;

        // TODO https://github.com/oxidecomputer/omicron/issues/2811
        // Audit external networking database transaction usage
        self.transaction_retry_wrapper("switch_port_settings_update")
            .transaction(&conn, |conn| {
                let delete_err = delete_err.clone();
                let create_err = create_err.clone();
                let selector = NameOrId::Id(id.into_untyped_uuid());
                async move {
                    use nexus_db_schema::schema::switch_port_settings_port_config::dsl as port_config_dsl;

                    // Until the rest of multirack is implemented, we don't
                    // want to expose `allow_ddm_traffic` in the external API.
                    // It's very possible that the actual external configuration
                    // will look different. For now, we must just ensure that
                    // a customer doesn't set this flag to true at RSS time
                    // as we'll maintain whatever actual value was set during
                    // RSS below. This allows us to test multirack during
                    // implementation without making it customer visible.
                    //
                    // Since `allow_ddm_traffic` isn't part of the external API
                    // it's absent from `params`. Read it back before the delete
                    // and carry it into the recreate. Otherwise an operator
                    // editing unrelated port settings would silently clear what
                    // RSS configured.
                    let allow_ddm_traffic: bool =
                        port_config_dsl::switch_port_settings_port_config
                            .filter(port_config_dsl::port_settings_id.eq(to_db_typed_uuid(id)))
                            .select(port_config_dsl::allow_ddm_traffic)
                            .get_result_async(&conn)
                            .await?;

                    do_switch_port_settings_delete(&conn, &selector, delete_err, PortAssignmentHandling::Preserve).await?;
                    do_switch_port_settings_create(
                        &conn, Some(id), params, allow_ddm_traffic, create_err,
                    ).await
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = delete_err.take() {
                    match err {
                        SwitchPortSettingsDeleteError::SwitchPortSettingsNotFound => {
                            Error::invalid_request("port settings not found")
                        }
                    }
                }
                else if let Some(err) = create_err.take() {
                    Error::from(err)
                }
                else {
                    public_error_from_diesel(e, ErrorHandler::Server)
                }
            })
    }

    pub async fn switch_port_settings_list(
        &self,
        opctx: &OpContext,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<SwitchPortSettings> {
        use nexus_db_schema::schema::switch_port_settings::dsl;

        match pagparams {
            PaginatedBy::Id(pagparams) => {
                paginated(dsl::switch_port_settings, dsl::id, &pagparams)
            }
            PaginatedBy::Name(pagparams) => paginated(
                dsl::switch_port_settings,
                dsl::name,
                &pagparams.map_name(|n| Name::ref_cast(n)),
            ),
        }
        .filter(dsl::time_deleted.is_null())
        .select(SwitchPortSettings::as_select())
        .load_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn switch_port_settings_get(
        &self,
        opctx: &OpContext,
        name_or_id: &NameOrId,
    ) -> LookupResult<SwitchPortSettingsCombinedResult> {
        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;

        // TODO https://github.com/oxidecomputer/omicron/issues/2811
        // Audit external networking database transaction usage
        self.transaction_retry_wrapper("switch_port_settings_get")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    switch_port_settings_get_on_conn(&conn, err, name_or_id)
                        .await
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    match err {
                        SwitchPortSettingsGetError::NotFound(name_or_id) => {
                            match name_or_id {
                                NameOrId::Id(uuid) => Error::not_found_by_id(
                                    ResourceType::SwitchPortSettings,
                                    &uuid,
                                ),
                                NameOrId::Name(name) => {
                                    Error::not_found_by_name(
                                        ResourceType::SwitchPortSettings,
                                        &name,
                                    )
                                }
                            }
                        }
                        SwitchPortSettingsGetError::InternalError(cause) => {
                            Error::internal_error(cause)
                        }
                    }
                } else {
                    let name = name_or_id.to_string();
                    public_error_from_diesel(
                        e,
                        ErrorHandler::Conflict(
                            ResourceType::SwitchPortSettings,
                            &name,
                        ),
                    )
                }
            })
    }

    /// Read every database record needed to build the bootstore rack network
    /// config for `rack_id` as a coherent snapshot.
    pub async fn switch_config_read(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
    ) -> Result<SwitchConfigData, Error> {
        use nexus_db_schema::schema::address_lot::dsl as address_lot_dsl;
        use nexus_db_schema::schema::address_lot_block::dsl as address_lot_block_dsl;
        use nexus_db_schema::schema::bgp_config::dsl as bgp_config_dsl;
        use nexus_db_schema::schema::bootstore_keys::dsl as bootstore_keys_dsl;

        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;

        self.transaction_retry_wrapper("switch_config_read")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    // The rack's switch ports.
                    let ports = load_rack_switch_ports(&conn, rack_id).await?;

                    // For each port that has applied settings, read those
                    // settings on the same connection.
                    let mut applied_ports = Vec::new();
                    for port in ports {
                        let Some(port_settings_id) = port.port_settings_id()
                        else {
                            continue;
                        };
                        let settings = switch_port_settings_get_on_conn(
                            &conn,
                            err.clone(),
                            &NameOrId::Id(port_settings_id.into_untyped_uuid()),
                        )
                        .await?;
                        applied_ports.push((port, settings));
                    }

                    // A cache of announcements keyed by announce set ID, to
                    // avoid redundant reads from the database.
                    let mut announce_cache: HashMap<
                        BgpAnnounceSetUuid,
                        Vec<BgpAnnouncement>,
                    > = HashMap::new();

                    // Every BGP config referenced by a peer, paired with the
                    // announcements of the announce set it references.
                    //
                    // Note that neither the config nor its announce set is
                    // filtered by `time_deleted`. Other parts of the system
                    // such as bgp_config_delete and bgp_delete_announce_set
                    // refuse to perform a delete if the config is in use. We
                    // plan to check that all time_deleted are null, and if that
                    // were not the case, raise a Problem in the future.
                    let mut bgp_configs = IdHashMap::new();

                    for (_port, settings) in &applied_ports {
                        for peer in &settings.bgp_peers {
                            let id = peer.bgp_config_id();
                            let id_hash_map::Entry::Vacant(entry) =
                                bgp_configs.entry(id)
                            else {
                                continue;
                            };
                            let config = bgp_config_dsl::bgp_config
                                .filter(
                                    bgp_config_dsl::id.eq(to_db_typed_uuid(id)),
                                )
                                .select(BgpConfig::as_select())
                                .limit(1)
                                .first_async::<BgpConfig>(&conn)
                                .await?;
                            let set_id = config.bgp_announce_set_id();
                            let announcements =
                                match announce_cache.entry(set_id) {
                                    hash_map::Entry::Vacant(set_entry) => {
                                        let announcements =
                                            load_announce_set(&conn, set_id)
                                                .await?;
                                        set_entry.insert(announcements).clone()
                                    }
                                    hash_map::Entry::Occupied(set_entry) => {
                                        set_entry.get().clone()
                                    }
                                };
                            entry.insert(BgpConfigWithAnnouncements {
                                config,
                                announcements,
                            });
                        }
                    }

                    // The infrastructure address lot's blocks.
                    let infra_lot_id = address_lot_dsl::address_lot
                        .filter(address_lot_dsl::name.eq(INFRA_LOT.to_string()))
                        .select(address_lot_dsl::id)
                        .limit(1)
                        .first_async::<Uuid>(&conn)
                        .await?;
                    let infra_blocks = address_lot_block_dsl::address_lot_block
                        .filter(
                            address_lot_block_dsl::address_lot_id
                                .eq(infra_lot_id),
                        )
                        .select(AddressLotBlock::as_select())
                        .load_async::<AddressLotBlock>(&conn)
                        .await?;

                    // Every BFD session.
                    //
                    // TODO: Filter these by rack
                    let bfd_sessions = load_all_bfd_sessions(&conn).await?;

                    // The rack's bootstore generation.
                    let bootstore_generation =
                        bootstore_keys_dsl::bootstore_keys
                            .filter(
                                bootstore_keys_dsl::rack_id
                                    .eq(to_db_typed_uuid(rack_id)),
                            )
                            .filter(bootstore_keys_dsl::key.eq(NETWORK_KEY))
                            .select(bootstore_keys_dsl::generation)
                            .first_async::<i64>(&conn)
                            .await
                            .optional()?
                            .ok_or_else(|| {
                                err.bail(
                                    SwitchPortSettingsGetError::InternalError(
                                        "rack has no bootstore generation"
                                            .to_string(),
                                    ),
                                )
                            })?;

                    Ok(SwitchConfigData {
                        applied_ports,
                        bgp_configs,
                        infra_blocks,
                        bfd_sessions,
                        bootstore_generation,
                    })
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    match err {
                        SwitchPortSettingsGetError::NotFound(name_or_id) => {
                            match name_or_id {
                                NameOrId::Id(uuid) => Error::not_found_by_id(
                                    ResourceType::SwitchPortSettings,
                                    &uuid,
                                ),
                                NameOrId::Name(name) => {
                                    Error::not_found_by_name(
                                        ResourceType::SwitchPortSettings,
                                        &name,
                                    )
                                }
                            }
                        }
                        SwitchPortSettingsGetError::InternalError(cause) => {
                            Error::internal_error(&cause)
                        }
                    }
                } else {
                    public_error_from_diesel(e, ErrorHandler::Server)
                }
            })
    }

    // switch ports

    pub async fn switch_port_create(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
        switch_slot: SwitchSlot,
        port: Name,
    ) -> CreateResult<SwitchPort> {
        #[derive(Debug)]
        enum SwitchPortCreateError {
            RackNotFound,
        }

        let err = OptionalError::new();

        let conn = self.pool_connection_authorized(opctx).await?;
        let switch_port = SwitchPort::new(rack_id, switch_slot, port.clone());

        // TODO https://github.com/oxidecomputer/omicron/issues/2811
        // Audit external networking database transaction usage
        self.transaction_retry_wrapper("switch_port_create")
            .transaction(&conn, |conn| {
                let err = err.clone();
                let switch_port = switch_port.clone();
                async move {
                    use nexus_db_schema::schema::rack;
                    use nexus_db_schema::schema::rack::dsl as rack_dsl;
                    rack_dsl::rack
                        .filter(rack::id.eq(to_db_typed_uuid(rack_id)))
                        .select(rack::id)
                        .limit(1)
                        .first_async::<Uuid>(&conn)
                        .await
                        .map_err(|e| {
                            err.bail_retryable_or(
                                e,
                                SwitchPortCreateError::RackNotFound,
                            )
                        })?;

                    // insert switch port
                    use nexus_db_schema::schema::switch_port::dsl as switch_port_dsl;
                    let db_switch_port: SwitchPort =
                        diesel::insert_into(switch_port_dsl::switch_port)
                            .values(switch_port)
                            .returning(SwitchPort::as_returning())
                            .get_result_async(&conn)
                            .await?;

                    Ok(db_switch_port)
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    match err {
                        SwitchPortCreateError::RackNotFound => {
                            Error::invalid_request("rack not found")
                        }
                    }
                } else {
                    public_error_from_diesel(
                        e,
                        ErrorHandler::Conflict(
                            ResourceType::SwitchPort,
                            &format!("{rack_id}/{switch_slot:?}/{port}"),
                        ),
                    )
                }
            })
    }

    pub async fn switch_port_delete(
        &self,
        opctx: &OpContext,
        portname: &external::Name,
        params: &networking::SwitchPortSelector,
    ) -> DeleteResult {
        #[derive(Debug)]
        enum SwitchPortDeleteError {
            NotFound,
            ActiveSettings,
        }

        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;

        // TODO https://github.com/oxidecomputer/omicron/issues/2811
        // Audit external networking database transaction usage
        self.transaction_retry_wrapper("switch_port_delete")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    use nexus_db_schema::schema::switch_port;
                    use nexus_db_schema::schema::switch_port::dsl as switch_port_dsl;

                    let port_name = portname.to_string();
                    let switch_slot = DbSwitchSlot::from(
                        params.switch_slot,
                    );
                    let port: SwitchPort = switch_port_dsl::switch_port
                        .filter(switch_port::rack_id.eq(params.rack_id))
                        .filter(switch_port::switch_slot.eq(switch_slot))
                        .filter(switch_port::port_name.eq(port_name.clone()))
                        .select(SwitchPort::as_select())
                        .limit(1)
                        .first_async::<SwitchPort>(&conn)
                        .await
                        .map_err(|diesel_error| {
                            err.bail_retryable_or(
                                diesel_error,
                                SwitchPortDeleteError::NotFound,
                            )
                        })?;

                    if port.port_settings_id.is_some() {
                        return Err(
                            err.bail(SwitchPortDeleteError::ActiveSettings)
                        );
                    }

                    diesel::delete(switch_port_dsl::switch_port)
                        .filter(switch_port::id.eq(port.id))
                        .execute_async(&conn)
                        .await?;

                    Ok(())
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    match err {
                        SwitchPortDeleteError::NotFound => {
                            let name = &portname.clone();
                            Error::not_found_by_name(
                                ResourceType::SwitchPort,
                                name,
                            )
                        }
                        SwitchPortDeleteError::ActiveSettings => {
                            Error::invalid_request(
                                "must clear port settings first",
                            )
                        }
                    }
                } else {
                    public_error_from_diesel(e, ErrorHandler::Server)
                }
            })
    }

    pub async fn switch_port_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<SwitchPort> {
        use nexus_db_schema::schema::switch_port::dsl;

        paginated(dsl::switch_port, dsl::id, pagparams)
            .select(SwitchPort::as_select())
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn switch_port_get(
        &self,
        opctx: &OpContext,
        id: uuid::Uuid,
    ) -> LookupResult<SwitchPort> {
        use nexus_db_schema::schema::switch_port;
        use nexus_db_schema::schema::switch_port::dsl as switch_port_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        switch_port_dsl::switch_port
            .filter(switch_port::id.eq(id))
            .select(SwitchPort::as_select())
            .limit(1)
            .first_async::<SwitchPort>(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn switch_port_set_settings_id(
        &self,
        opctx: &OpContext,
        switch_port_id: Uuid,
        port_settings_id: Option<SwitchPortSettingsUuid>,
        current: UpdatePrecondition<SwitchPortSettingsUuid>,
    ) -> UpdateResult<()> {
        use nexus_db_schema::schema::bgp_config::dsl as bgp_config_dsl;
        use nexus_db_schema::schema::switch_port;
        use nexus_db_schema::schema::switch_port::dsl as switch_port_dsl;
        use nexus_db_schema::schema::switch_port_settings_bgp_peer_config::dsl as bgp_peer_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        let err = OptionalError::new();
        self.transaction_retry_wrapper("switch_port_set_settings_id")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    // TODO: remove once per-switch-multi-asn support is added
                    // Bail if user attempts to assign multiple ASNs to a switch via switch port settings
                    // This is a temporary measure until multi-asn-per-switch is supported.

                    // what switch are we adding a configuration to?
                    let switch = switch_port_dsl::switch_port
                        .filter(switch_port_dsl::id.eq(switch_port_id))
                        .select(switch_port_dsl::switch_slot)
                        .limit(1)
                        .first_async::<DbSwitchSlot>(&conn)
                        .await
                        .map_err(|e: diesel::result::Error| {
                            let msg = "failed to look up switch port by id";
                            error!(opctx.log, "{msg}"; "error" => ?e);
                            match e {
                                diesel::result::Error::NotFound => {
                                    err.bail(Error::not_found_by_id(
                                        ResourceType::SwitchPort,
                                        &switch_port_id,
                                    ))
                                }
                                _ => err.bail(Error::internal_error(msg)),
                            }
                        })?;

                    // if we're setting a port settings id (and therefore activating a configuration
                    // on a port) we need to make sure there aren't any conflicting bgp configurations
                    if let Some(psid) = port_settings_id {
                        let bgp_config: Option<BgpConfig> =
                            match bgp_peer_dsl::switch_port_settings_bgp_peer_config
                            .inner_join(
                                bgp_config_dsl::bgp_config
                                    .on(bgp_peer_dsl::bgp_config_id
                                        .eq(bgp_config_dsl::id)),
                            )
                            .filter(
                                bgp_peer_dsl::port_settings_id
                                    .eq(to_db_typed_uuid(psid)),
                            )
                            .select(BgpConfig::as_select())
                            .limit(1)
                            .first_async::<BgpConfig>(&conn)
                            .await {
                                Ok(v) => Ok(Some(v)),
                                Err(e) => {
                                    let msg = "failed to check if bgp peer exists in switch port settings";
                                    match e {
                                        diesel::result::Error::NotFound => {
                                            debug!(opctx.log, "{msg}"; "error" => ?e);
                                            Ok(None)
                                        },
                                        _ => {
                                            error!(opctx.log, "{msg}"; "error" => ?e);
                                            Err(err.bail(Error::internal_error(msg)))
                                        }
                                    }
                                }
                            }?;

                        // find all port settings for the targeted switch
                        // switch port
                        // inner join bgp peer on port settings id
                        // inner join bgp config on bgp config id
                        // filter switch location eq switch
                        // filter port settings id not null
                        // filter asn doesn't equal our asn

                        if let Some(config) = bgp_config {
                            let conflicting_bgp_configs: Vec<BgpConfig> = switch_port_dsl::switch_port
                                .inner_join(
                                    bgp_peer_dsl::switch_port_settings_bgp_peer_config
                                        .on(bgp_peer_dsl::port_settings_id
                                            .nullable()
                                            .eq(switch_port_dsl::port_settings_id)),
                                )
                                .inner_join(bgp_config_dsl::bgp_config.on(
                                    bgp_peer_dsl::bgp_config_id.eq(bgp_config_dsl::id),
                                ))
                                .filter(switch_port_dsl::switch_slot.eq(switch))
                                .filter(switch_port_dsl::port_settings_id.is_not_null())
                                .filter(bgp_config_dsl::asn.ne(config.asn))
                                .select(BgpConfig::as_select())
                                .load_async(&conn)
                                .await?;

                            if !conflicting_bgp_configs.is_empty() {
                                return Err(err.bail(Error::conflict("a different asn is already configured on this switch")));
                            }
                        }

                    }

                    // perform the requested update
                    let db_port_settings_id = port_settings_id.map(to_db_typed_uuid);
                    match current {
                        UpdatePrecondition::DontCare => {
                            diesel::update(switch_port_dsl::switch_port)
                                .filter(switch_port::id.eq(switch_port_id))
                                .set(
                                    switch_port::port_settings_id
                                        .eq(db_port_settings_id),
                                )
                                .execute_async(&conn)
                                .await
                        }
                        UpdatePrecondition::Null => {
                            diesel::update(switch_port_dsl::switch_port)
                                .filter(switch_port::id.eq(switch_port_id))
                                .filter(switch_port::port_settings_id.is_null())
                                .set(
                                    switch_port::port_settings_id
                                        .eq(db_port_settings_id),
                                )
                                .execute_async(&conn)
                                .await
                        }
                        UpdatePrecondition::Value(current_id) => {
                            diesel::update(switch_port_dsl::switch_port)
                                .filter(switch_port::id.eq(switch_port_id))
                                .filter(
                                    switch_port::port_settings_id
                                        .eq(to_db_typed_uuid(current_id)),
                                )
                                .set(
                                    switch_port::port_settings_id
                                        .eq(db_port_settings_id),
                                )
                                .execute_async(&conn)
                                .await
                        }
                    }
                }
            })
            .await
            .map_err(|e| {
                let msg = "switch_port_set_settings_id failed";
                if let Some(err) = err.take() {
                    error!(opctx.log, "{msg}"; "error" => ?err);
                    err
                } else {
                    error!(opctx.log, "{msg}"; "error" => ?e);
                    public_error_from_diesel(e, ErrorHandler::Server)
                }
            })?;

        Ok(())
    }

    pub async fn switch_port_get_id(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
        switch_slot: SwitchSlot,
        port_name: Name,
    ) -> LookupResult<Uuid> {
        use nexus_db_schema::schema::switch_port;
        use nexus_db_schema::schema::switch_port::dsl as switch_port_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;
        let switch_slot = DbSwitchSlot::from(switch_slot);
        let id: Uuid = switch_port_dsl::switch_port
            .filter(switch_port::rack_id.eq(to_db_typed_uuid(rack_id)))
            .filter(switch_port::switch_slot.eq(switch_slot))
            .filter(switch_port::port_name.eq(port_name.to_string()))
            .select(switch_port::id)
            .limit(1)
            .first_async::<Uuid>(&*conn)
            .await
            .map_err(|_| {
                Error::not_found_by_name(ResourceType::SwitchPort, &port_name)
            })?;

        Ok(id)
    }

    pub async fn switch_port_settings_get_id(
        &self,
        opctx: &OpContext,
        name: Name,
    ) -> LookupResult<SwitchPortSettingsUuid> {
        use nexus_db_schema::schema::switch_port_settings;
        use nexus_db_schema::schema::switch_port_settings::dsl as port_settings_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        let db_name = name.to_string();
        let id = port_settings_dsl::switch_port_settings
            .filter(switch_port_settings::time_deleted.is_null())
            .filter(switch_port_settings::name.eq(db_name))
            .select(switch_port_settings::id)
            .limit(1)
            .first_async::<DbTypedUuid<SwitchPortSettingsKind>>(&*conn)
            .await
            .map_err(|_| {
                Error::not_found_by_name(
                    ResourceType::SwitchPortSettings,
                    &name,
                )
            })?;

        Ok(id.into())
    }

    pub async fn switch_ports_with_uplinks(
        &self,
        opctx: &OpContext,
    ) -> ListResultVec<SwitchPort> {
        use nexus_db_schema::schema::{
            switch_port::dsl as switch_port_dsl,
            switch_port_settings_bgp_peer_config::dsl as bgp_peer_config_dsl,
            switch_port_settings_route_config::dsl as route_config_dsl,
        };

        switch_port_dsl::switch_port
            .filter(switch_port_dsl::port_settings_id.is_not_null())
            .inner_join(
                route_config_dsl::switch_port_settings_route_config
                    .on(switch_port_dsl::port_settings_id
                        .eq(route_config_dsl::port_settings_id.nullable())),
            )
            .select(SwitchPort::as_select())
        // TODO: #3592 Correctness
        // In single rack deployments there are only 64 ports. We'll need
        // pagination in the future, or maybe a way to constrain the query to
        // a rack?
            .limit(64)
            .union(
                switch_port_dsl::switch_port
                    .filter(switch_port_dsl::port_settings_id.is_not_null())
                    .inner_join(
                        bgp_peer_config_dsl::switch_port_settings_bgp_peer_config
                            .on(switch_port_dsl::port_settings_id
                                .eq(bgp_peer_config_dsl::port_settings_id.nullable()),
                            ),
                    )
                    .select(SwitchPort::as_select())
                    .limit(64),
            )
            .load_async::<SwitchPort>(
                &*self.pool_connection_authorized(opctx).await?,
            )
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }
}

#[derive(Debug)]
enum SwitchPortSettingsCreateError {
    AddressLotNotFound,
    BgpConfigNotFound,
    ReserveBlock(ReserveBlockError),
    DuplicatePeer { kind: &'static str, duplication: String },
    InternalError(String),
}

impl From<SwitchPortSettingsCreateError> for Error {
    fn from(err: SwitchPortSettingsCreateError) -> Self {
        match err {
            SwitchPortSettingsCreateError::AddressLotNotFound => {
                Error::invalid_request("AddressLot not found")
            }
            SwitchPortSettingsCreateError::BgpConfigNotFound => {
                Error::invalid_request("BGP config not found")
            }
            SwitchPortSettingsCreateError::ReserveBlock(
                ReserveBlockError::AddressUnavailable,
            ) => Error::invalid_request("address unavailable"),
            SwitchPortSettingsCreateError::ReserveBlock(
                ReserveBlockError::AddressNotInLot,
            ) => Error::invalid_request("address not in lot"),
            SwitchPortSettingsCreateError::DuplicatePeer {
                kind,
                duplication,
            } => Error::invalid_request(format!(
                "duplicate {kind} peer using {duplication}"
            )),
            SwitchPortSettingsCreateError::InternalError(cause) => {
                Error::internal_error(cause)
            }
        }
    }
}

#[derive(Debug)]
enum SwitchPortSettingsGetError {
    NotFound(NameOrId),
    InternalError(String),
}

// Helper trait that lets functions accept either
// `OptionalError<SwitchPortSettingsCreateError>` or
// `OptionalError<SwitchPortSettingsGetError>` if the only error variant they
// need to produce is `*::InternalError(reason)`.
trait SwitchPortSettingsInternalError: std::fmt::Debug {
    fn internal_error(reason: String) -> Self;
}

impl SwitchPortSettingsInternalError for SwitchPortSettingsCreateError {
    fn internal_error(reason: String) -> Self {
        Self::InternalError(reason)
    }
}

impl SwitchPortSettingsInternalError for SwitchPortSettingsGetError {
    fn internal_error(reason: String) -> Self {
        Self::InternalError(reason)
    }
}

/// Load `rack_id`'s switch ports on an existing connection.
async fn load_rack_switch_ports(
    conn: &Connection<DTraceConnection<PgConnection>>,
    rack_id: RackUuid,
) -> Result<Vec<SwitchPort>, diesel::result::Error> {
    // This is equivalent to `paginated` with a max limit, but is written in
    // this style because `paginated` seems to trigger super-linear behavior in
    // the Rust type checker in this context.
    //
    // If you're poking at this in the future, note that boxing the future
    // returned by load_rack_switch_ports seems to mitigate some of the blowup,
    // though not as much as just inlining the pagination logic.
    use nexus_db_schema::schema::switch_port::dsl;
    dsl::switch_port
        .filter(dsl::rack_id.eq(to_db_typed_uuid(rack_id)))
        .order(dsl::id.asc())
        .limit(i64::from(u32::MAX))
        .select(SwitchPort::as_select())
        .load_async(conn)
        .await
}

/// Load every non-deleted BFD session on an existing connection.
async fn load_all_bfd_sessions(
    conn: &Connection<DTraceConnection<PgConnection>>,
) -> Result<Vec<BfdSession>, diesel::result::Error> {
    // See the comment in load_rack_switch_ports above.
    use nexus_db_schema::schema::bfd_session::dsl;
    dsl::bfd_session
        .filter(dsl::time_deleted.is_null())
        .order(dsl::id.asc())
        .limit(i64::from(u32::MAX))
        .select(BfdSession::as_select())
        .load_async(conn)
        .await
}

/// Load every announcement belonging to an announce set on an existing connection.
async fn load_announce_set(
    conn: &Connection<DTraceConnection<PgConnection>>,
    set_id: BgpAnnounceSetUuid,
) -> Result<Vec<BgpAnnouncement>, diesel::result::Error> {
    use nexus_db_schema::schema::bgp_announcement::dsl;
    dsl::bgp_announcement
        .filter(dsl::announce_set_id.eq(to_db_typed_uuid(set_id)))
        .select(BgpAnnouncement::as_select())
        .load_async::<BgpAnnouncement>(conn)
        .await
}

/// Read a switch port settings object and all of its child rows on an
/// existing connection.
///
/// This is the body of [`DataStore::switch_port_settings_get`], factored out
/// so it can run either in that method's own retry transaction or inside a
/// larger transaction that needs a coherent snapshot of several settings
/// objects at once.
async fn switch_port_settings_get_on_conn(
    conn: &Connection<DTraceConnection<PgConnection>>,
    err: OptionalError<SwitchPortSettingsGetError>,
    name_or_id: &NameOrId,
) -> Result<SwitchPortSettingsCombinedResult, diesel::result::Error> {
    use nexus_db_schema::schema::switch_port_settings::{
        self, dsl as port_settings_dsl,
    };
    use nexus_db_schema::schema::{
        switch_port_settings_bgp_peer_config_allow_export::dsl as allow_export_dsl,
        switch_port_settings_bgp_peer_config_allow_import::dsl as allow_import_dsl,
        switch_port_settings_bgp_peer_config_communities::dsl as bgp_communities_dsl,
    };

    // get the top level port settings object
    let id: SwitchPortSettingsUuid = match name_or_id {
        NameOrId::Id(id) => switch_port_settings::table
            .filter(switch_port_settings::time_deleted.is_null())
            .filter(switch_port_settings::id.eq(*id))
            .select(switch_port_settings::id)
            .limit(1)
            .first_async::<DbTypedUuid<SwitchPortSettingsKind>>(conn)
            .await
            .map_err(|diesel_error| {
                err.bail_retryable_or_else(diesel_error, |_| {
                    SwitchPortSettingsGetError::NotFound(name_or_id.clone())
                })
            })?,
        NameOrId::Name(name) => {
            let name_str = name.to_string();
            port_settings_dsl::switch_port_settings
                .filter(switch_port_settings::time_deleted.is_null())
                .filter(switch_port_settings::name.eq(name_str))
                .select(switch_port_settings::id)
                .limit(1)
                .first_async::<DbTypedUuid<SwitchPortSettingsKind>>(conn)
                .await
                .map_err(|diesel_error| {
                    err.bail_retryable_or_else(diesel_error, |_| {
                        SwitchPortSettingsGetError::NotFound(name_or_id.clone())
                    })
                })?
        }
    }
    .into();

    let settings: SwitchPortSettings = port_settings_dsl::switch_port_settings
        .filter(switch_port_settings::time_deleted.is_null())
        .filter(switch_port_settings::id.eq(to_db_typed_uuid(id)))
        .select(SwitchPortSettings::as_select())
        .limit(1)
        .first_async::<SwitchPortSettings>(conn)
        .await?;

    // get the port config
    use nexus_db_schema::schema::switch_port_settings_port_config::{
        self as port_config, dsl as port_config_dsl,
    };
    let port: SwitchPortConfig =
        port_config_dsl::switch_port_settings_port_config
            .filter(port_config::port_settings_id.eq(to_db_typed_uuid(id)))
            .select(SwitchPortConfig::as_select())
            .limit(1)
            .first_async::<SwitchPortConfig>(conn)
            .await?;

    // initialize result
    let mut result = SwitchPortSettingsCombinedResult::new(settings, port);

    // get the link configs
    use nexus_db_schema::schema::switch_port_settings_link_config::{
        self as link_config, dsl as link_config_dsl,
    };

    let link_configs = link_config_dsl::switch_port_settings_link_config
        .filter(link_config::port_settings_id.eq(to_db_typed_uuid(id)))
        .select(SwitchPortLinkConfig::as_select())
        .load_async::<SwitchPortLinkConfig>(conn)
        .await?;

    let lldp_link_ids: Vec<Uuid> = link_configs
        .iter()
        .filter_map(|link| link.lldp_link_config_id)
        .collect();

    use nexus_db_schema::schema::lldp_link_config;
    result.link_lldp = lldp_link_config::dsl::lldp_link_config
        .filter(lldp_link_config::id.eq_any(lldp_link_ids))
        .select(LldpLinkConfig::as_select())
        .load_async::<LldpLinkConfig>(conn)
        .await?;

    let tx_eq_ids_and_nulls: Vec<Option<Uuid>> =
        link_configs.iter().map(|link| link.tx_eq_config_id).collect();

    let tx_eq_ids: Vec<Uuid> =
        tx_eq_ids_and_nulls.iter().cloned().flatten().collect();

    use nexus_db_schema::schema::tx_eq_config;
    let configs = tx_eq_config::dsl::tx_eq_config
        .filter(tx_eq_config::id.eq_any(tx_eq_ids))
        .select(TxEqConfig::as_select())
        .load_async::<TxEqConfig>(conn)
        .await?;
    result.tx_eq = tx_eq_ids_and_nulls
        .iter()
        .filter_map(|x| {
            if let Some(id) = x {
                configs.iter().find(|c| c.id == *id).cloned()
            } else {
                None
            }
        })
        .collect();

    result.links = link_configs
        .into_iter()
        .map(|config| {
            let lldp_link_config = match config.lldp_link_config_id {
                Some(id) => result.link_lldp.iter().find(|c| c.id == id),
                None => None,
            }
            .cloned();

            let tx_eq_config = match config.tx_eq_config_id {
                Some(id) => configs.iter().find(|c| c.id == id),
                None => None,
            }
            .cloned();

            LinkConfigCombinedResult {
                port_settings_id: config.port_settings_id.into(),
                link_name: config.link_name,
                mtu: config.mtu,
                fec: config.fec,
                speed: config.speed,
                autoneg: config.autoneg,
                lldp_link_config,
                tx_eq_config,
            }
        })
        .collect();

    // get the interface configs
    use nexus_db_schema::schema::switch_port_settings_interface_config::{
        self as interface_config, dsl as interface_config_dsl,
    };

    result.interfaces =
        interface_config_dsl::switch_port_settings_interface_config
            .filter(interface_config::port_settings_id.eq(to_db_typed_uuid(id)))
            .select(SwitchInterfaceConfig::as_select())
            .load_async::<SwitchInterfaceConfig>(conn)
            .await?;

    use nexus_db_schema::schema::switch_vlan_interface_config as vlan_config;
    use nexus_db_schema::schema::switch_vlan_interface_config::dsl as vlan_dsl;
    let interface_ids: Vec<Uuid> =
        result.interfaces.iter().map(|interface| interface.id).collect();

    result.vlan_interfaces = vlan_dsl::switch_vlan_interface_config
        .filter(vlan_config::interface_config_id.eq_any(interface_ids))
        .select(SwitchVlanInterfaceConfig::as_select())
        .load_async::<SwitchVlanInterfaceConfig>(conn)
        .await?;

    // get the route configs
    use nexus_db_schema::schema::switch_port_settings_route_config::{
        self as route_config, dsl as route_config_dsl,
    };

    result.routes = route_config_dsl::switch_port_settings_route_config
        .filter(route_config::port_settings_id.eq(to_db_typed_uuid(id)))
        .select(SwitchPortRouteConfig::as_select())
        .load_async::<SwitchPortRouteConfig>(conn)
        .await?;

    // get the bgp peer configs
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config::{
        self as bgp_peer, dsl as bgp_peer_dsl,
    };

    let peers: Vec<SwitchPortBgpPeerConfig> =
        bgp_peer_dsl::switch_port_settings_bgp_peer_config
            .filter(bgp_peer::port_settings_id.eq(to_db_typed_uuid(id)))
            .select(SwitchPortBgpPeerConfig::as_select())
            .load_async::<SwitchPortBgpPeerConfig>(conn)
            .await?;

    for p in peers.iter() {
        let peer_type = p.peer_type().map_err(|e| {
            err.bail(SwitchPortSettingsGetError::InternalError(
                InlineErrorChain::new(&e).to_string(),
            ))
        })?;

        let allowed_import: ImportExportPolicy = if p.allow_import_list_active {
            let db_list: Vec<SwitchPortBgpPeerConfigAllowImport> =
                allow_import_dsl::switch_port_settings_bgp_peer_config_allow_import
                    .filter(allow_import_dsl::port_settings_id.eq(to_db_typed_uuid(id)))
                    .filter(allow_import_dsl::interface_name.eq(p.interface_name.clone()))
                    .filter(
                        // Use `is_not_distinct_from` instead of
                        // `eq` to compare NULL/None.
                        allow_import_dsl::addr.is_not_distinct_from(
                            peer_type.ip_db_repr(),
                        ),
                    )
                    .select(SwitchPortBgpPeerConfigAllowImport::as_select())
                    .load_async::<SwitchPortBgpPeerConfigAllowImport>(conn)
                    .await?;

            ImportExportPolicy::Allow(
                db_list.into_iter().map(|x| x.prefix.into()).collect(),
            )
        } else {
            ImportExportPolicy::NoFiltering
        };

        let allowed_export: ImportExportPolicy = if p.allow_export_list_active {
            let db_list: Vec<SwitchPortBgpPeerConfigAllowExport> =
                allow_export_dsl::switch_port_settings_bgp_peer_config_allow_export
                    .filter(allow_export_dsl::port_settings_id.eq(to_db_typed_uuid(id)))
                    .filter(allow_export_dsl::interface_name.eq(p.interface_name.clone()))
                    .filter(
                        // Use `is_not_distinct_from` instead of
                        // `eq` to compare NULL/None.
                        allow_export_dsl::addr.is_not_distinct_from(
                            peer_type.ip_db_repr(),
                        ),
                    )
                    .select(SwitchPortBgpPeerConfigAllowExport::as_select())
                    .load_async::<SwitchPortBgpPeerConfigAllowExport>(conn)
                    .await?;

            ImportExportPolicy::Allow(
                db_list.into_iter().map(|x| x.prefix.into()).collect(),
            )
        } else {
            ImportExportPolicy::NoFiltering
        };

        let communities: Vec<SwitchPortBgpPeerConfigCommunity> =
            bgp_communities_dsl::switch_port_settings_bgp_peer_config_communities
                .filter(bgp_communities_dsl::port_settings_id.eq(to_db_typed_uuid(id)))
                .filter(bgp_communities_dsl::interface_name.eq(p.interface_name.clone()))
                .filter(bgp_communities_dsl::addr
                    // Use `is_not_distinct_from` instead of `eq`
                    // to compare NULL/None.
                    .is_not_distinct_from(peer_type.ip_db_repr()),
                )
                .select(SwitchPortBgpPeerConfigCommunity::as_select())
                .load_async::<SwitchPortBgpPeerConfigCommunity>(conn)
                .await?;

        let peer = BgpPeerFromDbBuilder {
            peer_config: p,
            communities: communities
                .into_iter()
                .map(|c| c.community.0)
                .collect(),
            allowed_import,
            allowed_export,
        }
        .build()
        .map_err(|e| err.bail(e))?;
        result.bgp_peers.push(peer);
    }

    // get the address configs
    use nexus_db_schema::schema::switch_port_settings_address_config::{
        self as address_config, dsl as address_config_dsl,
    };

    let addresses = address_config_dsl::switch_port_settings_address_config
        .filter(address_config::port_settings_id.eq(to_db_typed_uuid(id)))
        .select(SwitchPortAddressConfig::as_select())
        .load_async::<SwitchPortAddressConfig>(conn)
        .await?;

    result.addresses = switch_port_address_view(conn, addresses).await?;

    Ok(result)
}

async fn do_switch_port_settings_create(
    conn: &Connection<DTraceConnection<PgConnection>>,
    id: Option<SwitchPortSettingsUuid>,
    params: &networking::SwitchPortSettingsCreate,
    allow_ddm_traffic: bool,
    err: OptionalError<SwitchPortSettingsCreateError>,
) -> Result<SwitchPortSettingsCombinedResult, diesel::result::Error> {
    use nexus_db_schema::schema::{
        lldp_link_config::dsl as lldp_link_config_dsl,
        switch_port_settings::dsl as port_settings_dsl,
        switch_port_settings_address_config::dsl as address_config_dsl,
        switch_port_settings_bgp_peer_config::dsl as bgp_peer_dsl,
        switch_port_settings_bgp_peer_config_allow_export::dsl as allow_export_dsl,
        switch_port_settings_bgp_peer_config_allow_import::dsl as allow_import_dsl,
        switch_port_settings_bgp_peer_config_communities::dsl as bgp_communities_dsl,
        switch_port_settings_interface_config::dsl as interface_config_dsl,
        switch_port_settings_link_config::dsl as link_config_dsl,
        switch_port_settings_port_config::dsl as port_config_dsl,
        switch_port_settings_route_config::dsl as route_config_dsl,
        switch_vlan_interface_config::dsl as vlan_config_dsl,
        tx_eq_config::dsl as tx_eq_config_dsl,
    };

    // create the top level port settings object
    let port_settings = match id {
        Some(id) => SwitchPortSettings::with_id(id, &params.identity),
        None => SwitchPortSettings::new(&params.identity),
    };
    let db_port_settings: SwitchPortSettings =
        diesel::insert_into(port_settings_dsl::switch_port_settings)
            .values(port_settings)
            .returning(SwitchPortSettings::as_returning())
            .get_result_async(conn)
            .await?;

    let psid = db_port_settings.id();

    // add the port config
    let port_config = SwitchPortConfig::new(
        psid,
        params.port_config.geometry.into(),
        allow_ddm_traffic,
    );

    let db_port_config: SwitchPortConfig =
        diesel::insert_into(port_config_dsl::switch_port_settings_port_config)
            .values(port_config)
            .returning(SwitchPortConfig::as_returning())
            .get_result_async(conn)
            .await?;

    let mut result = SwitchPortSettingsCombinedResult {
        settings: db_port_settings,
        groups: Vec::new(),
        port: db_port_config,
        links: Vec::new(),
        link_lldp: Vec::new(),
        tx_eq: Vec::new(),
        interfaces: Vec::new(),
        vlan_interfaces: Vec::new(),
        routes: Vec::new(),
        bgp_peers: Vec::new(),
        addresses: Vec::new(),
    };

    //TODO validate link configs consistent with port geometry.
    // - https://github.com/oxidecomputer/omicron/issues/2816

    let mut lldp_config = Vec::with_capacity(params.links.len());
    let mut link_config = Vec::with_capacity(params.links.len());
    let mut tx_eq_config = Vec::with_capacity(params.links.len());

    for c in &params.links {
        let lldp_link_config = LldpLinkConfig::new(
            c.lldp.enabled,
            c.lldp.link_name.clone(),
            c.lldp.link_description.clone(),
            c.lldp.chassis_id.clone(),
            c.lldp.system_name.clone(),
            c.lldp.system_description.clone(),
            c.lldp.management_ip.map(|a| a.into()),
        );
        let lldp_config_id = lldp_link_config.id;
        lldp_config.push(lldp_link_config);

        let tx_eq_config_id = match &c.tx_eq {
            Some(t) => {
                let config =
                    TxEqConfig::new(t.pre1, t.pre2, t.main, t.post2, t.post1);
                let tx_eq_config_id = config.id;
                tx_eq_config.push(config);
                Some(tx_eq_config_id)
            }
            _ => None,
        };

        link_config.push(SwitchPortLinkConfig::new(
            psid,
            lldp_config_id,
            c.link_name.clone().into(),
            c.mtu,
            c.fec.map(|fec| fec.into()),
            c.speed.into(),
            c.autoneg,
            tx_eq_config_id,
        ));
    }
    result.link_lldp =
        diesel::insert_into(lldp_link_config_dsl::lldp_link_config)
            .values(lldp_config.clone())
            .returning(LldpLinkConfig::as_returning())
            .get_results_async(conn)
            .await?;

    let _ = diesel::insert_into(tx_eq_config_dsl::tx_eq_config)
        .values(tx_eq_config.clone())
        .returning(TxEqConfig::as_returning())
        .get_results_async(conn)
        .await?;
    result.tx_eq = tx_eq_config;

    let link_configs =
        diesel::insert_into(link_config_dsl::switch_port_settings_link_config)
            .values(link_config)
            .returning(SwitchPortLinkConfig::as_returning())
            .get_results_async(conn)
            .await?;

    result.links = link_configs
        .into_iter()
        .map(|config| {
            let lldp_link_config = match config.lldp_link_config_id {
                Some(id) => result.link_lldp.iter().find(|c| c.id == id),
                None => None,
            }
            .cloned();

            let tx_eq_config = match config.tx_eq_config_id {
                Some(id) => result.tx_eq.iter().find(|c| c.id == id),
                None => None,
            }
            .cloned();

            LinkConfigCombinedResult {
                port_settings_id: config.port_settings_id.into(),
                link_name: config.link_name,
                mtu: config.mtu,
                fec: config.fec,
                speed: config.speed,
                autoneg: config.autoneg,
                lldp_link_config,
                tx_eq_config,
            }
        })
        .collect();

    let mut interface_config = Vec::with_capacity(params.interfaces.len());
    let mut vlan_interface_config = Vec::new();
    for i in &params.interfaces {
        let ifx_config = SwitchInterfaceConfig::new(
            psid,
            i.link_name.clone().into(),
            i.v6_enabled,
            i.kind.into(),
        );
        interface_config.push(ifx_config.clone());
        if let networking::SwitchInterfaceKind::Vlan(vlan_if) = i.kind {
            vlan_interface_config.push(SwitchVlanInterfaceConfig::new(
                ifx_config.id,
                vlan_if.vid,
            ));
        }
    }
    result.interfaces = diesel::insert_into(
        interface_config_dsl::switch_port_settings_interface_config,
    )
    .values(interface_config)
    .returning(SwitchInterfaceConfig::as_returning())
    .get_results_async(conn)
    .await?;
    result.vlan_interfaces =
        diesel::insert_into(vlan_config_dsl::switch_vlan_interface_config)
            .values(vlan_interface_config)
            .returning(SwitchVlanInterfaceConfig::as_returning())
            .get_results_async(conn)
            .await?;

    let mut route_config = Vec::with_capacity(params.routes.len());

    for r in &params.routes {
        for route in &r.routes {
            route_config.push(SwitchPortRouteConfig::new(
                psid,
                r.link_name.clone().into(),
                route.dst.into(),
                route.gw.into(),
                route.vid.map(Into::into),
                route.rib_priority.map(Into::into),
            ));
        }
    }
    result.routes = diesel::insert_into(
        route_config_dsl::switch_port_settings_route_config,
    )
    .values(route_config)
    .returning(SwitchPortRouteConfig::as_returning())
    .get_results_async(conn)
    .await?;

    // Map to look up peer properties after insertion.
    let mut peer_properties = BgpPeerProperties::default();

    let mut bgp_peer_config = Vec::new();
    for peer_config in &params.bgp_peers {
        for p in &peer_config.peers {
            // Track peers for policy lookup.
            if let Err(e) = peer_properties.insert(&peer_config.link_name, p) {
                return Err(err.bail(e));
            };
            use nexus_db_schema::schema::bgp_config;
            let bgp_config_id = match &p.bgp_config {
                NameOrId::Id(id) => bgp_config::table
                    .filter(bgp_config::time_deleted.is_null())
                    .filter(bgp_config::id.eq(*id))
                    .select(bgp_config::id)
                    .limit(1)
                    .first_async::<Uuid>(conn)
                    .await
                    .map_err(|diesel_error| {
                        err.bail_retryable_or(
                            diesel_error,
                            SwitchPortSettingsCreateError::BgpConfigNotFound,
                        )
                    })?,
                NameOrId::Name(name) => {
                    let name = name.to_string();
                    bgp_config::table
                        .filter(bgp_config::time_deleted.is_null())
                        .filter(bgp_config::name.eq(name))
                        .select(bgp_config::id)
                        .limit(1)
                        .first_async::<Uuid>(conn)
                        .await
                        .map_err(|diesel_error| {
                            err.bail_retryable_or(
                                diesel_error,
                                SwitchPortSettingsCreateError::BgpConfigNotFound
                            )
                        })?
                }
            };

            if let ImportExportPolicy::Allow(list) = &p.allowed_import {
                let to_insert: Vec<SwitchPortBgpPeerConfigAllowImport> = list
                    .iter()
                    .map(|&x| {
                        SwitchPortBgpPeerConfigAllowImport::new(
                            psid,
                            peer_config.link_name.clone().into(),
                            p.addr,
                            x,
                        )
                    })
                    .collect();

                diesel::insert_into(allow_import_dsl::switch_port_settings_bgp_peer_config_allow_import)
                    .values(to_insert)
                    .execute_async(conn)
                    .await?;
            }

            if let ImportExportPolicy::Allow(list) = &p.allowed_export {
                let to_insert: Vec<SwitchPortBgpPeerConfigAllowExport> = list
                    .iter()
                    .map(|&x| {
                        SwitchPortBgpPeerConfigAllowExport::new(
                            psid,
                            peer_config.link_name.clone().into(),
                            p.addr,
                            x,
                        )
                    })
                    .collect();

                diesel::insert_into(allow_export_dsl::switch_port_settings_bgp_peer_config_allow_export)
                    .values(to_insert)
                    .execute_async(conn)
                    .await?;
            }

            if !p.communities.is_empty() {
                let to_insert: Vec<SwitchPortBgpPeerConfigCommunity> = p
                    .communities
                    .iter()
                    .map(|&x| {
                        SwitchPortBgpPeerConfigCommunity::new(
                            psid,
                            peer_config.link_name.clone().into(),
                            p.addr,
                            x,
                        )
                    })
                    .collect();

                diesel::insert_into(bgp_communities_dsl::switch_port_settings_bgp_peer_config_communities)
                    .values(to_insert)
                    .execute_async(conn)
                    .await?;
            }

            bgp_peer_config.push(SwitchPortBgpPeerConfig::new(
                psid,
                BgpConfigUuid::from_untyped_uuid(bgp_config_id),
                peer_config.link_name.clone().into(),
                p,
            ));
        }
    }

    let db_bgp_peers: Vec<SwitchPortBgpPeerConfig> =
        diesel::insert_into(bgp_peer_dsl::switch_port_settings_bgp_peer_config)
            .values(bgp_peer_config)
            .returning(SwitchPortBgpPeerConfig::as_returning())
            .get_results_async(conn)
            .await?;

    for p in db_bgp_peers.into_iter() {
        // Lookup policies and communities for peers.
        let Some(peer) = peer_properties.get(&p) else {
            return Err(err.bail(
                SwitchPortSettingsCreateError::InternalError(format!(
                    "unexpectedly missing peer {:?} on interface {} \
                     (port settings {})",
                    p.raw_ip_in_db_repr(),
                    p.interface_name,
                    p.port_settings_id,
                )),
            ));
        };
        let peer = BgpPeerFromDbBuilder {
            peer_config: &p,
            communities: peer.communities.clone(),
            allowed_import: peer.allowed_import.clone(),
            allowed_export: peer.allowed_export.clone(),
        }
        .build()
        .map_err(|e| err.bail(e))?;
        result.bgp_peers.push(peer);
    }

    let mut address_config = Vec::new();
    use nexus_db_schema::schema::address_lot;
    for a in &params.addresses {
        for address in &a.addresses {
            let address_lot_id = match &address.address_lot {
                NameOrId::Id(id) => address_lot::table
                    .filter(address_lot::time_deleted.is_null())
                    .filter(address_lot::id.eq(*id))
                    .select(address_lot::id)
                    .limit(1)
                    .first_async::<Uuid>(conn)
                    .await
                    .map_err(|diesel_error| {
                        err.bail_retryable_or(
                            diesel_error,
                            SwitchPortSettingsCreateError::AddressLotNotFound,
                        )
                    })?,
                NameOrId::Name(name) => {
                    let name = name.to_string();
                    address_lot::table
                        .filter(address_lot::time_deleted.is_null())
                        .filter(address_lot::name.eq(name))
                        .select(address_lot::id)
                        .limit(1)
                        .first_async::<Uuid>(conn)
                        .await
                        .map_err(|diesel_error| {
                            err.bail_retryable_or(
                                diesel_error,
                                SwitchPortSettingsCreateError::AddressLotNotFound
                            )
                        })?
                }
            };
            // TODO: Reduce DB round trips needed for reserving ip blocks
            // https://github.com/oxidecomputer/omicron/issues/3060
            let (block, rsvd_block) =
                crate::db::datastore::address_lot::try_reserve_block(
                    address_lot_id,
                    address.address.addr().into(),
                    // TODO: Should we allow anycast addresses for switch_ports?
                    // anycast
                    false,
                    &conn,
                )
                .await
                .map_err(|e| match e {
                    ReserveBlockTxnError::CustomError(e) => {
                        err.bail(SwitchPortSettingsCreateError::ReserveBlock(e))
                    }
                    ReserveBlockTxnError::Database(e) => e,
                })?;

            address_config.push(SwitchPortAddressConfig::new(
                psid,
                block.id,
                rsvd_block.id,
                address.address.into(),
                a.link_name.clone().into(),
                address.vlan_id,
            ));
        }
    }
    let addresses = diesel::insert_into(
        address_config_dsl::switch_port_settings_address_config,
    )
    .values(address_config)
    .returning(SwitchPortAddressConfig::as_returning())
    .get_results_async(conn)
    .await?;

    result.addresses = switch_port_address_view(conn, addresses).await?;

    Ok(result)
}

/// Helper struct for mapping just-inserted `SwitchPortBgpPeerConfig` rows back
/// to their communities and import/export policies.
///
/// In `do_switch_port_settings_create()`, we insert into
/// `switch_port_settings_bgp_peer_config`, take the returned inserted rows, and
/// use them to construct a `BgpPeerFromDb`. This requires also reassembling
/// each peer's communities and import/export policies; this structure keeps
/// track of the mapping.
///
/// Internally, it uses separate maps for numbered peers (identified by the peer
/// address) and unnumbered peers (identified by the link name).
#[derive(Debug, Default)]
struct BgpPeerProperties<'a> {
    numbered_peers: BTreeMap<IpAddr, &'a networking::BgpPeer>,
    unnumbered_peers: BTreeMap<&'a external::Name, &'a networking::BgpPeer>,
}

impl<'a> BgpPeerProperties<'a> {
    fn insert(
        &mut self,
        link_name: &'a external::Name,
        peer: &'a networking::BgpPeer,
    ) -> Result<(), SwitchPortSettingsCreateError> {
        let prev = match peer.addr {
            RouterPeerType::Unnumbered(_) => {
                self.unnumbered_peers.insert(link_name, peer)
            }
            RouterPeerType::Numbered(numbered_router) => self
                .numbered_peers
                .insert(numbered_router.target_addr().into(), peer),
        };

        // We should never have duplicates: that either means we have multiple
        // numbered peers with the same address or multiple unnumbered peers on
        // the same link, either of which is a configuration error.
        if prev.is_none() {
            Ok(())
        } else {
            let (kind, duplication) = match peer.addr {
                RouterPeerType::Unnumbered(_) => {
                    ("unnumbered", format!("link {link_name}"))
                }
                RouterPeerType::Numbered(numbered_router) => {
                    let ip = numbered_router.target_addr();
                    ("numbered", format!("address {ip}"))
                }
            };
            Err(SwitchPortSettingsCreateError::DuplicatePeer {
                kind,
                duplication,
            })
        }
    }

    fn get(
        &self,
        inserted_peer: &SwitchPortBgpPeerConfig,
    ) -> Option<&'a networking::BgpPeer> {
        let maybe_peer = match inserted_peer.raw_ip_in_db_repr() {
            Some(ip) => self.numbered_peers.get(&ip.ip()),
            None => self.unnumbered_peers.get(&inserted_peer.interface_name.0),
        };
        maybe_peer.copied() // strip off one level of reference
    }
}

async fn switch_port_address_view(
    conn: &Connection<DTraceConnection<PgConnection>>,
    addresses: Vec<SwitchPortAddressConfig>,
) -> Result<Vec<networking::SwitchPortAddressView>, diesel::result::Error> {
    use nexus_db_schema::schema::{address_lot, address_lot_block};

    let mut result = vec![];

    for address in addresses {
        let lot = address_lot::table
            .inner_join(
                address_lot_block::table
                    .on(address_lot_block::address_lot_id.eq(address_lot::id)),
            )
            .filter(address_lot_block::id.eq(address.address_lot_block_id))
            .select(AddressLot::as_select())
            .limit(1)
            .first_async::<AddressLot>(conn)
            .await?;

        result.push(networking::SwitchPortAddressView {
            port_settings_id: address.port_settings_id.into_untyped_uuid(),
            address_lot_id: lot.id(),
            address_lot_name: lot.name().clone(),
            address_lot_block_id: address.address_lot_block_id,
            address: address.address.into(),
            vlan_id: address.vlan_id.map(Into::into),
            interface_name: address.interface_name.into(),
        })
    }

    Ok(result)
}

#[derive(Debug)]
enum SwitchPortSettingsDeleteError {
    SwitchPortSettingsNotFound,
}

enum PortAssignmentHandling {
    Clear,
    Preserve,
}

async fn do_switch_port_settings_delete(
    conn: &Connection<DTraceConnection<PgConnection>>,
    selector: &NameOrId,
    err: OptionalError<SwitchPortSettingsDeleteError>,
    port_assignment: PortAssignmentHandling,
) -> Result<(), diesel::result::Error> {
    use nexus_db_schema::schema::switch_port_settings;
    use nexus_db_schema::schema::switch_port_settings::dsl as port_settings_dsl;
    let id: SwitchPortSettingsUuid = match selector {
        NameOrId::Id(id) => switch_port_settings::table
            .filter(switch_port_settings::time_deleted.is_null())
            .filter(switch_port_settings::id.eq(*id))
            .select(switch_port_settings::id)
            .limit(1)
            .first_async::<DbTypedUuid<SwitchPortSettingsKind>>(conn)
            .await
            .map_err(|diesel_error| {
                err.bail_retryable_or(
                    diesel_error,
                    SwitchPortSettingsDeleteError::SwitchPortSettingsNotFound,
                )
            })?,
        NameOrId::Name(name) => {
            let name = name.to_string();
            switch_port_settings::table
                .filter(switch_port_settings::time_deleted.is_null())
                .filter(switch_port_settings::name.eq(name))
                .select(switch_port_settings::id)
                .limit(1)
                .first_async::<DbTypedUuid<SwitchPortSettingsKind>>(conn)
                .await
                .map_err(|diesel_error| {
                    err.bail_retryable_or(
                        diesel_error,
                        SwitchPortSettingsDeleteError::SwitchPortSettingsNotFound
                    )
                })?
        }
    }
    .into();

    // delete the top level port settings object
    diesel::delete(port_settings_dsl::switch_port_settings)
        .filter(switch_port_settings::id.eq(to_db_typed_uuid(id)))
        .execute_async(conn)
        .await?;

    // delete the port config object
    use nexus_db_schema::schema::switch_port_settings_port_config::{
        self as sps_port_config, dsl as port_config_dsl,
    };
    diesel::delete(port_config_dsl::switch_port_settings_port_config)
        .filter(sps_port_config::port_settings_id.eq(to_db_typed_uuid(id)))
        .execute_async(conn)
        .await?;

    // delete the link configs
    use nexus_db_schema::schema::switch_port_settings_link_config::{
        self as sps_link_config, dsl as link_config_dsl,
    };
    let links: Vec<SwitchPortLinkConfig> =
        diesel::delete(link_config_dsl::switch_port_settings_link_config)
            .filter(sps_link_config::port_settings_id.eq(to_db_typed_uuid(id)))
            .returning(SwitchPortLinkConfig::as_returning())
            .get_results_async(conn)
            .await?;

    // delete lldp configs
    use nexus_db_schema::schema::lldp_link_config;
    let lldp_link_ids: Vec<Uuid> =
        links.iter().filter_map(|link| link.lldp_link_config_id).collect();
    diesel::delete(lldp_link_config::dsl::lldp_link_config)
        .filter(lldp_link_config::id.eq_any(lldp_link_ids))
        .execute_async(conn)
        .await?;

    // delete tx_eq configs
    use nexus_db_schema::schema::tx_eq_config;
    let tx_eq_ids: Vec<Uuid> =
        links.iter().filter_map(|link| link.tx_eq_config_id).collect();
    diesel::delete(tx_eq_config::dsl::tx_eq_config)
        .filter(tx_eq_config::id.eq_any(tx_eq_ids))
        .execute_async(conn)
        .await?;

    // delete interface configs
    use nexus_db_schema::schema::switch_port_settings_interface_config::{
        self as sps_interface_config, dsl as interface_config_dsl,
    };

    let interfaces: Vec<SwitchInterfaceConfig> = diesel::delete(
        interface_config_dsl::switch_port_settings_interface_config,
    )
    .filter(sps_interface_config::port_settings_id.eq(to_db_typed_uuid(id)))
    .returning(SwitchInterfaceConfig::as_returning())
    .get_results_async(conn)
    .await?;

    // delete any vlan interfaces
    use nexus_db_schema::schema::switch_vlan_interface_config::{
        self, dsl as vlan_config_dsl,
    };
    let interface_ids: Vec<Uuid> =
        interfaces.iter().map(|interface| interface.id).collect();

    diesel::delete(vlan_config_dsl::switch_vlan_interface_config)
        .filter(
            switch_vlan_interface_config::interface_config_id
                .eq_any(interface_ids),
        )
        .execute_async(conn)
        .await?;

    // delete route configs
    use nexus_db_schema::schema::switch_port_settings_route_config;
    use nexus_db_schema::schema::switch_port_settings_route_config::dsl as route_config_dsl;

    diesel::delete(route_config_dsl::switch_port_settings_route_config)
        .filter(
            switch_port_settings_route_config::port_settings_id
                .eq(to_db_typed_uuid(id)),
        )
        .execute_async(conn)
        .await?;

    // delete bgp configurations
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config as bgp_peer;
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config::dsl as bgp_peer_dsl;

    diesel::delete(bgp_peer_dsl::switch_port_settings_bgp_peer_config)
        .filter(bgp_peer::port_settings_id.eq(to_db_typed_uuid(id)))
        .execute_async(conn)
        .await?;

    // delete allowed exports; this is split into two queries (whether or not
    // `addr` is NULL) so we can make use of the two unique indices we have on
    // this table and avoid a full scan
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config_allow_export as allow_export;
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config_allow_export::dsl as allow_export_dsl;
    diesel::delete(
        allow_export_dsl::switch_port_settings_bgp_peer_config_allow_export,
    )
    .filter(allow_export::port_settings_id.eq(to_db_typed_uuid(id)))
    .filter(allow_export::addr.is_null())
    .execute_async(conn)
    .await?;
    diesel::delete(
        allow_export_dsl::switch_port_settings_bgp_peer_config_allow_export,
    )
    .filter(allow_export::port_settings_id.eq(to_db_typed_uuid(id)))
    .filter(allow_export::addr.is_not_null())
    .execute_async(conn)
    .await?;

    // delete allowed imports; as above, split into two queries to use the two
    // unique indices on this table
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config_allow_import as allow_import;
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config_allow_import::dsl as allow_import_dsl;
    diesel::delete(
        allow_import_dsl::switch_port_settings_bgp_peer_config_allow_import,
    )
    .filter(allow_import::port_settings_id.eq(to_db_typed_uuid(id)))
    .filter(allow_import::addr.is_null())
    .execute_async(conn)
    .await?;
    diesel::delete(
        allow_import_dsl::switch_port_settings_bgp_peer_config_allow_import,
    )
    .filter(allow_import::port_settings_id.eq(to_db_typed_uuid(id)))
    .filter(allow_import::addr.is_not_null())
    .execute_async(conn)
    .await?;

    // delete communities; as above, split into two queries to use the two
    // unique indices on this table
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config_communities as bgp_communities;
    use nexus_db_schema::schema::switch_port_settings_bgp_peer_config_communities::dsl as bgp_communities_dsl;
    diesel::delete(
        bgp_communities_dsl::switch_port_settings_bgp_peer_config_communities,
    )
    .filter(bgp_communities::port_settings_id.eq(to_db_typed_uuid(id)))
    .filter(bgp_communities::addr.is_null())
    .execute_async(conn)
    .await?;
    diesel::delete(
        bgp_communities_dsl::switch_port_settings_bgp_peer_config_communities,
    )
    .filter(bgp_communities::port_settings_id.eq(to_db_typed_uuid(id)))
    .filter(bgp_communities::addr.is_not_null())
    .execute_async(conn)
    .await?;

    // delete address configs
    use nexus_db_schema::schema::switch_port_settings_address_config::{
        self as address_config, dsl as address_config_dsl,
    };

    let port_settings_addrs =
        diesel::delete(address_config_dsl::switch_port_settings_address_config)
            .filter(address_config::port_settings_id.eq(to_db_typed_uuid(id)))
            .returning(SwitchPortAddressConfig::as_returning())
            .get_results_async(conn)
            .await?;

    use nexus_db_schema::schema::address_lot_rsvd_block::dsl as rsvd_block_dsl;

    for ps in &port_settings_addrs {
        diesel::delete(rsvd_block_dsl::address_lot_rsvd_block)
            .filter(rsvd_block_dsl::id.eq(ps.rsvd_address_lot_block_id))
            .execute_async(conn)
            .await?;
    }

    if matches!(port_assignment, PortAssignmentHandling::Clear) {
        // Clear port_settings_id on any switch ports that reference these settings
        use nexus_db_schema::schema::switch_port;
        use nexus_db_schema::schema::switch_port::dsl as switch_port_dsl;

        diesel::update(switch_port_dsl::switch_port)
            .filter(switch_port::port_settings_id.eq(to_db_typed_uuid(id)))
            .set(switch_port::port_settings_id.eq(None::<Uuid>))
            .execute_async(conn)
            .await?;
    }

    Ok(())
}

#[cfg(test)]
mod test {
    use crate::db::datastore::DataStore;
    use crate::db::datastore::UpdatePrecondition;
    use crate::db::pub_test_utils::TestDatabase;
    use nexus_db_lookup::LookupPath;
    use nexus_db_model::INFRA_LOT;
    use nexus_db_model::NETWORK_KEY;
    use nexus_types::external_api::networking::{
        AddressLotBlockCreate, AddressLotCreate, AddressLotKind,
        BfdSessionEnable, BgpAnnounceSetCreate, BgpAnnouncementCreate,
        BgpConfigCreate, BgpPeer, BgpPeerConfig, SwitchPortConfigCreate,
        SwitchPortGeometry, SwitchPortSettingsCreate,
        SwitchPortSettingsSelector,
    };
    use nexus_types::identity::Resource;
    use omicron_common::api::external::{
        IdentityMetadataCreateParams, Name, NameOrId,
    };
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::GenericUuid;
    use omicron_uuid_kinds::RackUuid;
    use omicron_uuid_kinds::SwitchPortSettingsUuid;
    use sled_agent_types::early_networking::BfdMode;
    use sled_agent_types::early_networking::ImportExportPolicy;
    use sled_agent_types::early_networking::NumberedRouter;
    use sled_agent_types::early_networking::RouterLifetimeConfig;
    use sled_agent_types::early_networking::SwitchSlot;
    use sled_agent_types::early_networking::UnnumberedRouter;
    use std::net::IpAddr;
    use std::{collections::HashMap, str::FromStr};

    #[tokio::test]
    async fn test_bgp_boundary_switches() {
        let logctx = dev::test_setup_log("test_bgp_boundary_switches");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let rack_id = nexus_test_utils::RACK_UUID;
        let switch0 = SwitchSlot::Switch0;
        let qsfp0: Name = "qsfp0".parse().expect("parse qsfp0");

        let port_result = datastore
            .switch_port_create(&opctx, rack_id, switch0, qsfp0.into())
            .await
            .expect("switch port create");

        let announce_set = BgpAnnounceSetCreate {
            identity: IdentityMetadataCreateParams {
                name: "test-announce-set".parse().unwrap(),
                description: "test bgp announce set".into(),
            },
            announcement: Vec::new(),
        };

        datastore.bgp_create_announce_set(&opctx, &announce_set).await.unwrap();

        let bgp_config = BgpConfigCreate {
            identity: IdentityMetadataCreateParams {
                name: "test-bgp-config".parse().unwrap(),
                description: "test bgp config".into(),
            },
            asn: 47,
            bgp_announce_set_id: NameOrId::Name(
                "test-announce-set".parse().unwrap(),
            ),
            vrf: None,
            checker: None,
            shaper: None,
            max_paths: Default::default(),
        };

        let (.., authz_announce_set) = LookupPath::new(&opctx, datastore)
            .bgp_announce_set_name_owned(
                announce_set.identity.name.clone().into(),
            )
            .lookup_for(nexus_auth::authz::Action::Read)
            .await
            .expect("lookup announce set");

        datastore
            .bgp_config_create(
                &opctx,
                nexus_db_model::BgpConfig::from_config_create(
                    &bgp_config,
                    authz_announce_set.id(),
                ),
            )
            .await
            .unwrap();

        let settings = SwitchPortSettingsCreate {
            identity: IdentityMetadataCreateParams {
                name: "test-settings".parse().unwrap(),
                description: "test settings".into(),
            },
            port_config: SwitchPortConfigCreate {
                geometry: SwitchPortGeometry::Qsfp28x1,
            },
            groups: Vec::new(),
            links: vec![],
            interfaces: vec![],
            routes: vec![],
            bgp_peers: vec![BgpPeerConfig {
                link_name: Name::from_str("phy0")
                    .expect("phy0 should be a valid link name"),
                peers: vec![
                    BgpPeer {
                        bgp_config: bgp_config.identity.name.clone().into(),
                        addr: NumberedRouter::new(
                            "192.168.1.1".parse().unwrap(),
                            None,
                        )
                        .unwrap()
                        .into(),
                        hold_time: 0,
                        idle_hold_time: 0,
                        delay_open: 0,
                        connect_retry: 0,
                        keepalive: 0,
                        remote_asn: None,
                        min_ttl: None,
                        md5_auth_key: None,
                        multi_exit_discriminator: None,
                        communities: vec![1, 2, 3, 4],
                        local_pref: None,
                        enforce_first_as: false,
                        allowed_export: ImportExportPolicy::Allow(vec![
                            "fd00::/64".parse().unwrap(),
                            "192.168.1.0/24".parse().unwrap(),
                        ]),
                        allowed_import: ImportExportPolicy::NoFiltering,
                        vlan_id: None,
                    },
                    BgpPeer {
                        bgp_config: bgp_config.identity.name.clone().into(),
                        addr: UnnumberedRouter {
                            router_lifetime: RouterLifetimeConfig::new(123)
                                .unwrap(),
                        }
                        .into(),
                        hold_time: 0,
                        idle_hold_time: 0,
                        delay_open: 0,
                        connect_retry: 0,
                        keepalive: 0,
                        remote_asn: None,
                        min_ttl: None,
                        md5_auth_key: None,
                        multi_exit_discriminator: None,
                        communities: vec![5, 8, 7, 6],
                        local_pref: None,
                        enforce_first_as: false,
                        allowed_export: ImportExportPolicy::NoFiltering,
                        allowed_import: ImportExportPolicy::Allow(vec![
                            "fd00:1234::/64".parse().unwrap(),
                            "192.168.3.0/24".parse().unwrap(),
                        ]),
                        vlan_id: None,
                    },
                ],
            }],
            addresses: vec![],
        };

        let allow_ddm_traffic = false;
        let settings_result = datastore
            .switch_port_settings_create(
                &opctx,
                &settings,
                None,
                allow_ddm_traffic,
            )
            .await
            .unwrap();

        datastore
            .switch_port_set_settings_id(
                &opctx,
                port_result.id,
                Some(settings_result.settings.id()),
                UpdatePrecondition::DontCare,
            )
            .await
            .unwrap();

        let uplink_ports =
            datastore.switch_ports_with_uplinks(&opctx).await.unwrap();

        assert_eq!(uplink_ports.len(), 1);

        let db_settings_id = uplink_ports[0]
            .port_settings_id()
            .expect("should have a port settings id");

        let db_settings = datastore
            .switch_port_settings_get(
                &opctx,
                &NameOrId::Id(db_settings_id.into_untyped_uuid()),
            )
            .await
            .unwrap();

        assert_eq!(settings.identity.name, *db_settings.settings.identity.name);

        assert_eq!(
            settings.identity.description,
            db_settings.settings.identity.description
        );

        assert_eq!(settings.port_config.geometry, db_settings.port.geometry);

        assert_eq!(
            db_settings.groups.len(),
            0,
            "groups are not currently used and should be empty"
        );

        assert_eq!(settings.links.len(), db_settings.links.len());
        let mut db_links = HashMap::new();

        for link in db_settings.links {
            db_links.insert(link.link_name.clone(), link);
        }

        for link in settings.links {
            let db_link = db_links
                .get(&link.link_name.into())
                .expect("requested link should be present");

            assert_eq!(link.mtu, *db_link.mtu);
            assert_eq!(link.fec, db_link.fec.map(Into::into));
            assert_eq!(link.speed, db_link.speed.into());
            assert_eq!(link.autoneg, db_link.autoneg);

            match &db_link.lldp_link_config {
                Some(config) => {
                    assert_eq!(
                        config.link_description,
                        link.lldp.link_description
                    );

                    assert_eq!(config.chassis_id, link.lldp.chassis_id);

                    assert_eq!(config.system_name, link.lldp.system_name);

                    assert_eq!(
                        config.system_description,
                        link.lldp.system_description
                    );

                    assert_eq!(
                        config.management_ip.map(|n| n.ip()),
                        link.lldp.management_ip
                    );
                }
                None => {
                    unreachable!(
                        "we currently always create a LLDP configuration for a link"
                    );
                }
            }

            match &db_link.tx_eq_config {
                Some(config) => {
                    let requested_config = link.tx_eq.expect("if tx_eq config is present in db it should be present in request");
                    // stuff
                    // pub pre1: Option<i32>,
                    assert_eq!(config.pre1, requested_config.pre1);

                    // pub pre2: Option<i32>,
                    assert_eq!(config.pre2, requested_config.pre2);

                    // pub main: Option<i32>,
                    assert_eq!(config.main, requested_config.main);

                    // pub post2: Option<i32>,
                    assert_eq!(config.post2, requested_config.post2);

                    // pub post1: Option<i32>,
                    assert_eq!(config.post1, requested_config.post1);
                }
                None => {
                    assert!(
                        link.tx_eq.is_none(),
                        "if tx_eq config is absent in db it should be absent in request"
                    )
                }
            }
        }

        assert_eq!(
            db_settings.interfaces.len(),
            0,
            "interfaces are not currently used and should be empty"
        );

        assert_eq!(settings.routes.len(), db_settings.routes.len());
        let mut db_routes = HashMap::new();

        for route in db_settings.routes {
            db_routes.insert(
                (route.interface_name.clone(), route.dst, route.gw.ip()),
                route,
            );
        }

        for config in settings.routes {
            for route in config.routes {
                let db_route = db_routes
                    .get(&(
                        config.link_name.clone().into(),
                        route.dst.into(),
                        route.gw,
                    ))
                    .expect("requested route should be present");

                assert_eq!(
                    db_route.rib_priority.map(|p| *p),
                    route.rib_priority
                );

                assert_eq!(db_route.vid.map(|v| *v), route.vid);
            }
        }

        assert_eq!(settings.addresses.len(), db_settings.addresses.len());
        let mut db_addresses = HashMap::new();

        for address in db_settings.addresses {
            db_addresses.insert(address.interface_name.clone(), address);
        }

        for config in settings.addresses {
            let db_address = db_addresses
                .get(&config.link_name)
                .expect("requested address should be present");

            for address in config.addresses {
                assert_eq!(db_address.address, address.address);

                assert_eq!(db_address.vlan_id, address.vlan_id);

                match address.address_lot {
                    NameOrId::Id(id) => {
                        assert_eq!(db_address.address_lot_id, id);
                    }
                    NameOrId::Name(name) => {
                        assert_eq!(db_address.address_lot_name, name);
                    }
                }
            }
        }

        assert_eq!(
            settings.bgp_peers[0].peers.len(),
            db_settings.bgp_peers.len()
        );

        // Build a map of peer address -> peer so we can pair the db peers up
        // with our settings in the loop below.
        let db_peers = db_settings
            .bgp_peers
            .into_iter()
            .map(|peer| (peer.inner.addr, peer))
            .collect::<HashMap<_, _>>();

        for config in settings.bgp_peers {
            for mut peer in config.peers {
                let mut db_peer = db_peers
                    .get(&peer.addr)
                    .expect("requested peer should be present")
                    .clone();

                match peer.bgp_config {
                    NameOrId::Id(id) => {
                        assert_eq!(
                            db_peer.bgp_config_id.into_untyped_uuid(),
                            id
                        );
                    }
                    NameOrId::Name(name) => {
                        let (.., authz_bgp_config) =
                            LookupPath::new(&opctx, datastore)
                                .bgp_config_name_owned(name.into())
                                .lookup_for(nexus_auth::authz::Action::Read)
                                .await
                                .expect("lookup bgp config");

                        assert_eq!(
                            db_peer.bgp_config_id(),
                            authz_bgp_config.id(),
                        );
                    }
                }

                // We now know `db_peer.bgp_config_id` is correct; set
                // `peer.bgp_config` to an ID (potentially replacing a Name) so
                // we can compare the rest of the struct at once, since
                // `db_peer.inner.bgp_config` is always populated with an ID.
                peer.bgp_config =
                    NameOrId::Id(db_peer.bgp_config_id.into_untyped_uuid());

                // TODO-correctness `ImportExportPolicy::Allow(_)` should
                // probably use `BTreeSet<_>` instead of `Vec<_>`; for now, sort
                // both so our comparison below doesn't fail spuriously due to
                // "same contents, different order".
                //
                // https://github.com/oxidecomputer/omicron/issues/10121
                for policy in [
                    &mut peer.allowed_import,
                    &mut peer.allowed_export,
                    &mut db_peer.inner.allowed_import,
                    &mut db_peer.inner.allowed_export,
                ] {
                    match policy {
                        ImportExportPolicy::NoFiltering => (),
                        ImportExportPolicy::Allow(ip_nets) => {
                            ip_nets.sort_unstable();
                        }
                    }
                }

                // TODO-correctness same issue with ordering `communities` -
                // this should probably be a set instead of a vec too
                // https://github.com/oxidecomputer/omicron/issues/10138
                for communities in
                    [&mut peer.communities, &mut db_peer.inner.communities]
                {
                    communities.sort_unstable();
                }

                assert_eq!(peer, db_peer.inner);
            }
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_switch_config_read_snapshot() {
        let logctx = dev::test_setup_log("test_switch_config_read_snapshot");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let rack_id = nexus_test_utils::RACK_UUID;
        let switch0 = SwitchSlot::Switch0;
        let qsfp0: Name = "qsfp0".parse().expect("parse qsfp0");

        let port_result = datastore
            .switch_port_create(&opctx, rack_id, switch0, qsfp0.into())
            .await
            .expect("switch port create");

        let announce_set = BgpAnnounceSetCreate {
            identity: IdentityMetadataCreateParams {
                name: "test-announce-set".parse().unwrap(),
                description: "test bgp announce set".into(),
            },
            announcement: vec![BgpAnnouncementCreate {
                address_lot_block: NameOrId::Name(
                    "test-block".parse().unwrap(),
                ),
                network: "10.0.0.0/24".parse().unwrap(),
            }],
        };
        datastore.bgp_create_announce_set(&opctx, &announce_set).await.unwrap();

        let bgp_config = BgpConfigCreate {
            identity: IdentityMetadataCreateParams {
                name: "test-bgp-config".parse().unwrap(),
                description: "test bgp config".into(),
            },
            asn: 47,
            bgp_announce_set_id: NameOrId::Name(
                "test-announce-set".parse().unwrap(),
            ),
            vrf: None,
            checker: None,
            shaper: None,
            max_paths: Default::default(),
        };

        let (.., authz_announce_set) = LookupPath::new(&opctx, datastore)
            .bgp_announce_set_name_owned(
                announce_set.identity.name.clone().into(),
            )
            .lookup_for(nexus_auth::authz::Action::Read)
            .await
            .expect("lookup announce set");

        datastore
            .bgp_config_create(
                &opctx,
                nexus_db_model::BgpConfig::from_config_create(
                    &bgp_config,
                    authz_announce_set.id(),
                ),
            )
            .await
            .unwrap();

        // Switch port settings with one BGP peer, applied to the port.
        let settings = SwitchPortSettingsCreate {
            identity: IdentityMetadataCreateParams {
                name: "test-settings".parse().unwrap(),
                description: "test settings".into(),
            },
            port_config: SwitchPortConfigCreate {
                geometry: SwitchPortGeometry::Qsfp28x1,
            },
            groups: Vec::new(),
            links: vec![],
            interfaces: vec![],
            routes: vec![],
            bgp_peers: vec![BgpPeerConfig {
                link_name: Name::from_str("phy0").unwrap(),
                peers: vec![BgpPeer {
                    bgp_config: bgp_config.identity.name.clone().into(),
                    addr: NumberedRouter::new(
                        "192.168.1.1".parse().unwrap(),
                        None,
                    )
                    .unwrap()
                    .into(),
                    hold_time: 0,
                    idle_hold_time: 0,
                    delay_open: 0,
                    connect_retry: 0,
                    keepalive: 0,
                    remote_asn: None,
                    min_ttl: None,
                    md5_auth_key: None,
                    multi_exit_discriminator: None,
                    communities: vec![1, 2, 3, 4],
                    local_pref: None,
                    enforce_first_as: false,
                    allowed_export: ImportExportPolicy::NoFiltering,
                    allowed_import: ImportExportPolicy::NoFiltering,
                    vlan_id: None,
                }],
            }],
            addresses: vec![],
        };
        let allow_ddm_traffic = false;
        let settings_result = datastore
            .switch_port_settings_create(
                &opctx,
                &settings,
                None,
                allow_ddm_traffic,
            )
            .await
            .unwrap();
        datastore
            .switch_port_set_settings_id(
                &opctx,
                port_result.id,
                Some(settings_result.settings.id()),
                UpdatePrecondition::DontCare,
            )
            .await
            .unwrap();

        // The infra address lot the bootstore reads its IP range from.
        let infra_lot = AddressLotCreate {
            identity: IdentityMetadataCreateParams {
                name: INFRA_LOT.parse().unwrap(),
                description: "infra lot".into(),
            },
            kind: AddressLotKind::Infra,
            blocks: vec![AddressLotBlockCreate {
                first_address: "172.20.15.21".parse().unwrap(),
                last_address: "172.20.15.22".parse().unwrap(),
            }],
        };
        datastore.address_lot_create(&opctx, &infra_lot).await.unwrap();

        // A BFD session.
        let bfd = BfdSessionEnable {
            local: None,
            remote: "10.0.0.1".parse().unwrap(),
            detection_threshold: 3,
            required_rx: 1000,
            switch_slot: switch0,
            mode: BfdMode::SingleHop,
        };
        datastore.bfd_session_create(&opctx, &bfd).await.unwrap();

        // A bootstore generation for this rack.
        let generation = 3;
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        DataStore::bootstore_keys_insert_conn(
            &conn,
            rack_id,
            NETWORK_KEY.into(),
            generation,
        )
        .await
        .unwrap();

        // The read returns a coherent view of all of the above.
        let data = datastore.switch_config_read(opctx, rack_id).await.unwrap();

        // The applied port, carrying its settings and BGP peer.
        assert_eq!(data.applied_ports.len(), 1);
        let (port, port_settings) = &data.applied_ports[0];
        assert_eq!(port.id, port_result.id);
        assert_eq!(port.port_name.to_string(), "qsfp0");
        assert_eq!(port_settings.bgp_peers.len(), 1);
        let peer_config_id = port_settings.bgp_peers[0].bgp_config_id();

        // The BGP config that peer references.
        assert_eq!(data.bgp_configs.len(), 1);
        let config = data
            .bgp_configs
            .get(&peer_config_id)
            .expect("the peer's bgp config is in the snapshot");
        assert_eq!(*config.config.asn, 47);
        assert_eq!(config.announcements.len(), 1);
        assert_eq!(config.announcements[0].network.to_string(), "10.0.0.0/24");

        // The infra IP range.
        assert_eq!(data.infra_blocks.len(), 1);
        assert_eq!(
            data.infra_blocks[0].first_address.ip(),
            "172.20.15.21".parse::<IpAddr>().unwrap(),
        );
        assert_eq!(
            data.infra_blocks[0].last_address.ip(),
            "172.20.15.22".parse::<IpAddr>().unwrap(),
        );

        // The BFD session.
        assert_eq!(data.bfd_sessions.len(), 1);
        assert_eq!(
            data.bfd_sessions[0].remote.ip(),
            "10.0.0.1".parse::<IpAddr>().unwrap(),
        );

        // The rack's bootstore generation.
        assert_eq!(data.bootstore_generation, generation);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// `switch_config_read` only returns the switch ports and the bootstore
    /// generation of the rack it's asked for.
    #[tokio::test]
    async fn test_switch_config_read_is_per_rack() {
        let logctx = dev::test_setup_log("test_switch_config_read_is_per_rack");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let settings =
            SwitchPortSettingsCreate::new(IdentityMetadataCreateParams {
                name: "test-settings".parse().unwrap(),
                description: "test settings".into(),
            });
        let settings_id = datastore
            .switch_port_settings_create(opctx, &settings, None, false)
            .await
            .unwrap()
            .settings
            .id();

        // Two racks with the same port name on the same switch slot.
        let racks = [RackUuid::new_v4(), RackUuid::new_v4()];
        let mut ports = Vec::new();
        for rack_id in racks {
            datastore
                .rack_insert(opctx, &nexus_db_model::Rack::new(rack_id))
                .await
                .unwrap();
            let port = datastore
                .switch_port_create(
                    opctx,
                    rack_id,
                    SwitchSlot::Switch0,
                    "qsfp0".parse::<Name>().unwrap().into(),
                )
                .await
                .unwrap();
            datastore
                .switch_port_set_settings_id(
                    opctx,
                    port.id,
                    Some(settings_id),
                    UpdatePrecondition::DontCare,
                )
                .await
                .unwrap();
            ports.push(port.id);
        }

        // The read needs an infra address lot.
        let infra_lot = AddressLotCreate {
            identity: IdentityMetadataCreateParams {
                name: INFRA_LOT.parse().unwrap(),
                description: "infra lot".into(),
            },
            kind: AddressLotKind::Infra,
            blocks: vec![],
        };
        datastore.address_lot_create(opctx, &infra_lot).await.unwrap();

        // A different bootstore generation for each rack.
        let generations = [3, 7];
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        for (rack_id, generation) in racks.into_iter().zip(generations) {
            DataStore::bootstore_keys_insert_conn(
                &conn,
                rack_id,
                NETWORK_KEY.into(),
                generation,
            )
            .await
            .unwrap();
        }

        let data = datastore.switch_config_read(opctx, racks[0]).await.unwrap();
        assert_eq!(data.applied_ports.len(), 1);
        assert_eq!(data.applied_ports[0].0.id, ports[0]);
        assert_eq!(data.bootstore_generation, generations[0]);

        let data = datastore.switch_config_read(opctx, racks[1]).await.unwrap();
        assert_eq!(data.applied_ports.len(), 1);
        assert_eq!(data.applied_ports[0].0.id, ports[1]);
        assert_eq!(data.bootstore_generation, generations[1]);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Regression test: deleting switch port settings while they are still
    /// applied to a port must clear `port_settings_id` on that port without
    /// clearing unrelated settings on other ports
    #[tokio::test]
    async fn test_switch_port_settings_delete_clears_port_settings_id() {
        let logctx = dev::test_setup_log(
            "test_switch_port_settings_delete_clears_port_settings_id",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let rack_id = nexus_test_utils::RACK_UUID;

        let qsfp0 = datastore
            .switch_port_create(
                opctx,
                rack_id,
                SwitchSlot::Switch0,
                "qsfp0".parse::<Name>().unwrap().into(),
            )
            .await
            .unwrap();

        let qsfp0_settings =
            SwitchPortSettingsCreate::new(IdentityMetadataCreateParams {
                name: "test-settings".parse().unwrap(),
                description: "test settings".into(),
            });

        let qsfp0_settings_id = datastore
            .switch_port_settings_create(opctx, &qsfp0_settings, None, false)
            .await
            .unwrap()
            .settings
            .id();

        datastore
            .switch_port_set_settings_id(
                opctx,
                qsfp0.id,
                Some(qsfp0_settings_id),
                UpdatePrecondition::DontCare,
            )
            .await
            .unwrap();

        let qsfp1 = datastore
            .switch_port_create(
                opctx,
                rack_id,
                SwitchSlot::Switch0,
                "qsfp1".parse::<Name>().unwrap().into(),
            )
            .await
            .unwrap();

        let qsfp1_settings =
            SwitchPortSettingsCreate::new(IdentityMetadataCreateParams {
                name: "more-settings".parse().unwrap(),
                description: "more settings".into(),
            });

        let qsfp1_settings_id = datastore
            .switch_port_settings_create(opctx, &qsfp1_settings, None, false)
            .await
            .unwrap()
            .settings
            .id();

        datastore
            .switch_port_set_settings_id(
                opctx,
                qsfp1.id,
                Some(qsfp1_settings_id),
                UpdatePrecondition::DontCare,
            )
            .await
            .unwrap();

        // Verify settings are applied before we delete them.
        let port = datastore.switch_port_get(opctx, qsfp0.id).await.unwrap();
        assert_eq!(
            port.port_settings_id.map(SwitchPortSettingsUuid::from),
            Some(qsfp0_settings_id),
        );

        let port = datastore.switch_port_get(opctx, qsfp1.id).await.unwrap();
        assert_eq!(
            port.port_settings_id.map(SwitchPortSettingsUuid::from),
            Some(qsfp1_settings_id),
        );

        // Delete the settings while they are still applied to the port.
        datastore
            .switch_port_settings_delete(
                opctx,
                &SwitchPortSettingsSelector {
                    port_settings: Some(NameOrId::Id(
                        qsfp0_settings_id.into_untyped_uuid(),
                    )),
                },
            )
            .await
            .unwrap();

        // qsfp0's port_settings_id must now be cleared.
        let port = datastore.switch_port_get(opctx, qsfp0.id).await.unwrap();
        assert_eq!(port.port_settings_id, None);

        // qsfp1's port_settings_id should still be applied
        let port = datastore.switch_port_get(opctx, qsfp1.id).await.unwrap();
        assert_eq!(
            port.port_settings_id.map(SwitchPortSettingsUuid::from),
            Some(qsfp1_settings_id),
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Regression test: updating switch port settings must not clear
    /// `port_settings_id` on a port that has those settings applied.
    #[tokio::test]
    async fn test_switch_port_settings_update_preserves_port_settings_id() {
        let logctx = dev::test_setup_log(
            "test_switch_port_settings_update_preserves_port_settings_id",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let rack_id = nexus_test_utils::RACK_UUID;

        let port = datastore
            .switch_port_create(
                opctx,
                rack_id,
                SwitchSlot::Switch0,
                "qsfp0".parse::<Name>().unwrap().into(),
            )
            .await
            .unwrap();

        let settings =
            SwitchPortSettingsCreate::new(IdentityMetadataCreateParams {
                name: "test-settings".parse().unwrap(),
                description: "test settings".into(),
            });
        let settings_id = datastore
            .switch_port_settings_create(opctx, &settings, None, false)
            .await
            .unwrap()
            .settings
            .id();

        datastore
            .switch_port_set_settings_id(
                opctx,
                port.id,
                Some(settings_id),
                UpdatePrecondition::DontCare,
            )
            .await
            .unwrap();

        // Update the settings (delete + recreate same UUID internally).
        let updated =
            SwitchPortSettingsCreate::new(IdentityMetadataCreateParams {
                name: "test-settings".parse().unwrap(),
                description: "updated description".into(),
            });
        datastore
            .switch_port_settings_update(opctx, &updated, settings_id)
            .await
            .unwrap();

        // The port must still reference the same settings UUID.
        let port = datastore.switch_port_get(opctx, port.id).await.unwrap();
        assert_eq!(
            port.port_settings_id.map(SwitchPortSettingsUuid::from),
            Some(settings_id),
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Regression test for omicron#10151: two unnumbered BGP peers on different
    /// links must each retain their own communities and import/export policies.
    #[tokio::test]
    async fn test_two_unnumbered_bgp_peers_on_different_links() {
        let logctx = dev::test_setup_log(
            "test_two_unnumbered_bgp_peers_on_different_links",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let rack_id = nexus_test_utils::RACK_UUID;

        datastore
            .switch_port_create(
                &opctx,
                rack_id,
                SwitchSlot::Switch0,
                "qsfp0".parse::<Name>().unwrap().into(),
            )
            .await
            .expect("switch port create");

        let announce_set = BgpAnnounceSetCreate {
            identity: IdentityMetadataCreateParams {
                name: "announce-set".parse().unwrap(),
                description: String::new(),
            },
            announcement: Vec::new(),
        };
        datastore.bgp_create_announce_set(&opctx, &announce_set).await.unwrap();

        let bgp_config = BgpConfigCreate {
            identity: IdentityMetadataCreateParams {
                name: "bgp-cfg".parse().unwrap(),
                description: String::new(),
            },
            asn: 65000,
            bgp_announce_set_id: NameOrId::Name(
                "announce-set".parse().unwrap(),
            ),
            vrf: None,
            checker: None,
            shaper: None,
            max_paths: Default::default(),
        };

        let (.., authz_announce_set) = LookupPath::new(&opctx, datastore)
            .bgp_announce_set_name_owned(
                announce_set.identity.name.clone().into(),
            )
            .lookup_for(nexus_auth::authz::Action::Read)
            .await
            .expect("lookup announce set");

        datastore
            .bgp_config_create(
                &opctx,
                nexus_db_model::BgpConfig::from_config_create(
                    &bgp_config,
                    authz_announce_set.id(),
                ),
            )
            .await
            .unwrap();

        // Two unnumbered peers on different links, each with distinct
        // communities and import/export policies.
        let peer_phy0 = BgpPeer {
            bgp_config: NameOrId::Name("bgp-cfg".parse().unwrap()),
            addr: UnnumberedRouter {
                router_lifetime: RouterLifetimeConfig::new(100).unwrap(),
            }
            .into(),
            hold_time: 0,
            idle_hold_time: 0,
            delay_open: 0,
            connect_retry: 0,
            keepalive: 0,
            remote_asn: None,
            min_ttl: None,
            md5_auth_key: None,
            multi_exit_discriminator: None,
            communities: vec![10, 20],
            local_pref: None,
            enforce_first_as: false,
            allowed_export: ImportExportPolicy::Allow(vec![
                "10.0.0.0/8".parse().unwrap(),
            ]),
            allowed_import: ImportExportPolicy::NoFiltering,
            vlan_id: None,
        };

        let peer_phy1 = BgpPeer {
            addr: UnnumberedRouter {
                router_lifetime: RouterLifetimeConfig::new(200).unwrap(),
            }
            .into(),
            communities: vec![30, 40],
            allowed_export: ImportExportPolicy::NoFiltering,
            allowed_import: ImportExportPolicy::Allow(vec![
                "172.16.0.0/12".parse().unwrap(),
            ]),
            ..peer_phy0.clone()
        };

        let settings = SwitchPortSettingsCreate {
            identity: IdentityMetadataCreateParams {
                name: "two-unnumbered".parse().unwrap(),
                description: String::new(),
            },
            port_config: SwitchPortConfigCreate {
                geometry: SwitchPortGeometry::Qsfp28x1,
            },
            groups: Vec::new(),
            links: vec![],
            interfaces: vec![],
            routes: vec![],
            bgp_peers: vec![
                BgpPeerConfig {
                    link_name: "phy0".parse().unwrap(),
                    peers: vec![peer_phy0],
                },
                BgpPeerConfig {
                    link_name: "phy1".parse().unwrap(),
                    peers: vec![peer_phy1],
                },
            ],
            addresses: vec![],
        };

        let allow_ddm_traffic = false;
        let result = datastore
            .switch_port_settings_create(
                &opctx,
                &settings,
                None,
                allow_ddm_traffic,
            )
            .await
            .expect("created settings");

        assert_eq!(result.bgp_peers.len(), 2);

        let db_peers: HashMap<_, _> =
            result.bgp_peers.into_iter().map(|p| (p.inner.addr, p)).collect();

        let input_peers: Vec<_> =
            settings.bgp_peers.iter().flat_map(|c| c.peers.iter()).collect();

        for input in input_peers {
            let db_peer = db_peers
                .get(&input.addr)
                .expect("each input peer should be present in db result");

            let mut expected_communities = input.communities.clone();
            let mut actual_communities = db_peer.inner.communities.clone();
            expected_communities.sort_unstable();
            actual_communities.sort_unstable();
            assert_eq!(expected_communities, actual_communities);

            let mut expected_export = input.allowed_export.clone();
            let mut actual_export = db_peer.inner.allowed_export.clone();
            if let ImportExportPolicy::Allow(v) = &mut expected_export {
                v.sort_unstable();
            }
            if let ImportExportPolicy::Allow(v) = &mut actual_export {
                v.sort_unstable();
            }
            assert_eq!(expected_export, actual_export);

            let mut expected_import = input.allowed_import.clone();
            let mut actual_import = db_peer.inner.allowed_import.clone();
            if let ImportExportPolicy::Allow(v) = &mut expected_import {
                v.sort_unstable();
            }
            if let ImportExportPolicy::Allow(v) = &mut actual_import {
                v.sort_unstable();
            }
            assert_eq!(expected_import, actual_import);
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
