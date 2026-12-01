// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use db::datastore::SwitchPortSettingsCombinedResult;
use dpd_client::types::Fault;
use dpd_client::types::LinkId;
use dpd_client::types::PortId;
use http::StatusCode;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::datastore::UpdatePrecondition;
use nexus_db_queries::db::model::{SwitchPort, SwitchPortSettings};
use nexus_types::external_api::networking;
use nexus_types::external_api::switch::LinkFec;
use nexus_types::external_api::switch::LinkSpeed;
use nexus_types::external_api::switch::LinkState;
use nexus_types::external_api::switch::LinkView;
use nexus_types::external_api::switch::PortMedia;
use nexus_types::external_api::switch::ReceiverPower;
use nexus_types::external_api::switch::SwitchLinkState;
use nexus_types::external_api::switch::XcvrMonitors;
use omicron_common::api::external::http_pagination::PaginatedBy;
use omicron_common::api::external::{
    CreateResult, DataPageParams, DeleteResult, Error, ListResultVec,
    LookupResult, Name, NameOrId, UpdateResult,
};
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SwitchPortSettingsUuid;
use sled_agent_types::early_networking::RouterPeerType;
use sled_agent_types::early_networking::SwitchSlot;
use std::sync::Arc;
use uuid::Uuid;

impl super::Nexus {
    pub(crate) async fn switch_port_settings_post(
        self: &Arc<Self>,
        opctx: &OpContext,
        params: networking::SwitchPortSettingsCreate,
    ) -> CreateResult<SwitchPortSettingsCombinedResult> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        Self::switch_port_settings_validate(&params)?;

        //TODO race conditions on exists check versus update/create.
        //     Normally I would use a DB lock here, but not sure what
        //     the Omicron way of doing things here is.

        match self
            .db_datastore
            .switch_port_settings_exist(
                opctx,
                params.identity.name.clone().into(),
            )
            .await
        {
            Ok(id) => {
                info!(self.log, "updating port settings {id}");
                self.switch_port_settings_update(opctx, id, params).await
            }
            Err(_) => {
                info!(self.log, "creating new switch port settings");
                self.switch_port_settings_create(opctx, params, None).await
            }
        }
    }

    fn switch_port_settings_validate(
        params: &networking::SwitchPortSettingsCreate,
    ) -> CreateResult<()> {
        for x in &params.bgp_peers {
            for p in x.peers.iter() {
                if let Some(ref key) = p.md5_auth_key {
                    let peer_id = match p.addr {
                        RouterPeerType::Numbered(numbered_peer) => {
                            format!("peer {}", numbered_peer.target_addr())
                        }
                        RouterPeerType::Unnumbered(_) => {
                            format!("unnumbered peer {}", p.bgp_config)
                        }
                    };
                    if key.len() > 80 {
                        return Err(Error::invalid_value(
                            "md5_auth_key",
                            format!(
                                "md5 auth key for {} is longer than 80 characters",
                                peer_id
                            ),
                        ));
                    }
                    for c in key.chars() {
                        if !c.is_ascii() || c.is_ascii_control() {
                            return Err(Error::invalid_value(
                                "md5_auth_key",
                                format!(
                                    "md5 auth key for {} must be printable ascii",
                                    peer_id
                                ),
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn switch_port_settings_create(
        self: &Arc<Self>,
        opctx: &OpContext,
        params: networking::SwitchPortSettingsCreate,
        id: Option<SwitchPortSettingsUuid>,
    ) -> CreateResult<SwitchPortSettingsCombinedResult> {
        // We explicitly do not expose `allow_ddm_traffic` through the external
        // API. We want to wait until multirack is further along to determine
        // the shape of exposure. The flag is only set by RSS for testing
        // purposes. Setting it to false here won't restrict our testing right
        // now.
        let allow_ddm_traffic = false;
        let result = self
            .db_datastore
            .switch_port_settings_create(opctx, &params, id, allow_ddm_traffic)
            .await?;

        // eagerly propagate changes via rpw
        self.background_tasks
            .activate(&self.background_tasks.task_switch_port_settings_manager);

        Ok(result)
    }

    pub(crate) async fn switch_port_settings_update(
        self: &Arc<Self>,
        opctx: &OpContext,
        switch_port_settings_id: SwitchPortSettingsUuid,
        new_settings: networking::SwitchPortSettingsCreate,
    ) -> CreateResult<SwitchPortSettingsCombinedResult> {
        let result = self
            .db_datastore
            .switch_port_settings_update(
                opctx,
                &new_settings,
                switch_port_settings_id,
            )
            .await?;

        let ports = self
            .db_datastore
            .switch_ports_using_settings(opctx, switch_port_settings_id)
            .await?;

        for (switch_port_id, _switch_port_name) in ports.into_iter() {
            self.set_switch_port_settings_id(
                &opctx,
                switch_port_id,
                Some(switch_port_settings_id),
                UpdatePrecondition::DontCare,
            )
            .await?;
        }

        // eagerly propagate changes via rpw
        self.background_tasks
            .activate(&self.background_tasks.task_switch_port_settings_manager);

        Ok(result)
    }

    pub(crate) async fn switch_port_settings_delete(
        &self,
        opctx: &OpContext,
        params: &networking::SwitchPortSettingsSelector,
    ) -> DeleteResult {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        self.db_datastore.switch_port_settings_delete(opctx, params).await
    }

    pub(crate) async fn switch_port_settings_list(
        &self,
        opctx: &OpContext,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<SwitchPortSettings> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        self.db_datastore.switch_port_settings_list(opctx, pagparams).await
    }

    pub(crate) async fn switch_port_settings_get(
        &self,
        opctx: &OpContext,
        name_or_id: &NameOrId,
    ) -> LookupResult<SwitchPortSettingsCombinedResult> {
        opctx.authorize(authz::Action::Read, &authz::FLEET).await?;
        self.db_datastore.switch_port_settings_get(opctx, name_or_id).await
    }

    pub(crate) async fn switch_port_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<SwitchPort> {
        opctx.authorize(authz::Action::Read, &authz::FLEET).await?;
        self.db_datastore.switch_port_list(opctx, pagparams).await
    }

    pub(crate) async fn set_switch_port_settings_id(
        &self,
        opctx: &OpContext,
        switch_port_id: Uuid,
        port_settings_id: Option<SwitchPortSettingsUuid>,
        current_id: UpdatePrecondition<SwitchPortSettingsUuid>,
    ) -> UpdateResult<()> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        self.db_datastore
            .switch_port_set_settings_id(
                opctx,
                switch_port_id,
                port_settings_id,
                current_id,
            )
            .await
    }

    pub(crate) async fn switch_port_apply_settings(
        self: &Arc<Self>,
        opctx: &OpContext,
        port: &Name,
        selector: &networking::SwitchPortSelector,
        settings: &networking::SwitchPortApplySettings,
    ) -> UpdateResult<()> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        let switch_port_id = self
            .db_datastore
            .switch_port_get_id(
                opctx,
                RackUuid::from_untyped_uuid(selector.rack_id),
                selector.switch_slot,
                port.clone().into(),
            )
            .await?;

        let switch_port_settings_id = match &settings.port_settings {
            NameOrId::Id(id) => SwitchPortSettingsUuid::from_untyped_uuid(*id),
            NameOrId::Name(name) => {
                self.db_datastore
                    .switch_port_settings_get_id(opctx, name.clone().into())
                    .await?
            }
        };

        self.set_switch_port_settings_id(
            &opctx,
            switch_port_id,
            Some(switch_port_settings_id),
            UpdatePrecondition::DontCare,
        )
        .await?;

        // eagerly propagate changes via rpw
        self.background_tasks
            .activate(&self.background_tasks.task_switch_port_settings_manager);

        Ok(())
    }

    pub(crate) async fn switch_port_clear_settings(
        self: &Arc<Self>,
        opctx: &OpContext,
        port: &Name,
        params: &networking::SwitchPortSelector,
    ) -> UpdateResult<()> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        let switch_port_id = self
            .db_datastore
            .switch_port_get_id(
                opctx,
                RackUuid::from_untyped_uuid(params.rack_id),
                params.switch_slot,
                port.clone().into(),
            )
            .await?;

        // update the switch port settings association
        self.set_switch_port_settings_id(
            &opctx,
            switch_port_id,
            None,
            UpdatePrecondition::DontCare,
        )
        .await?;

        // eagerly propagate changes via rpw
        self.background_tasks
            .activate(&self.background_tasks.task_switch_port_settings_manager);

        Ok(())
    }

    pub(crate) async fn switch_port_status(
        &self,
        opctx: &OpContext,
        switch: SwitchSlot,
        port: Name,
    ) -> Result<SwitchLinkState, Error> {
        opctx.authorize(authz::Action::Read, &authz::FLEET).await?;

        let port_id = PortId::Qsfp(port.as_str().parse().map_err(|e| {
            Error::invalid_request(&format!("invalid port name: {port} {e}"))
        })?);

        // no breakout support yet, link id always 0
        let link_id = LinkId(0);

        let dpd_clients = self.dpd_clients().await.map_err(|e| {
            Error::internal_error(&format!("dpd clients get: {e}"))
        })?;

        let dpd = dpd_clients.get(&switch).ok_or(Error::internal_error(
            &format!("no client for switch {switch:?}"),
        ))?;

        let status = dpd
            .link_get(&port_id, &link_id)
            .await
            .map_err(|e| {
                Error::internal_error(&format!(
                    "failed to get port status for {port} {e}"
                ))
            })?
            .into_inner();

        let monitors = match dpd.transceiver_monitors_get(&port_id).await {
            Ok(resp) => Some(resp.into_inner()),
            Err(e) if Some(StatusCode::NOT_FOUND) == e.status() => None,
            Err(e) => {
                return Err(Error::internal_error(&format!(
                    "failed to get txr monitors for {port} {e}"
                )));
            }
        };

        Ok(self::new_switch_link_state(status, monitors))
    }
}

pub(crate) async fn list_switch_ports_with_uplinks(
    datastore: &DataStore,
    opctx: &OpContext,
) -> ListResultVec<SwitchPort> {
    opctx.authorize(authz::Action::Read, &authz::FLEET).await?;
    datastore.switch_ports_with_uplinks(opctx).await
}

/// Constructs a new nexus [`SwitchLinkState`] from [`dpd_client`] inputs.
fn new_switch_link_state(
    link: dpd_client::types::Link,
    monitors: Option<dpd_client::types::Monitors>,
) -> SwitchLinkState {
    let mac = {
        let [a, b, c, d, e, f] = link.address.a;
        omicron_common::api::external::MacAddr::from_i64(i64::from_be_bytes([
            0, 0, a, b, c, d, e, f,
        ]))
    };

    let link_status = match link.link_state {
        dpd_client::types::LinkState::Up => LinkState::Up,
        dpd_client::types::LinkState::Down => LinkState::Down,
        dpd_client::types::LinkState::Unknown => LinkState::Unknown,
        dpd_client::types::LinkState::ConfigError(err) => {
            LinkState::ConfigError(err)
        }
        dpd_client::types::LinkState::Faulted(Fault::LinkFlap(err)) => {
            LinkState::Faulted(format!("Link flap: {err}"))
        }
        dpd_client::types::LinkState::Faulted(Fault::Autoneg(err)) => {
            LinkState::Faulted(format!("Autonegotiation: {err}"))
        }
        dpd_client::types::LinkState::Faulted(Fault::Injected(err)) => {
            // "Injected" should only come from the test-only chaos asic.
            LinkState::Faulted(format!("Unexpected failure: {err}"))
        }
    };

    let media = match link.media {
        dpd_client::types::PortMedia::Copper => PortMedia::Copper,
        dpd_client::types::PortMedia::Optical => PortMedia::Optical,
        dpd_client::types::PortMedia::None => PortMedia::None,
        dpd_client::types::PortMedia::Cpu => PortMedia::Cpu,
        dpd_client::types::PortMedia::Unknown => PortMedia::Unknown,
    };

    let speed = match link.speed {
        dpd_client::types::PortSpeed::Speed0G => LinkSpeed::Speed0G,
        dpd_client::types::PortSpeed::Speed1G => LinkSpeed::Speed1G,
        dpd_client::types::PortSpeed::Speed10G => LinkSpeed::Speed10G,
        dpd_client::types::PortSpeed::Speed25G => LinkSpeed::Speed25G,
        dpd_client::types::PortSpeed::Speed40G => LinkSpeed::Speed40G,
        dpd_client::types::PortSpeed::Speed50G => LinkSpeed::Speed50G,
        dpd_client::types::PortSpeed::Speed100G => LinkSpeed::Speed100G,
        dpd_client::types::PortSpeed::Speed200G => LinkSpeed::Speed200G,
        dpd_client::types::PortSpeed::Speed400G => LinkSpeed::Speed400G,
    };

    let fec = link.fec.map(|fec| match fec {
        dpd_client::types::PortFec::None => LinkFec::None,
        dpd_client::types::PortFec::Rs => LinkFec::Rs,
        dpd_client::types::PortFec::Firecode => LinkFec::Firecode,
    });

    SwitchLinkState {
        link: LinkView {
            mac,
            link_state: link_status,
            enabled: link.enabled,
            presence: link.presence,
            kr: link.kr,
            autoneg: link.autoneg,
            fsm_state: link.fsm_state,
            speed,
            fec,
            media,
        },
        monitors: monitors.map(|m| XcvrMonitors {
            receiver_power: m
                .receiver_power
                .unwrap_or_default()
                .into_iter()
                .map(|pow| match pow {
                    dpd_client::types::ReceiverPower::Average(avg) => {
                        ReceiverPower::Average(avg)
                    }
                    dpd_client::types::ReceiverPower::PeakToPeak(peak) => {
                        ReceiverPower::PeakToPeak(peak)
                    }
                })
                .collect(),
            transmitter_bias_current: m
                .transmitter_bias_current
                .unwrap_or_default(),
            transmitter_power: m.transmitter_power.unwrap_or_default(),
        }),
    }
}
