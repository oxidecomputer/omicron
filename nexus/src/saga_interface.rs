// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Interfaces available to saga actions and undo actions

use crate::Nexus;
use nexus_db_queries::{authz, db};
use opentelemetry::Context;
use slog::Logger;
use std::fmt;
use std::sync::Arc;
use steno::SagaId;

// TODO-design Should this be the same thing as ServerContext?  It's
// very analogous, but maybe there's utility in having separate views for the
// HTTP server and sagas.
pub struct SagaContext {
    nexus: Arc<Nexus>,
    log: Logger,
    trace: Option<SagaTrace>,
}

/// Identifies a traced saga and the span that its steps belong to
#[derive(Clone)]
pub(crate) struct SagaTrace {
    pub(crate) saga_id: SagaId,
    pub(crate) parent: Context,
}

impl fmt::Debug for SagaContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SagaContext { (nexus) ... }")
    }
}

impl SagaContext {
    pub(crate) fn new(
        nexus: Arc<Nexus>,
        log: Logger,
        trace: Option<SagaTrace>,
    ) -> SagaContext {
        SagaContext { nexus, log, trace }
    }

    pub(crate) fn log(&self) -> &Logger {
        &self.log
    }

    pub(crate) fn trace(&self) -> Option<&SagaTrace> {
        self.trace.as_ref()
    }

    pub(crate) fn authz(&self) -> &Arc<authz::Authz> {
        &self.nexus.authz()
    }

    pub(crate) fn nexus(&self) -> &Arc<Nexus> {
        &self.nexus
    }

    pub(crate) fn datastore(&self) -> &db::DataStore {
        self.nexus.datastore()
    }
}
