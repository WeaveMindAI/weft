//! Weft's own roles, by name. Where each one runs and how to reach it is
//! the install's business (`weft_platform_traits::roles`); a call to the
//! broker says which role it comes from (`crate::identity::ROLE_HEADER`).

use serde::{Deserialize, Serialize};

// SYNC: CoreRole <-> deploy/terraform/gcp/serverless.tf (local.serverless_roles)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoreRole {
    /// Routing, lifecycle, the management API and the public door.
    Dispatcher,
    /// The scoped door to Postgres for everything that is not the
    /// dispatcher.
    Broker,
    /// Processes signals' fires, and wakes the ones that wake at times.
    Listener,
    /// Holds the connections some signals keep open to the outside
    /// between fires (a socket, a stream, a subscription). The listener's
    /// own code, run where something stays up; nothing calls it.
    Holder,
    /// Owns projects' infrastructure.
    Supervisor,
}

impl CoreRole {
    pub const ALL: [CoreRole; 5] = [Self::Dispatcher, Self::Broker, Self::Listener, Self::Holder, Self::Supervisor];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dispatcher => "dispatcher",
            Self::Broker => "broker",
            Self::Listener => "listener",
            Self::Holder => "holder",
            Self::Supervisor => "supervisor",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|r| r.as_str() == raw)
            .ok_or_else(|| format!("'{raw}' is not a role; the roles are dispatcher, broker, listener, holder, supervisor"))
    }

    /// The path prefix the role's internal endpoints answer under on the
    /// machine's process, which carries several roles. The dispatcher has
    /// none: on the machine it serves only its public API, and work
    /// reaches it through the database's notifications, never an internal
    /// call. The holder has none anywhere: nothing calls it.
    pub fn internal_prefix(self) -> Option<&'static str> {
        match self {
            Self::Dispatcher | Self::Holder => None,
            Self::Broker => Some("/broker"),
            Self::Listener => Some("/listener"),
            Self::Supervisor => Some("/supervisor"),
        }
    }
}

impl std::fmt::Display for CoreRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
