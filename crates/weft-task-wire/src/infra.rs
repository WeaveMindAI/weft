//! What the broker answers a worker about infra.

use serde::{Deserialize, Serialize};

/// Whose an address weft runs for a run is
/// ([`crate::InfraReader::own_address`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnAddress {
    /// The shared copy of an infra node: every run of the program calls it.
    Shared,
    /// The copy of the run's own instance.
    OfTheInstance,
    /// A link weft signed to a stored file.
    File,
}
