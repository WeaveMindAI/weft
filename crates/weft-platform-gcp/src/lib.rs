//! Google Cloud's implementation of the translation layer
//! (`weft-platform-traits`).
//!
//! The runtime's side, each trait on Google's service for it (a process's
//! own identity, read off the metadata server, is `weft_process::metadata`,
//! which is all a worker needs of Google):
//! - workers on Cloud Run (`runner`), infra on Compute Engine
//!   (`infra_host`), images on Cloud Build and Artifact Registry
//!   (`images`), wakes on Cloud Tasks (`alarm`), and caller identities
//!   verified against Google's keys (`identity`), the object store on
//!   Cloud Storage (`storage`), frontends on Cloud Run (`frontends`), the
//!   door in front of the install's domains on a load balancer
//!   (`domains`), the holders on a worker pool (`holders`), what happened
//!   to a run told across copies on Pub/Sub (`news`), and what holders are
//!   told on a Pub/Sub topic of their own (`holder_news`), and which of a
//!   node's needs its worker image can carry (`needs`). `api` is the one REST
//!   client they share, `names` what they call things, `accounts` the
//!   project's own service account, `alert_line` the log line the
//!   install's alert policy matches.

pub mod accounts;
pub mod alarm;
pub mod alert_line;
pub mod api;
pub mod domains;
pub mod frontends;
pub mod holder_news;
pub mod holders;
pub mod identity;
pub mod images;
pub mod infra_host;
pub mod names;
pub mod needs;
pub mod news;
pub mod runner;
pub mod storage;

pub use {
    alarm::CloudTasksAlarm, api::Google, domains::LoadBalancerDomains, frontends::CloudRunFrontends, holder_news::PubSubHolderNews, holders::WorkerPoolHolders,
    identity::GoogleIdentity, images::CloudBuildImages, infra_host::ComputeInfraHost, needs::ImageNeeds, news::PubSubNews, runner::{CloudRunRunner, REQUEST_CAP, STOP_GRACE},
    storage::GcsObjectStore,
};
