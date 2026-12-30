//! What a worker and the weft that starts and calls it agree on: how
//! weft's calls to it are marked, and how it says its port was taken.

/// The exit code a worker ends with when it cannot listen on its port
/// because another program holds it, after printing
/// [`WORKER_PORT_TAKEN_LINE`]: how a runner that started it on a port it
/// was asked for tells a taken port (`weft_platform_traits::PortTaken`) from any other end.
/// The worker's own bind (`weft_engine::listen`) prints and exits with these.
pub const WORKER_PORT_TAKEN_EXIT: i32 = 98;

/// The line a worker prints, followed by its address, when its port is
/// held by another program, just before it exits with
/// [`WORKER_PORT_TAKEN_EXIT`].
pub const WORKER_PORT_TAKEN_LINE: &str = "weft worker: the port is held by another program:";

/// The header weft's own calls to a worker carry their credential in.
///
/// Not `Authorization`: a live caller's request is forwarded to the worker
/// with its headers intact (they are the program's data), and a caller's
/// own `Authorization` must reach the program untouched. Not Cloud Run's
/// `X-Serverless-Authorization` either: a project's service takes calls
/// from anybody, and the platform reads that one as its own. The worker
/// takes it out of every call before the program sees it.
// SYNC: WORKER_AUTH_HEADER <-> crates/weft-engine/src/worker.rs (WeftCredential::admits_headers)
pub const WORKER_AUTH_HEADER: &str = "x-weft-worker-key";

/// The header a worker's server sets on every answer it gives, so weft
/// can tell an answer from the program (a route's own 404 included) from
/// one the platform gave in its place (Cloud Run's 404 for a service that
/// is gone, a proxy's 502). Only an answer without it can say the address
/// is gone (`weft_platform_traits::WorkerCall::address_is_gone`).
// SYNC: WORKER_ANSWER_HEADER <-> crates/weft-engine/src/worker.rs (mark_worker_answer)
pub const WORKER_ANSWER_HEADER: &str = "x-weft-worker";

/// The value of [`WORKER_AUTH_HEADER`] on a call carrying the worker key
/// `key`.
pub fn worker_auth_value(key: &str) -> String {
    format!("Bearer {key}")
}

/// The worker key a [`WORKER_AUTH_HEADER`] value carries (the reverse of
/// [`worker_auth_value`]).
pub fn worker_auth_key(value: &str) -> Option<&str> {
    value.strip_prefix("Bearer ")
}

/// The names of the variables a worker reads as it starts. Whoever starts
/// one writes them through [`WorkerEnv`].
// SYNC: these names <-> crates/weft-compiler/src/codegen.rs (the generated main's Args),
//       crates/weft-core/src/caller_token.rs (ProjectSecret::from_env),
//       crates/weft-cli/src/commands/daemon.rs (edge_config: the install's own setting of the same name)
pub const PROJECT_ID_ENV: &str = "WEFT_PROJECT_ID";
pub const TENANT_ID_ENV: &str = "WEFT_TENANT_ID";
pub const BROKER_URL_ENV: &str = "WEFT_BROKER_URL";
pub const IDENTITY_ENV: &str = "WEFT_WORKER_IDENTITY";
pub const PROJECT_SECRET_ENV: &str = "WEFT_PROJECT_SECRET";
pub const BINARY_HASH_ENV: &str = "WEFT_BINARY_HASH";
pub const TRUSTED_HOPS_ENV: &str = "WEFT_TRUSTED_HOPS";
pub const INVALID_TOKENS_ENV: &str = "WEFT_INVALID_TOKENS_PER_MINUTE";
/// The port a worker listens on.
pub const PORT_ENV: &str = "PORT";
/// The address a worker listens on, when it is not every address.
pub const LISTEN_ENV: &str = "WEFT_LISTEN";
/// The project's own address (`<ip>:<port>`), which a local project's
/// front listens on besides its own port, for the project's callers.
pub const FRONT_LISTEN_ENV: &str = "WEFT_FRONT_LISTEN";
/// The address (`<ip>:<port>`) weft asks a local worker on
/// (`weft_engine::ask_port`), apart from the port its calls go to, and the
/// key what they say there is signed with ([`crate::ask`]).
pub const ASK_LISTEN_ENV: &str = "WEFT_ASK_LISTEN";
pub const ASK_KEY_ENV: &str = "WEFT_ASK_KEY";
/// The name a local worker's lease is under, which weft made before it
/// started the worker. One started without it makes its own ([`name`]).
pub const NAME_ENV: &str = "WEFT_WORKER_NAME";
/// Set on a local worker, which starts nothing until weft wrote it down
/// ([`name`]).
pub const WAIT_FOR_WORD_ENV: &str = "WEFT_WAIT_FOR_WORD";
/// The folder a worker keeps its scratch files in.
pub const SCRATCH_DIR_ENV: &str = "WEFT_SCRATCH_DIR";
/// The longest a run may hold its starting request, in seconds.
pub const RUN_CAP_SECS_ENV: &str = "WEFT_RUN_CAP_SECS";
/// Whether a run its caller left moves under weft's own held call.
pub const RESUME_WHEN_CALLER_LEAVES_ENV: &str = "WEFT_RESUME_WHEN_CALLER_LEAVES";

/// What every worker is told as it starts, whatever starts it: which
/// project's it is, where its broker is and who it is to it, and how it
/// treats its callers. A platform adds what only it knows (where a local
/// worker listens, a cloud's request cap) under the names above.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerEnv {
    pub project: uuid::Uuid,
    pub tenant: String,
    pub broker_url: String,
    pub identity: crate::ProcessIdentity,
    /// The project's secret, in hex (`weft_core::caller_token::ProjectSecret`).
    pub project_secret: String,
    /// How many proxies in front of the worker append to `X-Forwarded-For`.
    pub trusted_hops: usize,
    /// Refused tokens one address may present per minute; `None` is no bound.
    pub invalid_tokens_per_minute: Option<u32>,
    pub needs_from: weft_core::needs::NeedsFrom,
    /// The worker settings' own variables (`WorkerSettings::worker_env`).
    pub settings: Vec<(&'static str, String)>,
    /// The program it runs, when it is a compiled program's worker.
    pub binary_hash: Option<String>,
}

impl WorkerEnv {
    /// The variables, each with its value, always in this order.
    pub fn to_env(&self) -> Vec<(&'static str, String)> {
        let mut env = vec![
            (PROJECT_ID_ENV, self.project.to_string()),
            (TENANT_ID_ENV, self.tenant.clone()),
            (BROKER_URL_ENV, self.broker_url.clone()),
            (IDENTITY_ENV, self.identity.to_env()),
            (PROJECT_SECRET_ENV, self.project_secret.clone()),
            (TRUSTED_HOPS_ENV, self.trusted_hops.to_string()),
            (INVALID_TOKENS_ENV, invalid_tokens_env(self.invalid_tokens_per_minute)),
            (weft_core::needs::NEEDS_FROM_ENV, self.needs_from.env_value().to_string()),
        ];
        env.extend(self.settings.iter().cloned());
        if let Some(binary_hash) = &self.binary_hash {
            env.push((BINARY_HASH_ENV, binary_hash.clone()));
        }
        env
    }
}

/// How a bound on refused tokens is written in the environment: the
/// count, or `none` for no bound.
pub fn invalid_tokens_env(bound: Option<u32>) -> String {
    bound.map_or_else(|| "none".to_string(), |n| n.to_string())
}

/// How long a worker's nodes hold every one of its threads before it is
/// stuck: weft says so, and the callers it took and never served are let go
/// of once it gave the project's port up. In real time whatever the
/// install's clock factor: how long a computation takes does not scale.
pub const STUCK_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

/// The word a local worker waits for, on its standard input.
pub const WORD: &[u8] = b"go\n";

/// This worker's name, the first thing its program asks for: the one weft
/// gave it ([`NAME_ENV`]), else one made here.
///
/// On a local install ([`WAIT_FOR_WORD_ENV`]) it first waits for weft's
/// word that it wrote this process down. A weft that died before that
/// closes the pipe the word comes on, and the process ends here: nobody
/// would know of it, so nothing would ever stop it.
pub fn name() -> String {
    if std::env::var_os(WAIT_FOR_WORD_ENV).is_some() && !word_came(std::io::stdin().lock()) {
        eprintln!("weft worker: the weft that started this worker went away before it wrote it down, so it ends here");
        std::process::exit(1);
    }
    std::env::var(NAME_ENV).unwrap_or_else(|_| crate::identity::mint_replica_id("worker"))
}

/// Whether the [`WORD`] came before the pipe closed.
fn word_came(mut from: impl std::io::Read) -> bool {
    let mut word = [0; WORD.len()];
    from.read_exact(&mut word).is_ok() && word == WORD
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A worker goes on only once weft said so: a pipe closed before, by a
    /// weft that died, ends it.
    #[test]
    fn a_worker_goes_on_only_once_weft_wrote_it_down() {
        assert!(word_came(WORD));
        assert!(!word_came(&b""[..]));
        assert!(!word_came(&WORD[..1]));
    }

    #[test]
    fn a_workers_environment_names_every_variable_once_in_order() {
        let env = WorkerEnv {
            project: uuid::Uuid::from_u128(7),
            tenant: "local".into(),
            broker_url: "http://127.0.0.1:14113/broker".into(),
            identity: crate::ProcessIdentity::GcpMetadata,
            project_secret: "ab".into(),
            trusted_hops: 1,
            invalid_tokens_per_minute: None,
            needs_from: weft_core::needs::NeedsFrom::Image,
            settings: vec![("WEFT_SHARED_IDLE", "5".into())],
            binary_hash: Some("cd".into()),
        }
        .to_env();
        let names: Vec<&str> = env.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            ["WEFT_PROJECT_ID", "WEFT_TENANT_ID", "WEFT_BROKER_URL", "WEFT_WORKER_IDENTITY", "WEFT_PROJECT_SECRET", "WEFT_TRUSTED_HOPS", "WEFT_INVALID_TOKENS_PER_MINUTE", weft_core::needs::NEEDS_FROM_ENV, "WEFT_SHARED_IDLE", "WEFT_BINARY_HASH"]
        );
        assert_eq!(env[3].1, "gcp-metadata");
        assert_eq!(env[6].1, "none");
    }
}
