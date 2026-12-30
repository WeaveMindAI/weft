use thiserror::Error;

#[derive(Debug, Error)]
pub enum WeftError {
    #[error("config error: {0}")]
    Config(String),

    #[error("input error: {0}")]
    Input(String),

    #[error("type error: {0}")]
    Type(String),

    #[error("node failed: {0}")]
    NodeFailed(String),

    /// A stored file the node asked storage for no longer exists: storage
    /// answered, and said the file is not there (deleted with its run or
    /// its project, at its deadline, or by hand). Never storage failing or
    /// not answering, which is a [`WeftError::NodeFailed`]. It carries what
    /// a person reads ([`crate::storage::file_gone`]) and is a node failure
    /// in every other way: the same words, caught by a wired `_error`. The
    /// variant is for a node that can go on without the file.
    #[error("node failed: {0}")]
    FileGone(String),

    /// A failure that may pass by itself: a service busy or refusing for
    /// now, a connection that never opened, an answer lost on the way.
    /// `fact` is what it says about itself ([`crate::retry::Temporary`]),
    /// set by weft's own doors or by the node
    /// ([`temporary`]). A node failure in every other way: the same
    /// words, caught by a wired `_error`. A node whose program set
    /// `_retry` is run again on it. weft's own doors only say it there,
    /// while a try is left (`crate::retry::current`): everywhere else
    /// they fail with [`Self::NodeFailed`].
    #[error("node failed: {message}")]
    Temporary { message: String, fact: crate::retry::Temporary },

    /// Something the node's package declares it needs from the machine
    /// (a `[[needs]]` entry of its `deps.toml`, by its `name`) is missing
    /// where the worker runs: [`need_missing`]. The engine says it with
    /// the node's type and the way to meet it on that platform
    /// (`crate::context::failure_message`). Like any outcome of the
    /// firing, a wired `_error` catches it: the program was checked
    /// before it started, so this is the machine changing under a run.
    #[error("the machine this worker runs on lacks {0}, which this node needs")]
    NeedMissing(String),

    /// The firing paused, its state saved (`crate::context::Kept`): on
    /// the wait `token` registered, which its answer resumes, or, with
    /// no token, inside the run (a bus read, a stream pull, a yield)
    /// while the whole run paused, which it resumes with. Returned by
    /// the call the body paused in; the body hands it back with `?`.
    #[error("{}", match token { Some(token) => format!("suspended: token {token}"), None => "paused with its run".to_string() })]
    Suspended { token: Option<String> },

    #[error("suspension setup failed: {0}")]
    Suspension(String),

    /// A wait the run could not pause on, held in its worker, ran out of
    /// its hold (`holdSecs`) with nothing moving in the run, or was asked
    /// for where the hold is zero. Returned by the waiting `ctx` call, so
    /// the node may handle it like any outcome of its firing.
    #[error("{0}")]
    WaitGaveUp(String),

    /// A person skipped what the waiting `ctx` call waited on (a form's
    /// skip): the node does not run on, its firing ends skipped with every
    /// output closed, the way a node whose input closed does. Returned by the
    /// waiting call, so a body passing errors on with `?` needs no code
    /// of its own for it.
    #[error("{0}")]
    WaitSkipped(String),

    #[error("cancelled")]
    Cancelled,

    #[error("runtime error: {0}")]
    Runtime(#[from] anyhow::Error),
}

impl WeftError {
    /// The run's own control flow, never a failure of the node's: a pause,
    /// a cancel, a person skipping the wait, a wait given up (which the run
    /// reads by its variant, to say it gave up). Whatever wraps errors
    /// passes these through unchanged.
    pub fn is_run_control(&self) -> bool {
        matches!(self, Self::Suspended { .. } | Self::Cancelled | Self::WaitSkipped(_) | Self::WaitGaveUp(_))
    }

    /// What the failure says about passing by itself, when it may
    /// ([`Self::Temporary`]); `None` for one that would fail the same
    /// way again.
    pub fn temporary(&self) -> Option<&crate::retry::Temporary> {
        match self {
            Self::Temporary { fact, .. } => Some(fact),
            _ => None,
        }
    }

    /// This failure of a call that is harmless to make again: what weft
    /// does not know about it no longer matters.
    #[cfg(feature = "runtime")]
    pub(crate) fn of_a_harmless_call(self) -> Self {
        match self {
            Self::Temporary { message, fact } => Self::Temporary { message, fact: fact.harmless() },
            other => other,
        }
    }

    /// This node failure with its words changed by `reword`, and still
    /// the failure it was: one that may pass by itself keeps saying so.
    /// For a node that adds what it knows to a failure of a call it
    /// made. Any other error comes back as it is.
    pub fn reworded(self, reword: impl FnOnce(String) -> String) -> Self {
        match self {
            Self::NodeFailed(why) => Self::NodeFailed(reword(why)),
            Self::Temporary { message, fact } => Self::Temporary { message: reword(message), fact },
            other => other,
        }
    }
}

pub type WeftResult<T> = Result<T, WeftError>;

/// A node failure carrying exactly `message`. The expression door for
/// node code that detects a bad condition itself: use it inside
/// `map_err`/`ok_or_else` closures that build a rich message, or reach
/// for [`node_bail!`](crate::node_bail) to return it in one statement.
/// The ctx accessors stamp input/config errors themselves, every ctx
/// handle already returns `WeftResult`, outside errors go through
/// `.node_err("doing X")`, and a failure of the work the node worked out
/// itself goes through `node_bail!` / `node_error`, which a program can
/// catch on `_error`. A node names a variant itself only when it spots a
/// mistake in the program (SQL that does not parse, an input value of the
/// wrong shape): `WeftError::Input`, which fails the run even with
/// `_error` wired, because the fix is in the program.
pub fn node_error(message: impl std::fmt::Display) -> WeftError {
    WeftError::NodeFailed(message.to_string())
}

/// A node failure that may pass by itself, carrying exactly `message`:
/// what a node returns when it knows the thing it asked is only refused
/// for now (a queue that is full, a lock somebody else holds) and
/// nothing was done. A program that set `_retry` on the node has it run
/// again; without it this fails the node like [`node_error`]. When the
/// thing may have been done after all, say that instead
/// ([`crate::retry::Temporary::maybe_done`]), and how long to wait when it
/// is known (`Temporary::nothing_done().after(wait).failure(why)`). The HTTP helpers and `.node_err` mark their own
/// failures: a node never marks those.
pub fn temporary(message: impl std::fmt::Display) -> WeftError {
    crate::retry::Temporary::nothing_done().failure(message)
}

/// The failure of a node that finds a need of its own missing as it runs
/// (a program it launches is not there), named as its `deps.toml` names it
/// (`[[needs]] name`). The node says only what is missing; how to meet it
/// is the platform's to say ([`WeftError::NeedMissing`]).
pub fn need_missing(need: impl std::fmt::Display) -> WeftError {
    WeftError::NeedMissing(need.to_string())
}

/// Fail the node now with this message. The statement door for a
/// node-detected bad condition: expands to
/// `return Err(node_error(format!(...)))`.
#[macro_export]
macro_rules! node_bail {
    ($($arg:tt)*) => {
        return Err($crate::error::node_error(format!($($arg)*)))
    };
}

/// Fail the node now with an input error carrying this message: the
/// statement door for a mistake in the program the node spotted (a value
/// of the wrong shape, SQL that does not parse). Expands to
/// `return Err(WeftError::Input(format!(...)))`. Unlike [`node_bail!`],
/// a wired `_error` does not catch it: the run fails, because the fix is
/// in the program.
#[macro_export]
macro_rules! input_bail {
    ($($arg:tt)*) => {
        return Err($crate::error::WeftError::Input(format!($($arg)*)))
    };
}

/// The one door for wrapping an OUTSIDE error (an HTTP library, a JSON
/// parser, any non-weft `Result` or absent `Option`) into a node
/// failure with context.
pub trait NodeErrExt<T> {
    /// Map the error to a node failure reading "`context`: `error`".
    fn node_err(self, context: impl std::fmt::Display) -> WeftResult<T>;
}

impl<T, E: std::fmt::Display + 'static> NodeErrExt<T> for Result<T, E> {
    /// A weft error that is the run's own control flow
    /// ([`WeftError::is_run_control`]) passes through unchanged: wrapped as
    /// a failure, a pause inside a bus read or a wait would fail the node
    /// instead of pausing it, and a skipped wait would fail it instead of
    /// skipping it. Whether the failure may pass by itself is kept: a
    /// weft error's own fact ([`WeftError::Temporary`]), or, where another
    /// try could follow, what weft knows of the call a transport error of
    /// the HTTP library comes from (`crate::retry::of_outside`): one made
    /// on a client `ctx` gave can be tried again, one weft never saw may
    /// have been carried out.
    fn node_err(self, context: impl std::fmt::Display) -> WeftResult<T> {
        self.map_err(|e| {
            let e: Box<dyn std::any::Any> = Box::new(e);
            let (said, fact) = match e.downcast::<WeftError>() {
                Ok(weft) if weft.is_run_control() => return *weft,
                Ok(weft) => (weft.to_string(), weft.temporary().copied()),
                Err(other) => {
                    let fact = outside_fact(other.as_ref());
                    (other.downcast::<E>().expect("the boxed error is the one just boxed").to_string(), fact)
                }
            };
            let message = format!("{context}: {said}");
            match fact {
                Some(fact) => fact.failure(message),
                None => WeftError::NodeFailed(message),
            }
        })
    }
}

#[cfg(feature = "runtime")]
fn outside_fact(error: &dyn std::any::Any) -> Option<crate::retry::Temporary> {
    crate::retry::of_outside(error)
}

/// Without the runtime there is no HTTP library whose errors to read.
#[cfg(not(feature = "runtime"))]
fn outside_fact(_: &dyn std::any::Any) -> Option<crate::retry::Temporary> {
    None
}

impl<T> NodeErrExt<T> for Option<T> {
    /// `None` becomes a node failure reading exactly `context`, so the
    /// message should state what was missing and why it matters.
    fn node_err(self, context: impl std::fmt::Display) -> WeftResult<T> {
        self.ok_or_else(|| WeftError::NodeFailed(context.to_string()))
    }
}

#[cfg(feature = "runtime")]
impl From<crate::caller::CallerError> for WeftError {
    /// A caller-connection failure surfaces as a node failure (fails
    /// loud, visible in the UI), EXCEPT a disconnect under the
    /// `cancel-on-disconnect` policy, which IS a cancellation of this
    /// run and maps to `Cancelled` so the engine's existing
    /// cancel short-circuit handles it uniformly. The connection layer
    /// fires the per-run cancel flag independently; this mapping
    /// only governs how the awaiting node's `?` propagates.
    fn from(e: crate::caller::CallerError) -> Self {
        use crate::caller::CallerError;
        match e {
            // A disconnect always means the run is being cancelled (the
            // keep-running policy is a silent `Ok(())`, never this error), so
            // it maps cleanly to `Cancelled` with no action to disambiguate.
            CallerError::Disconnected => WeftError::Cancelled,
            other => WeftError::NodeFailed(other.to_string()),
        }
    }
}

#[cfg(test)]
mod node_err_tests {
    use super::*;

    #[test]
    fn node_err_wraps_with_context_and_passes_ok_through() {
        let ok: Result<u32, std::io::Error> = Ok(7);
        assert_eq!(ok.node_err("reading").unwrap(), 7);

        let err: Result<u32, &str> = Err("boom");
        let e = err.node_err("sending to bridge").unwrap_err();
        assert!(matches!(&e, WeftError::NodeFailed(m) if m == "sending to bridge: boom"), "{e}");
    }

    #[test]
    fn node_bail_and_node_error_fail_with_the_message_verbatim() {
        fn bails() -> WeftResult<()> {
            crate::node_bail!("bridge rejected the send: {}", "no session");
        }
        let e = bails().unwrap_err();
        assert!(
            matches!(&e, WeftError::NodeFailed(m) if m == "bridge rejected the send: no session"),
            "{e}"
        );
        assert!(matches!(node_error("boom"), WeftError::NodeFailed(m) if m == "boom"));
    }

    /// A file that is gone reads to a person exactly as a node failure
    /// with the same words does, alone or under a context.
    #[test]
    fn a_gone_file_reads_as_a_node_failure() {
        let gone = crate::storage::file_gone("File 'k' is no longer available.");
        assert!(matches!(&gone, WeftError::FileGone(said) if said == "storage: File 'k' is no longer available."), "{gone:?}");
        assert_eq!(gone.to_string(), WeftError::NodeFailed("storage: File 'k' is no longer available.".into()).to_string());
        assert!(!gone.is_run_control());
        let wrapped = Err::<(), _>(gone).node_err("reading the scan").unwrap_err();
        assert!(
            matches!(&wrapped, WeftError::NodeFailed(m) if m == "reading the scan: node failed: storage: File 'k' is no longer available."),
            "{wrapped}"
        );
    }

    #[test]
    fn input_bail_fails_with_an_input_error_carrying_the_message() {
        fn bails() -> WeftResult<()> {
            crate::input_bail!("`count` is {}, and it takes at most 10", 12);
        }
        let e = bails().unwrap_err();
        assert!(matches!(&e, WeftError::Input(m) if m == "`count` is 12, and it takes at most 10"), "{e}");
    }

    /// The run's own control flow passes through a `node_err` unchanged:
    /// a pause still pauses, a skip still skips.
    #[test]
    fn node_err_passes_the_runs_control_flow_through() {
        let controls = || {
            [
                WeftError::Suspended { token: None },
                WeftError::Cancelled,
                WeftError::WaitSkipped("skipped".into()),
                WeftError::WaitGaveUp("gave up".into()),
            ]
        };
        for (control, same) in controls().into_iter().zip(controls()) {
            let passed = Err::<(), _>(control).node_err("waiting").unwrap_err();
            assert_eq!(passed.to_string(), same.to_string(), "{same:?}");
            assert!(passed.is_run_control());
        }
        let failure = Err::<(), _>(WeftError::NodeFailed("boom".into())).node_err("waiting").unwrap_err();
        assert!(matches!(&failure, WeftError::NodeFailed(m) if m.starts_with("waiting: ")), "{failure}");
    }

    /// Wrapping a temporary failure keeps what it says about itself, and
    /// its words read as any wrapped node failure's.
    #[test]
    fn node_err_keeps_a_temporary_failure_temporary() {
        let fact = crate::retry::Temporary::maybe_done().after(std::time::Duration::from_secs(7));
        let wrapped = Err::<(), _>(fact.failure("the service answered 429")).node_err("posting the message").unwrap_err();
        assert_eq!(wrapped.temporary(), Some(&fact));
        assert_eq!(wrapped.to_string(), "node failed: posting the message: node failed: the service answered 429");
        assert_eq!(temporary("busy").temporary(), Some(&crate::retry::Temporary::nothing_done()));
        assert_eq!(temporary("busy").to_string(), node_error("busy").to_string());
        // A plain failure stays final.
        let plain = Err::<(), _>(node_error("bad input")).node_err("posting").unwrap_err();
        assert!(plain.temporary().is_none() && matches!(plain, WeftError::NodeFailed(_)));
        let outside = Err::<(), _>("boom").node_err("posting").unwrap_err();
        assert!(outside.temporary().is_none());
    }

    /// A node adding words to a failure keeps what the failure was, and
    /// an error that is no node failure comes back untouched.
    #[test]
    fn rewording_a_failure_keeps_what_it_was() {
        let fact = crate::retry::Temporary::maybe_done().after(std::time::Duration::from_secs(30));
        let busy = fact.failure("busy").reworded(|why| format!("{why}, ask less often"));
        assert_eq!((busy.to_string().as_str(), busy.temporary()), ("node failed: busy, ask less often", Some(&fact)));
        let plain = node_error("wrong").reworded(|why| format!("{why}, fix it"));
        assert!(matches!(&plain, WeftError::NodeFailed(why) if why == "wrong, fix it"), "{plain}");
        assert!(matches!(WeftError::Cancelled.reworded(|_| "x".into()), WeftError::Cancelled));
    }

    #[test]
    fn node_err_turns_none_into_a_failure_with_the_message_verbatim() {
        assert_eq!(Some(7).node_err("unused").unwrap(), 7);

        let e = None::<u32>.node_err("no messageId on a media message").unwrap_err();
        assert!(matches!(&e, WeftError::NodeFailed(m) if m == "no messageId on a media message"), "{e}");
    }
}
