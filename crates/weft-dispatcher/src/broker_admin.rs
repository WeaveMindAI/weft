//! The access forwards to the broker's control-plane admin surface, with
//! the broker's status class passed through verbatim, on the dispatcher's
//! line to the broker (`DispatcherState::broker_line`).

use axum::http::StatusCode;
use serde::de::DeserializeOwned;
use serde::Serialize;
use weft_broker_client::client::{turned_away, while_busy};
use weft_broker_client::line::{BrokerCall, Twice};

use crate::state::DispatcherState;

/// How long the dispatcher waits on one admin call. One stands in front of
/// every gated live call, so a broker that cannot be reached is said at
/// once (`REOPEN_WAIT`). The answer may take long, since some calls make a
/// provider round trip (a connect, a lookup); the bound on it only keeps a
/// broker that vanished mid-call from holding the caller forever.
const ADMIN_WAIT: weft_broker_client::line::CallWait = weft_broker_client::line::CallWait {
    to_send: weft_broker_client::line::REOPEN_WAIT,
    to_answer: std::time::Duration::from_secs(300),
};

/// POST one admin request and hand back the broker's answer with its
/// status class INTACT: a 4xx the broker minted for the editor (bad
/// input, reconnect-needed) must reach the editor as that status and
/// message, not collapse into a dispatcher 500. A call the broker turns
/// away busy with nothing of it run is sent again until it is answered
/// (`weft_broker_client::client::while_busy`), so a busy database is a
/// wait, never an error the person sees. The 500s minted here are the
/// transport faults (the broker unreachable) and [`refused`]'s.
/// `call` is declared with the other broker calls
/// (`weft_broker_client::protocol`), saying whether it is sent again when
/// its line breaks under it.
pub async fn forward_json<Req: Serialize, Resp: DeserializeOwned>(
    state: &DispatcherState,
    call: BrokerCall,
    body: &Req,
) -> Result<Resp, (StatusCode, String)> {
    let path = call.path;
    let internal = |e: String| {
        tracing::error!(target: "weft_dispatcher::broker_admin", "broker admin {path}: {e}");
        (StatusCode::INTERNAL_SERVER_ERROR, "broker unreachable".to_string())
    };
    let body = serde_json::to_vec(body).map_err(|e| internal(format!("encode the call: {e}")))?;
    let answer = while_busy(path, turned_away, || state.broker_line.call(call, &body, ADMIN_WAIT))
        .await
        .map_err(|e| internal(format!("{e:#}")))?;
    if !answer.status.is_success() {
        return Err(refused(call, answer.status, String::from_utf8_lossy(&answer.body).into_owned()));
    }
    serde_json::from_slice::<Resp>(&answer.body).map_err(|e| internal(format!("decode answer: {e}")))
}

/// The broker's refusal of `call`, as whoever asked the install hears it.
/// A 503 that reaches here is no longer one that says nothing ran
/// ([`turned_away`]'s are sent again): the broker lost its database half
/// way. A client sends a 503 again as it is
/// (`weft_core::install::asks_again`), so a call that is not safe twice
/// answers a 500 instead.
// SYNC: the 503 of a lost connection <-> crates/weft-broker/src/handlers.rs (database_unreached)
fn refused(call: BrokerCall, status: StatusCode, message: String) -> (StatusCode, String) {
    if status != StatusCode::SERVICE_UNAVAILABLE || call.twice == Twice::Harmless {
        return (status, message);
    }
    tracing::error!(target: "weft_dispatcher::broker_admin", path = call.path, %message, "the broker could not say whether a call went through");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("the install could not finish this, and it may or may not have gone through: look at where things stand before asking again ({message})"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The broker's 503 passes as it is only for a call that may be sent
    /// again; every other refusal passes whole.
    #[test]
    fn a_lost_write_is_never_passed_on_as_a_503() {
        let said = |twice, status| refused(BrokerCall { path: "/v1/x", twice }, status, "why".into());
        let (status, message) = said(Twice::NotSafe, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(message.contains("may or may not have gone through"), "{message}");
        assert_eq!(said(Twice::Harmless, StatusCode::SERVICE_UNAVAILABLE), (StatusCode::SERVICE_UNAVAILABLE, "why".into()));
        assert_eq!(said(Twice::NotSafe, StatusCode::CONFLICT), (StatusCode::CONFLICT, "why".into()));
    }
}
