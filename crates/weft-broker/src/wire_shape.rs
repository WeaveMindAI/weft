//! How the broker reads a call: one JSON reader ([`Json`]) and one query
//! reader ([`Query`]), which answer a call of another shape one way
//! (`weft_core::wire_shape`, where the answer and its status live, since
//! the worker's client reads them too).

use serde::de::DeserializeOwned;
use weft_core::wire_shape::{read_json, Unreadable};

/// What a server answers a call that did not read ([`Json`], [`Query`]):
/// it knows who may call it, and what its log says. Every refusal the
/// reader makes asks [`Self::caller`] first, so a caller the server does
/// not know only ever gets its identity refusal, and learns nothing of the
/// endpoint or its shapes (a handler that checks its caller itself, after
/// the body is read, relies on it).
pub trait AnswersUnreadable: Send + Sync {
    /// Who sent a call, as the server's log names them.
    type Caller: Send;

    /// Who sent a call carrying `headers`, or the identity refusal a
    /// caller the server does not know gets.
    fn caller(
        &self,
        headers: &axum::http::HeaderMap,
    ) -> impl std::future::Future<Output = Result<Self::Caller, axum::response::Response>> + Send;

    /// The answer to `caller`'s call to `path` whose JSON is of another
    /// shape (`why`): [`UNREADABLE_SHAPE`].
    fn other_shape(&self, caller: Self::Caller, path: &str, why: &str) -> axum::response::Response;
}

/// A server shared behind an `Arc` (the router's state) answers as the
/// server does.
impl<T: AnswersUnreadable> AnswersUnreadable for std::sync::Arc<T> {
    type Caller = T::Caller;

    async fn caller(&self, headers: &axum::http::HeaderMap) -> Result<Self::Caller, axum::response::Response> {
        T::caller(self.as_ref(), headers).await
    }

    fn other_shape(&self, caller: Self::Caller, path: &str, why: &str) -> axum::response::Response {
        T::other_shape(self.as_ref(), caller, path, why)
    }
}

/// Why the shared reader refuses a call.
enum Refusal {
    /// The body could not be read at all (past the route's limit, cut
    /// off): axum's own answer.
    Body(axum::response::Response),
    /// The body is not JSON (`400`).
    NotJson(serde_json::Error),
    /// JSON of another shape: the server's [`AnswersUnreadable::other_shape`].
    OtherShape(String),
}

/// The answer to a call carrying `headers` to `path` the reader refuses
/// for `refusal`: the server's identity refusal for a caller it does not
/// know, whatever the refusal, and the refusal for one it does.
async fn refuse<S: AnswersUnreadable>(state: &S, headers: &axum::http::HeaderMap, path: &str, refusal: Refusal) -> axum::response::Response {
    use axum::response::IntoResponse;
    let caller = match state.caller(headers).await {
        Ok(caller) => caller,
        Err(stranger) => return stranger,
    };
    match refusal {
        Refusal::Body(answer) => answer,
        Refusal::NotJson(e) => (axum::http::StatusCode::BAD_REQUEST, format!("the body of {path} is not JSON: {e}")).into_response(),
        Refusal::OtherShape(why) => state.other_shape(caller, path, &why),
    }
}

/// A JSON body, both ways: the call a handler reads (a body of another
/// shape is answered [`AnswersUnreadable::other_shape`], one that is not
/// JSON `400`, each only to a caller the server knows), or the answer it
/// sends.
#[derive(Debug, Clone)]
pub struct Json<T>(pub T);

impl<S, T> axum::extract::FromRequest<S> for Json<T>
where
    S: AnswersUnreadable,
    T: DeserializeOwned,
{
    type Rejection = axum::response::Response;

    async fn from_request(req: axum::extract::Request, state: &S) -> Result<Self, Self::Rejection> {
        use axum::response::IntoResponse;
        // The headers are kept aside for a refusal, which checks who sent
        // the call; the body is read as `Bytes` reads it, under the
        // route's body limit.
        let (mut parts, body) = req.into_parts();
        let headers = std::mem::take(&mut parts.headers);
        let path = parts.uri.path().to_string();
        let refusal = match axum::body::Bytes::from_request(axum::extract::Request::from_parts(parts, body), state).await {
            Err(rejection) => Refusal::Body(rejection.into_response()),
            Ok(bytes) => match read_json(&bytes) {
                Ok(value) => return Ok(Json(value)),
                Err(Unreadable::NotJson(e)) => Refusal::NotJson(e),
                Err(Unreadable::OtherShape(e)) => Refusal::OtherShape(e.to_string()),
            },
        };
        Err(refuse(state, &headers, &path, refusal).await)
    }
}

impl<T: serde::Serialize> axum::response::IntoResponse for Json<T> {
    fn into_response(self) -> axum::response::Response {
        axum::Json(self.0).into_response()
    }
}

/// A query string read as a `T`; one that does not read is answered
/// [`AnswersUnreadable::other_shape`], as a body of another shape is.
#[derive(Debug, Clone)]
pub struct Query<T>(pub T);

impl<S, T> axum::extract::FromRequestParts<S> for Query<T>
where
    S: AnswersUnreadable,
    T: DeserializeOwned,
{
    type Rejection = axum::response::Response;

    // The one place the broker names axum's own reader: this reader is built on it.
    #[allow(clippy::disallowed_types)]
    async fn from_request_parts(parts: &mut axum::http::request::Parts, state: &S) -> Result<Self, Self::Rejection> {
        let why = match axum::extract::Query::<T>::try_from_uri(&parts.uri) {
            Ok(axum::extract::Query(value)) => return Ok(Query(value)),
            Err(rejection) => rejection.body_text(),
        };
        Err(refuse(state, &parts.headers, parts.uri.path(), Refusal::OtherShape(why)).await)
    }
}

#[cfg(test)]
mod tests {
    use axum::extract::FromRequest;
    use axum::response::IntoResponse;
    use weft_core::wire_shape::{unreadable_shape, UNREADABLE_SHAPE};

    use super::*;

    /// Answers what does not read, naming the path, as a server would,
    /// to a caller carrying `x-known`; refuses any other `401`.
    struct Refuses;

    impl AnswersUnreadable for Refuses {
        type Caller = ();

        async fn caller(&self, headers: &axum::http::HeaderMap) -> Result<(), axum::response::Response> {
            match headers.contains_key("x-known") {
                true => Ok(()),
                false => Err((axum::http::StatusCode::UNAUTHORIZED, "who are you").into_response()),
            }
        }

        fn other_shape(&self, (): (), path: &str, why: &str) -> axum::response::Response {
            (UNREADABLE_SHAPE, unreadable_shape(&format!("{path}: {why}"))).into_response()
        }
    }

    /// A body whose raw values nest inside one another is refused: the JSON
    /// library once followed them down until the stack ran out, which
    /// aborted the whole process (RUSTSEC-2026-0650).
    #[test]
    fn a_body_of_nested_raw_values_is_refused() {
        let mut nested = "1".to_string();
        for _ in 0..20 {
            let text = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120)).replace('\\', "\\u005c").replace('"', "\\u0022");
            nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
        }
        assert!(read_json::<serde_json::Value>(nested.as_bytes()).is_err());
    }

    async fn read(body: &'static str) -> Result<Vec<u32>, (axum::http::StatusCode, String)> {
        read_as(true, body).await
    }

    async fn read_as(known: bool, body: &'static str) -> Result<Vec<u32>, (axum::http::StatusCode, String)> {
        let mut request = axum::http::Request::post("/v1/run/tag");
        if known {
            request = request.header("x-known", "1");
        }
        let request = request.body(axum::body::Body::from(body)).unwrap();
        match Json::<Vec<u32>>::from_request(request, &Refuses).await {
            Ok(Json(value)) => Ok(value),
            Err(answer) => {
                let status = answer.status();
                let body = axum::body::to_bytes(answer.into_body(), usize::MAX).await.unwrap();
                Err((status, String::from_utf8(body.to_vec()).unwrap()))
            }
        }
    }

    #[tokio::test]
    async fn a_body_of_another_shape_is_answered_by_its_server_and_one_that_is_not_json_is_a_400() {
        assert_eq!(read("[1]").await, Ok(vec![1]));
        let (status, body) = read(r#"{"a":1}"#).await.unwrap_err();
        assert_eq!(status, UNREADABLE_SHAPE);
        assert!(body.contains("/v1/run/tag: invalid type: map") && body.contains("`weft resync`"), "{body}");
        assert_eq!(read("[1,").await.unwrap_err().0, axum::http::StatusCode::BAD_REQUEST);
    }

    /// A caller the server does not know gets its identity refusal for
    /// every body that does not read, JSON or not: it never learns the
    /// endpoint reads JSON, nor what shape.
    #[tokio::test]
    async fn a_stranger_only_ever_gets_the_identity_refusal() {
        for body in ["[1,", "not json", r#"{"a":1}"#] {
            assert_eq!(read_as(false, body).await, Err((axum::http::StatusCode::UNAUTHORIZED, "who are you".into())), "{body}");
        }
        assert_eq!(read_as(false, "[1]").await, Ok(vec![1]), "a body that reads is the handler's to refuse");
    }
}
