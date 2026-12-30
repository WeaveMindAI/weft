//! HttpRequest: generic outbound HTTP client. Enough for REST APIs
//! whose auth is one key in one header (the optional `connection`);
//! anything richer gets its own node.

use std::collections::HashMap;

use async_trait::async_trait;
use reqwest::header::{CONTENT_DISPOSITION, CONTENT_TYPE};
use reqwest::Method;
use serde_json::Value;

use weft::access::client::{self, body_error};
use weft::storage::{self, diff::is_text_mime, StorageScope};
use weft::{Access, RunContext, Node, NodeErrExt, NodeManifest, StorageHandle, WeftResult, WeftType};
use weft::node::NodeOutput;

#[derive(NodeManifest)]
pub struct HttpRequestNode;

/// The `method` select's options.
#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum HttpMethod {
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Head,
    Options,
}

impl From<HttpMethod> for Method {
    fn from(method: HttpMethod) -> Self {
        match method {
            HttpMethod::Get => Method::GET,
            HttpMethod::Post => Method::POST,
            HttpMethod::Put => Method::PUT,
            HttpMethod::Patch => Method::PATCH,
            HttpMethod::Delete => Method::DELETE,
            HttpMethod::Head => Method::HEAD,
            HttpMethod::Options => Method::OPTIONS,
        }
    }
}

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for HttpRequestNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        // A failure is no answer at all or an unreadable body. An answer
        // with any status is a success: `status` and `ok` say it. On a node
        // with `_retry`, one that says "not now" is asked again while a
        // try is left; the last try hands out what it got.
        let url: String = ctx.inputs.get("url")?;
        let method: HttpMethod = ctx.inputs.get("method")?;

        // A secret in the body or the headers (a caller's credential passed
        // on) is revealed into the request alone, where the input's type
        // declares it: the run's record keeps its marker. One the type does
        // not declare fails the node rather than going out as its marker.
        let body: Option<Value> = match ctx.inputs.opt::<Value>("body")? {
            Some(body) => Some(ctx.reveal_input("body", body).await?),
            None => None,
        };
        // Revealed, every value is a String.
        let headers: HashMap<String, String> = match ctx.inputs.opt::<Value>("headers")? {
            Some(headers) => serde_json::from_value(ctx.reveal_input("headers", headers).await?).node_err("the revealed headers")?,
            None => HashMap::new(),
        };

        // A connection carries a key and the header it goes in, so a
        // key never sits in plain `headers` (which travel the journal
        // and show in the inspector). Its recipe sets the header itself;
        // the node reads only the non-secret header NAME, to refuse the
        // same header written twice.
        let connection: Option<Access> = ctx.inputs.opt("connection")?;
        let (client, auth_header) = match &connection {
            Some(access) => {
                let opened = ctx.open(access).await?;
                (opened.client().clone(), Some(opened.value("header")?.to_string()))
            }
            None => (ctx.http(), None),
        };

        let mut req = client.request(method.into(), &url);
        for (k, v) in headers {
            if auth_header.as_deref().is_some_and(|h| h.eq_ignore_ascii_case(&k)) {
                weft::input_bail!("'{k}' is set both in `headers` and by the connection; drop it from `headers`");
            }
            req = req.header(k, v);
        }
        if let Some(b) = body {
            req = req.json(&b);
        }

        let resp = client::send(req, "send the request").await?;
        let status = resp.status();
        if let Some(fact) = weft::retry::of_busy_answer(&resp) {
            return Err(fact.failure(format!("the service answered {status}")));
        }
        let out = NodeOutput::new().set("status", status.as_u16()).set("ok", status.is_success());
        let content_type = resp.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_string);
        let filename = resp
            .headers()
            .get(CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .and_then(storage::filename_from_disposition)
            .unwrap_or_else(|| storage::filename_from_url(&url));
        let files = ctx.storage(StorageScope::Run);
        let out = match content_type {
            // A body that says it is not text is bytes, and decoding it
            // as text would corrupt it: it is stored whole, as a file.
            Some(ct) if !is_text_mime(&ct) => {
                let mime = storage::normalize_content_type(Some(&ct));
                let file = files
                    .put_stream(storage::response_stream(resp), &mime, &filename, None)
                    .await?;
                out.set("file", file)
            }
            Some(ct) => {
                let text = resp.text().await.map_err(|e| body_error("http body read", e))?;
                let mime = storage::normalize_content_type(Some(&ct));
                text_out(&ctx, &files, out, text, &mime, &filename).await?
            }
            // A body that names no type is text when it reads as text,
            // and a file otherwise, typed by its first bytes.
            None => {
                let bytes = resp.bytes().await.map_err(|e| body_error("http body read", e))?;
                match std::str::from_utf8(&bytes) {
                    Ok(text) => text_out(&ctx, &files, out, text.to_string(), "text/plain", &filename).await?,
                    Err(_) => {
                        let mime = storage::sniff_mime(&bytes).unwrap_or("application/octet-stream");
                        out.set("file", files.put(bytes, mime, &filename, None).await?)
                    }
                }
            }
        };
        ctx.pulse_downstream(out).await
    }
}

/// A text response onto the output: on `body` when it fits a wire,
/// else stored whole in `files` and sent on `file` as `mime`, the way a
/// response that is not text always goes. Cutting
/// it would hand on half a JSON document as if it were the answer.
/// When `file` is not wired, a `body` that is wired has to be told why
/// nothing came, and with neither wired nobody reads the text at all.
async fn text_out(
    ctx: &RunContext,
    files: &StorageHandle,
    out: NodeOutput,
    raw: String,
    mime: &str,
    filename: &str,
) -> WeftResult<NodeOutput> {
    let body = text_body(&raw, &ctx.output_type("body")?);
    let Some(weight) = storage::over_wire(&body) else {
        // A stored-file object names a key or an address: taken from a
        // server's answer, it would point the program at a file of this
        // project, or have the worker fetch any URL. Stored whole on
        // `file` below, the same text is only bytes.
        if weft::storage::media::holds_file_marker(&body) {
            weft::node_bail!(
                "the response carries a stored-file object, which a response never may: a file comes back \
                 on `file`, as the bytes it is"
            );
        }
        return Ok(out.set("body", body));
    };
    if !ctx.is_output_wired("file") {
        if ctx.is_output_wired("body") {
            weft::node_bail!(
                "the response body weighs {weight}, so `body` cannot carry it. Wire `file`: a body \
                 that big comes out there whole, as a stored file"
            );
        }
        return Ok(out);
    }
    let file = files.put(raw.into_bytes(), mime, filename, None).await?;
    Ok(out.set("file", file))
}

/// A text body as the `body` output, read the way the type declared on
/// `body` asks: a JSON list or object the type takes comes out as that
/// structure (an object under the default `JsonDict | String`, a list or
/// an object under `Json`); anything else is the verbatim text while the
/// type takes text (an array under the default, `"done"` with its quotes,
/// every response under `String`); and a type that takes no text gets the
/// parsed JSON, which the emit holds to it, so a response of the wrong
/// shape fails naming the field (`-> (body: Verdict)` meeting
/// `{"score": "high"}`).
fn text_body(raw: &str, declared: &WeftType) -> Value {
    let text = Value::String(raw.to_string());
    let Ok(parsed) = serde_json::from_str::<Value>(raw) else {
        return text;
    };
    let as_structure = (parsed.is_object() || parsed.is_array()) && declared.accepts_runtime_value(&parsed);
    if !as_structure && declared.accepts_runtime_value(&text) {
        return text;
    }
    parsed
}
