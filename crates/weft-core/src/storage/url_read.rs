//! Reading a file that lives at a URL, and fetching one into storage:
//! the one implementation behind a worker's reads and the fake test
//! rig's, so a node tested on canned answers reads what it reads for
//! real.

use futures::{StreamExt as _, TryStreamExt as _};

use super::{ByteRange, ByteStream, StoredFileMeta, FIRST_FILE_VERSION};
use crate::error::{WeftError, WeftResult};

/// GET `url` through `http` and hand back what a read of a file there
/// answers: its facts and its bytes, `range` of them when one is asked.
///
/// A byte range goes out as a `Range` header, so a piecewise read never
/// buffers the whole resource; a server that ignores it answers 200
/// with everything, and that body is sliced here. The answer's own
/// `Content-Type` wins over `declared_mime`, which stands only when the
/// server gives none. The size is the whole file's, read off the answer
/// (a URL's declared size is often 0): a whole body's `Content-Length`,
/// or a part's `Content-Range` total, and `declared_size` only when the
/// server says neither.
pub async fn read_url(
    http: &reqwest_middleware::ClientWithMiddleware,
    url: &str,
    declared_mime: &str,
    declared_filename: &str,
    declared_size: u64,
    range: Option<ByteRange>,
) -> WeftResult<(StoredFileMeta, ByteStream)> {
    // A file at a URL is not in storage: nothing versions it, and
    // nothing edits it.
    let meta = |mime_type: String, size_bytes: u64| StoredFileMeta {
        key: String::new(),
        mime_type,
        size_bytes,
        filename: declared_filename.to_string(),
        expires_at_unix: None,
        keep_ttl_secs: None,
        created_at_unix: 0,
        version: FIRST_FILE_VERSION,
    };
    let mut req = http.get(url);
    if let Some(r) = range {
        let header = match r.end {
            Some(e) if e < r.start => {
                return Err(WeftError::NodeFailed(format!("invalid byte range: end {e} precedes start {}", r.start)));
            }
            // Nothing to read, so nothing is asked: the size is the
            // declared one, the only one known without a request.
            Some(e) if e == r.start => {
                return Ok((meta(declared_mime.to_string(), declared_size), super::bytes_stream(bytes::Bytes::new())));
            }
            Some(e) => format!("bytes={}-{}", r.start, e - 1),
            None => format!("bytes={}-", r.start),
        };
        req = req.header("range", header);
    }
    let resp = fetched(req, url).await?;
    let ct = resp.headers().get("content-type").and_then(|v| v.to_str().ok());
    let mime = match ct {
        Some(ct) => super::normalize_content_type(Some(ct)),
        None => declared_mime.to_string(),
    };
    // A part is read from where it starts: a server may answer more
    // than was asked (rounded to its blocks), never a later start.
    let (size, body_starts_at) = match resp.status() {
        reqwest::StatusCode::PARTIAL_CONTENT => {
            let Some((starts_at, total)) =
                resp.headers().get("content-range").and_then(|v| v.to_str().ok()).and_then(content_range)
            else {
                return Err(WeftError::NodeFailed(format!("fetch {url}: a partial answer with no readable Content-Range")));
            };
            (total.unwrap_or(declared_size), starts_at)
        }
        _ => (resp.content_length().unwrap_or(declared_size), 0),
    };
    let range = match range {
        Some(r) if body_starts_at > r.start => {
            return Err(WeftError::NodeFailed(format!(
                "fetch {url}: asked for bytes from {}, the server answered from {body_starts_at}",
                r.start
            )));
        }
        Some(r) => Some(ByteRange { start: r.start - body_starts_at, end: r.end.map(|e| e - body_starts_at) }),
        None => None,
    };
    let stream = body_of(resp);
    match range {
        Some(range) => Ok((meta(mime, size), slice_to_range(stream, range))),
        None => Ok((meta(mime, size), stream)),
    }
}

/// What a fetch of a URL into storage stores, read off the answer.
pub struct Fetched {
    pub mime_type: String,
    pub filename: String,
    /// The body's size when the answer states one (`Content-Length`),
    /// so the whole quota charge happens before the first byte moves.
    pub size: Option<u64>,
    pub bytes: ByteStream,
}

/// GET `url` through `http` for storing: the caller's stated type wins
/// over what the server says; its name wins too, then whatever the
/// server calls the file (a media route serving `/media/<id>` still
/// says `voice.ogg` in its `Content-Disposition`), the URL last. The
/// body is a stream, never buffered whole.
pub async fn fetch_url(
    http: &reqwest_middleware::ClientWithMiddleware,
    url: &str,
    mime: Option<&str>,
    filename: Option<&str>,
) -> WeftResult<Fetched> {
    let resp = fetched(http.get(url), url).await?;
    let mime_type = match mime {
        Some(mime) => mime.to_string(),
        None => super::normalize_content_type(resp.headers().get("content-type").and_then(|v| v.to_str().ok())),
    };
    let filename = filename
        .filter(|f| !f.is_empty())
        .map(String::from)
        .or_else(|| {
            resp.headers()
                .get(reqwest::header::CONTENT_DISPOSITION)
                .and_then(|v| v.to_str().ok())
                .and_then(super::filename_from_disposition)
        })
        .unwrap_or_else(|| super::filename_from_url(url));
    Ok(Fetched { mime_type, filename, size: resp.content_length(), bytes: body_of(resp) })
}

/// The bytes of `resp`, a file fetched with a GET: one that stops arriving
/// says so, and that asking again can bring it.
fn body_of(resp: reqwest::Response) -> ByteStream {
    Box::pin(resp.bytes_stream().map_err(|e| crate::retry::Lost::fetching("fetch stream", e)))
}

/// The answer to `req`, a GET of `url`, or why there is none: the call
/// failed (an address weft refuses reads as that refusal), or the
/// server answered an error.
async fn fetched(req: reqwest_middleware::RequestBuilder, url: &str) -> WeftResult<reqwest::Response> {
    let resp = req
        .send()
        .await
        .map_err(|e| match e {
            reqwest_middleware::Error::Reqwest(e) => {
                let e = e.without_url();
                crate::retry::failed_call(&e, false, format!("fetch {url}: {e}"), WeftError::NodeFailed)
            }
            refused => WeftError::NodeFailed(format!("fetch {url}: {}", crate::access::client::send_error(refused))),
        })?;
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let headers = resp.headers().clone();
    let body = resp.text().await.unwrap_or_default();
    let message = format!("fetch {url} returned {status}: {}", crate::truncate_user_string(&body, 512));
    Err(crate::retry::failed_answer(status, &headers, &body, false, message, WeftError::NodeFailed))
}

/// Where a partial answer's body starts in the whole resource, and the
/// whole resource's size when the server knows it, read off its
/// `Content-Range` (`bytes 6-11/40`, `bytes 6-11/*`).
fn content_range(header: &str) -> Option<(u64, Option<u64>)> {
    let (unit, rest) = header.trim().split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (span, total) = rest.split_once('/')?;
    let (start, _) = span.split_once('-')?;
    let total = match total.trim() {
        "*" => None,
        total => Some(total.parse().ok()?),
    };
    Some((start.trim().parse().ok()?, total))
}

/// Only `range` out of a stream of the resource from its first byte, for a
/// server that ignored the Range header or answered more than was asked
/// (the range is then counted from where the answer starts). Chunks before
/// the range are dropped, the edge chunks trimmed, and the stream ends at
/// the range's end without downloading the rest.
fn slice_to_range(stream: ByteStream, range: ByteRange) -> ByteStream {
    let end = range.end.unwrap_or(u64::MAX);
    let sliced = stream.scan(0u64, move |at, chunk| {
        std::future::ready(match chunk {
            Err(e) => Some(Err(e)),
            Ok(_) if *at >= end => None,
            Ok(chunk) => {
                let chunk_start = *at;
                *at += chunk.len() as u64;
                let len = chunk.len() as u64;
                let from = range.start.saturating_sub(chunk_start).min(len);
                let to = end.saturating_sub(chunk_start).min(len).max(from);
                Some(Ok(chunk.slice(from as usize..to as usize)))
            }
        })
    });
    Box::pin(sliced.try_filter(|chunk| std::future::ready(!chunk.is_empty())))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The slice of a whole body holds across chunk edges: a range that
    /// starts in one chunk and ends in another, and one inside a single
    /// chunk; the stream stops at the range's end.
    #[tokio::test]
    async fn a_whole_body_is_sliced_to_the_range_across_chunks() {
        let slice = |start, end| async move {
            let chunks = ["bytes ", "behind ", "the link"].map(|c| Ok::<_, std::io::Error>(bytes::Bytes::from_static(c.as_bytes())));
            let whole: ByteStream = Box::pin(futures::stream::iter(chunks));
            crate::storage::collect_stream(slice_to_range(whole, ByteRange { start, end })).await.unwrap()
        };
        assert_eq!(&slice(3, Some(9)).await[..], b"es beh");
        assert_eq!(&slice(7, Some(10)).await[..], b"ehi");
        assert_eq!(&slice(13, None).await[..], b"the link");
        assert_eq!(&slice(0, Some(21)).await[..], b"bytes behind the link");
    }

    #[test]
    fn a_content_range_names_where_the_part_starts_and_the_whole_size() {
        assert_eq!(content_range("bytes 6-11/40"), Some((6, Some(40))));
        assert_eq!(content_range("Bytes 6-11/*"), Some((6, None)));
        assert_eq!(content_range("items 6-11/40"), None);
    }
}
