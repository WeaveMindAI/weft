//! The concrete provider meters, one module per provider. Adding a provider
//! is a file here (ending in its own `register_meter!` line) plus its
//! `pub mod` line below; the registry collects the registrations at link
//! time, so there is nothing central to edit.
//! The shared toolkit these build on (the [`ProviderMeter`](crate::ProviderMeter)
//! trait, the route classification, the SSE line scanner) lives at the crate
//! root. The response tap a meter declares its reading on lives here:
//! [`JsonBodyObservation`], for a JSON answer or a stream of them.

pub mod elevenlabs;
pub mod exa;
pub mod fal;
pub mod firecrawl;
pub mod mistral;
pub mod openrouter;

use crate::{CallObservation, MeasuredCost, ObservedCall};

/// What an HTTP status alone says about money, for a call whose amount
/// the provider does not state.
///
/// Every meter needs this and each one was writing it out again, which
/// is how two of them ended up on the wrong side of the 5xx rule. Three
/// outcomes, and only one of them is zero:
///
/// - 2xx: the call went through, so the caller prices it.
/// - 5xx: NOT a refusal. The provider may well have done the work and
///   billed for it, and the error came from a gateway in front of a
///   generation that already existed. Zero would claim the call was
///   free, so the honest record is that nobody knows.
/// - any other non-2xx: the provider refused before doing anything, so
///   nothing was billed and zero is a fact rather than a guess.
pub enum StatusVerdict {
    /// The call went through; the caller works out the amount.
    Accepted,
    /// Refused before any work: a known zero.
    KnownZero,
    /// Neither: the work may have run and spent.
    Unknown,
}

/// [`StatusVerdict`] for one status code.
pub fn verdict_for_status(status: u16) -> StatusVerdict {
    match status {
        200..=299 => StatusVerdict::Accepted,
        500..=599 => StatusVerdict::Unknown,
        _ => StatusVerdict::KnownZero,
    }
}

/// The cost a non-2xx status books on its own, or `None` when the status
/// says the call went through and the caller must price it.
///
/// `what` names the act in the provider's own words ("the scrape", "the
/// crawl submit"), and lands in the trail's resolution line.
pub fn cost_from_status(status: u16, what: &str) -> Option<MeasuredCost> {
    match verdict_for_status(status) {
        StatusVerdict::Accepted => None,
        StatusVerdict::KnownZero => Some(MeasuredCost {
            amount_usd: Some(0.0),
            model: None,
            metadata: serde_json::json!({
                "resolution": format!("the provider refused {what} ({status}), which spends nothing"),
                "status": status,
            }),
        }),
        StatusVerdict::Unknown => Some(MeasuredCost {
            amount_usd: None,
            model: None,
            metadata: serde_json::json!({
                "resolution": format!(
                    "the provider answered {status}, so whether {what} ran is unknown, and so is \
                     what it spent"
                ),
                "status": status,
            }),
        }),
    }
}

/// The response tap every meter shares, for an answer that is one JSON
/// document, a stream of them (server-sent events, `data: {json}`
/// lines), or either depending on what the caller asked for. The body's
/// first byte that is not whitespace says which: one no JSON value
/// starts with is a stream, read one `data:` line at a time, so the tap
/// holds one line however long the stream runs. A document is buffered
/// up to the cap ([`Self::document_cap`]) and read as a stream of one
/// frame.
///
/// Told nothing, it observes the whole parsed document (null for a
/// stream, which has no one document). A meter that reads more, or less,
/// DECLARES it rather than writing its own tap, and observes just what it
/// declared: [`Self::seed`] carries facts known before the answer,
/// [`Self::field`] keeps the LAST thing any frame said at a JSON pointer
/// (a usage block only the final frame carries, or that grows frame by
/// frame), [`Self::first_field`] the FIRST (an id every frame repeats),
/// [`Self::header_f64`] reads a number off a header, and
/// [`Self::note_outcome`] adds the status and what was lost. A frame says
/// something at a pointer when the value there is neither null nor an
/// empty string. A `data:` line that is not JSON (`[DONE]`) is passed
/// over.
///
/// What was lost is never guessed. A document past the cap is not
/// parsed, whatever arrives after, so a fragment that happens to read as
/// one books no figure: the whole document and every `field` observe
/// null. A `first_field` naming a top-level string (`/id`) is still read
/// from the document's front as text, since an id sits there and is what
/// a later lookup of the charge needs, and a header still carries its
/// figure, being read before any of the body arrives. A stream line past
/// 1 MiB is dropped whole. Either sets `truncated` in the outcome.
pub struct JsonBodyObservation {
    status: u16,
    mode: BodyMode,
    document_cap: usize,
    truncated: bool,
    seed: serde_json::Map<String, serde_json::Value>,
    fields: Vec<DeclaredField>,
    headers_f64: Vec<(&'static str, &'static str)>,
    header_values: serde_json::Map<String, serde_json::Value>,
    note_outcome: bool,
    /// Observe what was declared instead of the whole parsed document.
    /// Set by any declaration.
    shaped: bool,
}

/// One declared field and what the frames said at it so far.
struct DeclaredField {
    key: &'static str,
    pointer: &'static str,
    keep: Keep,
    value: serde_json::Value,
}

#[derive(Clone, Copy, PartialEq)]
enum Keep {
    First,
    Last,
}

enum BodyMode {
    /// No byte but whitespace has arrived yet.
    Sniffing,
    Document(Vec<u8>),
    Stream(crate::sse::DataLineScanner),
}

/// Far above any billing envelope these providers answer with; a
/// document past it is not read, and the cost resolves as unknown.
const JSON_BODY_CAP: usize = 4 * 1024 * 1024;

/// How much of an over-cap document's front a `first_field` is read
/// from.
const DOCUMENT_FRONT: usize = 4096;

impl Default for JsonBodyObservation {
    fn default() -> Self {
        Self::new()
    }
}

impl JsonBodyObservation {
    pub fn new() -> Self {
        Self {
            status: 0,
            mode: BodyMode::Sniffing,
            document_cap: JSON_BODY_CAP,
            truncated: false,
            seed: serde_json::Map::new(),
            fields: Vec::new(),
            headers_f64: Vec::new(),
            header_values: serde_json::Map::new(),
            note_outcome: false,
            shaped: false,
        }
    }

    /// Facts the meter already knows (the model it asked for, the route
    /// it called), carried through to the observation.
    ///
    /// Takes a map rather than a `Value` so a meter cannot hand this a
    /// string or an array and have it quietly drop, surfacing later as
    /// an empty field inside `fold_report`.
    pub fn seed(mut self, seed: serde_json::Map<String, serde_json::Value>) -> Self {
        self.seed.extend(seed);
        self.shaped = true;
        self
    }

    /// Observe under `key` the LAST thing a frame said at `pointer`
    /// (JSON-pointer syntax: `/request_id`, `/usage/cost`). A document
    /// is one frame, so on one it is what the document says there.
    pub fn field(self, key: &'static str, pointer: &'static str) -> Self {
        self.declared(key, pointer, Keep::Last)
    }

    /// Observe under `key` the FIRST thing a frame said at `pointer`.
    pub fn first_field(self, key: &'static str, pointer: &'static str) -> Self {
        self.declared(key, pointer, Keep::First)
    }

    fn declared(mut self, key: &'static str, pointer: &'static str, keep: Keep) -> Self {
        self.fields.push(DeclaredField { key, pointer, keep, value: serde_json::Value::Null });
        self.shaped = true;
        self
    }

    /// Observe a header's value as a number under `key`. A header that
    /// is missing, unparseable, negative or not finite observes null,
    /// never a guess.
    pub fn header_f64(mut self, header: &'static str, key: &'static str) -> Self {
        self.headers_f64.push((header, key));
        self.shaped = true;
        self
    }

    /// Add `accepted` (a 2xx answer), `interrupted` (the answer was cut)
    /// and `truncated` (part of it was too large to read) as fields of
    /// the observation.
    pub fn note_outcome(mut self) -> Self {
        self.note_outcome = true;
        self.shaped = true;
        self
    }

    /// The most a document may weigh and still be parsed (4 MiB unless
    /// set). Set it for a route whose documents are large.
    pub fn document_cap(mut self, bytes: usize) -> Self {
        self.document_cap = bytes;
        self
    }

    /// Take what `frame` says at each declared pointer.
    fn ingest(fields: &mut [DeclaredField], frame: &serde_json::Value) {
        for field in fields {
            if field.keep == Keep::First && !field.value.is_null() {
                continue;
            }
            match frame.pointer(field.pointer) {
                None | Some(serde_json::Value::Null) => {}
                Some(serde_json::Value::String(text)) if text.is_empty() => {}
                Some(said) => field.value = said.clone(),
            }
        }
    }
}

/// Whether a JSON value can start with `first`. No line of an event
/// stream does (`data:`, `event:`, `id:`, `retry:`, a `:` comment).
fn starts_a_document(first: u8) -> bool {
    matches!(first, b'{' | b'[' | b'"' | b'-' | b'0'..=b'9' | b't' | b'f' | b'n')
}

impl CallObservation for JsonBodyObservation {
    fn on_status(&mut self, status: u16) {
        self.status = status;
    }
    fn on_headers(&mut self, headers: &http::HeaderMap) {
        for (header, key) in &self.headers_f64 {
            self.header_values.insert((*key).to_string(), serde_json::json!(header_number(headers, header)));
        }
    }
    fn on_chunk(&mut self, mut bytes: &[u8]) {
        if let BodyMode::Sniffing = self.mode {
            bytes = bytes.trim_ascii_start();
            let Some(first) = bytes.first() else { return };
            self.mode = match starts_a_document(*first) {
                true => BodyMode::Document(Vec::new()),
                false => BodyMode::Stream(crate::sse::DataLineScanner::new()),
            };
        }
        match &mut self.mode {
            BodyMode::Sniffing => unreachable!("the mode is decided above once a byte arrived"),
            BodyMode::Document(buffer) => {
                // What does not fit is dropped and the document is never
                // parsed (`end`), so no later chunk can complete a
                // fragment that happens to read as one.
                let room = self.document_cap.saturating_sub(buffer.len());
                if bytes.len() > room {
                    self.truncated = true;
                }
                buffer.extend_from_slice(&bytes[..bytes.len().min(room)]);
            }
            BodyMode::Stream(scanner) => {
                let fields = &mut self.fields;
                scanner.feed(bytes, |payload| {
                    if let Ok(frame) = serde_json::from_str::<serde_json::Value>(payload) {
                        Self::ingest(fields, &frame);
                    }
                });
            }
        }
    }
    fn end(mut self: Box<Self>, interrupted: bool) -> ObservedCall {
        let mut whole = serde_json::Value::Null;
        match &self.mode {
            BodyMode::Sniffing => {}
            BodyMode::Document(buffer) if !self.truncated => {
                whole = serde_json::from_slice(buffer).unwrap_or(serde_json::Value::Null);
                Self::ingest(&mut self.fields, &whole);
            }
            BodyMode::Document(buffer) => {
                let front = String::from_utf8_lossy(&buffer[..buffer.len().min(DOCUMENT_FRONT)]);
                for field in self.fields.iter_mut().filter(|field| field.keep == Keep::First) {
                    let Some(name) = field.pointer.strip_prefix('/').filter(|name| !name.contains(['/', '~'])) else {
                        continue;
                    };
                    if let Some(found) = string_field_in_front(&front, name) {
                        field.value = serde_json::Value::String(found);
                    }
                }
            }
            BodyMode::Stream(scanner) => self.truncated = scanner.overflowed(),
        }
        if !self.shaped {
            return ObservedCall { interrupted, status: self.status, data: whole };
        }
        let mut data = serde_json::Value::Object(self.seed);
        for (key, value) in self.header_values {
            data[key] = value;
        }
        for field in self.fields {
            data[field.key] = field.value;
        }
        if self.note_outcome {
            data["accepted"] = serde_json::json!((200..300).contains(&self.status));
            data["interrupted"] = serde_json::json!(interrupted);
            data["truncated"] = serde_json::json!(self.truncated);
        }
        ObservedCall { interrupted, status: self.status, data }
    }
}

/// A header's value as a number: `None` when it is missing, unparseable,
/// negative or not finite.
fn header_number(headers: &http::HeaderMap, header: &str) -> Option<f64> {
    headers
        .get(header)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|n| n.is_finite() && *n >= 0.0)
}

/// `"field": "value"` read out of the front of a JSON document that was
/// too large to parse whole. Textual on purpose: the front is not a
/// complete document. A value holding an escape is passed over, since
/// reading it would need the parser this stands in for.
fn string_field_in_front(text: &str, field: &str) -> Option<String> {
    let needle = format!("\"{field}\"");
    let at = text.find(&needle)? + needle.len();
    let rest = text[at..].trim_start().strip_prefix(':')?.trim_start();
    let rest = rest.strip_prefix('"')?;
    let end = rest.find('"')?;
    let value = &rest[..end];
    (!value.is_empty() && !value.contains('\\')).then(|| value.to_string())
}

#[cfg(test)]
mod stream_observation_tests {
    use super::*;

    fn declared() -> JsonBodyObservation {
        JsonBodyObservation::new()
            .seed(serde_json::Map::from_iter([("route".to_string(), serde_json::json!("chat"))]))
            .first_field("id", "/id")
            .field("usage", "/usage")
            .header_f64("x-acme-cost-usd", "costUsd")
            .note_outcome()
    }

    fn observe(obs: JsonBodyObservation, chunks: &[&[u8]], interrupted: bool) -> ObservedCall {
        let mut obs: Box<dyn CallObservation> = Box::new(obs);
        obs.on_status(200);
        let mut headers = http::HeaderMap::new();
        headers.insert("x-acme-cost-usd", http::HeaderValue::from_static("0.25"));
        obs.on_headers(&headers);
        for chunk in chunks {
            obs.on_chunk(chunk);
        }
        obs.end(interrupted)
    }

    /// A stream is read frame by frame, across chunk boundaries: the
    /// first id, the last usage, with the seed, the header and the
    /// outcome beside them.
    #[test]
    fn a_stream_observes_the_first_and_the_last_thing_its_frames_said() {
        let stream = concat!(
            ": keep-alive\n\n",
            "data: {\"id\":\"gen-1\",\"usage\":null}\n\n",
            "data: {\"id\":\"gen-2\",\"usage\":{\"cost\":0.1}}\n\n",
            "data: {\"id\":\"\",\"usage\":{\"cost\":0.3}}\n\n",
            "data: [DONE]\n\n",
        )
        .as_bytes();
        let got = observe(declared(), &[&stream[..30], &stream[30..71], &stream[71..]], false);
        assert_eq!(
            got.data,
            serde_json::json!({
                "route": "chat", "costUsd": 0.25, "id": "gen-1", "usage": { "cost": 0.3 },
                "accepted": true, "interrupted": false, "truncated": false
            })
        );
    }

    /// The same declarations read a one-document answer, so a route that
    /// streams only when asked needs one observation.
    #[test]
    fn a_single_document_observes_the_same_fields() {
        let got = observe(declared(), &[b"  {\"id\":\"gen-9\",", b"\"usage\":{\"cost\":0.5}}"], false);
        assert_eq!(got.data["id"], serde_json::json!("gen-9"));
        assert_eq!(got.data["usage"], serde_json::json!({ "cost": 0.5 }));
        assert_eq!(got.data["truncated"], serde_json::json!(false));
    }

    /// A stream cut before the frame that carries the charge observes
    /// null for it, and says it was cut: nothing is guessed.
    #[test]
    fn what_a_cut_stream_never_said_observes_null() {
        let got = observe(declared(), &[b"data: {\"id\":\"gen-1\"}\n\ndata: {\"usa"], true);
        assert_eq!(got.data["id"], serde_json::json!("gen-1"));
        assert_eq!(got.data["usage"], serde_json::Value::Null);
        assert_eq!(got.data["interrupted"], serde_json::json!(true));
        assert!(got.interrupted);
    }

    /// A document past the cap is never parsed: its last-said fields
    /// observe null and `truncated` says why, while a first field naming
    /// a top-level string is still read from its front.
    #[test]
    fn an_over_cap_document_keeps_its_id_and_nothing_else() {
        let head = br#"{"id":"gen-big","usage":{"cost":0.2},"text":""#;
        let got = observe(declared().document_cap(64), &[head, &[b'x'; 64], br#""}"#], false);
        assert_eq!(got.data["id"], serde_json::json!("gen-big"));
        assert_eq!(got.data["usage"], serde_json::Value::Null, "no figure is read from a body not seen whole");
        assert_eq!(got.data["truncated"], serde_json::json!(true));
    }

    /// Declaring nothing observes the whole document, whatever JSON value
    /// it is, and nothing for a stream: no frame is the answer.
    #[test]
    fn with_nothing_declared_the_whole_document_is_the_data() {
        for (body, whole) in [(" {\"a\":\"\"}", serde_json::json!({ "a": "" })), ("[1,2]", serde_json::json!([1, 2])), ("true", serde_json::json!(true))] {
            assert_eq!(observe(JsonBodyObservation::new(), &[body.as_bytes()], false).data, whole);
        }
        let streamed = observe(JsonBodyObservation::new(), &[b"data: {\"a\":1}\n\n"], false);
        assert_eq!(streamed.data, serde_json::Value::Null);
    }
}

#[cfg(test)]
mod declared_observation_tests {
    use super::*;

    fn run(obs: Box<dyn CallObservation>, headers: &[(&str, &str)], body: &str, status: u16) -> ObservedCall {
        let mut obs = obs;
        obs.on_status(status);
        let mut map = http::HeaderMap::new();
        for (k, v) in headers {
            map.insert(
                http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                http::HeaderValue::from_str(v).unwrap(),
            );
        }
        obs.on_headers(&map);
        obs.on_chunk(body.as_bytes());
        obs.end(false)
    }

    /// A meter declares what it reads; the tap does the reading, so the
    /// cap can never be forgotten.
    #[test]
    fn a_declared_observation_lifts_the_header_the_fields_and_the_outcome() {
        let obs = Box::new(
            JsonBodyObservation::new()
                .seed(serde_json::Map::from_iter([("model".to_string(), serde_json::json!("m1"))]))
                .header_f64("x-fal-billable-units", "billableUnits")
                .field("requestId", "/request_id")
                .field("computeSeconds", "/metrics/inference_time")
                .note_outcome(),
        );
        let got = run(obs, &[("x-fal-billable-units", "2.5")], r#"{"request_id":"r1","metrics":{"inference_time":1.5}}"#, 200);
        assert_eq!(got.data["model"], serde_json::json!("m1"));
        assert_eq!(got.data["billableUnits"], serde_json::json!(2.5));
        assert_eq!(got.data["requestId"], serde_json::json!("r1"));
        assert_eq!(got.data["computeSeconds"], serde_json::json!(1.5));
        assert_eq!(got.data["accepted"], serde_json::json!(true));
    }

    /// Nothing is guessed: an absent header, an unreadable one and a
    /// missing body field all observe null.
    #[test]
    fn what_the_answer_did_not_say_observes_null() {
        let obs = Box::new(
            JsonBodyObservation::new()
                .header_f64("x-fal-billable-units", "billableUnits")
                .field("requestId", "/request_id"),
        );
        let got = run(obs, &[("x-fal-billable-units", "not a number")], r#"{"other":1}"#, 500);
        assert_eq!(got.data["billableUnits"], serde_json::Value::Null);
        assert_eq!(got.data["requestId"], serde_json::Value::Null);
    }

    /// The cap holds for a declared observation too: an over-cap body
    /// reads as nothing rather than as a fragment that happens to
    /// parse.
    #[test]
    fn an_over_cap_body_observes_nothing_for_its_declared_fields() {
        let mut obs: Box<dyn CallObservation> =
            Box::new(JsonBodyObservation::new().field("requestId", "/request_id"));
        obs.on_status(200);
        obs.on_chunk(&vec![b'x'; JSON_BODY_CAP + 1]);
        obs.on_chunk(br#"{"request_id":"r1"}"#);
        let got = obs.end(false);
        assert_eq!(got.data["requestId"], serde_json::Value::Null);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An over-cap body latches: later small chunks can never
    /// reassemble a parseable fragment, so the observation is `Null`
    /// (cost unknown), never a figure read from a hole-punched body.
    #[test]
    fn an_overflowing_body_latches_to_null() {
        let mut obs = JsonBodyObservation::default();
        obs.on_status(200);
        obs.on_chunk(&vec![b'x'; JSON_BODY_CAP + 1]);
        obs.on_chunk(br#"{"success": false}"#);
        let observed = Box::new(obs).end(false);
        assert_eq!(observed.data, serde_json::Value::Null);
        assert_eq!(observed.status, 200);
    }
}
