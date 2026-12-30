//! How one emission is made to fit a wire, for every node and before the
//! limit is checked: a text or a list too heavy is cut at a character or
//! after a whole item, an output the program declared `File` is stored
//! whole, and what has no safe cut is refused naming the way out, unless
//! nothing reads the output: then it is left out and the node goes on. The
//! engine and the node-test rig both emit through [`fit_output`], and what
//! goes on the run's record is what it hands back, so a replay sees the
//! value the wire carried.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{cut_to_weight, cut_to_weight_from_end, wire_page, wire_page_from_end, wire_weight, wire_weight_said, MAX_WIRE_VALUE_BYTES};
use crate::weft_type::{FileKind, WeftType};

/// From this weight on, an output is close enough to the limit for `weft
/// status` and the graph to say so: 80% of it. An output there is cut (or
/// refused) once it grows by a quarter, so the warning comes while there
/// is still room to act on it, and an output that sits at half the limit
/// every day never raises it.
pub const NEAR_WIRE_LIMIT_BYTES: usize = MAX_WIRE_VALUE_BYTES / 10 * 8;

/// What a node's author says about cutting an output that is too heavy
/// (`"trim"` in `metadata.json`). Left out, the start is kept.
// SYNC: Trim <-> packages/weft-graph/src/protocol.ts OutputSpec.trim
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Trim {
    /// Cut the start off: what matters most is last (a history, a log).
    KeepEnd,
    /// Never cut: a cut would lose something nobody could ask for again (a
    /// page whose next page starts after what was cut), or break it.
    Never,
}

impl<'de> Deserialize<'de> for Trim {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        match String::deserialize(deserializer)?.as_str() {
            "keepEnd" => Ok(Self::KeepEnd),
            "never" => Ok(Self::Never),
            "keepStart" => Err(D::Error::custom("`\"trim\": \"keepStart\"` is what leaving the key out means; remove it")),
            other => Err(D::Error::custom(format!("trim is `keepEnd` or `never`, got `{other}`"))),
        }
    }
}

/// What weft does with one output of a node of a program, when it is not
/// the default (keep the start of a text or a list that is too heavy):
/// carried per output on the node (`NodeDefinition::output_shapes`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OutputShape {
    KeepEnd,
    Never,
    /// The program declared the output `File` (or `File | Null`): weft
    /// stores what the node sends, a value of this type, and the wire
    /// carries the stored file. A null is sent as it is.
    StoredWhole(WeftType),
}

impl From<Trim> for OutputShape {
    fn from(trim: Trim) -> Self {
        match trim {
            Trim::KeepEnd => Self::KeepEnd,
            Trim::Never => Self::Never,
        }
    }
}

/// How heavy an output came out, when it was close to the limit or over
/// it: what the run's record keeps for the graph and `weft status`.
// SYNC: OutputWeight <-> packages/weft-graph/src/protocol.ts OutputWeightWire
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputWeight {
    /// What the node sent, in bytes of JSON.
    pub bytes: u64,
    /// What went on, when it was cut.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<Cut>,
    /// Nothing went on: it was too heavy with no safe place to cut, and
    /// nothing in the run read it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub left_out: bool,
}

/// What was left of an output weft cut.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Cut {
    pub kept_bytes: u64,
    /// The end was kept, and the start cut off.
    pub kept_end: bool,
    /// How many items were kept of how many, for a list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items: Option<KeptItems>,
    /// What the program may declare on the output to get all of it as a
    /// stored file ([`file_declaration`]). Absent where nothing compiles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declare: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptItems {
    pub kept: u64,
    pub of: u64,
}

/// What a program may write on an output to have weft store all of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FileDeclaration {
    File,
    /// The node may send a null there, which is no file.
    FileOrNull,
    /// Neither compiles.
    Refused,
}

impl FileDeclaration {
    /// What an output typed `ty` may be declared, when nothing but its type
    /// decides.
    pub fn of(ty: &WeftType) -> Self {
        match (ty.storable_whole(), ty.contains_null()) {
            (false, _) => Self::Refused,
            (true, false) => Self::File,
            (true, true) => Self::FileOrNull,
        }
    }

    /// The type to write, `None` where none compiles.
    pub fn spelled(self) -> Option<&'static str> {
        match self {
            Self::File => Some("File"),
            Self::FileOrNull => Some("File | Null"),
            Self::Refused => None,
        }
    }
}

/// The outputs of a node whose type alone does not tell what a program may
/// declare there (`NodeDefinition::file_declarations`).
pub type FileDeclarations = std::collections::BTreeMap<String, FileDeclaration>;

/// What a program writes on output `port`, typed `ty`, to have weft store
/// all of it, `None` where nothing it could write compiles. `known` is the
/// node's own word, which wins over the type. Every message offering
/// `File` asks here.
pub fn file_declaration(port: &str, ty: &WeftType, known: &FileDeclarations) -> Option<&'static str> {
    if port == crate::node::ERROR_PORT {
        return None;
    }
    known.get(port).copied().unwrap_or_else(|| FileDeclaration::of(ty)).spelled()
}

/// How to get all of an output that is too heavy, `file` being what may be
/// declared on it ([`file_declaration`]).
pub fn whole_way_out(port: &str, file: Option<&str>) -> String {
    match file {
        Some(file) => format!("Declare it `{file}` (`-> ({port}: {file})`) to get all of it as a stored file"),
        None => "Have the node send less at a time, or store the data itself and send the stored file".to_string(),
    }
}

impl OutputWeight {
    /// The run-log line of an output that was cut or left out; `None` for
    /// one that only came close.
    pub fn said(&self, node: &str, port: &str) -> Option<String> {
        let kb = |bytes: u64| bytes.div_ceil(1024);
        if self.left_out {
            return Some(format!(
                "output '{port}' of '{node}' weighed {} KB, more than a wire carries, and has no safe place to cut. Nothing in \
                 this run reads it, so the node went on, and the run's record holds nothing of it",
                kb(self.bytes)
            ));
        }
        let cut = self.cut.as_ref()?;
        // The language's own output takes no declaration, and no node
        // writes it.
        let way_out = if port == crate::node::ERROR_PORT {
            "All of it is in the failure's own line in this log".to_string()
        } else {
            whole_way_out(port, cut.declare.as_deref())
        };
        let end = if cut.kept_end { "last" } else { "first" };
        let kept = match cut.items {
            Some(KeptItems { kept, of }) => format!("its {end} {kept} of {of} items ({} KB)", kb(cut.kept_bytes)),
            None => format!("its {end} {} KB", kb(cut.kept_bytes)),
        };
        Some(format!(
            "output '{port}' of '{node}' weighed {} KB, more than a wire carries, so only {kept} went on. {way_out}",
            kb(self.bytes)
        ))
    }
}

/// A value to store whole in place of the one a node sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WholeValue {
    pub bytes: Vec<u8>,
    pub mime_type: &'static str,
    pub filename: String,
}

/// What an emission becomes.
#[derive(Debug, Clone, PartialEq)]
pub enum Fitted {
    /// This value goes on the wire, with its weight when it was close to
    /// the limit or over it.
    Send(Value, Option<OutputWeight>),
    /// This is stored, and the stored file goes on the wire.
    Store(WholeValue),
    /// Nothing goes on: the value has no safe cut, and nothing reads the
    /// output.
    LeftOut(OutputWeight),
}

/// The output one value goes out on.
#[derive(Debug, Clone, Copy)]
pub struct Outlet<'a> {
    pub node: &'a str,
    pub port: &'a str,
    /// The type of the values the node sends there.
    pub emits: &'a WeftType,
    /// What weft was told of the output (`None`: the default).
    pub shape: Option<&'a OutputShape>,
    /// The value is an item of a stream, which is one of many and so never
    /// cut and never a file.
    pub stream: bool,
    /// Whether anything reads the output: a wire out of it in the run, or,
    /// for one its infra saves, the runs that come after.
    pub read: bool,
    /// See [`file_declaration`].
    pub declarations: &'a FileDeclarations,
}

/// Make `value`, which the type of `outlet` already accepted, fit a wire.
/// A value that fits costs its one weighing. One that does not and has no
/// safe cut is refused, unless nothing reads the output: a node never fails
/// for a value nobody asked it for.
pub fn fit_output(outlet: Outlet<'_>, value: Value) -> Result<Fitted, String> {
    if let Some(OutputShape::StoredWhole(emits)) = outlet.shape {
        return stored_whole(outlet.node, outlet.port, emits, value);
    }
    let weight = wire_weight(&value);
    if weight <= MAX_WIRE_VALUE_BYTES {
        let near = (weight >= NEAR_WIRE_LIMIT_BYTES).then_some(OutputWeight { bytes: weight as u64, cut: None, left_out: false });
        return Ok(Fitted::Send(value, near));
    }
    cut_to_fit(outlet, value, weight).or_else(|refused| match outlet.read {
        true => Err(refused),
        false => Ok(Fitted::LeftOut(OutputWeight { bytes: weight as u64, cut: None, left_out: true })),
    })
}

/// The part of `value`, weighing `weight`, that goes on from an output not
/// declared `File`, or why no part of it can.
fn cut_to_fit(outlet: Outlet<'_>, value: Value, weight: usize) -> Result<Fitted, String> {
    let Outlet { node, port, emits, shape, stream, read: _, declarations } = outlet;
    let carries = format!("port '{port}' of '{node}' carries {}", wire_weight_said(weight));
    if stream {
        return Err(format!(
            "{carries}. Yield smaller items, or store each one and yield the stored file, whose value weighs a few \
             hundred bytes whatever the file holds"
        ));
    }
    let declare = file_declaration(port, emits, declarations);
    let way_out = match declare {
        Some(file) => format!("{}, or have the node send less", whole_way_out(port, Some(file))),
        None => "Have the node send less: one page of it with where the next one starts, or store the data and send the \
                 stored file, whose value weighs a few hundred bytes whatever the file holds"
            .to_string(),
    };
    let kept_end = match shape {
        Some(OutputShape::Never) => {
            return Err(format!("{carries}, and its node says cutting it would lose or break something, so weft does not. {way_out}"));
        }
        Some(OutputShape::KeepEnd) => true,
        Some(OutputShape::StoredWhole(_)) | None => false,
    };
    let (value, items) = match value {
        Value::String(text) => {
            let cut = if kept_end { cut_to_weight_from_end(&text, MAX_WIRE_VALUE_BYTES) } else { cut_to_weight(&text, MAX_WIRE_VALUE_BYTES) };
            (Value::String(cut.to_string()), None)
        }
        Value::Array(mut items) => {
            let page = if kept_end { wire_page_from_end(&items) } else { wire_page(&items, 0, usize::MAX) };
            let page = page.map_err(|at| format!("{carries}, and item {at} alone is over that, so there is no whole item to cut at. {way_out}"))?;
            let kept = KeptItems { kept: page.len() as u64, of: items.len() as u64 };
            items.truncate(page.end);
            items.drain(..page.start);
            (Value::Array(items), Some(kept))
        }
        _ => return Err(format!("{carries}, and it is an object, which has no safe place to cut. {way_out}")),
    };
    let cut = Cut { kept_bytes: wire_weight(&value) as u64, kept_end, items, declare: declare.map(str::to_string) };
    Ok(Fitted::Send(value, Some(OutputWeight { bytes: weight as u64, cut: Some(cut), left_out: false })))
}

/// What an output the program declared `File` sends: a value that is a
/// stored file already goes on as it is, and so does a null, which stands
/// for no value and never for a file holding one. Anything else is stored,
/// however small: text as text, the rest as JSON.
fn stored_whole(node: &str, port: &str, emits: &WeftType, value: Value) -> Result<Fitted, String> {
    if emits.takes_a_file() && value.as_object().and_then(FileKind::from_marker_obj).is_some() {
        return Ok(Fitted::Send(value, None));
    }
    if value.is_null() {
        return Ok(Fitted::Send(value, None));
    }
    if let Some((holds, typed)) = unstorable_in(&value) {
        return Err(format!(
            "port '{port}' of '{node}' is declared `File`, and what it sends holds {holds}, so weft does not store it. \
             Send that on an output of its own, typed `{typed}`, and leave it out of this one"
        ));
    }
    let whole = match value {
        Value::String(text) => WholeValue { bytes: text.into_bytes(), mime_type: "text/plain", filename: format!("{port}.txt") },
        value => WholeValue {
            bytes: serde_json::to_vec(&value).map_err(|e| format!("port '{port}' of '{node}': the value does not write as JSON: {e}"))?,
            mime_type: "application/json",
            filename: format!("{port}.json"),
        },
    };
    Ok(Fitted::Store(whole))
}

/// The file `node` stored itself for output `port`
/// (`NodeOutput::set_stored`), which goes out as it is: only on an output
/// the program declared `File` for weft to store.
pub fn stored_by_node(node: &str, port: &str, shape: Option<&OutputShape>, file: Value) -> Result<Value, String> {
    if !matches!(shape, Some(OutputShape::StoredWhole(_))) {
        return Err(format!(
            "'{node}' stored output '{port}' itself, and the program did not declare it `File` for weft to store: ask \
             `ctx.stores_whole(\"{port}\")` first, and send the value when it says no"
        ));
    }
    if file.as_object().and_then(FileKind::from_marker_obj).is_none() {
        return Err(format!("'{node}' gave output '{port}' as a stored file, and the value is not one: give what storing it answered"));
    }
    Ok(file)
}

/// The weight of output `port`, whose value `node` did not keep because it
/// weighed `bytes` and nothing reads it (`NodeOutput::leave_out`).
pub fn left_out_by_node(node: &str, port: &str, read: bool, bytes: u64) -> Result<OutputWeight, String> {
    if read {
        return Err(format!(
            "'{node}' left output '{port}' out, and something reads it: ask `ctx.is_output_read(\"{port}\")` first, and \
             fail or send less when it says yes"
        ));
    }
    Ok(OutputWeight { bytes, cut: None, left_out: true })
}

/// What `value` holds, at any depth, that means nothing once it sits in a
/// file, and the type of the output it belongs on: anything claiming to be
/// a secret or a live handle.
fn unstorable_in(value: &Value) -> Option<(&'static str, &'static str)> {
    const UNSTORABLE: [(&str, &str, &str); 5] = [
        (crate::secret::SECRET_MARKER_KEY, "a secret, which only a run of this project can reveal", "Secret[...]"),
        (crate::weft_type::BUS_MARKER_KEY, "a bus, which is gone when its run ends", "Bus"),
        (crate::access::ACCESS_MARKER_KEY, "a connection, which only a run of this project can open", "Access"),
        (crate::infra::INFRA_MARKER_KEY, "the handle of an infra node, which only a run of this project can reach", "Infra"),
        (crate::weft_type::GENERATOR_MARKER_KEY, "a stream, which is gone when its run ends", "Generator[...]"),
    ];
    match value {
        Value::Object(fields) => UNSTORABLE
            .iter()
            .find(|(key, ..)| fields.contains_key(*key))
            .map(|(_, holds, typed)| (*holds, *typed))
            .or_else(|| fields.values().find_map(unstorable_in)),
        Value::Array(items) => items.iter().find_map(unstorable_in),
        _ => None,
    }
}

/// Store `whole`, what output `port` of the firing `firing` (its node and
/// its loop frames) sends, in the run's own files, through `handle`. It is
/// named by its content, so a body run again (after a pause, a retry, a
/// worker that died before the emission went out) finds the file it
/// already stored. A file stored by an emission that never went out is one
/// of the run's files like any other: `weft files` lists it, and it goes
/// with the run's record.
#[cfg(feature = "runtime")]
pub async fn store_whole(
    handle: &dyn crate::context::ContextHandle,
    firing: &crate::frames::FiringLocation,
    port: &str,
    whole: WholeValue,
) -> crate::error::WeftResult<Value> {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    // JSON keeps the names apart from each other and from the content.
    hash.update(serde_json::to_vec(&(&firing.node_id, &firing.frames, port)).expect("names and frames always write as JSON"));
    hash.update(&whole.bytes);
    let identity = format!("output:{}", crate::project::hash::hex(&hash.finalize()));
    let size = whole.bytes.len() as u64;
    let cancelled = handle.cancellation();
    let bytes = Box::pin(crate::cancellation::guarded(
        super::bytes_stream(whole.bytes.into()),
        cancelled.clone(),
        crate::cancellation::cancelled_io,
    ));
    handle
        .storage_put(&super::StorageScope::Run, Some(&identity), bytes, whole.mime_type, &whole.filename, None, Some(size))
        .await
        .map_err(|e| if cancelled.is_cancelled() { crate::error::WeftError::Cancelled } else { e })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ty(text: &str) -> WeftType {
        WeftType::parse(text).expect("a type")
    }

    static ANY: FileDeclarations = FileDeclarations::new();

    /// `body` of `inbox`, an output typed `emits` that something reads.
    fn outlet<'a>(emits: &'a WeftType, shape: Option<&'a OutputShape>) -> Outlet<'a> {
        Outlet { node: "inbox", port: "body", emits, shape, stream: false, read: true, declarations: &ANY }
    }

    fn fit(emits: &str, shape: Option<OutputShape>, value: Value) -> Result<Fitted, String> {
        fit_output(outlet(&ty(emits), shape.as_ref()), value)
    }

    fn sent(fitted: Fitted) -> (Value, Option<OutputWeight>) {
        match fitted {
            Fitted::Send(value, weight) => (value, weight),
            other => panic!("not sent: {other:?}"),
        }
    }

    #[test]
    fn a_small_value_goes_on_untouched_and_unmarked() {
        for value in [json!("hi"), json!([1, 2]), json!({ "a": 1 }), json!(3), json!(null)] {
            assert_eq!(fit("Json", None, value.clone()), Ok(Fitted::Send(value, None)));
        }
    }

    /// Every character is three bytes and every newline an escape: the cut
    /// lands between two characters, under the limit, with no room left for
    /// one more.
    #[test]
    fn a_text_is_cut_at_a_character_with_its_escapes_counted() {
        let text = "日\n\"\u{1}".repeat(40_000);
        let before = wire_weight(text.as_str()) as u64;
        for (shape, kept_end) in [(None, false), (Some(OutputShape::KeepEnd), true)] {
            let (value, weight) = sent(fit("String", shape, json!(text)).unwrap());
            let kept = value.as_str().unwrap();
            assert!(if kept_end { text.ends_with(kept) } else { text.starts_with(kept) });
            let weighs = wire_weight(kept);
            assert!(weighs <= MAX_WIRE_VALUE_BYTES && weighs + 6 > MAX_WIRE_VALUE_BYTES, "{weighs}");
            assert_eq!(weight, Some(OutputWeight { bytes: before, cut: Some(Cut { kept_bytes: weighs as u64, kept_end, items: None, declare: Some("File".into()) }), left_out: false }));
        }
    }

    #[test]
    fn a_list_is_cut_after_a_whole_item_from_either_end() {
        let items: Vec<Value> = (0..5).map(|n| json!({ "n": n, "text": "x".repeat(30 * 1024) })).collect();
        let (value, weight) = sent(fit("List[JsonDict]", None, json!(items)).unwrap());
        assert_eq!(value, json!(items[..3]));
        assert_eq!(weight.unwrap().cut.unwrap().items, Some(KeptItems { kept: 3, of: 5 }));
        let (value, weight) = sent(fit("List[JsonDict]", Some(OutputShape::KeepEnd), json!(items)).unwrap());
        assert_eq!(value, json!(items[2..]));
        assert!(weight.unwrap().cut.unwrap().kept_end);
    }

    /// A list filled to the last byte is not cut, and one byte more is.
    #[test]
    fn a_list_at_the_limit_is_whole() {
        let at_limit = json!(["x".repeat(50_000), "y".repeat(MAX_WIRE_VALUE_BYTES - 50_000 - 7)]);
        assert_eq!(wire_weight(&at_limit), MAX_WIRE_VALUE_BYTES);
        assert_eq!(sent(fit("List[String]", None, at_limit.clone()).unwrap()).0, at_limit);
        let over = json!(["x".repeat(50_000), "y".repeat(MAX_WIRE_VALUE_BYTES - 50_000 - 6)]);
        assert_eq!(sent(fit("List[String]", None, over).unwrap()).0.as_array().unwrap().len(), 1);
    }

    #[test]
    fn what_has_no_safe_cut_is_refused_naming_file() {
        let big = "x".repeat(MAX_WIRE_VALUE_BYTES);
        let object = fit("JsonDict", None, json!({ "a": big })).unwrap_err();
        assert!(object.starts_with("port 'body' of 'inbox' carries 101 KB, and a wire carries at most 100 KB"), "{object}");
        assert!(object.contains("an object") && object.contains("`-> (body: File)`"), "{object}");
        // The same object inside `Json`, and in a union.
        assert!(fit("Json", None, json!({ "a": big })).unwrap_err().contains("an object"));
        assert!(fit("JsonDict | String", None, json!({ "a": big })).unwrap_err().contains("an object"));
        let item = fit("List[String]", None, json!([big, "small"])).unwrap_err();
        assert!(item.contains("item 0 alone") && item.contains("`-> (body: File)`"), "{item}");
        let last = fit("List[String]", Some(OutputShape::KeepEnd), json!(["small", big])).unwrap_err();
        assert!(last.contains("item 1 alone"), "{last}");
        let never = fit("List[Number]", Some(OutputShape::Never), json!(vec![1; MAX_WIRE_VALUE_BYTES])).unwrap_err();
        assert!(never.contains("cutting it would lose") && never.contains("`-> (body: File)`"), "{never}");
    }

    /// A union is cut by what the value is, not by what it could be.
    #[test]
    fn a_union_holding_text_is_cut_as_text() {
        let (value, weight) = sent(fit("JsonDict | String", None, json!("x".repeat(200_000))).unwrap());
        assert_eq!(wire_weight(&value), MAX_WIRE_VALUE_BYTES);
        assert!(weight.unwrap().cut.is_some());
    }

    #[test]
    fn a_stream_item_is_never_cut() {
        let why = fit_output(Outlet { stream: true, ..outlet(&ty("String"), None) }, json!("x".repeat(200_000))).unwrap_err();
        assert!(why.contains("Yield smaller items") && !why.contains("Declare"), "{why}");
    }

    #[test]
    fn close_to_the_limit_is_said_without_a_cut() {
        let (_, weight) = sent(fit("String", None, json!("x".repeat(NEAR_WIRE_LIMIT_BYTES - 2))).unwrap());
        assert_eq!(weight, Some(OutputWeight { bytes: NEAR_WIRE_LIMIT_BYTES as u64, cut: None, left_out: false }));
        assert_eq!(sent(fit("String", None, json!("x".repeat(NEAR_WIRE_LIMIT_BYTES - 3))).unwrap()).1, None);
    }

    #[test]
    fn a_declared_file_is_stored_however_small() {
        let stored = |emits: &str, value: Value| fit(emits, Some(OutputShape::StoredWhole(ty(emits))), value);
        assert_eq!(
            stored("String", json!("a\nb")),
            Ok(Fitted::Store(WholeValue { bytes: b"a\nb".to_vec(), mime_type: "text/plain", filename: "body.txt".into() }))
        );
        assert_eq!(
            stored("JsonDict | String", json!({ "a": 1 })),
            Ok(Fitted::Store(WholeValue { bytes: br#"{"a":1}"#.to_vec(), mime_type: "application/json", filename: "body.json".into() }))
        );
        // A real stored file goes on as it is where the output may send
        // one; an object that only looks like one is data.
        let file = WeftType::file_marker(FileKind::Image, json!({ "key": "k", "mimeType": "image/png" }));
        assert_eq!(stored("JsonDict | File", file.clone()), Ok(Fitted::Send(file.clone(), None)));
        assert!(matches!(stored("JsonDict", file), Ok(Fitted::Store(_))));
    }

    /// A null is no value: it goes on as one, and never becomes a file
    /// holding the word.
    #[test]
    fn a_null_is_never_stored() {
        for emits in ["String | Null", "Json"] {
            assert_eq!(fit(emits, Some(OutputShape::StoredWhole(ty(emits))), json!(null)), Ok(Fitted::Send(json!(null), None)));
        }
    }

    /// A secret and every live handle is refused at any depth, each naming
    /// the output it belongs on.
    #[test]
    fn a_secret_or_a_live_handle_is_never_stored() {
        for (key, typed) in [
            (crate::secret::SECRET_MARKER_KEY, "Secret[...]"),
            (crate::weft_type::BUS_MARKER_KEY, "Bus"),
            (crate::access::ACCESS_MARKER_KEY, "Access"),
            (crate::infra::INFRA_MARKER_KEY, "Infra"),
            (crate::weft_type::GENERATOR_MARKER_KEY, "Generator[...]"),
        ] {
            let nested = json!([{ "inner": { key: { "id": "x" } } }]);
            let why = fit("List[JsonDict]", Some(OutputShape::StoredWhole(ty("List[JsonDict]"))), nested).unwrap_err();
            assert!(why.contains("does not store it") && why.contains(&format!("typed `{typed}`")), "{key}: {why}");
        }
    }

    /// An output nothing reads never fails its node: what has no safe cut
    /// is left out, and a text is still cut.
    #[test]
    fn an_output_nothing_reads_is_left_out() {
        let unread = |emits: &str, shape: Option<OutputShape>, value: Value| {
            fit_output(Outlet { read: false, ..outlet(&ty(emits), shape.as_ref()) }, value)
        };
        let big = "x".repeat(MAX_WIRE_VALUE_BYTES);
        for (emits, shape, value) in [
            ("JsonDict", None, json!({ "a": big })),
            ("List[String]", Some(OutputShape::Never), json!([big, "small"])),
            ("List[String]", None, json!([big])),
        ] {
            let bytes = wire_weight(&value) as u64;
            let left = OutputWeight { bytes, cut: None, left_out: true };
            assert_eq!(unread(emits, shape, value), Ok(Fitted::LeftOut(left.clone())));
            let said = left.said("inbox", "body").unwrap();
            assert!(said.contains("Nothing in this run reads it") && said.contains("holds nothing of it"), "{said}");
        }
        assert!(sent(unread("String", None, json!(big)).unwrap()).1.unwrap().cut.is_some());
    }

    /// `File` is only offered where it compiles, with its `Null` where the
    /// output may be null.
    #[test]
    fn file_is_offered_only_where_it_compiles() {
        let declared = |ty_text: &str| file_declaration("body", &ty(ty_text), &ANY);
        assert_eq!(declared("List[String]"), Some("File"));
        assert_eq!(declared("String | Null"), Some("File | Null"));
        assert_eq!(declared("Json"), Some("File | Null"));
        assert_eq!(declared("List[Secret[String]]"), None);
        assert_eq!(file_declaration(crate::node::ERROR_PORT, &ty("String"), &ANY), None);
        let refused = [("body".to_string(), FileDeclaration::Refused)].into();
        assert_eq!(file_declaration("body", &ty("String"), &refused), None);
        let narrowed = [("body".to_string(), FileDeclaration::FileOrNull)].into();
        assert_eq!(file_declaration("body", &ty("String"), &narrowed), Some("File | Null"));
        let emits = ty("JsonDict");
        let why = fit_output(Outlet { declarations: &refused, ..outlet(&emits, None) }, json!({ "a": "x".repeat(MAX_WIRE_VALUE_BYTES) })).unwrap_err();
        assert!(!why.contains("`File`") && why.contains("send the stored file"), "{why}");
        let cut = OutputWeight { bytes: 200_000, cut: Some(Cut { kept_bytes: 100_000, kept_end: false, items: None, declare: None }), left_out: false };
        assert!(cut.said("inbox", "body").unwrap().ends_with("send the stored file"));
        assert!(cut.said("inbox", "_error").unwrap().ends_with("in this log"));
    }

    #[test]
    fn the_log_line_says_both_sizes_and_the_way_out() {
        let items: Vec<Value> = (0..5).map(|_| json!("x".repeat(30 * 1024))).collect();
        let (_, weight) = sent(fit("List[String]", None, json!(items)).unwrap());
        assert_eq!(
            weight.unwrap().said("inbox", "body").unwrap(),
            "output 'body' of 'inbox' weighed 151 KB, more than a wire carries, so only its first 3 of 5 items (91 KB) went on. \
             Declare it `File` (`-> (body: File)`) to get all of it as a stored file"
        );
    }

    #[test]
    fn trim_refuses_the_default_and_a_typo() {
        assert_eq!(serde_json::from_value::<Trim>(json!("never")).unwrap(), Trim::Never);
        assert!(serde_json::from_value::<Trim>(json!("keepStart")).unwrap_err().to_string().contains("remove it"));
        assert!(serde_json::from_value::<Trim>(json!("keepLast")).unwrap_err().to_string().contains("`keepEnd` or `never`"));
    }

    #[test]
    fn an_output_shape_round_trips() {
        for (shape, wire) in [
            (OutputShape::KeepEnd, json!("keepEnd")),
            (OutputShape::Never, json!("never")),
            (OutputShape::StoredWhole(ty("JsonDict | String")), json!({ "storedWhole": "JsonDict | String" })),
        ] {
            assert_eq!(serde_json::to_value(&shape).unwrap(), wire);
            assert_eq!(serde_json::from_value::<OutputShape>(wire).unwrap(), shape);
        }
    }
}
