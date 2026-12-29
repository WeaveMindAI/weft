//! Stored-form chat helpers shared by the package members (the
//! inference calls and the provider-agnostic ChatHistoryAppend).
//!
//! A `ChatHistory` value keeps media as weft stored-file values inside
//! minillmlib-shaped messages. The type is declared once, in this
//! package's root `metadata.json`. The declared fields mirror
//! minillmlib's `Message` serde exactly: a field the declaration
//! omitted would be DROPPED when a consumer round-trips the history
//! through `serde_json::from_value::<Message>`, so "unused" optional
//! fields (`name`, `cache_breakpoint`) are part of the mirror, not
//! decoration. These helpers build the stored form; a provider call
//! externalizes it at the boundary.
// SYNC: types.ChatMessage/ChatContentPart/ToolCall (metadata.json) <->
//       MiniLLMLibRS/src/message/mod.rs Message,
//       MiniLLMLibRS/src/message/content.rs ContentPart,
//       MiniLLMLibRS/src/tools/mod.rs ToolCall,
//       extension-browser/src/lib/chat-history.ts (readConversation, which draws it)

use serde_json::{json, Value};

use weft::storage::{FileHandle, StorageScope, StoredFile};
use weft::weft_type::FileKind;
use weft::{RunContext, WeftError, WeftResult};

/// The content parts that carry a file: the kind, the part's `type`
/// (also the key of its object), and the key of the file inside it.
const MEDIA_PARTS: [(FileKind, &str, &str); 3] = [
    (FileKind::Image, "image_url", "url"),
    (FileKind::Audio, "input_audio", "data"),
    (FileKind::Video, "video_url", "url"),
];

/// The content part wrapping one stored media value, keyed by the
/// marker's own kind. The slot keeps the stored-file value verbatim
/// (the stored form of a history holds references, never bytes).
pub fn media_part(media: &Value) -> WeftResult<Value> {
    let kind = media
        .as_object()
        .and_then(FileKind::from_marker_obj)
        .ok_or_else(|| {
            WeftError::Input("a media attachment is not a stored file value".to_string())
        })?;
    let Some(&(_, part, slot)) = MEDIA_PARTS.iter().find(|(of, ..)| *of == kind) else {
        weft::input_bail!(
            "a chat message carries images, audio, or video; a generic file does not \
             fit a provider's message parts"
        )
    };
    Ok(json!({ "type": part, (part): { (slot): media } }))
}

/// The file a content part carries and its kind; `None` for a text part.
fn part_file(part: &Value) -> Option<(FileKind, &Value)> {
    MEDIA_PARTS.iter().find_map(|&(kind, of, slot)| Some((kind, part.get(of)?.get(slot)?)))
}

/// A file as a sentence names it: its kind, and its name when its
/// value carries one (`an image ("cat.png")`).
fn described(kind: FileKind, file: &Value) -> String {
    let what = match kind {
        FileKind::Image => "an image",
        FileKind::Audio => "an audio clip",
        FileKind::Video => "a video",
        FileKind::Blob => "a file",
    };
    match StoredFile::from_value(file).ok().map(|file| file.filename).filter(|name| !name.is_empty()) {
        Some(name) => format!("{what} (\"{name}\")"),
        None => what.to_string(),
    }
}

/// What the model reads where an attachment used to be.
pub fn gone_note(attachment: &str) -> String {
    format!("[{attachment} was attached here and is no longer stored]")
}

/// Replace every content part of `conversation` holding one of the
/// `gone` files with a text part saying so ([`gone_note`]), so the model
/// knows something was there and the message stays one a provider
/// takes (a message made only of a picture becomes one text part).
/// Returns each attachment replaced, as [`described`].
pub fn note_gone_attachments(conversation: &mut [Value], gone: &[Value]) -> Vec<String> {
    let mut replaced = Vec::new();
    let parts = conversation
        .iter_mut()
        .filter_map(|message| message.get_mut("content").and_then(Value::as_array_mut))
        .flatten();
    for part in parts {
        let Some(attachment) =
            part_file(part).filter(|(_, file)| gone.contains(file)).map(|(kind, file)| described(kind, file))
        else {
            continue;
        };
        *part = json!({ "type": "text", "text": gone_note(&attachment) });
        replaced.push(attachment);
    }
    replaced
}

/// The media a node was handed on `media`: one, or a list. A null in
/// the list is no media and is left out, so a loop's gathered list (a
/// null for each iteration that made none) goes in as it comes.
pub fn media_input(ctx: &RunContext) -> WeftResult<Vec<Value>> {
    Ok(ctx.inputs.list::<Value>("media")?.into_iter().filter(|media| !media.is_null()).collect())
}

/// The stored-form message for one turn: plain text content, or parts
/// (text first, then each stored media). A tool-result message (`role:
/// tool`) carries the id of the call it answers.
pub fn stored_message(
    role: &str,
    text: &str,
    media: &[Value],
    tool_call_id: Option<&str>,
) -> WeftResult<Value> {
    let content = if media.is_empty() {
        Value::String(text.to_string())
    } else {
        let mut parts = Vec::new();
        if !text.is_empty() {
            parts.push(json!({ "type": "text", "text": text }));
        }
        for item in media {
            parts.push(media_part(item)?);
        }
        Value::Array(parts)
    };
    let mut message = json!({ "role": role, "content": content });
    if let Some(id) = tool_call_id {
        message["tool_call_id"] = json!(id);
    }
    Ok(message)
}

/// Whether a stored message carries a cache mark.
pub fn has_cache_mark(message: &Value) -> bool {
    message.get("cache_breakpoint").and_then(Value::as_bool) == Some(true)
}

/// Put a cache mark on a stored message (the lib turns the mark into
/// the provider's own cache instruction, and caps how many it keeps).
pub fn mark_cache(message: &mut Value) {
    message["cache_breakpoint"] = json!(true);
}

/// The marks `LlmInference`'s `autoCache` puts on a conversation that
/// carries none of its own: the system message (the stable persona
/// every call shares) and the last message of the wired history (the
/// turns before this call's new one, which the next call shares
/// again). A conversation already carrying a mark is the author's to
/// place, and is left alone. `new_turn` is how many messages at the
/// end are this call's own (the user message just appended), so the
/// history's last message is found under them.
pub fn auto_cache_marks(stored: &mut [Value], new_turn: usize) {
    if stored.iter().any(has_cache_mark) {
        return;
    }
    if let Some(system) = stored.first_mut().filter(|m| m.get("role").and_then(Value::as_str) == Some("system")) {
        mark_cache(system);
    }
    let history_len = stored.len().saturating_sub(new_turn);
    // The last history message, when it is not the system message
    // already marked above (a history of one system message has only
    // that to mark).
    if history_len > 1 {
        mark_cache(&mut stored[history_len - 1]);
    }
}

/// What a tool call nobody answered is answered with, so the provider
/// accepts the conversation.
pub const UNANSWERED_TOOL_CALL: &str =
    "cancelled: this tool call was never answered (the run stopped before its result was written)";

/// Answer every tool call in `stored` that no `tool` message answers,
/// with [`UNANSWERED_TOOL_CALL`], placed among the tool messages right
/// after the assistant message that made the call. A run stopped between
/// the model asking for a tool and the result being appended leaves such
/// a call behind, and every provider refuses a conversation holding one,
/// so the next turn would fail for good over a moment nobody chose.
pub fn answer_unanswered_tool_calls(stored: &mut Vec<Value>) {
    let role = |m: &Value| m.get("role").and_then(Value::as_str).map(str::to_string);
    let mut i = 0;
    while i < stored.len() {
        let asked: Vec<String> = match role(&stored[i]).as_deref() {
            Some("assistant") => stored[i]
                .get("tool_calls")
                .and_then(Value::as_array)
                .map(|calls| calls.iter().filter_map(|c| c.get("id").and_then(Value::as_str).map(str::to_string)).collect())
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        let mut end = i + 1;
        let mut answered = Vec::new();
        while end < stored.len() && role(&stored[end]).as_deref() == Some("tool") {
            if let Some(id) = stored[end].get("tool_call_id").and_then(Value::as_str) {
                answered.push(id.to_string());
            }
            end += 1;
        }
        for id in asked.iter().filter(|id| !answered.contains(id)) {
            stored.insert(end, json!({ "role": "tool", "content": UNANSWERED_TOOL_CALL, "tool_call_id": id }));
            end += 1;
        }
        i = end;
    }
}

/// The conversation type, as this package declares it (`ChatHistory`
/// in the root `metadata.json`): what a conversation file is held to,
/// and what the stored-form round trips read media slots by.
pub fn history_type() -> WeftResult<weft::WeftType> {
    weft::WeftType::parse("ChatHistory").ok_or_else(|| {
        WeftError::Type(
            "the package's ChatHistory type does not resolve: the type registry this process \
             installed holds no such declaration"
                .to_string(),
        )
    })
}

/// A conversation as its file holds it: a JSON list with one message
/// per line, so a turn appended reads as added lines in the run's
/// record of the edit.
pub fn conversation_bytes(messages: &[Value]) -> WeftResult<Vec<u8>> {
    let lines = messages
        .iter()
        .map(|m| serde_json::to_string(m))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| WeftError::NodeFailed(format!("serializing the conversation: {e}")))?;
    Ok(if lines.is_empty() { b"[]\n".to_vec() } else { format!("[\n{}\n]\n", lines.join(",\n")).into_bytes() })
}

/// The conversation `bytes` hold (a conversation file's content), held
/// to `history_ty` and refused when it is not one.
pub fn parse_conversation(bytes: &[u8], history_ty: &weft::WeftType) -> WeftResult<Vec<Value>> {
    let not_a_conversation = |why: String| {
        WeftError::Input(format!(
            "the file on historyFile is not a conversation: {why}. It holds a ChatHistory as \
             JSON, `[]` for a new one"
        ))
    };
    let history: Value =
        serde_json::from_slice(bytes).map_err(|e| not_a_conversation(format!("not JSON ({e})")))?;
    history_ty.validate_value(&history).map_err(not_a_conversation)?;
    match history {
        Value::Array(messages) => Ok(messages),
        _ => Err(not_a_conversation("not a list of messages".to_string())),
    }
}

/// The conversation a node was handed on `historyFile`, and that file;
/// an empty conversation and no file when nothing is wired.
pub async fn incoming_history(
    ctx: &RunContext,
    history_ty: &weft::WeftType,
) -> WeftResult<(Vec<Value>, Option<FileHandle>)> {
    let Some(file) = ctx.inputs.opt::<FileHandle>("historyFile")? else {
        return Ok((Vec::new(), None));
    };
    // Said here, before the call is paid for: the turn could not be
    // added to it afterwards.
    if matches!(file, FileHandle::Url { .. }) {
        weft::input_bail!(
            "the file on historyFile is a link, not a stored file: a conversation is added to in \
             place, so store it first (a FetchToStorage node)"
        );
    }
    let (_, bytes) = ctx.storage(StorageScope::Project).get_bytes(&file).await?;
    Ok((parse_conversation(&bytes, history_ty)?, Some(file)))
}

/// Add `turn` (stored-form messages) to the end of the conversation in
/// `file`, after `normalize` has put the conversation as it is NOW into
/// the shape the turn was made from. The file is edited in place
/// (`StorageHandle::edit`): a turn another run or a parallel iteration
/// appended in the meantime is kept, and this one lands after it. With
/// no file, the turn starts a new conversation file of the run.
/// Returns the file's value, to go out on `historyFile`.
pub async fn append_turn(
    ctx: &RunContext,
    file: Option<&FileHandle>,
    history_ty: &weft::WeftType,
    turn: &[Value],
    normalize: impl Fn(&mut Vec<Value>) -> WeftResult<()>,
) -> WeftResult<Value> {
    let Some(file) = file else {
        let mut conversation = Vec::new();
        normalize(&mut conversation)?;
        conversation.extend_from_slice(turn);
        return ctx
            .storage(StorageScope::Run)
            .put(conversation_bytes(&conversation)?, "application/json", "conversation.json", None)
            .await;
    };
    ctx.storage(StorageScope::Project)
        .edit(file, |old| {
            let mut conversation = parse_conversation(old, history_ty)?;
            normalize(&mut conversation)?;
            conversation.extend_from_slice(turn);
            conversation_bytes(&conversation)
        })
        .await
}
