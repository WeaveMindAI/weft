//! FileToText: read a stored text file, or the part of it one wire
//! carries, and emit it as a String, with where the next part starts.
//! Only that part is ever fetched, so a file of any size costs one part
//! of memory; a program that has the text stored whole gets the rest of
//! the file copied through, a piece at a time. Anything that is not text
//! is refused loudly rather than decoded into garbage: a picture, a sound
//! or a video by its type, and any other file by the bytes read (not
//! UTF-8, or carrying NUL bytes, which no text has).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt as _;
use serde_json::Value;

use weft::context::LogLevel;
use weft::node::NodeOutput;
use weft::storage::{cut_to_weight, cut_to_weight_from_end, ByteRange, ByteStream, FileHandle, StorageScope, MAX_WIRE_VALUE_BYTES};
use weft::weft_type::FileKind;
use weft::{NodeErrExt, RunContext, Node, NodeManifest, StorageHandle, WeftResult};

#[derive(NodeManifest)]
pub struct FileToTextNode;

#[cfg(feature = "node-tests")]
mod tests;

/// Which end of the text is kept when one wire cannot carry it all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Keep {
    Start,
    End,
}

/// What is read past the room a wire has: enough to know whether the file
/// goes on, and to hold the character a part starts or ends inside.
const PAST: usize = 4;

#[async_trait]
impl Node for FileToTextNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let file: FileHandle = ctx.inputs.get("file")?;
        let from: u64 = ctx.inputs.get("startByte")?;
        let keep: Keep = ctx.inputs.get("keep")?;
        let room = MAX_WIRE_VALUE_BYTES;

        let storage = ctx.storage(StorageScope::Run);
        let (meta, whole) = storage.get(&file).await?;
        let name = Named { filename: &meta.filename, mime_type: &meta.mime_type };
        name.refuse_media()?;
        // The server behind a URL may not say how big its file is.
        let size = match file {
            FileHandle::Url { .. } if meta.size_bytes == 0 => None,
            _ => Some(meta.size_bytes),
        };
        if let Some(size) = size.filter(|size| from > *size) {
            weft::input_bail!("`startByte` is {from}, and '{}' holds {size} bytes", meta.filename);
        }
        if ctx.stores_whole("text") {
            // The rest of the file, whichever end is kept.
            let rest = if Some(from) == size {
                weft::storage::bytes_stream(Bytes::new())
            } else if from == 0 {
                whole
            } else {
                drop(whole);
                storage.get_range(&file, ByteRange { start: from, end: None }).await?.1
            };
            let copied = copy_text(&storage, rest, from, meta.filename, meta.mime_type).await?;
            return ctx.pulse_downstream(NodeOutput::new().set_stored("text", copied).set("hasMore", false)).await;
        }
        let start = match (keep, size) {
            (Keep::Start, _) => from,
            (Keep::End, Some(size)) => from.max(size.saturating_sub(room as u64)),
            (Keep::End, None) => weft::node_bail!(
                "the server of '{}' does not say how big it is, so its end cannot be found; store it first \
                 (FetchToStorage) and read the stored file",
                meta.filename
            ),
        };
        let asked = room + PAST;
        let bytes = if Some(start) == size {
            Vec::new()
        } else if start == 0 {
            // The read already open, dropped once it gave enough.
            first_bytes(whole, asked).await?
        } else {
            drop(whole);
            let range = ByteRange { start, end: Some(start + asked as u64) };
            first_bytes(storage.get_range(&file, range).await?.1, asked).await?
        };

        let part = name.part_of(&bytes, start, bytes.len() == asked)?;
        let sent = match keep {
            Keep::Start => cut_to_weight(part.text, room),
            Keep::End => cut_to_weight_from_end(part.text, room),
        };
        let next = match keep {
            Keep::Start => (part.goes_on || sent.len() < part.text.len()).then(|| part.at + sent.len() as u64),
            Keep::End => None,
        };
        let left_out_before = keep == Keep::End && (part.at > from || sent.len() < part.text.len());
        if left_out_before || (next.is_some() && !ctx.is_output_wired("nextByte")) {
            let end = if keep == Keep::End { "last" } else { "next" };
            let of = size.map_or(String::new(), |size| format!(" of {size}"));
            ctx.log(
                LogLevel::Warn,
                format!(
                    "'{}' is more text than a wire carries: from byte {from}, only the {end} {} bytes{of} went on",
                    meta.filename,
                    sent.len()
                ),
            )
            .await?;
        }
        let mut output = NodeOutput::new().set("text", sent).set("hasMore", next.is_some());
        if let Some(next) = next {
            output = output.set("nextByte", next);
        }
        ctx.pulse_downstream(output).await
    }
}

/// At most the first `most` bytes of `stream`.
async fn first_bytes(mut stream: ByteStream, most: usize) -> WeftResult<Vec<u8>> {
    let mut bytes = Vec::new();
    while bytes.len() < most {
        let Some(chunk) = stream.try_next().await.node_err("read the file")? else { break };
        bytes.extend_from_slice(&chunk[..chunk.len().min(most - bytes.len())]);
    }
    Ok(bytes)
}

/// Store `rest`, a file from its byte `from`, under the file's own name and
/// type, a piece at a time, and answer the stored file. A file that is not
/// text is refused as it would be on a wire, and nothing is stored then.
async fn copy_text(storage: &StorageHandle, rest: ByteStream, from: u64, filename: String, mime_type: String) -> WeftResult<Value> {
    // The store says the read broke off; what the node says of the file is
    // why.
    let refused = Arc::new(Mutex::new(None));
    let checked = Checked {
        rest,
        filename: filename.clone(),
        mime_type: mime_type.clone(),
        held: Vec::new(),
        at: from,
        inside: if from == 0 { 0 } else { 3 },
    };
    let why = refused.clone();
    let pieces = futures::stream::try_unfold(checked, move |mut checked| {
        let why = why.clone();
        async move {
            match checked.next().await {
                Ok(piece) => Ok(piece.map(|piece| (piece, checked))),
                Err(e) => {
                    let broke = std::io::Error::other(e.to_string());
                    *why.lock().unwrap() = Some(e);
                    Err(broke)
                }
            }
        }
    });
    let stored = storage.put_stream(Box::pin(pieces), &mime_type, &filename, None).await;
    let why = refused.lock().unwrap().take();
    match why {
        Some(why) => Err(why),
        None => stored,
    }
}

/// A file read as text a piece at a time, whole characters only.
struct Checked {
    rest: ByteStream,
    filename: String,
    mime_type: String,
    /// The start of a character whose end is still to come.
    held: Vec<u8>,
    /// The byte of the file `held` starts at.
    at: u64,
    /// How many bytes may still belong to a character that started before
    /// the read did, which is left out.
    inside: usize,
}

impl Checked {
    async fn next(&mut self) -> WeftResult<Option<Bytes>> {
        loop {
            let Some(chunk) = self.rest.try_next().await.node_err("read the file")? else {
                let name = Named { filename: &self.filename, mime_type: &self.mime_type };
                name.text_of(&self.held, self.at, false)?;
                return Ok(None);
            };
            let mut bytes = std::mem::take(&mut self.held);
            bytes.extend_from_slice(&chunk);
            let before = bytes.iter().take(self.inside).take_while(|b| continues_a_character(**b)).count();
            bytes.drain(..before);
            self.at += before as u64;
            self.inside = if bytes.is_empty() { self.inside - before } else { 0 };
            let name = Named { filename: &self.filename, mime_type: &self.mime_type };
            let whole = name.text_of(&bytes, self.at, true)?.len();
            self.held = bytes.split_off(whole);
            self.at += whole as u64;
            if !bytes.is_empty() {
                return Ok(Some(bytes.into()));
            }
        }
    }
}

/// A character's bytes after its first are all `10xxxxxx`, three at most.
fn continues_a_character(byte: u8) -> bool {
    byte & 0b1100_0000 == 0b1000_0000
}

/// The text of a part of a file.
#[derive(Debug, PartialEq)]
pub struct Part<'b> {
    pub text: &'b str,
    /// The byte of the file `text` starts at.
    pub at: u64,
    /// Whether the file holds more after `text`.
    pub goes_on: bool,
}

/// What a refusal calls the file.
pub struct Named<'m> {
    pub filename: &'m str,
    pub mime_type: &'m str,
}

impl Named<'_> {
    /// Refuse a file whose type says it is no text.
    fn refuse_media(&self) -> WeftResult<()> {
        let what = match FileKind::from_mime(self.mime_type) {
            FileKind::Blob => return Ok(()),
            FileKind::Image => "an image",
            FileKind::Audio => "audio",
            FileKind::Video => "a video",
        };
        weft::input_bail!("'{}' is {what} ({}), not text; FileToText reads text files only", self.filename, self.mime_type)
    }

    /// The text of `bytes`, the part of the file from byte `start`, with
    /// `goes_on` whether the file holds more after them; or the refusal
    /// naming why it is not text. A character the part starts or ends in
    /// the middle of is left out.
    pub fn part_of<'b>(&self, bytes: &'b [u8], start: u64, goes_on: bool) -> WeftResult<Part<'b>> {
        let inside = match start {
            0 => 0,
            _ => bytes.iter().take(3).take_while(|b| continues_a_character(**b)).count(),
        };
        let at = start + inside as u64;
        Ok(Part { text: self.text_of(&bytes[inside..], at, goes_on)?, at, goes_on })
    }

    /// The text of `bytes`, which start a character at byte `at` of the
    /// file, or the refusal naming why it is not text. A character they end
    /// in the middle of is left out when the file `goes_on`.
    fn text_of<'b>(&self, bytes: &'b [u8], at: u64, goes_on: bool) -> WeftResult<&'b str> {
        let Self { filename, mime_type } = self;
        let text = match std::str::from_utf8(bytes) {
            Ok(text) => text,
            Err(e) if goes_on && e.error_len().is_none() => {
                std::str::from_utf8(&bytes[..e.valid_up_to()]).expect("valid up to there")
            }
            Err(e) => weft::input_bail!(
                "'{filename}' ({mime_type}) is not text: byte {} is not UTF-8; FileToText reads text files only",
                at + e.valid_up_to() as u64
            ),
        };
        if let Some(nul) = text.find('\0') {
            weft::input_bail!(
                "'{filename}' ({mime_type}) is binary, not text: it holds a NUL byte at {}; \
                 FileToText reads text files only",
                at + nul as u64
            );
        }
        Ok(text)
    }
}
