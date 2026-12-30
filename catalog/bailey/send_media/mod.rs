//! BaileySendMedia: POSTs a `sendMedia` action to the project's
//! WhatsApp bridge. The stored file travels as its public link when
//! the install serves one, else inline as a data: URL; the bridge
//! reads both. A file that lives at a URL is stored for the run first and
//! travels as a link to that copy, so weft makes the call, refusing a
//! private address, and the bridge's container never does. Pure Fire-phase; no infra lifecycle of its own.

use async_trait::async_trait;

use weft::infra::InfraHandle;
use weft::node::NodeOutput;
use weft::storage::{FileHandle, StorageScope};
use weft::{RunContext, Node, NodeErrExt, NodeManifest, WeftResult};

#[derive(NodeManifest)]
pub struct BaileySendMediaNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for BaileySendMediaNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let bridge: InfraHandle = ctx.inputs.get("bridge")?;
        let to: String = ctx.inputs.get("to")?;
        let file: FileHandle = ctx.inputs.get("file")?;
        let caption: Option<String> = ctx.inputs.opt("caption")?;
        let voice_note: bool = ctx.inputs.get("voiceNote")?;

        let storage = ctx.storage(StorageScope::Run);
        let mut media = storage.external_file(&file).await?;
        // A voice note is an audio message and nothing else. The bridge
        // picks the media kind from the mime and would quietly drop the
        // flag on anything else, so a file that is not audio is refused
        // here, where the mime is known and the message says which file.
        if voice_note && !media.mime_type.starts_with("audio/") {
            weft::node_bail!(
                "`voiceNote` is on, but `{}` is {}, and only audio can be sent as a voice note; \
                 turn `voiceNote` off, or send an audio file",
                media.filename,
                media.mime_type
            );
        }
        // A `data:` URL holds the file itself: there is nothing to fetch.
        if let Some(url) = file_url_to_fetch(&file) {
            let copy = storage.put_from_url(url, Some(&media.mime_type), Some(&media.filename), None).await?;
            media.url = storage.container_link(&FileHandle::from_value(&copy)?).await?.url;
        }
        let mut payload = serde_json::json!({
            "to": to,
            "mediaUrl": media.url,
            "mimetype": media.mime_type,
            "filename": media.filename,
            // `ptt` (push-to-talk) is WhatsApp's name for a voice note; the
            // bridge applies it to audio only.
            "ptt": voice_note,
        });
        if let Some(caption) = caption {
            payload["caption"] = serde_json::json!(caption);
        }

        let result = ctx.endpoint_of(&bridge).await?.action("sendMedia", payload).await?;
        let message_id = result["messageId"]
            .as_str()
            .node_err(format!("bridge send response missing result.messageId: {result}"))?;
        ctx.pulse_downstream(NodeOutput::new().set("messageId", message_id)).await
    }
}

/// The address `file` is fetched from, when it lives at one.
fn file_url_to_fetch(file: &FileHandle) -> Option<&str> {
    match file {
        FileHandle::Url { url, .. } if !url.get(..5).is_some_and(|scheme| scheme.eq_ignore_ascii_case("data:")) => Some(url),
        _ => None,
    }
}
