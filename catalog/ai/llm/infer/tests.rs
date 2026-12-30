//! LlmInference self-tests: the buffered call against canned SSE
//! replies (fake), covering the whole assemble surface (media
//! attachments, tools + toolChoice, params + system-prompt seeding,
//! the native Anthropic wire, a connection-less custom endpoint,
//! OpenRouter routing pins), and one real completion (live).

use serde_json::{json, Value};

use weft::context::LogLevel;
use weft::storage::{StorageScope, StoredFile};
use weft::{FakeRig, LiveRig, NodeTest, WeftResult};

use minillmlib::Reasoning;

use super::super::call::{empty_reply_message, reasoning_config};
use super::super::chat::{answer_unanswered_tool_calls, auto_cache_marks, has_cache_mark, UNANSWERED_TOOL_CALL};
use super::super::testing::{conversation, conversation_file, provider, sse};
use super::LlmInferenceNode;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::basic("reasoning_has_two_states_and_off_is_the_default", reasoning_states),
        NodeTest::basic("an_empty_reply_names_the_thinking_budget", empty_reply_wording),
        NodeTest::basic("auto_cache_marks_the_persona_and_the_last_history_turn", auto_cache_placement),
        NodeTest::basic("a_tool_call_left_unanswered_is_answered_cancelled", unanswered_tool_calls),
        NodeTest::fake("a_stopped_tool_round_sends_a_whole_conversation_and_saves_no_synthetic_answer", unanswered_on_the_wire),
        NodeTest::fake("reasoning_off_sends_none", reasoning_off_on_the_wire),
        NodeTest::fake("unwritten_params_send_nothing", unset_sends_nothing),
        NodeTest::fake("a_refused_reasoning_off_says_what_to_change", reasoning_refused),
        NodeTest::fake("a_server_error_mentioning_reasoning_stays_catchable", reasoning_transient),
        NodeTest::fake("auto_cache_tracks_each_request_without_marking_saved_history", auto_cache_on_the_wire),
        NodeTest::fake("a_completion_answers_text_and_keeps_nothing_unasked", completion),
        NodeTest::fake("a_wired_history_file_output_starts_a_conversation", starts_a_conversation),
        NodeTest::fake("a_history_file_grows_in_place", history_file_grows),
        NodeTest::fake("a_history_file_that_is_no_conversation_is_refused_before_the_call", history_file_refused),
        NodeTest::fake("a_reply_that_looks_like_json_stays_text", json_looking_reply_stays_text),
        NodeTest::fake("a_stream_without_finish_reason_is_truncated", truncated),
        NodeTest::fake("media_rides_the_user_message_as_image_parts", media_parts),
        NodeTest::fake("an_image_earlier_in_a_conversation_file_is_sent_again_and_kept_stored", earlier_media),
        NodeTest::fake("a_deleted_attachment_of_an_earlier_turn_becomes_a_note", deleted_earlier_media),
        NodeTest::fake("a_deleted_attachment_of_this_call_fails_before_the_call", deleted_media_of_this_call),
        NodeTest::fake("a_deleted_picture_leaves_a_valid_message_on_the_anthropic_wire", deleted_media_anthropic),
        NodeTest::fake("a_photo_kept_in_the_project_stays_in_the_conversation", project_media),
        NodeTest::fake("tools_and_tool_choice_ride_and_calls_surface", tool_round),
        NodeTest::fake("params_shape_the_request_and_seed_the_system_prompt", params_shape),
        NodeTest::fake("a_conversation_keeps_its_own_system_prompt", history_system_wins),
        NodeTest::fake("anthropic_speaks_its_native_wire", anthropic_wire),
        NodeTest::fake("a_custom_endpoint_runs_without_a_connection", custom_no_account),
        NodeTest::fake("a_refused_address_says_what_to_add", refused_address),
        NodeTest::fake("openrouter_routing_pins_ride_the_provider_key", routing_pins),
        NodeTest::fake("a_refused_call_fails_the_run_when_error_is_unwired", refused_unwired),
        NodeTest::fake("a_refused_call_comes_out_on_error_when_it_is_wired", refused_wired),
        NodeTest::fake("a_rate_limited_call_may_be_tried_again", rate_limited),
        NodeTest::fake("an_overloaded_provider_may_be_tried_again", overloaded),
        NodeTest::fake("a_bare_503_is_tried_again", unavailable_provider),
        NodeTest::fake("a_504_may_have_cost_money", unsure_provider),
        NodeTest::fake("a_refused_prompt_is_not_tried_again", refused_prompt_is_final),
        NodeTest::fake("a_provider_without_connection_fails_the_run_even_with_error_wired", mistake_wired),
        NodeTest::live("one_real_completion", "openrouter", live_completion),
    ]
}

/// A model on a private address the program neither writes nor lists: the
/// node's error is the refusal, with the line that opens it.
async fn refused_address(rig: FakeRig) -> WeftResult<()> {
    let err = rig
        .run(
            &LlmInferenceNode,
            json!({
                "provider": { "kind": "custom", "model": "llama3", "name": "Ollama", "baseUrl": "http://localhost:11434/v1" },
                "prompt": "hi"
            }),
        )
        .await
        .failure()?;
    assert!(err.contains("private_hosts = [\"localhost:11434\"]"), "{err}");
    Ok(())
}

fn reasoning_states() -> WeftResult<()> {
    assert_eq!(reasoning_config(None, Some("high")), None, "unset sends nothing, whatever effort sits beside it");
    assert_eq!(reasoning_config(Some(false), Some("high")), Some(Reasoning::Off), "off is off, whatever effort sits beside it");
    assert_eq!(reasoning_config(Some(true), None), Some(Reasoning::On(None)), "on with no effort picked is the provider's lowest");
    assert_eq!(reasoning_config(Some(true), Some("high")), Some(Reasoning::On(Some("high".to_string()))));
    Ok(())
}

fn empty_reply_wording() -> WeftResult<()> {
    let thought = minillmlib::Usage { reasoning_tokens: Some(812), ..Default::default() };
    let msg = empty_reply_message(Some(&thought));
    assert!(msg.contains("812 reasoning tokens") && msg.contains("0 text tokens"), "{msg}");
    assert!(msg.contains("maxTokens") && msg.contains("reasoning off"), "{msg}");
    let plain = empty_reply_message(None);
    assert!(plain.contains("empty response"), "{plain}");
    Ok(())
}

fn auto_cache_placement() -> WeftResult<()> {
    let message = |role: &str, text: &str| json!({ "role": role, "content": text });
    // A persona, two history turns, and this call's new user message.
    let mut stored = vec![
        message("system", "persona"),
        message("user", "q1"),
        message("assistant", "a1"),
        message("user", "q2"),
    ];
    auto_cache_marks(&mut stored, 1);
    let marks: Vec<bool> = stored.iter().map(has_cache_mark).collect();
    assert_eq!(marks, vec![true, false, true, false], "persona and the last history turn");

    // The author's own marks win: nothing is added.
    let mut own = vec![message("system", "persona"), message("user", "q1")];
    own[1]["cache_breakpoint"] = json!(true);
    auto_cache_marks(&mut own, 0);
    assert!(!has_cache_mark(&own[0]) && has_cache_mark(&own[1]));

    // A first call (persona + the new turn, no history yet) marks the
    // persona alone.
    let mut first = vec![message("system", "persona"), message("user", "q1")];
    auto_cache_marks(&mut first, 1);
    assert!(has_cache_mark(&first[0]) && !has_cache_mark(&first[1]));
    Ok(())
}

/// A run stopped between the model asking for tools and the results
/// being appended leaves calls with no answer; each is answered
/// `cancelled` right after the tool answers it did get, in call order,
/// and a conversation with every call answered is left as it is.
fn unanswered_tool_calls() -> WeftResult<()> {
    let call = |id: &str| json!({ "id": id, "name": "render", "arguments": "{}" });
    let mut stored = vec![
        json!({ "role": "user", "content": "go" }),
        json!({ "role": "assistant", "content": "", "tool_calls": [call("a"), call("b"), call("c")] }),
        json!({ "role": "tool", "content": "done", "tool_call_id": "b" }),
        json!({ "role": "user", "content": "stop that" }),
    ];
    answer_unanswered_tool_calls(&mut stored);
    let shape: Vec<(String, Option<String>)> = stored
        .iter()
        .map(|m| (m["role"].as_str().unwrap_or_default().to_string(), m["tool_call_id"].as_str().map(str::to_string)))
        .collect();
    let tool = |id: &str| ("tool".to_string(), Some(id.to_string()));
    assert_eq!(
        shape,
        vec![("user".into(), None), ("assistant".into(), None), tool("b"), tool("a"), tool("c"), ("user".into(), None)]
    );
    assert_eq!(stored[3]["content"], json!(UNANSWERED_TOOL_CALL));
    let whole = stored.clone();
    answer_unanswered_tool_calls(&mut stored);
    assert_eq!(stored, whole, "nothing left to answer");
    Ok(())
}

/// The repair reaches the provider only: the saved file keeps the call
/// unanswered, so a run sharing the file that is still mid tool call
/// can write the real answer without the call ending up with two.
async fn unanswered_on_the_wire(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["ok"], Some("stop")));
    let stopped = json!([
        { "role": "user", "content": "render" },
        { "role": "assistant", "content": "", "tool_calls": [{ "id": "t1", "name": "render", "arguments": "{}" }] },
    ]);
    let file = conversation_file(&rig, stopped);
    let outcome = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "never mind", "historyFile": file }))
        .await
        .ok()?;
    let sent = rig.requests()[0].body.clone().expect("call body");
    let roles: Vec<_> = sent["messages"].as_array().expect("messages").iter().map(|m| m["role"].clone()).collect();
    assert_eq!(roles, vec![json!("user"), json!("assistant"), json!("tool"), json!("user")], "{sent}");
    let written = conversation(&rig, outcome.output("historyFile")?)?;
    let roles: Vec<_> = written.iter().map(|m| m["role"].clone()).collect();
    assert_eq!(roles, vec![json!("user"), json!("assistant"), json!("user"), json!("assistant")], "{written:?}");
    assert!(written.iter().all(|m| m["content"] != json!(UNANSWERED_TOOL_CALL)), "no synthetic answer saved: {written:?}");
    Ok(())
}

async fn reasoning_off_on_the_wire(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["ok"], Some("stop")));
    rig.run(
        &LlmInferenceNode,
        json!({ "provider": provider(&rig), "prompt": "hi", "params": { "reasoning": false } }),
    )
    .await
    .ok()?;
    let sent = rig.requests();
    let off = sent[0].body.as_ref().expect("body");
    assert_eq!(off["reasoning"]["effort"], json!("none"), "explicit false sends none");
    Ok(())
}

async fn unset_sends_nothing(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["ok"], Some("stop")));
    rig.run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "hi", "params": {} }))
        .await
        .ok()?;
    let sent = rig.requests();
    let unset = sent[0].body.as_ref().expect("body");
    assert!(unset.get("max_completion_tokens").is_none(), "no maxTokens, none sent: {unset}");
    assert!(unset.get("temperature").is_none(), "no temperature, none sent: {unset}");
    // Nothing written for `reasoning` sends nothing: the provider's own
    // default applies, as for every other setting.
    assert!(unset.get("reasoning").is_none(), "unwritten reasoning sends nothing: {unset}");
    Ok(())
}

/// Only a client refusal over reasoning is the settings mistake: a
/// server failure whose text mentions reasoning is transient, so it
/// goes to a wired `_error` like any other provider failure.
async fn reasoning_transient(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        503,
        "application/json",
        br#"{"error":{"message":"reasoning backend overloaded, reason: capacity"}}"#.to_vec(),
    );
    rig.wire_output("_error");
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({ "provider": provider(&rig), "prompt": "hi", "params": { "reasoning": false } }),
        )
        .await
        .ok()?;
    let error = outcome.output("_error")?.as_str().expect("error is a string").to_string();
    assert!(error.contains("overloaded") && !error.contains("always reasons"), "{error}");
    Ok(())
}

async fn reasoning_refused(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        400,
        "application/json",
        br#"{"error":{"message":"reasoning cannot be disabled for this model"}}"#.to_vec(),
    );
    // A settings mistake: it fails the run even with `_error` wired.
    rig.wire_output("_error");
    let err = rig
        .run(
            &LlmInferenceNode,
            json!({ "provider": provider(&rig), "prompt": "hi", "params": { "reasoning": false } }),
        )
        .await
        .failure()?;
    assert!(err.contains("always reasons") && err.contains("reasoning: true"), "{err}");
    Ok(())
}

async fn auto_cache_on_the_wire(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["ok"], Some("stop")));
    let file = conversation_file(&rig, json!([
        { "role": "user", "content": "q1" },
        { "role": "assistant", "content": "a1" }
    ]));
    // OpenRouter passes cache markers through for Claude models only
    // (the others cache on their own), so the wire proof uses one.
    let claude = json!({ "kind": "openrouter", "model": "anthropic/claude-test", "account": rig.access("openrouter") });
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({
                "provider": claude,
                "prompt": "q2",
                "historyFile": file,
                "params": { "systemPrompt": "persona" },
            }),
        )
        .await
        .ok()?;
    let kept = conversation(&rig, outcome.output("historyFile")?)?;
    let marks: Vec<bool> = kept.iter().map(has_cache_mark).collect();
    assert_eq!(marks, vec![false; 5], "automatic marks must not become author instructions: {kept:?}");
    let sent = rig.requests();
    let body = sent[0].body.as_ref().expect("body");
    assert!(body["messages"][0].to_string().contains("cache_control"), "persona: {body}");
    assert!(body["messages"][2].to_string().contains("cache_control"), "last previous answer: {body}");
    assert!(!body["messages"][3].to_string().contains("cache_control"), "new question: {body}");

    let second = rig.run(&LlmInferenceNode, json!({
        "provider": claude, "prompt": "q3", "historyFile": outcome.output("historyFile")?.clone(),
    })).await.ok()?;
    let sent = rig.requests();
    let body = sent[1].body.as_ref().expect("second request");
    assert!(body["messages"][0].to_string().contains("cache_control"), "persona remains cached: {body}");
    assert!(!body["messages"][2].to_string().contains("cache_control"), "old automatic mark must move: {body}");
    assert!(body["messages"][4].to_string().contains("cache_control"), "latest answer must be cached: {body}");
    let mut authored = conversation(&rig, second.output("historyFile")?)?;
    assert!(!authored.iter().any(has_cache_mark));

    authored[1]["cache_breakpoint"] = json!(true);
    let third = rig.run(&LlmInferenceNode, json!({
        "provider": claude, "prompt": "q4", "historyFile": conversation_file(&rig, Value::Array(authored)),
    })).await.ok()?;
    let marks: Vec<_> = conversation(&rig, third.output("historyFile")?)?.iter().enumerate()
        .filter(|(_, message)| has_cache_mark(message)).map(|(index, _)| index).collect();
    assert_eq!(marks, vec![1], "explicit author placement survives every call");
    Ok(())
}

/// A conversation kept in a file: it is read from the file, sent, and
/// this call's turn is added to that same file in place (next version),
/// which comes out on `historyFile`; no second file appears, and the
/// change is recorded as a readable diff.
async fn history_file_grows(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["a2"], Some("stop")));
    let file = conversation_file(&rig, json!([{ "role": "user", "content": "q1" }, { "role": "assistant", "content": "a1" }]));
    let outcome = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "q2", "historyFile": file.clone() }))
        .await
        .ok()?;
    let sent = rig.requests()[0].body.clone().expect("call body");
    let contents: Vec<_> = sent["messages"].as_array().expect("messages").iter().map(|m| m["content"].clone()).collect();
    assert_eq!(contents, vec![json!("q1"), json!("a1"), json!("q2")], "the file's conversation is sent, then the prompt");

    let before = StoredFile::from_value(&file)?;
    let after = StoredFile::from_value(outcome.output("historyFile")?)?;
    assert_eq!(after.key, before.key, "the same file, changed in place");
    assert_eq!(after.version, before.version + 1, "one write, one version");
    let written = conversation(&rig, outcome.output("historyFile")?)?;
    assert_eq!(written.len(), 4, "q1, a1, q2 and the new reply");
    assert_eq!((written[3]["role"].clone(), written[3]["content"].clone()), (json!("assistant"), json!("a2")));
    assert_eq!(after.size_bytes, rig.stored_bytes(&after.key)?.len() as u64, "the value carries the new size");
    assert_eq!(rig.stored_files(&StorageScope::Project)?.len(), 1, "one file that grows, not one per turn");
    let edits = rig.file_edits();
    assert_eq!(edits.len(), 1);
    assert!(edits[0].diff.lines().any(|l| l.starts_with('+') && l.contains("a2")), "{}", edits[0].diff);
    Ok(())
}

async fn history_file_refused(rig: FakeRig) -> WeftResult<()> {
    let file = rig.store_file("notes.txt", "text/plain", b"hello".to_vec());
    let err = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "hi", "historyFile": file }))
        .await
        .failure()?;
    assert!(err.contains("the file on historyFile is not a conversation") && err.contains("not JSON"), "{err}");
    let list = rig.store_file("list.json", "application/json", br#"[{"content": 3}]"#.to_vec());
    let err = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "hi", "historyFile": list }))
        .await
        .failure()?;
    assert!(err.contains("the file on historyFile is not a conversation"), "{err}");
    let link = json!({ "__weft_blob__": { "url": "https://example.com/chat.json", "mimeType": "application/json", "filename": "chat.json", "sizeBytes": 2 } });
    let err = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "hi", "historyFile": link }))
        .await
        .failure()?;
    assert!(err.contains("the file on historyFile is a link, not a stored file"), "{err}");
    assert!(rig.requests().is_empty(), "refused before the paid call");
    Ok(())
}

async fn completion(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        200,
        "text/event-stream",
        sse(&["Hel", "lo"], Some("stop")),
    );
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({ "provider": provider(&rig), "prompt": "say hello" }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["response"], json!("Hello"));
    assert!(!outcome.outputs.contains_key("toolCalls"), "no tools, no toolCalls pulse");
    // A one-shot call with nothing reading a conversation keeps none.
    assert!(!outcome.outputs.contains_key("historyFile"));
    assert!(rig.stored_files(&StorageScope::Run)?.is_empty(), "no file for a one-shot call");

    let sent = rig.requests();
    assert_eq!(sent.len(), 1);
    let body = sent[0].body.as_ref().expect("call body");
    assert_eq!(body["model"], json!("test/model"));
    assert_eq!(body["messages"][0]["role"], json!("user"));
    Ok(())
}

/// With no file in and the `historyFile` output read, the call starts a
/// conversation: a new file holding its turn.
async fn starts_a_conversation(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["Hello"], Some("stop")));
    rig.wire_output("historyFile");
    let outcome = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "say hello" }))
        .await
        .ok()?;
    let history = conversation(&rig, outcome.output("historyFile")?)?;
    let roles: Vec<_> = history.iter().map(|m| m["role"].clone()).collect();
    assert_eq!(roles, vec![json!("user"), json!("assistant")]);
    Ok(())
}

/// The reply is handed out as the model wrote it, even when it looks
/// like JSON: parsing is LlmInferenceJson's job.
async fn json_looking_reply_stays_text(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&[r#"{"answer": 42}"#], Some("stop")));
    let outcome = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "json please" }))
        .await
        .ok()?;
    assert_eq!(outcome.outputs["response"], json!(r#"{"answer": 42}"#));
    Ok(())
}

async fn truncated(rig: FakeRig) -> WeftResult<()> {
    // A body that STOPS mid-stream: no finish reason and no `[DONE]`
    // (which the wire parser reads as a synthesized "stop"), i.e. the
    // connection dropped mid-generation.
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        200,
        "text/event-stream",
        format!(
            "data: {}\n\n",
            json!({ "id": "gen-1", "choices": [{ "delta": { "content": "half an ans" } }] })
        )
        .into_bytes(),
    );
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({ "provider": provider(&rig), "prompt": "say hello" }),
        )
        .await;
    let err = outcome.result.expect_err("no finish reason must refuse").to_string();
    assert!(err.contains("truncated"), "{err}");
    Ok(())
}

async fn media_parts(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        200,
        "text/event-stream",
        sse(&["A cat."], Some("stop")),
    );
    let image = rig.store_file("cat.png", "image/png", b"PNGDATA".to_vec());
    rig.wire_output("historyFile");
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({
                "provider": provider(&rig),
                "prompt": "what is on the picture?",
                "media": image,
            }),
        )
        .await
        .ok()?;

    // The SENT user message carries parts: the text, then the image as
    // a data: URL (the fake store serves no public links, so
    // externalize inlines the bytes).
    let sent = rig.requests();
    let body = sent[0].body.as_ref().expect("call body");
    let parts = body["messages"][0]["content"].as_array().expect("parts");
    assert_eq!(parts[0]["type"], json!("text"));
    assert_eq!(parts[1]["type"], json!("image_url"));
    let url = parts[1]["image_url"]["url"].as_str().expect("inline url");
    assert!(url.starts_with("data:image/png;base64,"), "not inlined: {url}");

    // The KEPT conversation holds the stored-file value in the media
    // slot, never the inlined bytes.
    let history = conversation(&rig, outcome.output("historyFile")?)?;
    let stored_slot = &history[0]["content"][1]["image_url"]["url"];
    assert!(
        stored_slot.get("__weft_image__").is_some(),
        "history must hold the stored value, got {stored_slot}"
    );
    Ok(())
}

/// A conversation file whose earlier turn attached a picture: the next
/// turn sends that picture again (the provider reads the whole
/// conversation each call), while the file keeps the stored-file value in
/// its slot, never the bytes or a link, so a growing conversation holds
/// references only.
async fn earlier_media(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["Red."], Some("stop")));
    let image = rig.store_file("square.png", "image/png", b"PNGDATA".to_vec());
    let file = conversation_file(
        &rig,
        json!([
            { "role": "user", "content": [
                { "type": "text", "text": "what colour is it?" },
                { "type": "image_url", "image_url": { "url": image.clone() } },
            ] },
            { "role": "assistant", "content": "Red." },
        ]),
    );
    let outcome = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "and again?", "historyFile": file }))
        .await
        .ok()?;

    let sent = rig.requests()[0].body.clone().expect("call body");
    let url = sent["messages"][0]["content"][1]["image_url"]["url"].as_str().expect("the earlier picture is sent");
    assert!(url.starts_with("data:image/png;base64,"), "not inlined: {url}");

    let kept = conversation(&rig, outcome.output("historyFile")?)?;
    assert_eq!(kept.len(), 4, "{kept:?}");
    assert_eq!(kept[0]["content"][1]["image_url"]["url"], image, "the slot keeps the stored-file value");
    let text = serde_json::to_string(&kept).expect("json");
    assert!(!text.contains("data:image") && !text.contains("base64,"), "the file holds no bytes: {text}");
    Ok(())
}

/// A conversation kept across runs whose earlier turns attached files
/// that were deleted since (they belonged to the runs they arrived in):
/// the next turn goes through. The model reads a note where each one
/// was, a message made only of a picture stays a message, the files
/// still stored are sent as before, the node logs what is missing, and
/// the conversation file keeps its references untouched.
async fn deleted_earlier_media(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["Sorry."], Some("stop")));
    let photo = rig.store_file("square.png", "image/png", b"PNGDATA".to_vec());
    let alone = rig.store_file("alone.png", "image/png", b"PNGDATA".to_vec());
    let voice = rig.store_file("voice.mp3", "audio/mpeg", b"ID3".to_vec());
    let clip = rig.store_file("clip.mp4", "video/mp4", b"\x00\x00\x00\x18ftypmp42".to_vec());
    let still_there = rig.store_file("kept.png", "image/png", b"PNGDATA".to_vec());
    for gone in [&photo, &alone, &voice, &clip] {
        rig.delete_file(gone);
    }
    let history = json!([
        { "role": "user", "content": [
            { "type": "text", "text": "what colour is it?" },
            { "type": "image_url", "image_url": { "url": photo.clone() } },
        ] },
        { "role": "assistant", "content": "Red." },
        { "role": "user", "content": [{ "type": "image_url", "image_url": { "url": alone.clone() } }] },
        { "role": "assistant", "content": "A circle." },
        { "role": "user", "content": [
            { "type": "input_audio", "input_audio": { "data": voice.clone() } },
            { "type": "video_url", "video_url": { "url": clip.clone() } },
            { "type": "image_url", "image_url": { "url": still_there.clone() } },
            { "type": "image_url", "image_url": { "url": photo.clone() } },
        ] },
        { "role": "assistant", "content": "Noted." },
    ]);
    let file = conversation_file(&rig, history.clone());
    let outcome = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "and the first one?", "historyFile": file }))
        .await
        .ok()?;
    assert_eq!(outcome.outputs["response"], json!("Sorry."));

    let note = |what: &str| json!({ "type": "text", "text": format!("[{what} was attached here and is no longer stored]") });
    let sent = rig.requests()[0].body.clone().expect("call body");
    let messages = sent["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 7, "every turn is still sent: {messages:?}");
    assert_eq!(messages[0]["content"][0], json!({ "type": "text", "text": "what colour is it?" }));
    assert_eq!(messages[0]["content"][1], note("an image (\"square.png\")"));
    assert_eq!(messages[2]["content"], json!([note("an image (\"alone.png\")")]), "a picture alone becomes one text part");
    let last = messages[4]["content"].as_array().expect("parts");
    assert_eq!(last[0], note("an audio clip (\"voice.mp3\")"));
    assert_eq!(last[1], note("a video (\"clip.mp4\")"));
    let url = last[2]["image_url"]["url"].as_str().expect("the picture still stored is sent");
    assert!(url.starts_with("data:image/png;base64,"), "not inlined: {url}");
    assert_eq!(last[3], note("an image (\"square.png\")"), "named again where it is attached again");

    let warnings: Vec<String> =
        rig.logs().into_iter().filter(|(level, _)| *level == LogLevel::Warn).map(|(_, line)| line).collect();
    assert_eq!(warnings.len(), 1, "one line for the call: {warnings:?}");
    for said in ["square.png", "alone.png", "voice.mp3", "clip.mp4", "deleted with that run", "KeepFile"] {
        assert!(warnings[0].contains(said), "the log names {said}: {}", warnings[0]);
    }
    assert!(!warnings[0].contains("kept.png"), "{}", warnings[0]);

    let kept = conversation(&rig, outcome.output("historyFile")?)?;
    assert_eq!(kept[..6], history.as_array().expect("a list")[..], "the file keeps its references, no note is written");
    assert_eq!(kept.len(), 8, "plus this turn");
    Ok(())
}

/// A file THIS call attaches that is gone is a mistake to say, not to
/// note: the call fails before anything is sent, in storage's words,
/// even when an earlier turn names the same file.
async fn deleted_media_of_this_call(rig: FakeRig) -> WeftResult<()> {
    let photo = rig.store_file("square.png", "image/png", b"PNGDATA".to_vec());
    rig.delete_file(&photo);
    let err = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "what is it?", "media": photo.clone() }))
        .await
        .failure()?;
    assert!(err.contains("is no longer available"), "{err}");
    let file = conversation_file(
        &rig,
        json!([{ "role": "user", "content": [{ "type": "image_url", "image_url": { "url": photo.clone() } }] }]),
    );
    let err = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "again", "media": photo, "historyFile": file }))
        .await
        .failure()?;
    assert!(err.contains("is no longer available"), "{err}");
    assert!(rig.requests().is_empty(), "nothing was sent");
    assert!(rig.logs().iter().all(|(level, _)| *level != LogLevel::Warn), "nothing was noted");
    Ok(())
}

/// The native Anthropic wire: a turn that was only a picture, now
/// deleted, goes out as a user message holding the note as text.
async fn deleted_media_anthropic(rig: FakeRig) -> WeftResult<()> {
    let body = format!(
        "data: {}\n\ndata: {}\n\ndata: {}\n\n",
        json!({ "type": "content_block_delta", "delta": { "type": "text_delta", "text": "Ok" } }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 1 } }),
        json!({ "type": "message_stop" }),
    );
    rig.respond_raw("POST", "/v1/messages", 200, "text/event-stream", body.into_bytes());
    let photo = rig.store_file("alone.png", "image/png", b"PNGDATA".to_vec());
    rig.delete_file(&photo);
    let file = conversation_file(
        &rig,
        json!([
            { "role": "user", "content": [{ "type": "image_url", "image_url": { "url": photo } }] },
            { "role": "assistant", "content": "A circle." },
        ]),
    );
    rig.run(
        &LlmInferenceNode,
        json!({
            "provider": { "kind": "anthropic", "model": "claude-x", "account": rig.access("anthropic") },
            "prompt": "and now?",
            "params": { "maxTokens": 32 },
            "historyFile": file,
        }),
    )
    .await
    .ok()?;
    let sent = rig.requests()[0].body.clone().expect("call body");
    let first = &sent["messages"][0];
    assert_eq!(first["role"], json!("user"));
    // Text alone: the wire writes it as a plain string, or as one text
    // block when the message carries a cache mark.
    let text = match &first["content"] {
        Value::Array(blocks) => {
            assert_eq!((blocks.len(), &blocks[0]["type"]), (1, &json!("text")), "{first}");
            blocks[0]["text"].clone()
        }
        text => text.clone(),
    };
    assert_eq!(text, json!("[an image (\"alone.png\") was attached here and is no longer stored]"));
    Ok(())
}

/// What a KeepFile node (`scope: project`) hands on is a file of the
/// project: attached, the conversation holds that reference, which no
/// run's deletion touches, and later turns send the picture again.
async fn project_media(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", sse(&["A cat."], Some("stop")));
    let photo = rig.store_file_in(&StorageScope::Project, "cat.png", "image/png", b"PNGDATA".to_vec());
    let file = conversation_file(&rig, json!([]));
    let first = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "what is it?", "media": photo.clone(), "historyFile": file }))
        .await
        .ok()?;
    let kept = conversation(&rig, first.output("historyFile")?)?;
    let slot = &kept[0]["content"][1]["image_url"]["url"];
    assert_eq!(*slot, photo, "the conversation holds the project's file");
    assert!(StoredFile::from_value(slot)?.key.contains("/project/"), "{slot}");

    let next = first.output("historyFile")?.clone();
    rig.run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "is it asleep?", "historyFile": next })).await.ok()?;
    let sent = rig.requests()[1].body.clone().expect("call body");
    let url = sent["messages"][0]["content"][1]["image_url"]["url"].as_str().expect("the picture is sent again");
    assert!(url.starts_with("data:image/png;base64,"), "{url}");
    assert!(rig.logs().iter().all(|(level, _)| *level != LogLevel::Warn), "nothing is missing");
    Ok(())
}

async fn tool_round(rig: FakeRig) -> WeftResult<()> {
    // A reply that ONLY calls a tool: no text, tool_call deltas, then
    // the tool_calls finish reason.
    let body = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({ "id": "gen-1", "choices": [{ "delta": { "tool_calls": [
            { "index": 0, "id": "call_1", "type": "function",
              "function": { "name": "dog_name", "arguments": "{}" } }
        ]}}]}),
        json!({ "id": "gen-1", "choices": [{ "delta": {}, "finish_reason": "tool_calls" }] }),
    );
    rig.respond_raw("POST", "/api/v1/chat/completions", 200, "text/event-stream", body.into_bytes());
    rig.wire_output("historyFile");
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({
                "provider": provider(&rig),
                "prompt": "what is my dog's name?",
                "tools": [{ "name": "dog_name", "description": "the dog's name",
                            "parameters": { "type": "object", "properties": {} } }],
                "toolChoice": "required",
            }),
        )
        .await
        .ok()?;

    // The declaration and the choice rode the request.
    let sent = rig.requests();
    let body = sent[0].body.as_ref().expect("call body");
    assert_eq!(body["tools"][0]["function"]["name"], json!("dog_name"));
    assert_eq!(body["tool_choice"], json!("required"));

    // The model's call surfaced on toolCalls (a text-less reply with
    // calls has substance), and the kept conversation closes with the
    // assistant's tool-call message for the role-tool append to chain
    // onto.
    // ToolCall is weft's flat shape ({id, name, arguments}), not the
    // provider's nested `function` envelope.
    let calls = outcome.outputs["toolCalls"].as_array().expect("toolCalls").clone();
    assert_eq!(calls[0]["id"], json!("call_1"));
    assert_eq!(calls[0]["name"], json!("dog_name"));
    let history = conversation(&rig, outcome.output("historyFile")?)?;
    let last = history.last().expect("assistant message");
    assert_eq!(last["role"], json!("assistant"));
    assert_eq!(last["tool_calls"][0]["id"], json!("call_1"));
    Ok(())
}

async fn params_shape(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        200,
        "text/event-stream",
        sse(&["ok"], Some("stop")),
    );
    rig.run(
        &LlmInferenceNode,
        json!({
            "provider": provider(&rig),
            "prompt": "hi",
            "params": {
                "systemPrompt": "Be brief.",
                "temperature": 0.25,
                "maxTokens": 64,
                "reasoning": true,
                "reasoningEffort": "low",
            },
        }),
    )
    .await
    .ok()?;

    let sent = rig.requests();
    let body = sent[0].body.as_ref().expect("call body");
    assert_eq!(body["temperature"], json!(0.25));
    // The OpenAI-wire limit key (max_completion_tokens); Anthropic's
    // native wire writes max_tokens instead, asserted in its own test.
    assert_eq!(body["max_completion_tokens"], json!(64));
    assert_eq!(body["reasoning"]["effort"], json!("low"));
    // The system prompt seeded the conversation as its first message.
    assert_eq!(body["messages"][0]["role"], json!("system"));
    assert_eq!(body["messages"][0]["content"], json!("Be brief."));
    assert_eq!(body["messages"][1]["role"], json!("user"));
    Ok(())
}

async fn history_system_wins(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        200,
        "text/event-stream",
        sse(&["ok"], Some("stop")),
    );
    // The conversation already opens with its own system message; the
    // params' prompt must NOT override or duplicate it.
    let file = conversation_file(&rig, json!([
        { "role": "system", "content": "You are Rex." },
        { "role": "user", "content": "hi" },
        { "role": "assistant", "content": "hello" },
    ]));
    let outcome = rig.run(
        &LlmInferenceNode,
        json!({
            "provider": provider(&rig),
            "prompt": "hi again",
            "historyFile": file,
            "params": { "systemPrompt": "You are someone else." },
        }),
    )
    .await
    .ok()?;
    let kept = conversation(&rig, outcome.output("historyFile")?)?;
    assert_eq!(kept.iter().filter(|m| m["role"] == json!("system")).count(), 1, "kept as it was: {kept:?}");

    let sent = rig.requests();
    let body = sent[0].body.as_ref().expect("call body");
    let messages = body["messages"].as_array().expect("messages");
    assert_eq!(messages[0]["content"], json!("You are Rex."));
    let systems = messages.iter().filter(|m| m["role"] == json!("system")).count();
    assert_eq!(systems, 1, "exactly the conversation's own system message");
    Ok(())
}

async fn anthropic_wire(rig: FakeRig) -> WeftResult<()> {
    // Anthropic's own stream framing: typed events, text deltas, the
    // stop reason on message_delta.
    let body = format!(
        "data: {}\n\ndata: {}\n\ndata: {}\n\n",
        json!({ "type": "content_block_delta", "delta": { "type": "text_delta", "text": "Bonjour" } }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" },
                "usage": { "output_tokens": 2 } }),
        json!({ "type": "message_stop" }),
    );
    rig.respond_raw("POST", "/v1/messages", 200, "text/event-stream", body.into_bytes());
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({
                "provider": { "kind": "anthropic", "model": "claude-x",
                              "account": rig.access("anthropic") },
                "prompt": "greet me",
                "params": { "systemPrompt": "Answer in French.", "maxTokens": 32 },
            }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["response"], json!("Bonjour"));

    // The native envelope: /v1/messages, the system prompt hoisted to
    // the top-level `system` field, max_tokens present (Anthropic
    // rejects a request without it).
    let sent = rig.requests();
    assert_eq!(sent[0].path, "/v1/messages");
    let body = sent[0].body.as_ref().expect("call body");
    // `autoCache` (on by default) marks the persona, which the native
    // wire writes as a text block carrying the cache marker.
    assert_eq!(body["system"][0]["text"], json!("Answer in French."));
    assert_eq!(body["system"][0]["cache_control"]["type"], json!("ephemeral"));
    assert_eq!(body["max_tokens"], json!(32));
    assert_eq!(body["messages"][0]["role"], json!("user"));
    Ok(())
}

async fn custom_no_account(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/v1/chat/completions",
        200,
        "text/event-stream",
        sse(&["local"], Some("stop")),
    );
    // No account on a custom provider: the call rides the plain client
    // (a local or unauthenticated OpenAI-compatible server).
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({
                "provider": { "kind": "custom", "baseUrl": "http://llm.internal/v1",
                              "model": "local-model" },
                "prompt": "hi",
            }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["response"], json!("local"));
    let sent = rig.requests();
    assert_eq!(sent[0].path, "/v1/chat/completions");
    assert_eq!(sent[0].body.as_ref().expect("body")["model"], json!("local-model"));
    Ok(())
}

async fn routing_pins(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        200,
        "text/event-stream",
        sse(&["ok"], Some("stop")),
    );
    let mut provider = provider(&rig);
    provider["servingProvider"] = json!("groq");
    provider["providerFallbacks"] = json!(false);
    rig.run(&LlmInferenceNode, json!({ "provider": provider, "prompt": "hi" }))
        .await
        .ok()?;
    let sent = rig.requests();
    let body = sent[0].body.as_ref().expect("call body");
    assert_eq!(body["provider"]["order"], json!(["groq"]));
    assert_eq!(body["provider"]["allow_fallbacks"], json!(false));
    Ok(())
}

async fn live_completion(rig: LiveRig) -> WeftResult<()> {
    let outcome = rig
        .run(
            &LlmInferenceNode,
            json!({
                "provider": {
                    "kind": "openrouter",
                    "model": "openai/gpt-4o-mini",
                    "account": rig.access("openrouter"),
                },
                "prompt": "Answer with the single word: pong",
            }),
        )
        .await
        .ok()?;
    let text = outcome.output("response")?.as_str().expect("text reply").to_lowercase();
    assert!(text.contains("pong"), "unexpected reply: {text}");
    Ok(())
}

/// The provider refusing the call, the failure both `_error` tests read.
fn refuse_the_call(rig: &FakeRig) {
    rig.respond_raw(
        "POST",
        "/api/v1/chat/completions",
        400,
        "application/json",
        br#"{"error":{"message":"the prompt was refused"}}"#.to_vec(),
    );
}

async fn refused_unwired(rig: FakeRig) -> WeftResult<()> {
    refuse_the_call(&rig);
    let err = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "hi" }))
        .await
        .failure()?;
    assert!(err.contains("the prompt was refused"), "{err}");
    Ok(())
}

/// What the provider answers, and whether the call may be made again.
async fn answered(rig: &FakeRig, status: u16, body: serde_json::Value) -> WeftResult<bool> {
    rig.with_retry();
    rig.respond_status("POST", "/api/v1/chat/completions", status, body);
    let busy = rig.run(&LlmInferenceNode, json!({ "provider": provider(rig), "prompt": "hi" })).await.result.unwrap_err();
    assert!(busy.temporary().is_some(), "{busy:?}");
    Ok(rig.would_repeat().is_none())
}

async fn rate_limited(rig: FakeRig) -> WeftResult<()> {
    assert!(answered(&rig, 429, json!({ "error": { "message": "slow down" } })).await?);
    Ok(())
}

async fn overloaded(rig: FakeRig) -> WeftResult<()> {
    assert!(answered(&rig, 503, json!({ "error": { "message": "later", "type": "overloaded_error" } })).await?);
    Ok(())
}

async fn unavailable_provider(rig: FakeRig) -> WeftResult<()> {
    assert!(answered(&rig, 503, json!({ "error": { "message": "no capacity" } })).await?);
    Ok(())
}

/// The provider may have answered too late, and the call been paid for.
async fn unsure_provider(rig: FakeRig) -> WeftResult<()> {
    assert!(!answered(&rig, 504, json!({ "error": { "message": "too slow" } })).await?);
    Ok(())
}

async fn refused_prompt_is_final(rig: FakeRig) -> WeftResult<()> {
    rig.with_retry();
    refuse_the_call(&rig);
    let refused = rig.run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "hi" })).await.result.unwrap_err();
    assert!(refused.temporary().is_none(), "{refused:?}");
    Ok(())
}

async fn refused_wired(rig: FakeRig) -> WeftResult<()> {
    refuse_the_call(&rig);
    rig.wire_output("_error");
    let outcome = rig
        .run(&LlmInferenceNode, json!({ "provider": provider(&rig), "prompt": "hi" }))
        .await
        .ok()?;
    let error = outcome.output("_error")?.as_str().expect("error is a string").to_string();
    assert!(error.contains("the prompt was refused"), "{error}");
    for port in ["response", "historyFile", "toolCalls"] {
        assert!(!outcome.outputs.contains_key(port), "a caught failure emits nothing on {port}");
    }
    Ok(())
}

async fn mistake_wired(rig: FakeRig) -> WeftResult<()> {
    rig.wire_output("_error");
    let no_connection = json!({ "kind": "openrouter", "model": "openai/gpt-test" });
    let err = rig
        .run(&LlmInferenceNode, json!({ "provider": no_connection, "prompt": "hi" }))
        .await
        .failure()?;
    // An OpenRouter provider always carries its connection: the record's
    // `openrouter` reading has `account` as a field, so the read refuses it.
    assert!(err.starts_with("input error") && err.contains("account"), "{err}");
    assert!(rig.requests().is_empty(), "a program mistake refuses before anything is sent");
    Ok(())
}
