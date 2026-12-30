# Writing a trigger

A trigger starts runs from outside. It has two bodies instead of one.

```rust
#[async_trait]
impl Node for CronNode {
    async fn setup_trigger(&self, ctx: RunContext) -> WeftResult<()> {
        let expression: String = ctx.inputs.get("cron")?;
        let timezone: String = ctx.inputs.get("timezone")?;
        ctx.register_signal(Timer { spec: TimerSpec::Cron { expression, timezone } }).await
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        ctx.pulse_downstream(ctx.fan_declared(&ctx.wake.record()?)).await
    }
}
```

`setup_trigger` runs once, when somebody activates the project. `run` fires
every time the thing actually happens.

In the metadata:

```json
"features": { "isTrigger": true },
"firesWith": { "chatId": "String", "text": "String", "caller?": "JsonDict" }
```

## Setup

Read your inputs, decide what should wake you, and register it. That is all.

You never listen for anything yourself. No socket, no polling loop, no webhook
handler. You say what should wake you and the runtime does the holding, the
renewing and the checking that the event is real.

Two things to know about it.

**Setup reaches out.** A trigger that waits for Slack messages registers a
subscription with Slack right there. If that cannot be done, activation fails
on the spot naming what is missing, rather than leaving a trigger that looks
armed and is dead. A `weft resync` runs setup at least twice, once to check it
before anything goes down and again as the trigger comes back on, so anything
your node does there has to be safe to repeat.

**Your inputs are frozen at that moment.** Whatever they were is snapshotted
alongside the registration and replayed onto `ctx.inputs` on every firing. The
nodes upstream do not run again per event. When somebody changes one, they have
to run `weft resync`, and that is why.

Register once per node per setup. A second call is a loud error rather than a
trigger that quietly never fires.

## Firing

`run` gets the event on `ctx.wake`, a bag with the same methods as
`ctx.inputs`. Your declared inputs are there too, replaying the snapshot.

```rust
let chat_id: String = ctx.wake.get("chatId")?;
```

`ctx.fan_declared(&ctx.wake.record()?)` is the common shape: take the whole
payload and fan its keys onto your same-named output ports, skipping anything
you did not declare.

## firesWith

Say exactly what the event carries. The `?` goes on the **name**:

```json
"firesWith": { "chatId": "String", "caller?": "JsonDict" }
```

It is checked both ways before your body runs. A payload missing a field you
declared without `?` is refused, and so is one carrying a field you never
declared, at the top level and nested. `weft run --fire` checks a payload you
typed by hand against it too.

The metadata does not load if a node that is not a trigger declares
`firesWith`, or if a type in its `firesWith` is not a weft type. A trigger may
leave `firesWith` out, but then nothing checks what it fires with, and `weft
run --fire` cannot tell you what to send.

## What can wake you

| Kind | What it is |
|---|---|
| `Timer` | A delay, a date, or a cron schedule. A delay counts from when it was asked for: the activation for a trigger, the `state.wait` call for a node that waits |
| `Form` | A person filling something in |
| `Route` | An inbound HTTP request |
| `Socket` | An inbound WebSocket |
| `SocketListen` | A socket weft dials out to and holds |
| `StreamListen` | A TCP or TLS stream |
| `SseSubscribe` | A server-sent-event stream weft subscribes to. One event can be at most 8 MiB: if the stream sends more than that without the blank line that ends an event, the trigger stops and gives the size limit as its error |
| `PollEndpoint` | An address weft checks on a timer. For waiting on the status address of a job your node started, go and read [waiting on a job a service runs](durable-execution.md#waiting-on-a-job-a-service-runs) |
| `ProviderEvents` | A service's own events, by topic, through its recipe |
| `ProgramEvent` | An event the program sends itself. Nothing listens for it: go and read [sending an event to a trigger](ctx.md#sending-an-event-to-a-trigger) |

If your node registers a `SocketListen` or `StreamListen` with a connection,
the text frames it sends (and a stream's address) can name the connection's
stored values as `{name}`, and the value goes in as it is. When the value is
something a person typed into a line protocol, like a password in an IMAP
`LOGIN`, write `{name|quoted}` instead: weft wraps it in `"` and escapes `\`
and `"`, so `a1 LOGIN {user|quoted} {password|quoted}` signs in whatever the
password holds. A value with a line break in it cannot be quoted and is
refused rather than sent as a second command.

`ProviderEvents` is the one to reach for when the service has a recipe, because
it takes care of both roads: a provider that pushes to you, and one you have to
dial. Go and read [events from a service](../connections/events.md).

## Asking a person

If your node needs somebody to answer something, build a `Form` from whatever
you have in hand and wait on it with `state.wait` (or register it, if your node
is a trigger). The fields are plain data, so a node can ask a question it only
learned about while it ran:

```rust
use weft::signal::{ChoiceOption, Form, FormField};

let options = vec![ChoiceOption::new("left", "Go left"), ChoiceOption::text("Right")];
let form = Form::for_person("agent-question", Some("The agent is stuck".into()), None, vec![
    FormField::display("said", "What it said", json!(said)),
    FormField::choice("pick", "Which way?", options).required(),
    FormField::text("other", "Or tell it something else").placeholder("Your answer").answering_for("pick"),
    FormField::decision("allow", "Let it run this command?").approve_label("Allow").reject_label("Deny"),
]);
let schema = form.schema.clone();
let submission = state.wait(|s| &mut s.submission, form).await?;
let answers = schema.answers(&submission)?;
let allowed = answers.decision("allow")?;
let picked: Option<String> = answers.value("pick")?;
```

The person answers it in the browser extension (for setting that up, go and
read [putting a person in the loop](../build/a-person-in-the-loop.md)).

| Field | What the person sees | What you read back |
|---|---|---|
| `display(key, label, value)` | The value, as text, or as JSON for a list or a record | Nothing |
| `display_image(key, label, image)` | The image, stored or at a URL | Nothing |
| `chat_history(key, label, conversation)` | A conversation, message by message, from a file holding a `ChatHistory` (the file a model node keeps its conversation in), so the person sees what led to the question | Nothing |
| `decision(key, label)` | Approve and reject buttons, their texts set with `.approve_label` and `.reject_label` | `answers.decision(key)`, `true` for approve |
| `choice(key, label, options)` | The options, to pick one | `answers.value::<String>(key)`: the picked option's value, an empty string when none was picked |
| `choices(key, label, options)` | The options, to pick any of them | `answers.value::<Vec<String>>(key)`: the picked options' values, an empty list when none was picked |
| `text(key, label)`, `long_text(key, label)` | A one-line box, or a bigger one, with `.placeholder(text)` shown while it is empty | `answers.value::<String>(key)`, an empty string when left blank |

Each option is a `ChoiceOption`. The person sees its label, and the answer
carries its value, so if you want an id back, write `ChoiceOption::new(id,
label)`, and two options may then show the same text. `ChoiceOption::text(t)`
shows `t` and answers `t`, and `.described(text)` adds a line under the label.

If you need an answer to a field, mark it `.required()`. The extension keeps
its Submit button off until the field has one, and `schema.answers` refuses a
submission where it is blank (nothing, an empty string, or an empty list),
naming the field. When a box is a second way of answering a field, like the
"or tell it something else" box above, mark the box `.answering_for(key)`, and
text in it counts as an answer to that field.

`answers.value` gives `None` only when the submission carried nothing for the
field at all. The extension sends every field it shows, so what you get from
it is the value as the table says, blank included, unless the field is
required. `answers.value` fails naming the field when what came back does not
read as the type you asked for, and `schema.answers` fails naming the field
when a decision came back as anything other than `true`, `false`, `"approve"`
or `"reject"`. A form with two fields under one key, a required field that only
shows something, or a box answering for a field that is not there is refused
when it is registered.

If your node's fields come from its own settings instead, the way HumanQuery's
`fields` list does, declare the kinds in your metadata's
[`portsFromConfig`](metadata.md#portsfromconfig), each with a `render`, and
`ConfigForm` does the rest. `ConfigForm::of(self.manifest(), &ctx.inputs)?`
reads the entries, `.fields(&prefill)` builds them (a field that shows a value
takes it from `prefill` by its key), and `.outputs(&answers)` puts each answer
on the port its entry added. A decision sets only the port of the side the
person chose, `{key}Approved` or `{key}Rejected`, and the other one closes.

## A trigger that polls a list

If the service only offers "list the latest items" (a mailbox, a database
query), register a `PollEndpoint` with a `delta`, and weft fires one run per
new item instead of one per poll:

```rust
use weft::access::client::url;
use weft::signal::{DeltaMode, PollDelta, PollEndpoint, PollPaging};

ctx.register_signal(PollEndpoint {
    url: url(API, &["messages"])?.query("maxResults", 500).into(),
    interval_secs: interval,
    delta: Some(PollDelta {
        items: "messages".into(),
        cursor_field: Some("id".into()),
        mode: DeltaMode::Set,
        cursor_param: None,
        paging: Some(PollPaging::query("nextPageToken", "pageToken")),
    }),
    access: Some(weft::primitive::AccessRef::from(&account)),
    ..Default::default()
})
.await
```

`items` is the dotted path to the list in the answer. `cursor_field` is the
field that tells items apart: with `DeltaMode::Max` an item is new when that
field is above the highest one seen so far, which needs a field that only
grows in the order items show up; with `DeltaMode::Set` it is new when weft
has not seen its id recently, for a list whose ids are opaque. The first poll
after activation only records what is there and fires nothing, so activation
means "from now on". Each run gets the item on `ctx.wake` as `item`.

If your items have an id of their own, use `DeltaMode::Set` on that id.
`DeltaMode::Max` has no id to know an item by: it knows one by its cursor
value and everything it says. That matters when weft offers an item that
already started a run a second time, which happens if the listener died before
it wrote the cursor down, or if another item with the same cursor value found
the trigger's queue full. If the feed changed anything in the item since (a
view count, an edited field), it counts as a new item and runs again.

If the list comes in pages, newest first, say how to ask for the next one in
`paging`, so a burst bigger than one page is not cut to its newest page:

- `PollPaging::query(next, param)`: the answer says the next page's cursor at
  the dotted path `next`, and the next request sends it as the query
  parameter `param`;
- `PollPaging::body(next, field)`: the next request sends it as the field
  `field` of the JSON body, for a `PollMethod::Post` poll whose `body` is an
  object.

Each poll then follows the pages until one holds an item it has already
seen, or the answer names no next page (a cursor that is missing, empty or
not a string), and fires every new item it read. The first poll after
activation reads the first page alone. If more than 50 pages of new items
arrived since the last poll, the poll fails and fires nothing, rather than
firing only part of the burst: the log says `paged poll ran past its page
limit`, and the fix is polling more often (`interval_secs`) or asking for
bigger pages. Set `paging: None` for a list that fits one answer.

`paging` needs a `cursor_field`, a JSON answer (not `PollFormat::Feed`), and
no `cursor_param` beside it, since that already says where the next request
starts. Activation refuses each of those, saying which.

## A held connection that drops

If your trigger holds a connection open (`SseSubscribe`, `StreamListen`,
`SocketListen`), that connection will drop at some point, and weft dials it
again. What the service sent while it was down comes back only if the service
can be asked for it, and that depends on the kind.

### Server-sent events

Server-sent events have a standard way of asking, and weft uses it. It
remembers the `id:` of the last event it handed on, and every time it connects
again it sends that id as the `Last-Event-ID` header. An event with an `id:` is
also named by that id together with its event name and data, so if the source
sends one twice, a durable run starts once for it (for what a name does, go
and read
[what happens when an event arrives](../running/architecture.md#what-happens-when-an-event-arrives)).

So if you write the service on the other end, for example the container of an
infra node that sends events, four things make its events survive a drop:

1. Put an `id:` line on every event, and never use one twice, including after
   your service restarts. A counter that starts at 1 again on every start
   breaks this; a counter behind the time the service started does not.
2. Keep your recent events. A bounded list is enough.
3. When a request comes with `Last-Event-ID`, send every event you kept after
   that one, in order, before anything new, exactly as you sent them the first
   time. If you no longer hold that id, decide what you do (send everything
   you kept, or nothing) and log it, so nobody is left guessing whether events
   went missing.
4. As soon as a connection opens, after what you send again, send one block
   holding only `id: <the id of your last event>` and a blank line. weft can
   only ask from an id it was given, so without this block an event that
   arrives while the very first connection is down is never asked for.

When an event finds its trigger's queue full, weft waits until the queue has
room, then connects again and asks for it with `Last-Event-ID`. (If your
source sends a new event before that, weft connects again then.) That works
only if your source does point 3. If
the new connection brings a newer event instead of the one asked for, weft
takes it that the source keeps no events. It says so in the listener's log
(`weft daemon logs` on your machine; on a cloud install, [the holders'
logs](../running/cloud.md#when-something-goes-wrong)) and on the trigger's line
in `weft status`. From then on it stays connected and logs each event that
finds no room as lost, the way it does for a stream with no ids. It asks a source this way once: a source that does not keep its
events is not dialed again for every event while a queue is full.

weft keeps that last id in memory and writes nothing per event. If weft
restarts, if the trigger is registered again, or if a cloud install moves the
connection to another process, weft connects with no `Last-Event-ID`, and what
the source sent in between is missed. Say so in your node's description if that matters to the
people using it.

### A stream that numbers its items

A raw TCP or TLS stream has no such header. But if the service numbers its
items in the order they come and lets you ask for the ones after a number (a
mailbox's UIDs over IMAP, a log's offsets), give the `StreamListen` a `place`.

The example is a mailbox. `watch` is a `StreamListen` whose connect dialogue
signed in (`a1`), opened the inbox (`a2`) and went idle (`a3`), so the `ask`
below first leaves idle (`DONE`) and ends by going back to it. For the whole
trigger, go and read `catalog/email/receive_email/mod.rs`.

```rust
use weft::signal::{ScriptStep, SocketFrame, StreamPlace};

let text = |body: &str| SocketFrame::Text { body: body.into() };
let watch = watch.keeping_place(StreamPlace {
    numbering: r"\[UIDVALIDITY (\d+)\]".into(),
    next: r"\[UIDNEXT (\d+)\]".into(),
    ask: vec![
        ScriptStep { send: text("DONE\r\n"), until: r"^a\d+ OK".into() },
        ScriptStep { send: text("a4 UID FETCH {from}:* (UID)\r\n"), until: "^a4 OK".into() },
        ScriptStep { send: text("a9 IDLE\r\n"), until: r"^\+".into() },
    ],
    ask_fails: Some(r"^a\d+ (NO|BAD)".into()),
    item: r"^\* \d+ FETCH \(.*\bUID (\d+)".into(),
});
```

`numbering` and `next` are read from the answers to your connect dialogue: the
name of the numbering the numbers belong to, and the number the next item will
get. `ask` is what to send to list the items after the last one handed on. Its
frames can name `{after}` (that last number) and `{from}` (that number plus
one), and it has to leave the stream the way your connect dialogue did. `item`
reads one item's number out of what comes back.

If the service can refuse the `ask`, give `ask_fails` the pattern of its
refusal. A step's `until` that also matched a refusal would complete the step,
and weft would read the empty answer as "nothing new". With `ask_fails`, a
refusal drops the connection with the service's own words as the reason, and
the next connection asks again from the same number.

If the service can refuse a step of your connect dialogue, say what that
looks like too, with `refused_by`:

```rust
let watch = watch.refused_by(
    r"^a\d+ (NO|BAD)|^\* BYE",                               // script_fails
    Some(r"(?i)^a1 NO.*(login|authenticat|password)"),       // credential_refused
);
```

The first pattern (`script_fails`) is any refusal: the connection is dropped,
the node shows the service's own words, and weft dials again. Without it, a
service that refuses the sign-in and hangs up shows only "pipe closed". The
node says "connected" once the whole dialogue completed, never before.

The second (`credential_refused`) is the service refusing the user or the
password. If weft had kept those credentials from an earlier connect, it
fetches the connection's again and tries once more, in case they changed. If
the service refuses those too, or if the first ones had just been fetched, the
trigger stops with the service's words as the reason. Reconnecting the
connection brings it back. A trigger with no connection stops at the first
such refusal; after fixing it, run `weft deactivate` and then `weft activate`.

With a place, the trigger works differently from a plain stream:

- It fires once per item, with `{ "numbering": <text>, "number": <n> }` on
  `ctx.wake`. Your `run` body fetches the item itself. A unit matching `fire`
  no longer fires anything: it is what makes weft run the `ask`.
- weft keeps the last number on the trigger, in the database, so it is still
  there after a restart of weft. After every connect it runs the `ask`, and
  whatever arrived meanwhile fires then. During a long burst it writes the
  number after every ten items.
- The first connection after activation only records where the stream stands
  and fires nothing, so activation means "from now on".
- If `numbering` reads another value than the one kept, the service has
  numbered its items afresh and the kept number means nothing. The trigger
  keeps running: it records where the stream stands now, fires for what
  arrives after that, and says what it may have missed (see below).

### When the place a trigger kept stops meaning anything

A trigger that keeps a place (the last mail it handed on, a feed's cursor, the
files it saw in a folder) can find that place useless one day: the service
numbered its items afresh, or the state on the trigger no longer reads. Every
kind weft ships then does the same thing, and if you build on one of them you
get it for free:

- It never turns itself off for that. A trigger that stopped would miss
  everything until somebody noticed.
- It goes on from now and never hands on old items again, since a run for a
  mail from last year is worse than a missed one.
- It says so, in the log and on the trigger's line in `weft status`, with the
  moment it happened: `may have missed events since 2026-12-29 14:05 UTC, and
  went on from there: ...`. The line stays until the trigger is registered
  again. If you have read it and want it gone, run `weft deactivate` and then
  `weft activate`. (`weft activate` alone leaves a trigger that is on as it
  is.) A `weft resync` clears it too if the trigger is behind the build.

What is left for you is the `run` body and the description. If a run is handed
an item under a numbering that is gone, fail that run and say why, and never
tell the person to activate the trigger again: it is already carrying on. If
your service is known to number afresh often (some mail servers do it at every
connection), say in the node's description that items arriving while the
connection is down are missed there.

Something a person has to fix is different, and still stops the trigger with
the reason on its node: a refused password is sent again for ever otherwise.

### WebSockets, and streams with no numbers

A WebSocket has no standard way to ask for what was missed, and neither does a
stream whose service numbers nothing. weft dials again and carries on from what
is sent after that; what was sent while the connection was down is gone.

## Two things a trigger cannot do

It cannot be wired from another trigger, and nothing downstream of a trigger
can be an infra node. Both are refused at compile time, because a trigger's
inputs are frozen at setup and provisioning happens before any event exists.

It also cannot sit inside a loop. It registers once for the project, so a
per-iteration one is not a thing.

## Testing one

```rust
rig.run_setup_trigger(&CronNode, json!({ "cron": "0 0 9 * * *" })).await.ok()?;
assert_eq!(rig.registered_signals().len(), 1);

let outcome = rig.wake(json!({ "scheduledTime": "2026-01-05T09:00:00Z", "actualTime": "2026-01-05T09:00:01Z" }))
    .run(&CronNode, json!({})).await.ok()?;
```

`fake` is the top tier for a trigger. The live rig drives a plain `run` body,
so a live test on a trigger is refused.
