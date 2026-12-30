# Testing a node

Tests live beside the node, in a `tests.rs` in its own folder. An access node
has no `tests.rs`: the `access_node!` macro is its whole body. What it does
have to prove is its recipe, and a `verify` block is proven with
[example requests](#testing-a-verify-block) written beside it.

`tests.rs`:

```rust
pub fn tests() -> Vec<NodeTest> {
    vec![NodeTest::fake("counts_words", counts_words)]
}

async fn counts_words(rig: FakeRig) -> WeftResult<()> {
    let outcome = rig.run(&WordCountNode, json!({ "text": "one two three" })).await.ok()?;
    assert_eq!(outcome.outputs["count"], json!(3.0));
    Ok(())
}
```

`mod.rs` bridges it in:

```rust
#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for WordCountNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }
    // ...
}
```

There is no registry and no list to maintain. The runner walks the nodes the
binary already has and asks each one for its tests.

```bash
weft test-node WordCount        # one node
weft test-node slack            # one package
weft test-node slack WordCount  # several, built together
weft test-node                  # everything
```

## Three tiers

| Tier | What it gets | Costs |
|---|---|---|
| `basic` | Nothing. A plain function testing your own logic | Nothing |
| `fake` | Canned HTTP, in-memory storage, canned signals, fake connections | Nothing |
| `live` | The real runtime: real connections, real calls, real metering | Real money |

Basic and fake run by default. **Live never runs unless you ask**, and the
runner confirms before it does.

Basic and fake run right there with cargo: they need no Docker and no
runtime, and only the packages you targeted get built.

Two things to know. A `basic` test is a plain sync function and the runner is
already inside an async runtime, so building one inside it panics. And for a
trigger or an infra node, `fake` is the top tier: the live rig drives a plain
`run` body, so a live test on those is refused.

A fake test that never finishes fails by name after 30 seconds, and tells you
where to look:

```text
test 'reads the stream' did not finish within 30s. Something in it is waiting
for what it never gets: a cursor reading a bus nothing closes, a caller nobody
attaches, a signal nobody answers.
```

## The fake rig

| You want | Call |
|---|---|
| Run the node | `rig.run(&node, json!({...}))` |
| Run its trigger setup, or its infra | `rig.run_setup_trigger(...)`, `rig.run_provision_infra(...)` |
| Run its body the way weft does right after an apply (`ctx.is_setup()` true) | `rig.run_infra_setup(&node, json!({...}))` |
| Canned HTTP | `rig.respond(method, path, body)`, `rig.respond_status(...)`, `rig.respond_raw(...)`, `rig.respond_with_headers(...)` for an answer that lives partly in a header (a created id, an ETag) |
| An answer for one host only, or for one body | `rig.respond_to(Route::new(method, "https://host/path").when_body(json!({...})), Answer::json(...))` ([routes and answers](#routes-and-answers)) |
| An answer that changes call after call (a job polled until done, a 429 and then a 200) | `rig.respond_in_order(Route::new(method, path), [Answer::status(429, ...), Answer::json(...)])` |
| A redirect | `Answer::redirect(302, "https://other.host/path")`, which the rig follows as the real client does |
| A server it cannot reach at all | `rig.fail_connection(method, path)`: the call errors with no status and no body |
| A private address the program allows | `rig.allow_private_host("localhost:11434")`, standing for the project's [`private_hosts`](ctx.md#addresses-weft-refuses) |
| Check what it sent | `rig.requests()`, `rig.assert_sent(method, path)` |
| Check that a failure is tried again under `_retry` | `rig.with_retry()` before the run. Then `outcome.result.unwrap_err().temporary()` is `Some` for a failure that may pass, and `rig.would_repeat()` is `None` when the node had done nothing a new try would do twice. The rig runs the one try |
| What it saved, and a resume | `rig.saved_state(&node)` is the state its body last saved. Run the node a second time on the same rig and it picks the firing up the way a resumed run does: the body gets that state back, a wait it already made hands back its answer, and a stream input skips what it took. So a publish that must happen once is something you can prove: two runs, one request. Each node keeps its own, so two nodes on one rig never pick up each other's |
| A connection | `rig.access("slack")`, `rig.connection_value(...)`, `rig.connection_permissions(...)` |
| A connection a visitor made | `rig.visitor_connection("postgres")`: a private address typed in it is refused, where one in the author's own connection is reached |
| A trigger's event | `rig.wake(payload)`, `rig.signal(payload)` |
| A live caller | `rig.attach_caller(conn)` |
| A bus going in | `rig.seed_bus(opts)`, giving you a writer and a marker |
| A bus it emitted | `rig.bus(&outcome.outputs["channel"])?`, then read it from its oldest entry with `.cursor_from_start()?` and `cursor.next(&mut HarnessRead)` (`weft::context::HarnessRead`, for test code only: a node body handing it to a read fails) |
| A stored file | `rig.store_file(filename, mime, bytes)` going in; `rig.delete_file(&value)` for one deleted since; `rig.stored_bytes(key)`, `rig.stored_meta(key)` and `rig.stored_files(scope)` for what the node stored; `rig.file_edits()` for every in-place change, with the file, the versions and the diff |
| An infra endpoint | `rig.declare_endpoint(name, url)`, `rig.answer_endpoint(...)`, `rig.refuse_endpoint(...)` |
| What it asked for | `rig.registered_signals()`, `rig.awaited_signals()`, `rig.logs()`, `rig.run_tags()`, `rig.stops()` |
| A port's type, for a node that takes added ports | `rig.output_type(port, ty)`, `rig.input_type(port, ty)` |
| An output something downstream reads | `rig.wire_output(port)`. Nothing is wired unless you say so. `rig.wire_output("_error")` makes a failure come out on `_error`, as it would in a run, and `outcome.output("_error")` reads it |
| An output nothing reads | `rig.unread_output(port)`. A value too big for a wire fails the test unless you say this, so a node that sends too much is caught |
| A server that is there and will not talk, for a node that opens its own socket | `rig.hang_up_server()`, a local port that hangs up on every connection. It is for raw socket clients (a database driver, a mail client): web calls in a fake test never reach the network, so for those use `rig.fail_connection`. If you want a refused connection, use this rather than a closed port: on some machines a closed port hangs until a timeout |

Three things the rig does without being asked, so a test sees what a run
would:

- **It checks the node's own rules first.** The `validate` rules in the
  node's `metadata.json` run on the inputs you hand `rig.run`, before the
  body, and a rule that fires fails the run with its own message. A rule
  about a value, or about which outputs are wired (`rig.wire_output`), is
  decided; one that asks about the program around the node (another wire,
  the install) cannot be, and says nothing.
- **It sends a connection's requests through the service's recipe.** The
  `auth` steps of the service (its headers, its query parameters, its
  `path_prefix`, its `base_url`, its signing) are applied before the canned
  routes are looked at, so `rig.requests()` shows the header the provider
  would get and the address it would get it at. A value the steps need that
  you did not set with `rig.connection_value` stands in as `fake-<name>`
  (`https://fake-<name>.test` when it is a whole base address): a Telegram
  route is declared as `/botfake-token/sendMessage`. A rig built with
  `FakeRig::new()` knows no recipe and sends requests as the node wrote
  them.
- **It refuses a private address**, as a run does
  ([addresses weft refuses](ctx.md#addresses-weft-refuses)), on the first
  request and on every redirect. `rig.allow_private_host(..)` opens one, and
  an address you declared an endpoint at, or set as a connection's base
  address, needs nothing.

A file that lives at a URL reads from the canned routes too, so declare a
route for its address and `ctx.storage()` reads it, a byte range included.

### Routes and answers

`rig.respond` and its siblings answer one method and path on any host, the
same way every time. For more, declare a `Route` and an `Answer`:

```rust
use weft::{Answer, Route};

// One host only. A route with a full address wins over one with a path.
rig.respond_to(Route::new("GET", "https://eu.api.example.com/v1/me"), Answer::json(json!({"region": "eu"})));

// One body only: the request's JSON holds these fields (others may sit beside them).
rig.respond_to(
    Route::new("POST", "/v1/chat").when_body(json!({"model": "small"})),
    Answer::json(json!({"text": "hi"})),
);

// One answer per call. A call after the last one fails, naming the route.
rig.respond_in_order(
    Route::new("GET", "/v1/jobs/7"),
    [Answer::json(json!({"state": "running"})), Answer::json(json!({"state": "done"}))],
);
```

`when_body_text("...")` matches a body that is not JSON by a piece of its
text. Several routes on one address may each carry a condition, and one
without a condition answers whatever the others did not. An `Answer` is
`json(body)`, `status(code, body)`, `raw(code, content_type, bytes)`,
`redirect(code, location)` or `connection_failure()`, and `.header(name,
value)` adds a response header. An endpoint's answers
(`rig.answer_endpoint`) work the same way as `respond_in_order`: one per
call, and a call with none left fails.

The outcome gives you `.ok()` for the happy path, `.failure()` for the error
string, `.paused()` for a run that paused in the body, `.output(port)` for one port, `.infra_spec()` for an infra run, and
`.outputs` for the map. The rig cuts a text or a list over 100 KB and refuses
any other value that big, the way a run does, so what you read in `.outputs` is
what the wire would carry.

Note the last group: in a fake test nothing is really stopped and nothing is
really tagged. The rig records what your node **asked for**, and that is what
you assert on.

In a node test, every `state.wait` takes its answer from what you queued with
`rig.signal`, in the same call. If you want to check what a resume does, run
the node twice on one rig. This one waits for a click, then posts, and the
second run finds both in its saved state:

```rust
rig.respond("POST", "/api/send", json!({"id": "post-1"}));
rig.signal(json!({"ok": true}));
let inputs = json!({"account": rig.access("probe")});

rig.run(&AskThenPost, inputs.clone()).await.ok().expect("waits, is answered, posts");
let again = rig.run(&AskThenPost, inputs).await.ok().expect("picks up from its state");

assert_eq!(again.outputs["reply"], json!({"id": "post-1"}));
assert_eq!(rig.requests().len(), 1, "one post across the two runs");
assert_eq!(rig.awaited_signals().len(), 1, "one wait across the two runs");
```

If you want to prove the node carries on across a pause without doing again
what it did before, queue `rig.signal_paused()`: the node's next wait pauses
the run there, as production does once every node waits, and
`outcome.paused()` says so. The next `rig.run` of the node picks the firing up
at that wait and takes the next answer you queued. A body that does something
else first (reads a bus, yields, saves) is refused with the same message as in
production:

```rust
rig.respond("POST", "/api/send", json!({"id": "post-1"}));
rig.signal_paused();
rig.signal(json!({"ok": true}));
let inputs = json!({"account": rig.access("probe")});

let first = rig.run(&PostThenAsk, inputs.clone()).await;
assert!(first.paused(), "paused on its wait");
rig.run(&PostThenAsk, inputs).await.ok().expect("picks up at the wait");
assert_eq!(rig.requests().len(), 1, "posted once across the pause");
```

A node that creates a bus gets the same bus back on its second run, as a
resumed body does.

## Rig reference

If you need a rig call's exact signature, or the fields of what it hands back,
it is here.

### The fake rig

Setting the run up:

| Signature | What it does |
|---|---|
| `respond(&self, method: &str, path: &str, body: Value)` | Answers a matching request with `200` and `body` as JSON. `path` may carry a query; parameter order and encoding do not matter |
| `respond_status(&self, method: &str, path: &str, status: u16, body: Value)` | The same with your status |
| `respond_raw(&self, method: &str, path: &str, status: u16, content_type: &str, body: impl Into<Bytes>)` | Raw bytes with a content type (XML, CSV, a picture, an event stream) |
| `respond_with_headers(&self, method: &str, path: &str, status: u16, content_type: &str, headers: &[(&str, &str)], body: impl Into<Bytes>)` | The same plus response headers. The content type is its own argument, never a header here |
| `fail_connection(&self, method: &str, path: &str)` | A matching request fails before any response, like a server that is down |
| `respond_to(&self, route: Route, answer: Answer)` | `route` answers `answer` on every call. The route may name a full address and a body condition |
| `respond_in_order(&self, route: Route, answers: impl IntoIterator<Item = Answer>)` | `route` answers the first of `answers` on its first call, the next on its second, and fails a call after the last |
| `allow_private_host(&self, host: &str)` | Lets runs on this rig call a private address, written as in `weft.toml` (`"localhost:11434"`) |
| `signal(&self, payload: Value)` | Queues the answer to the node's next `state.wait`, in order |
| `signal_paused(&self)` | Queues a pause instead: the node's next `state.wait` pauses the run there (`outcome.paused()` is true), and the next `rig.run` of the node picks it up at that wait with the next queued answer |
| `signal_given_up(&self)` | Queues a wait given up instead: the node's next `state.wait` fails with `WeftError::WaitGaveUp`, the way it does when a run that cannot pause holds the wait past its `holdSecs` |
| `wake(&self, payload: Value)` | The next run's `ctx.wake`: what a firing trigger received |
| `instance(&self, id: &str)` | Makes every run on the rig a run for that instance |
| `attach_caller(&self, conn: Arc<FakeCallerConnection>)` | Puts a scripted live caller on the runs, what a Route or Socket run carries |
| `seed_bus(&self, opts: BusOptions) -> WeftResult<(BusHandle, Value)>` | A bus you write into, and its marker to put on a `Bus` input |
| `access(&self, service: &str) -> Value` | A connection marker for an access input |
| `visitor_connection(&self, service: &str)` | Makes that service's connection one a visitor made, for the runs that follow |
| `connection_value(&self, service: &str, name: &str, value: &str)` | A value the opened connection answers (`conn.value(name)`) |
| `connection_way(&self, service: &str, way: &str)` | The way to sign in the connection was made with, what `conn.way()` answers. With none declared, `way()` answers `None` |
| `connection_renewal(&self, service: &str, renewal: Result<&[(&str, &str)], &str>)` | What renewing the connection hands (`ctx.renew`): `Ok(values)` replaces those values, `Err(why)` is the provider refusing. With none declared, the connection is one weft cannot renew (a pasted key), and a renewal fails the way it does in a real run |
| `connection_renewals(&self, service: &str) -> usize` | How many renewals reached the provider. A node handed values another renewal already replaced gets the new ones and adds none |
| `stored_connection_values(&self, service: &str)` | What the connection holds now, after the renewals |
| `connection_permissions(&self, service: &str, granted: &[&str])` | What the connection has granted, checked against what the input requires |
| `published_connection(&self, service: &str, values: &[(&str, &str)])` | Says the node already published this connection on an earlier run |
| `output_type(&self, port: &str, ty: WeftType)` | Declares the type of an output, the way a program does on a narrowable output (`-> (response: Verdict)`) or on one it adds. Declare `File` to test what a program gets stored whole, and read it with `stored_bytes`. If the compiler would refuse that type (an output that is not narrowable takes only its own, or `File`), the run fails with `the case declares output ...` |
| `input_type(&self, port: &str, ty: WeftType)` | Declares an added input port and its type |
| `wire_output(&self, port: &str)` | Wires an output downstream. Nothing is wired unless you say so |
| `unread_output(&self, port: &str)` | Says nothing in the program reads the output, so a value too big for a wire is left out instead of failing the node |
| `hang_up_server(&self) -> u16` | A local port that hangs up on every connection, for raw socket clients |
| `declare_endpoint(&self, name: &str, url: &str)` | Where the node's own infrastructure endpoint `name` answers |
| `declare_public_url(&self, name: &str, url: &str)` | Makes a declared endpoint public at `url` |
| `answer_endpoint(&self, endpoint: &str, method: EndpointMethod, path: &str, answer: Value)` | The next call to that endpoint and path answers `answer` |
| `refuse_endpoint(&self, endpoint: &str, method: EndpointMethod, path: &str, status: u16, body: &str)` | The next call to that endpoint and path is refused |
| `answer_program_call(&self, name: &str, value: Value)` | What the next program call of that name answers (`weft.infra.status`, ...), in order |
| `store_file(&self, filename: &str, mime_type: &str, bytes: impl Into<Vec<u8>>) -> Value` | Stores a file in this run's scope and gives its value, for a file input |
| `store_file_in(&self, scope: &StorageScope, filename: &str, mime_type: &str, bytes: impl Into<Vec<u8>>) -> Value` | The same in another scope |
| `delete_file(&self, file: &Value)` | Deletes that stored file, as its run or project being deleted would: a node that asks for it then gets `WeftError::FileGone` |

Running it:

| Signature | What it does |
|---|---|
| `run(&self, node: &dyn Node, inputs: Value) -> RigOutcome` (async) | Runs the node's body with `inputs` (a JSON object of input name to value). A second call for the same node picks its firing up from the state it saved |
| `run_setup_trigger(&self, node: &dyn Node, inputs: Value) -> RigOutcome` (async) | Runs a trigger's setup |
| `run_provision_infra(&self, node: &dyn Node, inputs: Value) -> RigOutcome` (async) | Runs an infra node's `provision_infra` |
| `run_infra_setup(&self, node: &dyn Node, inputs: Value) -> RigOutcome` (async) | Runs the node's body the way weft runs it right after an apply, with `ctx.is_setup()` true. It keeps its saved state separately from `run`'s |

Looking at what happened:

| Signature | What it gives you |
|---|---|
| `requests(&self) -> Vec<SentRequest>` | Every web request the node sent, in order, answered or not |
| `assert_sent(&self, method: &str, path: &str)` | Panics, listing what was sent, unless one request matched |
| `stored_bytes(&self, key: &str) -> WeftResult<Bytes>` | The content stored under a key |
| `stored_meta(&self, key: &str) -> WeftResult<StoredFileMeta>` | What storage records for it: its deadline (`expires_at_unix`, `keep_ttl_secs`), the size |
| `stored_files(&self, scope: &StorageScope) -> WeftResult<Vec<StoredFileMeta>>` | Every file stored in a scope |
| `file_edits(&self) -> Vec<FileEdit>` | Every change made to a stored file in place, in order: the file, the versions, the diff |
| `bus(&self, marker: &Value) -> WeftResult<BusHandle>` | The bus behind a marker the node emitted, as a handle of the test's own |
| `endpoint_calls(&self) -> Vec<EndpointCall>` | Every call to the node's own infrastructure, in order |
| `registered_signals(&self) -> Vec<(SignalSpec, Value)>` | What a trigger's setup registered |
| `awaited_signals(&self) -> Vec<SignalSpec>` | Every signal the node parked on |
| `saved_state(&self, node: &dyn Node) -> Option<Value>` | The state the node's body last saved (`ctx.keep`), as JSON; `None` before it saved anything |
| `logs(&self) -> Vec<(LogLevel, String)>` | Every `ctx.log` line |
| `run_tags(&self) -> Vec<Vec<String>>` | The tags, one list per `ctx.tag_run` |
| `stops(&self) -> Vec<(String, StopSelf)>` | Every `ctx.stop_tagged` asked for |
| `program_calls(&self) -> Vec<(ProgramCall, StopSelf)>` | Every program call made |
| `minted_tokens(&self) -> Vec<MintedToken>` | Every instance token minted: `instance`, `expires_in_secs`, `id` |
| `published_values(&self, service: &str) -> Option<BTreeMap<String, String>>` | What the node published as that service's connection. A publish is held to the same rule as on an install: a value the service does not declare, a required one missing, or one the service's identity names left blank fails the run. The service's recipe is found in the whole catalog, as a project build finds it, so a node can publish a service another package declares; if no package declares it, the test build stops with an error naming it |
| `fresh(&self) -> FakeRig` | A second, empty rig that knows the same services, for a test that needs two |


### The live rig

| Signature | What it does |
|---|---|
| `access(&self, service: &str) -> Value` | The connection marker for one of the services the test declared |
| `fixture(&self, name: &str) -> WeftResult<String>` | The value of `WEFT_NODE_TEST_<name>`, or a failure naming the variable to set |
| `allow_private_host(&self, host: &str)` | Lets the node call a private address, written as in `weft.toml` (`"localhost:11434"`) |
| `store_file(&self, filename: &str, mime_type: &str, bytes: impl Into<Vec<u8>>) -> WeftResult<Value>` (async) | Stores a real file and gives its value |
| `connect(&self) -> WeftResult<OpenedConnection>` (async) | Opens the test's connection, for setup and cleanup calls of your own around the node. For a test that declared one service |
| `connect_to(&self, service: &str) -> WeftResult<OpenedConnection>` (async) | The same for one of several declared services |
| `bus(&self, opts: BusOptions) -> WeftResult<(BusHandle, Value)>` | A real bus you write into, and its marker |
| `wire_output(&self, port: &str)` | Wires an output downstream |
| `unread_output(&self, port: &str)` | Says nothing in the program reads the output |
| `run(&self, node: &dyn Node, inputs: Value) -> RigOutcome` (async) | Runs the node against the real runtime |

`LiveRig::new(..)` is built by the runner, never by a test.

### What comes back

`RigOutcome`, from every `run`:

| Field or method | What it is |
|---|---|
| `result: WeftResult<()>` | The body's own result |
| `outputs: serde_json::Map<String, Value>` | What each port emitted |
| `closed_ports: Vec<String>` | Ports the body closed with `ctx.close_port` |
| `infra_spec: Option<InfraSpec>` | The spec, on a `run_provision_infra` outcome |
| `ok(self) -> WeftResult<Self>` | The outcome, or the body's failure |
| `failure(self) -> WeftResult<String>` | The failure's message, or an error when the run succeeded |
| `output(&self, port: &str) -> WeftResult<&Value>` | One port's value, or an error naming the ports that did emit |
| `infra_spec(&self) -> WeftResult<&InfraSpec>` | The spec, or an error when this outcome has none |

`SentRequest`, one per request:

| Field or method | What it is |
|---|---|
| `method: String` | Uppercase, `"POST"` |
| `url: String` | The whole address the request went to, query included, after the connection's steps aimed it |
| `path: String` | The path, no query |
| `query: Option<String>` | The raw query string |
| `body_text: Option<String>` | The body as text. A streamed body (an upload from storage) is read whole |
| `body: Option<Value>` | The body parsed as JSON, when it parses |
| `body_streamed: bool` | True when the body was streamed instead of sent whole |
| `headers: Vec<(String, String)>` | The headers, names lowercased |
| `header(&self, name: &str) -> Option<&str>` | One header's first value, any case |

`EndpointCall`, one per call to the node's own infrastructure:

| Field | What it is |
|---|---|
| `endpoint: String` | The endpoint's name |
| `method: EndpointMethod` | `Get` or `Post` |
| `path: String` | The path called |
| `body: Option<Value>` | The body sent |

## Live tests

```bash
weft test-node SlackSendMessage --tier live
```

The runner tells you it will spend money and asks. `--yes` skips that, and it
can remember your answer.

A live test runs on your machine's own install: the runner compiles a test
server for the node's package with your own Rust and starts it there as a
program. Pointed at an install that is not on this machine (`--on` a cloud
install, or `--dispatcher` an address no install here answers at), it
refuses,
saying `live node tests run on this machine's own install`. Before it starts
a test server, it checks what the tested nodes need while they run, and refuses
with the same header and install line as a refused run when something is missing (for those,
go and read [what nodes need from your
machine](../running/cli.md#what-nodes-need-from-your-machine)).

A live test says which services it needs a connection to: one
(`NodeTest::live("posts", "slack", posts)`), several
(`NodeTest::live("summarises", ["slack", "openai"], summarises)`), or none
(`NodeTest::live("renders", [], renders)`, for a node that needs no
connection and still has to run for real). `rig.access("slack")` gives the
marker of each. With several, pass `--connection` or `--key` once per
service.

For credentials, `--connection slack=<grant-id>` uses one you already have, and
`--key slack` takes a throwaway one: each field comes from
`WEFT_NODE_TEST_SLACK_<FIELD>` if it is set, or a prompt, never from the
command line where other processes can read it. The grant is deleted
afterwards.

Every prompt happens before any credential exists and before any signal handler
is armed, so Ctrl+C at a prompt leaks nothing.

If a live test needs a real thing to act on (a chat it may post in, an
account it may read), declare it as a fixture:
`.with_fixture(fixture_spec("CHAT_ID", "Chat", "a chat the bot may post in"))`,
which is a name, a label and a description. Set `WEFT_NODE_TEST_CHAT_ID` in
the shell you run `weft test-node` from, and the test reads it with
`rig.fixture("CHAT_ID")`. If any fixture is missing, the runner lists every
variable to set, with its label, before it runs anything.

If your live test calls something on your own machine or network, put its URL, or
its host and port (`localhost:9999`), in a fixture and [weft lets the node call
it](ctx.md#addresses-weft-refuses). For an address that is in no fixture, or a
host with no port, call `rig.allow_private_host("nas.local")` first.

If your node waits on a signal (`state.wait`), a live test keeps the
node's call open and waits for the real answer, the way [a run that cannot
pause](durable-execution.md#when-the-run-cannot-pause) does, except that it
always holds for the longest time allowed, 30 days, whatever `holdSecs` the
project sets.

## Testing a `verify` block

A `verify` block is written from a provider's documentation, and a wrong one
refuses every real event. So write the provider's own documented request
beside the block, in the access node's `metadata.json`:

```json
"webhook": {
  "verify": { "kind": "hmac", "signature": { "in": "header:X-Sig" }, "concat": "{body}" },
  "verifyExamples": [
    {
      "name": "the request in the provider's guide",
      "request": { "headers": { "X-Sig": "5d5d..." }, "body": "{\"id\":1}" },
      "secrets": { "signingSecret": "the secret the guide uses" },
      "now": 1531420620,
      "expect": "accepted"
    },
    {
      "name": "the same request with its body changed",
      "request": { "headers": { "X-Sig": "5d5d..." }, "body": "{\"id\":2}" },
      "secrets": { "signingSecret": "the secret the guide uses" },
      "now": 1531420620,
      "expect": { "refused": "does not match" }
    }
  ]
}
```

Each example is run exactly as a real push is, at the clock `now` gives (Unix
seconds), so a guide's request from years ago is not refused as a replay.
`expect` is `"accepted"`, or `{ "refused": "<part of the refusal>" }`. A
`request` has `headers`, `body` (the exact text), and `method` and `url` when
the block signs them. `secrets` holds what the receiving side holds:

| Scheme | In `secrets` |
|---|---|
| `hmac` | `signingSecret` |
| `signature` | `publicKey` |
| `token_echo` | `subscriptionToken`, the token weft would have minted |
| `oidc` | `jwks` (the key set the issuer would publish, so nothing is fetched), `audience`, and `pushEmail` when the app pins one |

An example that does not end as it expects stops the node from loading, with
an error naming the topic, the example and what happened instead. `weft
test-node <AccessNode>` lists each example as a test named `verify <topic>:
<name>`. At least one example has to be accepted, or the node does not load: a
block that refuses everything would pass the rest. Write a refused one too,
since a block that accepts everything passes the first alone, and say which
refusal you expect (an empty `refused` does not load either).

## What to write

Ship a `fake` test for every node. If it talks to a provider, ship a `live` one
on the cheapest real path you can find.

A panic fails that test, carrying its message, and never takes the runner down.
