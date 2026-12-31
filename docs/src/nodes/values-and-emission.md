# Reading inputs, emitting outputs

What the methods are is on [the ctx](ctx.md). This page is what happens around
them: how a value gets into your bag, and what the runtime does with what you
send.

## Where an input's value comes from

Wired data and design-time settings live in one bag, under the port's name.
Three things can fill a port, in this order:

| Rank | Source |
|---|---|
| 1 | A value that arrived on a wire |
| 2 | A value written into the node's body, if nothing arrived |
| 3 | The `default` from the node's metadata, if the port is still empty |

Four rules sit around that.

**A closed wire kills the default.** If a wire closes without carrying a value
(weft calls that a closure: upstream finished without sending on that port, or
failed), the default does **not** fill in, because that would hide that
something did not happen.

**A delivered `null` is a value only where the type allows it.** On a port
whose type admits `Null`, `null` is data. Anywhere else, a `null` arriving on a
wire fails the run, unless the program marked that input optional (`x?: T`
where it uses your node): then it reads as nothing arrived, and the default
fills.

**A wrong type fails the run**, required or not, and the program cannot catch
it ([which failures a program can
handle](#which-failures-a-program-can-handle)). It is never dropped so the
default can take over.

**A number outside its `number` widget's `min` and `max` fails the run too**
([widget](metadata.md#widget)), and so does a fraction where the widget's
`step` is whole: a poll interval of `0` on a port with `"min": 1` fails rather
than becoming the port's default. So does a value that is not one of a
`select` widget's `options`, unless the widget sets `freeText`.

An input your metadata leaves optional can be empty when your body runs: nobody
wired it and it has no default, or the program wrote `?` on it and its wire
closed. Read such an
input with `opt` or `get_or` ([reading inputs](ctx.md#reading-inputs)). Whether
your node runs at all then is up to the program. For how a program decides, go
and read [optional and required
inputs](../language/syntax.md#optional-and-required-inputs).

Two ports get special handling before your code sees them. A connection input
arrives as a full `Access` value carrying the service, rather than the id the
editor stored. And the gate ports are stripped out entirely, so your node never
finds a `_should_flow` it did not declare.

A trigger is different again: on a real firing, its ports replay the values
that were frozen when the trigger was set up, and written literals fill
whatever is left.

## Emitting

`ctx.pulse_downstream` is the only way out.

**Once per port, per firing.** Emitting or closing the same port twice is an
error naming it:

```text
node 'reply' touched port 'text' twice in one firing. Each output port can be
emitted or closed AT MOST ONCE per firing
```

If your node emits, pauses on a wait, and its body runs again from the top
when the answer comes, the emit made again does not count as a second one: it
does nothing, and the first value stands. For why the body runs again, go and
read [surviving a restart](durable-execution.md).

**Several calls are fine if they touch different ports.** That is how you
release a bus marker early and a `done` flag at the end. If any port in one
call collides, nothing in that call is recorded, so a failed call is a clean
no-op rather than half an emission.

**A stream port is the exception.** A `Generator[T]` output takes as many
emissions as you like, one per item, until you close it. After the close,
nothing can follow.

**Anything you never mention is closed for you** when the body returns. That
closure is the signal everything downstream is waiting for. A node that decides
it has nothing to say does not need to do anything special: it just returns,
and the branch behind it skips.

**A node that fails closes whatever it had not already sent.** What it did send
stays sent. weft cannot unsend a message your node already put on Slack.

**An undeclared port is caught first**, before the once-only rule, so a typo
reads as the real problem:

```text
node 'reply' tried to emit on undeclared output port 'txet'. Declare it in
metadata.json's outputs list, or correct the port name in the node body.
```

**A value that does not fit its port's type fails the call**, naming the port,
the type and what did not fit. The type is the one in your metadata, after the program filled in any type
variable. If your metadata marks the output `narrowable`
([outputs](metadata.md#outputs)), it is the type the program declared on it,
like `-> (response: Verdict)`. If the type is an open record, extra keys are
dropped instead of failing the call ([records that take extra
keys](custom-types.md#records-that-take-extra-keys)). A refused call sends nothing and leaves the port open, so if your
code handles the `Err` instead of returning it with `?`, it can emit on that
port again with something else.

### When a value is too big for a wire

A wire carries at most 100 KB, counted on the value written as JSON. You do not
have to check for it. If what you emit is bigger, weft does one of three things:

- **A text or a list is cut.** A text keeps its start, up to a whole character,
  and a list its first items, each one whole. The run goes on, and its log says
  so: `output 'markdown' of 'page' weighed 340 KB, more than a wire carries, so
  only its first 100 KB went on. Declare it `File` (`-> (markdown: File)`) to
  get all of it as a stored file`. The graph marks the output, and `weft status`
  lists it.
- **Anything else fails the call**, naming the port: an object, a list whose
  first item alone is over 100 KB, or an item of a stream. There is no place to
  cut those without breaking them.
- **An output the program declared `File` is stored whole**, whatever it
  weighs, and the wire carries the stored file. Text is stored as `<port>.txt`,
  anything else as `<port>.json`, in the run's files. Your node emits the same
  value as always. A null stays a null and is never stored.

**If nothing in the program reads the output, being too big never fails your
node.** A text or a list is still cut. Anything else is left out: the run goes
on, its log says so, and its record holds nothing for that output. So a program
that reads only `row` of a query is not stopped by the size of `rows`.

If the start is the wrong part to keep, or a cut would lose something nobody
could ask for again, say so with [`trim`](metadata.md#outputs) in your metadata.
A page of a list is the usual case: the next page starts after what was cut, so
nobody would ever see it.

A value holding a secret, a bus, a stream, a connection or an infra node's
handle is never stored: on an output declared `File` it fails the call, and the
message says to send that part on an output of its own.

If your node has a limit of its own, like a `maxChars` setting, or an output
that says the value is not all there, ask the ctx rather than measuring against
100 KB yourself. These know when the program declared the output `File`, and
then the wire's limit does not count:

| You want | Call |
|---|---|
| A text cut to `max` characters, and whether what goes on is less than all of it | `ctx.cap_text("markdown", text, max)` |
| The page of a list that fits: at most `max` items from `offset` | `ctx.wire_page("rows", &items, offset, max)` |
| Whether a value is too big for that output, and what it weighs | `ctx.over_wire("rows", &value)` |
| Whether the program declared that output `File` | `ctx.stores_whole("rows")` |
| Whether anything reads that output | `ctx.is_output_read("rows")` |

`FetchPage` uses `cap_text` this way: a `maxChars` input, and a `truncated`
output that tells the program the page was cut.

If your node can write a big value piece by piece, you can keep it out of the
worker's memory. When `ctx.stores_whole` says yes, store it yourself and hand
over the file:

```rust
if ctx.stores_whole("text") {
    let file = ctx.storage(StorageScope::Run).put_stream(stream, "text/plain", "all.txt", None).await?;
    return ctx.pulse_downstream(NodeOutput::new().set_stored("text", file)).await;
}
```

If your node stops holding a value once it is over the limit, and
`ctx.is_output_read` says nothing reads the output, call
`.leave_out("rows", bytes)` with what it weighed. weft then says so in the run's
log, as it does for any value it leaves out.

## Waiting for the value to be taken

`pulse_downstream` sends and carries on. `yield_downstream` waits until the
value was actually taken, which is what you want when you are producing faster
than the consumer reads.

It fails rather than waiting forever when delivery becomes impossible, for
instance because the consumer skipped or the run finished. An unwired port
counts as delivered immediately.

## Building the output

```rust
NodeOutput::new()
    .set("count", words.len() as f64)
    .set("longest", longest)
```

`set` takes anything that turns into JSON. If you already have a `Value`, it
passes through rather than being wrapped again.

For a dynamic object whose keys should land on same-named ports,
`ctx.fan_declared(&value)` matches them against the ports your node actually
declares and skips the rest. That matters after a paid call: an extra key in a
provider's response should not fail your node when you already spent the money.

`NodeOutput::stored_file(stored)` fills the four ports a stored file travels
as: `file`, `filename`, `mimeType` and `sizeBytes`.

## Errors

| You want | Write |
|---|---|
| To wrap somebody else's error | `result.node_err("reading the reply")?` |
| To say what was missing when an `Option` was `None` | `option.node_err("the response had no body")?` |
| To fail on something you worked out | `weft::node_bail!("pick a channel or a user")` |
| The same, as an expression | `node_error(format!("..."))` |

Those, plus `?` on anything the ctx returns, cover every failure except a
mistake in the program itself, which you return as `Err(WeftError::Input(..))`
(see [which failures a program can handle](#which-failures-a-program-can-handle)).

Write the message as an instruction to whoever is building the program, because
that is who reads it. "pick a destination: a channel or a user" beats "invalid
configuration".

## Failures that may pass

A program can write `_retry: 3` on your node, and weft then runs it again after
a failure that may pass by itself. For what the program sees, go and read
[trying a node again](../language/retries.md). Your node never loops or sleeps
for this. Two things are yours to get right: a second run of your whole body must
not do anything twice, and the error must say which kind of failure it was.

### Your whole body runs again

A new try starts your body from its top, with the state it last saved
(`ctx.keep`). weft keeps track of what a try did through `ctx`, and when
something in it would happen twice, it does not try again. The error then names
what the try had done.

| What your body did | Can it be tried again? |
|---|---|
| Read something: a `GET`, `HEAD` or `OPTIONS`, a stored file, a secret, a connection | Yes |
| Made a request that never connected, or that the service refused: any 4xx but a 408, a 501, 503, 505 or 529, or a rate limit or `overloaded` named in its JSON error | Yes |
| The same, when a redirect was followed first | No, the refusal is the second address's |
| Made a request whose JSON error says the service failed, is not there or ran out of time (`server_error`, `UNAVAILABLE`, `request_timeout`), with any status but a 503 | No, it may have been carried out |
| Made any other request on a client from `ctx`, or a `POST` to an infra endpoint, a 408, a 502, a 504 and a lost answer included | No |
| Made a call that costs money, unless the provider refused it or was never reached | No, even for a read or a request marked `SafeToRepeat`: it would be paid twice |
| Opened a session with a connection's `socket` | No |
| Took a shared thing (`ctx.shared`), an item of a pool (`ctx.pool`), or a connection from `weft::net::tls_connect` | No, unless your metadata sets `declaresOutsideWork` ([what your own library does](#what-your-own-library-does)) |
| Stored a file that goes with the run, or any file under an identity (`.identified(...)`) | Yes |
| Stored any other new file (the project's, or one you `keep`), or changed a stored file | No |
| Did something inside a `once`, or waited with `wait` | Yes, the state has the answer |
| Started a run or declared a project, through [your project or another one](ctx.md#your-project-and-the-owners-other-projects), outside a `once` | Yes, when the new try makes the same call: the run or the project is named after the call, so it finds the one already there. If it asks something else in its place, the node fails without making that call. Once your node saved after the call, no |
| Made any other call to a project that changes something (stopped a run, set a value, started infra), minted an instance token, or stopped runs by tag (`ctx.stop_tagged`) | No, a new try would do it again |
| Took up the run's caller | No |
| Sent on an output, used a bus, took an item off a stream | No, and nothing below changes that, so emit after the call that can fail |

A call counts from before it is sent, so one dropped half way counts too.
When weft cannot tell whether something was done, it does not try again, and the
error says what it does not know. A 503 is the exception: the service may have
carried the request out before it went down, and weft sends it again anyway,
because whoever writes `_retry` accepts that. If that would do harm in your node,
send the service an idempotency key, so it drops the repeat.

If your body starts a task (`tokio::spawn`), wait for it before the body
returns. While another try could follow, a task still going after the body ended
can read, but anything in this table that answers "No" is refused with an error
saying the body had already returned. Without that, it could act while weft is
running the node again.

Two things are not refused, because weft cannot tell which node a task using
them belongs to: a connection from `weft::net::tls_connect`, and the client of a
connection you took with `ctx.shared(&access, ..)` or `ctx.pool(&access, ..)`. A
task still using one after the body ended can do something twice, so waiting for
it matters most there.

A client from `ctx` that you keep in a thing shared by name
(`ctx.shared("name", ..)`) works in every later body. If the thing calls the
client from a task of its own, though, that call belongs to the node that built
it, and is refused once that node's body ended. Share by the connection instead
(`ctx.shared(&access, ..)`) when the thing runs tasks.

A node that makes one call through `ctx` needs nothing: when that call is
refused, nothing was done. If your node does more than that, there are two ways
to have it tried again:

- If running it twice changes nothing, set `features.safeToRepeat` in its
  `metadata.json`.
- If it does change something, put each step that must happen once in a `once`.
  The next try finds its result in the state and carries on after it:

```rust
let mut state = ctx.keep(Order::default()).await?;
let charge = state.once(|s| &mut s.charge, async |_| charge(&ctx).await).await?;
// Refused here, the node is tried again, and the charge is not made again.
let receipt = post_json(&client, RECEIPTS, &json!({ "charge": charge }), "file the receipt").await?;
```

A `once` accounts for the work inside it and nothing else, so a call your body
makes before it, or beside it in a `join!`, still counts. If you keep a result
in the state by hand, call `state.save().await?` after it: that tells weft
everything your body did so far is in the state.

If only one of your requests is safe to send twice (it carries an idempotency
key, or it only reads through a `POST`), mark that one:
`.with_extension(weft::retry::SafeToRepeat)` on the request builder.

### What your own library does

weft only sees what goes through `ctx`. If your node has a crate of its own that
can reach outside (an HTTP client, a database driver, a mail client), in its
`deps.toml` or its package's `[dependencies]`, the compiler refuses `_retry` on
it until its `metadata.json` says you took care of that. Say it with one line in
`features`:

- `"declaresOutsideWork": true` when the library does nothing outside by itself
  (you hand it a client from `ctx`, say), or when your body says what it does,
  right before doing it:

  ```rust
  ctx.done_outside("sent the mail")?;
  ```

  The words finish the sentence "this try had already ...".

  If your library can tell you the work was turned away and nothing was done (a
  mail server's "try again later", a deadlock the database undid), hand the work
  to `ctx.do_outside` instead, and return that failure with
  `weft::error::temporary`. The node can then be tried again after it, and still
  never after the work went through:

  ```rust
  ctx.do_outside("sent the mail", async {
      connection.send(&mail).await.map_err(|e| match e.is_transient() {
          true => weft::error::temporary(format!("the mail server is busy: {e}")),
          false => weft::node_error(format!("sending the mail: {e}")),
      })
  })
  .await?;
  ```
- `"safeToRepeat": true` when doing the node's work twice changes nothing.

The compiler reads your dependencies, not your code. If your body reaches
outside with what it always has (the standard library's network and process
types, or a client built from `weft::reqwest`), nothing reminds you, so call
`ctx.done_outside` there too. The same goes for `tokio::net` and
`tokio::process`. If you turn on tokio's `net`, `process`, `fs` or `full`
feature yourself, the compiler asks for the line above. But a plain
`tokio = "1"` can reach them as well, because another crate in the build turned
them on, and then nothing asks.

A failure of a client your node built itself is final unless your node sets
`safeToRepeat`, because weft did not see whether the request went out. Use a client from `ctx`, or if you know
the call did nothing, say so with
[`weft::error::temporary`](#saying-a-failure-may-pass).

If you open a connection with `weft::net::tls_connect`, open it in the node's
body and hand it to a task, not inside the task. weft cannot tell which node a
task belongs to, so it counts one opened there against every node on that worker
that could still be tried again at that moment, even when the node that started
the task has no `_retry`. One opened in a body only ever counts for its own node.

### Saying a failure may pass

If your node calls its service through weft's HTTP helpers (`json_call`,
`get_json`, `post_json`, `checked_send`, `send`), the error already says it. They
mark a connection that was never made, a 408, 429, 502, 503, 504 or 529, a code
in the JSON error that says the service is busy, down or failing, and a lost
answer. They read `Retry-After`, and they know which of those let a write be sent
again. Use
`flagged_call` for a service that answers 200 and says inside the body that it
refused (`{"ok": false, "error": "ratelimited"}`). If your node hands the status
out as its answer, the way `HttpRequest` does, call
`weft::retry::of_busy_answer(&resp)` first and fail with the fact it gives. It
goes by the status and `Retry-After`, never by a code in the body. It gives none when no other try would follow: none is left, or the request may have
been carried out (a `POST` answered by a 504). The mark survives `?` and
`.node_err("...")`. If you want to add words to a failure you got from
a call, use `err.reworded(|why| format!("{why}. Try a smaller page"))`, which
keeps the mark. Building a new error from the old one's text loses it.

If your node works out by itself that a failure may pass (a database saying it
has too many connections, a queue that is full), say so:

```rust
return Err(weft::error::temporary("the database has no free connection"));
```

That says nothing was done, so return it only when you know that.

If you also know how long to stay away, or that the request may have been
carried out, say that too:

```rust
use weft::retry::Temporary;

let wait = std::time::Duration::from_secs(30);
return Err(Temporary::nothing_done().after(wait).failure("the queue is full"));
```

If the request went out and you never saw the answer, use
`Temporary::maybe_done()` in place of `nothing_done()`. A failure like that is
tried again only on a node that sets `features.safeToRepeat`.

If you hand a `ctx` client to a provider's own library, its error usually gives
you the status and the body. `weft::retry::of_answer(status, body)` reads them
the way weft reads its own, and answers `None` when the failure would not pass.
It knows the call because your client saw it go out; for a call made on any
other client, its fact says that it may have been carried out:

```rust
match weft::retry::of_answer(err.status, &err.body) {
    Some(fact) => fact.failure(message),
    None => weft::node_error(message),
}
```

If your node matches on its errors, know that a failure from a helper is
`WeftError::NodeFailed`, and is `WeftError::Temporary` only while the program has
`_retry` on the node and a try is left.

Never mark a failure temporary because of the words in its message. Read a
status or a code.

## Which failures a program can handle

Every node has an `_error` output, which weft adds when it loads the node. If
a program wires it, your node's failure comes out there and the node counts as
done; if nobody wired it, the failure fails the run. For what that looks like
from the program, go and read [when a node
fails](../language/how-a-program-runs.md#when-a-node-fails). Your body writes
no handling for it: it returns its errors with `?` as usual.

`_error` is weft's, so a body that emits on it or closes it fails. `error`,
without the underscore, is yours to use like any other name.

What your node does decide is which kind of failure it returns. A failure of
the work itself can be caught on `_error`: anything from `node_err` or
`node_bail!`, a value your node emits that does not fit its port (like a
model's answer in the wrong shape), and a wait that gave up (go and read [when
the run cannot pause](durable-execution.md#when-the-run-cannot-pause)). A
mistake in the program (a bad setting, or a value of the wrong type arriving
on an input) always fails the run, even when the program wired `_error`, because the fix is
in the program. If your node asks `ctx.output_type` about a port it does not declare,
that fails the run too, and `_error` never sees it.

So when your node spots a mistake in the program itself (SQL that does not parse or names a table that is not there, an
input value of the wrong shape, an empty field it needs), fail with
`Err(WeftError::Input(..))`. If a program could sensibly retry or route around
the failure while it runs, use `node_bail!` instead. If your node talks to a
server, decide the same way for each kind of refusal: the Postgres nodes fail
the run on a syntax error or a missing table, and put a broken constraint on
`_error`.

If your node produces a stream, its failure stops reaching `_error` once
something went out on a `Bus` or `Generator` output. So do the work that can
fail before you send the first piece. For a bus, `ctx.pending_bus` waits to
open it until you have the first piece (go and read [streams and buses in
Rust](streams-and-buses.md#hosting-a-bus)).

In a test, `rig.wire_output("_error")` wires `_error` the way a program would,
and `outcome.output("_error")` reads what came out. Without it the rig wires
nothing, so the same node fails loudly.
