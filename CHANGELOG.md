# Changelog

What changed between versions of weft that you need to know about when you
update. To update, run `weft maintenance on`, pull and run `./setup.sh` again,
then run `weft maintenance off`.

## 2026-12-31 (0.2.304)

**What you need to do:**

**If weft refuses your project over `[build.worker] distro`, it contradicts the
base image's tag.** It used to be accepted without a word. The message says what
to change: delete `distro`, or change `base_image`, or name the image by its
digest alone.

**The first build after the update takes longer**, because workers are compiled
again once.

**What is new:**

**A project with many node packages that do not compile builds.** It used to fail
with "the record of the packages left out does not fit". Every package left out
is named, with why.

**Two builds that need the same worker program compile it once.** The second says
it is waiting for the first, in its own build log.

**Building a project no longer prints `unused dependency` warnings** about code
weft wrote.

**A full disk says so.** When the file store of your machine or the disk of the
install's database is full, the run's error says it and how to make room. When
the file store cannot open more room, `weft status` says so; files that fit in
what is already open still go in.

**`weft maintenance on` waits for the builds under way**, and an update is refused
while one is going. `weft cancel-build` ends one. When the maintenance is lifted,
a version that was waiting for its build is no longer replaced by the older one.

**When the install's database is too busy or does not answer, the message says
which**, and a command asks again where nothing had been done yet.

**`_retry` works on the Postgres and email nodes.** It runs the node again only
when the failure left nothing done. If a node of yours calls a library weft does
not see, `ctx.do_outside` gives it the same.

**GoogleSheetsRead without a connected account fails when Google stops sending
the sheet part way.** It used to pass on the rows that had arrived. A cut that
falls exactly at the end of a row cannot be seen: connect an account if a
missing row would matter.

**A new version takes over without refusing, cutting off or delaying a caller**,
on a Mac too. When the port cannot be handed over, because the old worker was
built by an older weft for example, a call that arrives at that instant can still
be refused.

**Removing a project during a maintenance no longer holds up the lift.**

**Connecting an account goes on when weft loses its database for a moment** while
you are on the provider's page. If your site has its own copy of the connect
library, run `weft connect-lib` again to get this there.

**Forgetting a connection or removing a project also removes the account name**
its last sign-in had left in the database.

## 2026-12-31 (0.2.303)

**What you need to do:**

**If a project uses WhatsApp, update its bridge: this fixes security holes.** The
library the bridge speaks to WhatsApp with had several, among them one that let
a crafted message crash the bridge. In the project's folder, run `weft catalog
update`, `weft resync` and then `weft infra upgrade`. The upgrade restarts the
bridge on its new image and keeps its disk. If the bridge is stopped, run `weft
infra start` instead of the upgrade.

**If files of yours disappeared after `weft tangle update`, that was our bug, and
git still has them if you had committed them.** Before this version the command
deleted the skills, agents, commands and hooks you had added beside Tangle's. If
it happened to you, run `git log --diff-filter=D --name-only` to find the files,
and `git checkout <a commit that still had them> -- <path>` to bring each back.

**Commit `.weft-copies.json`** once an update has written it at the root of your
project: it is how weft knows which files are its own. The first update of a
project that has none saves every file of weft's that differs, whether you
edited it or not, under `.weft/replaced/<time>/`. Files an older weft shipped
and this one does not are saved there too, then taken out. Any other file stays,
and the command lists the ones that could be left over from an older weft. If one
of those stops nodes from building, the command says so.

**If you build with Tangle, run `weft tangle update` in each project**, so Tangle
knows all this.

**If a build now says an input does not fit the output a node declares, look at
the types written on that node.** On a node that gives the inputs you add one
shared type, like `List` and `FirstInOrder`, those types decide what comes out.
If you declare the output, every input has to fit it: `List(a: Image, b: Video)
-> (list: List[Image])` used to build and is now refused, and the message names
the input and the output to declare instead. On a node that takes one plain type
there, like `TagRun`, an input that can never hold it (`TagRun(n: Number)`) is
refused too, and so is one that may bring a secret the node does not declare
(`TagRun(n: String | Secret[String])`). You meet this at the next build of the
project, `weft resync` and `weft maintenance off` included.

**What is new:**

**Updating never deletes your files.** `weft tangle update`, `weft catalog update`
and `weft connect-lib` leave alone every file weft did not put there. The one
exception is a file of yours at the exact path where weft ships one: yours is
saved first. If you edited one of weft's files, your version is saved under
`.weft/replaced/<time>/` before weft's takes its place, and the command lists it.

**`weft tangle update` in a Codex project no longer installs a second Tangle.** It
also added the one for other assistants, and the reverse. A project where that
happened is Codex's after the next update, and the extra files are saved and
taken out.

**A `List` of different kinds knows its type.** `List(a: Image, b: Video)` is a
`List[Image | Video]`, so wiring it into an input that takes only images is
refused when you build. `FirstInOrder` does the same.

**You can read a key off a union of records when all of them have it.**
`pick.value.text` works when `pick.value` is `{ text: String } | { text: String,
score: Number }`.

**The WhatsApp bridge no longer answers with an empty message.** When a phone
could not read a message and asked for it again, the bridge could send an empty
one in its place. It now sends the message itself if it sent it lately, and
nothing otherwise.

## 2026-12-30 (0.2.302)

**What you need to do:**

**If a program pages through `InstanceCosts` records, or a node of yours calls
`ctx.costs()`, the newest records now come first.** They used to come oldest
first. A program that kept an `after` from before the update starts over without
it.

**If a build now says a `List` does not fit what it is wired to, look at the
types its inputs declare.** When all of them declare the same one, as in
`List(a: String, b: String)`, the list is a `List[String]`, and the build refuses
to wire it into a `List[Number]`. If you want another type, declare it:
`List(a: String, b: String) -> (list: List[Json])`. If one of the inputs declares
no type, or they differ, nothing changes: the wires decide as before. The same
goes for the `value` of `FirstInOrder`.

**If you build with Tangle, run `weft tangle update` in each project.** Tangle's
files are copied into your project when you create it, and nothing else brings
them forward.

**What is new:**

**A big output no longer fails its node.** A wire carries at most 100 KB, and an
output over that used to fail the node. Now a text or a list is cut and the run
goes on. The run's log says how much was cut, the output is marked `cut` in the
graph, and `weft status` lists it, along with the outputs that came close. A run
with `recorded: false` has no log, so `weft status` is where you see its cuts.

**If you want all of a big output, declare it `File`:**

```weft
web = FirecrawlAccess
page = FetchPage -> (markdown: File) { url: "https://example.com/long", maxChars: 10000000 }
page.account = web.access
```

weft stores the whole value the node sends as a file, and the wire carries the
file. A size setting of the node itself, like `maxChars` here, still cuts, so
raise it too. It works on
any output that holds a text, a list or an object, and on the ones you add
(`ExecPython() -> (rows: File)`). An output that can be null is declared
`File | Null`, and a null stays a null. For more, go and read [getting a big output
whole](docs/src/language/types.md#getting-a-big-output-whole).

**Some big outputs still fail, and the message now tells you to declare
`File`**: an object, a list whose first item alone is over the limit, and the
outputs where a cut would lose something (a page of Airtable records, Notion
rows, calendar events, a query's rows, the lists of `ListInstances` and
`ListInstanceInfra`, a rerank's documents and scores, the cells of a new sheet
row).

**An output nothing reads never fails its node for being too big.** The run goes
on without it, and its log says so. If you later wire that output and run again
from that run's results, the node runs again to make it. An output wired to its
group's output counts as read, even when nothing reads the group's.

**The bytes a server sent come out untouched from `HttpRequest`** when you
declare `body` as `File`, under the server's own type and file name.

**Rows and texts declared `File` can be bigger than the worker's memory.**
`PostgresExecuteQuery`, `PostgresUpdateRows` and `FileToText` write the file as
they read. When the SQL runs in a transaction, the file is stored before
the commit, so if storing it fails, nothing in your database changed.

**`FileToText` reads a file of any size, a part at a time.** A file with more
than 100 KB of text used to fail it. Now `text` is the first part, `hasMore`
says there is more, and `nextByte` goes into the next call's `startByte`. Set
`keep: "end"` for the end of the file. For the loop, go and read [reading a big
text a part at a
time](docs/src/running/files.md#reading-a-big-text-a-part-at-a-time).

**A page of Notion rows or Slack messages that is too big is read again with
fewer**, instead of failing.

**`InstanceCosts` no longer fails when there are too many records for one
wire.** With no `limit`, `records` holds the newest 200, the run's log
says how many are left out, and the totals still cover every call.

**Your site can word a failed run itself.** When a run fails before it answered,
a page got `Something went wrong` and the run's id. Give `weftPassThrough` a
`failureMessage` and the page gets your sentence instead, with the same status
and the same run id. If it has not returned after 10 seconds, the page gets
weft's own sentence. An answer that had already started streaming, and a socket,
do not go through that: there the page calls `failedRunIn` on what it read. To
get both, run `weft connect-lib` again in your site. For how, go and read [when a
run fails](packages/weft-connect/README.md#when-a-run-fails).

**If you write nodes**, an output can say what to do when it is too big: `"trim":
"keepEnd"` keeps its end, `"trim": "never"` fails the node instead of cutting.
Without it, the start is kept. For more, go and read
[outputs](docs/src/nodes/metadata.md#outputs).

**Tangle works better in long conversations, and knows the new features:**

- Tangle keeps what you ask for in a `TODO.md` at the root of the project, in
  your own words, and ticks a line only with the run that proves it. A request
  you made early in a long conversation is no longer lost when the conversation
  gets summarized.
- Tangle keeps your program's decisions in the graph. It no longer hides them in
  a long SQL query, a database function or your site's server code.
- Tangle knows what weft learned lately: `_retry`, keeping a big output whole
  with `File`, sending an event to your own trigger now or at a date, one
  connection for the whole project, `weft resync --check` and `--setup after`,
  private addresses, and your own words when a run fails on your site.
- Tangle starts the runtime itself with `weft daemon start` when it is not
  running. Stopping and restarting it stay yours.
- Tangle's specialists are no longer stopped on harmless commands such as `ls`,
  `2>&1` or `| tail`. On Codex, a `weft` command that talks to the runtime still
  runs alone, because Codex closes the network to a piped one.

## 2026-12-30 (0.2.301)

**What you need to do:**

**If a trigger's setup must not run twice, use `weft resync --setup after`.** A
resync now runs the setup of the triggers it moves once before it takes anything
down, and again as they come back on. If the first one fails, nothing goes down
and everything that was on stays on. If the one that brings them back fails, it
is tried twice more, then the triggers stay down until you fix it and run `weft
resync --resume`. So a setup has to be safe to repeat (`create table if not
exists`), and a paid call in it is paid each time it runs. `--setup after` keeps
what a resync did until now: the triggers go down first, and the setup runs only
as they come back on. If a deploy script or a workflow of yours runs `weft
resync`, decide which of the two it needs. For more, go and read
[resync](docs/src/running/lifecycles.md#resync).

**If a deploy resyncs after you deleted a trigger, look at what that trigger
still holds.** `weft resync` now takes down the triggers your program no longer
has, once every file compiles, with the same `--door`, `--held` and `--running`
as the others. If one still holds arrivals, paused runs or events your program
sent it for a later date, the resync refuses before taking anything down and
names it. Run `weft resync --held drop` if you want that work gone, or put the
trigger back in the program if you want it to run. If the trigger was already
off and refusing, its dated events do not stop the resync: each is dropped when
its date comes, and `weft status` says so.

**If a project deploys with the workflow `weft ci add` wrote, run `weft ci add`
again in it.** The workflow now runs `weft resync --check` before `weft infra
upgrade`, so a deploy that would be refused over a deleted trigger stops while
everything is still up. If you edited the file, add that line yourself, above
the upgrade.

**What breaks after this update:**

**The picks of a project have a new shape.** If a node of yours calls
`ctx.picks().list()`, or a script reads `GET /projects/{id}/picks`, what you read
is now under `nodes`, beside `services` for the project's own connections. In a
node, `list()?["slack"]` becomes `list()?.nodes["slack"]`.

**A running program has to be resynced before it works with this update.** How a
worker reads the connections picked on the install has changed, so an older one
is refused, and the error tells you to run `weft resync`.

**What is new:**

**One connection for the whole project.** `weft connect --service slack` connects
every node that needs Slack and has no connection of its own, including the ones
you add later. A node you connect itself keeps its own. In the editor, it is
**Use it for the whole project** under a node's connection. The picks you already
made stay as they are. For more, go and read [one connection for the whole
project](docs/src/build/connections.md#one-connection-for-the-whole-project).

**A missing connection only stops the triggers that use it.** `weft activate` and
`weft resync` used to check every node of the program. They now check the nodes
that the triggers they turn on run, in their setup or when they fire.

**`weft resync` says how many triggers it brought over**, and names the ones it
took down because the program no longer has them.

**`weft resync --check` says whether a resync would be refused.** It builds and
registers the program, then checks it without touching a trigger or the infra:
work held by a deleted trigger, a connection nobody picked, a part that does not
compile. It does not look at whether the infra runs, so you can run it before an
upgrade.

**You can rename a trigger and keep its `path`.** Turning the new one on used to
fail, even though the old one was gone from the program, and nothing said how to
free the route. The error now comes before anything changes, and gives the
command that takes the old trigger down: `weft deactivate --trigger <old name>`,
or `weft resync`, which takes down every trigger the program no longer has. Once
it is down, its route is free.

**`weft activate` keeps the work held by a trigger you deleted.** It used to
delete the arrivals such a trigger still held, without saying so. It now leaves
them there and tells you which trigger holds what, and what to run. A deleted
trigger that is still on stays on too, and the command names it, until you run
`weft resync` or `weft deactivate --trigger <name>`.

**You can cancel a resync from the editor while it tries the setup.** The Cancel
button used to appear only once the triggers were coming back on.

**`weft status` tells you what to do about a trigger you deleted.** It used to
name `weft deactivate --trigger` even when the trigger was already off. It now
says whether anything is left to take down, and which command does it.

**A program can send an event to one of its own triggers, now or at a date.**
Give the part you want to start a `ProgramEvent`, whose ports are the event's
fields, and send to it:

```weft
followUp = ProgramEvent -> (chatId: String)

remind = SendToTrigger(chatId: String) {
  trigger: "followUp"
  chatId: inbox.chatId
  at: "2026-09-03T09:00:00Z"
  key: inbox.chatId
}
```

Leave out `at` and `key` to send it now. Sending again with the same `key`
replaces the event that waits, and `CancelSend` takes it back. A `Cron` can be
sent to as well, which runs it now. For all of it, go and read [sending an event
to your own trigger](docs/src/language/triggers-and-routes.md#sending-an-event-to-your-own-trigger).

**In a node of your own**, it is `ctx.trigger("followUp").send(payload)`,
`.send_at(date, key, payload)` and `.cancel(key)`. Go and read [sending an event
to a trigger](docs/src/nodes/ctx.md#sending-an-event-to-a-trigger).

**A program that keeps sending itself events is stopped after 100 in a row**, so
a loop by mistake ends. If yours is meant to go on for longer, set
`sends_in_a_row` under `[triggers]` in `weft.toml` (`0` is no limit). An event
dated a minute ahead or more starts the count again. One trigger has 100,000
dated events waiting at most, which `dated_events_waiting` in the same place
changes.

**`weft status` shows the dated events waiting for each trigger**, when the
next one goes, and how many were dropped and why. One that comes due during an
update waits for its trigger to be back.

**`WipeInstance` also deletes the events an instance's runs sent** that have not
started a run yet, whichever trigger they are for. It now cancels the instance's
runs right after its triggers, so none of them sends another meanwhile.

**An LLM provider that starts a streamed answer with a byte order mark no longer
crashes the call.** The mark is dropped and the answer reads as it should.

## 2026-12-30 (0.2.300)

**What you need to do:**

**If a program calls a private address it does not write, list the address in
its `weft.toml`.** A private address is your own machine (`localhost`) or a
private network (`192.168.x`, `10.x`, `nas.local`). A node or a trigger now calls
one only in these cases:

- the program writes it as a whole value, like
  `HttpRequest { url: "http://localhost:8080/items" }`
- it is the program's own infrastructure
- you typed it into a connection of your own
- `weft.toml` lists it:

```toml
[network]
private_hosts = ["localhost:11434"]
```

So an address that comes from a webhook, a model, a value given to `weft run`,
or a visitor of your program is refused until you list it, and the error gives
the line to add. `weft maintenance off` builds your projects again, which opens
the addresses they write. If it says a project has nothing stored to build again
from, run `weft resync` in its folder.

An open address is open to the whole program, so a visitor who can type an
address into it can reach that one too. If your program does both, go and read
[an open address is open to your visitors
too](docs/src/nodes/ctx.md#an-open-address-is-open-to-your-visitors-too).

**If you filled `private_hosts` in `deploy/terraform/gcp/variables.tf` for your
triggers, copy those hosts into the program's `weft.toml`.** That list came with
6abc38d3 and now covers only what weft calls to connect an account: signing in,
renewing, testing a key, a picker's list, asking a provider for its events. What
your nodes and triggers call follows the program. For the whole rule, go and read
[services on a private
network](docs/src/running/cloud.md#services-on-a-private-network).

**What breaks after this update:**

**A program's calls no longer go through a proxy.** If `HTTPS_PROXY` was set for
your workers, their calls now go straight to the address. weft's own calls still
use the proxy.

**`InstanceCosts` reads at most 200 records at a time.** If more calls match and
you wired `records`, the node fails instead of handing you part of them. Set
`limit` and wire `next` into `after` to read page by page. `totalUsd`,
`unpricedCalls` and the new `count` always cover every matching call. If you call
`ctx.costs()` in a node of your own, `list` now takes that limit too.

**What is new:**

**`PostgresExecuteQuery` runs whole SQL files**: `files: [@file("schema.sql")]`,
in one transaction unless you set `transaction` to `per_statement`.

**The Mistral document node takes a `model`**, if you want to keep one version
and its price.

**What is fixed:**

**A provider's key no longer follows a redirect to another site.** When weft
tests a connection, fills a picker or asks a provider for its events, and the
provider answers by sending weft elsewhere, a key sent in a header of the
provider's own (like `x-api-key`) went along. It now stays with the site it was
made for.

**A cancelled run's last call that fails no longer puts the connection's token
in the log**, for services that carry it in the address, like Telegram.

**For node authors:**

- A connection can have a field that is a dropdown (`options`), fields traded for
  a token that weft keeps fresh, and a tenant in its sign-in addresses. For all
  three, go and read `docs/src/connections/declaring-a-service.md`.
- A `verify` block can carry the provider's own example request
  (`verifyExamples`). weft checks it when it loads the node.
- A test can answer by host, by body or call after call, and it refuses a private
  address the way a run does. If your node connects with a library of its own,
  ask the connection for the address first (`conn.addresses`,
  `conn.tls_connect`). For both, go and read `docs/src/nodes/testing.md` and
  `docs/src/nodes/ctx.md`.

## 2026-12-30 (0.2.299)

**What is new:**

**A node can be tried again when a service is busy.** Write `_retry` on it:

```weft
answer = LlmInference { prompt: "Name a fruit.", _retry: 3 }
```

If the service turns the call away (a rate limit, a 503), weft waits a little
longer each time and runs the node again, up to three more times here. The run
is paused while it waits.

If you write `_retry` on a node that sends, charges or creates something, you
accept that it may, rarely, happen twice: a service that answers 503 may have
carried out the first request before it went down. For which failures are tried
again, go and read [trying a node again](docs/src/language/retries.md).

**If you wrote a node with a library of its own that can reach outside** (an
HTTP client, a database driver), the compiler asks for one line in its
`metadata.json` before it takes `_retry` on it. For which line, go and read
[what your own library
does](docs/src/nodes/values-and-emission.md#what-your-own-library-does).

## 2026-12-30 (0.2.298)

**What breaks after this update:**

**`ReceiveEmail` now fires once for each mail, and its `count` and `messages`
outputs are gone.** It used to fire when the server said "something arrived"
and hand the run a list. Now each mail starts its own run and comes out on
`from`, `to`, `subject`, `body` and `messageId`. To move a project to the new
node, run `weft catalog update` in its folder after `weft maintenance off` (it
replaces `nodes/base_catalog/`, so any edit you made in there goes). If your
program reads `count` or `messages`, change it to read those outputs. Then run
`weft resync`.

**`ReceiveEmail` no longer marks mail as read, and no longer starts on mail
that was already there.** It used to mark every mail it read, even the ones
your filters rejected. If you want mail marked, set the new `markRead` input
to true: it marks the mails that pass the filters. Unread mail that was in the
inbox before you activated the trigger used to come along the first time
something arrived. Now it never starts a run.

**`ReceiveEmail` cuts a long body, like the Gmail nodes.** One wire carries
100 KB, so a long mail used to fail its run. `body` is now cut at
`maxBodyChars` (50,000 by default) and the new `bodyTruncated` output says
when. `from`, `to` and `subject` carry at most 20,000 characters, and `to` is
cut after a whole address. The filters still read the whole header, and the
whole mail stays in the mailbox. If a program needs more of the body, raise
`maxBodyChars`.

**What gets better:**

**An event that finds its trigger's queue full is no longer lost while its
sender is told it was taken.** A trigger's queue holds 1000 events. Past that,
a provider, or whoever submits a form, gets a `503` asking them to send it
again. A polled feed, a watched folder, a mailbox and an event stream whose
events carry an `id` stay where they were, and are asked for the event again
as soon as the queue has room, once each time room appears.
When the source cannot be asked again (a WebSocket message, a stream event
with no `id`), the listener's log says the event is lost. To read that log, run
`weft daemon logs` on your machine; on a cloud install, open the logs of the
worker pool `weft-holder` in the Cloud Run console.

**A provider's push no longer waits for a worker that is asleep.** Slack
gives up on a push after 3 seconds and sends it again, and a worker takes
longer than that to start. weft now waits at most 2 seconds for the workers
before it answers. Every trigger the push feeds is offered it at the same
time, and an event whose worker has not answered in time waits in the
trigger's queue while the same offer carries on. One slow trigger no longer
holds back the others.

**A push the provider sends twice starts one run on a `durable` trigger.**
Slack's messages, reactions and files and Google Drive's changes are told
apart by the provider's own event id (`eventId` in the events recipe). Any
other push, a Slack button click included, counts as the same event only if it
says exactly the same and arrives in the same five minutes of the clock.

**If a Slack trigger should watch a private channel**, the Slack app has to
subscribe to the `message.groups` event, on top of `message.channels`, and be
reinstalled to the workspace. Slack gives no error without it: the messages just
never arrive. The setup text and the node now say so.

**`weft connect --forget` works in the folder of a project you removed or never
ran.** It used to refuse, saying it could not tell which nodes use the
connection.

**A trigger on an event stream gets back what it missed while its connection
was down**, if the source keeps its events: weft sends `Last-Event-ID` when it
connects again. The WhatsApp bridge now keeps its last 1000 events for this. To
get that in a project whose bridge is running, run `weft catalog update`,
`weft resync` and then `weft infra upgrade` in its folder. The upgrade
restarts the bridge on its new image and keeps its disk, so you do not pair
the phone again. If the bridge is stopped, run `weft infra start` instead of
the upgrade.

**`ReceiveEmail` remembers the last mail it handed on.** Mail that arrives
while the connection is down fires once it is back, and so does mail you
opened on another device first.

**`ReceiveEmail` and `SendEmail` no longer sign in once per run.** Mail
servers allow few connections per account (Gmail allows 15 over IMAP), and a
burst of mail used to open one for every run. The runs of a worker now share
up to 3 signed-in connections per mailbox and give each back as soon as they
are done with it. `SendEmail` asks a connection that sat unused whether it is
still there before it hands a mail over, and never hands one over twice: if
the connection breaks while a mail is going out, the run fails and says the
mail may have been sent.

**`ReceiveEmail` says what the mail server answered.** If the server refuses to
send a mail, the run fails with its answer. If it refuses to mark a mail read,
the mail is still handed on, and the run logs a warning saying it is still
unread and why.

**A trigger whose saved place stops meaning anything keeps running.** When the
place a polled feed or a watched folder had kept could not be read, the
trigger used to stop. It now goes on from what arrives from that moment, hands
on nothing older, and `weft status` says on its line when that happened and
that events may have been missed. A mailbox whose server numbers the inbox
afresh does the same. For an event stream, that line says when its source did
not send a missed event again.

**A mailbox that refuses the password stops the trigger and says why.** It
used to show "connected", then "pipe closed", and sign in again with the same
password for ever. Now the node shows what the server answered. Reconnect the
connection with the right password, and the trigger comes back by itself.

**An event from a shared socket starts one run, even when handing it over is
cut short.** When several triggers listen on one connection (Slack's socket,
for example) and the handing over of an event was interrupted, the next try
counted as a new event and could start a second run.

**Queued events are no longer left waiting after what they waited on came
back.** When infra came back, or a trigger was activated again, while a
dispatcher was handing over the first event of a queue, the events behind it
could stay stopped until the next such change.

**For node authors:** a `StreamListen` can keep its place in a stream that
numbers its items (`keeping_place`), and say what a refused sign-in looks
like (`refused_by`). For both, and for what a trigger does when its place
stops meaning anything, go and read `docs/src/nodes/triggers.md`. A node whose
service allows few connections per account borrows them from a pool: go and
read "Sharing something between runs" in `docs/src/nodes/ctx.md`. A pooled
item now goes back to its pool only from a body that ran to its end or
dropped it itself: a body stopped part way, or one that panicked, may have
left it half used, so weft lets it go. If your node can return an error with a
pooled item half used, call `lease.discard()` first: weft cannot see that one.

## 2026-12-30 (0.2.297)

**What breaks after this update:**

**On your own machine, a run left going through this update may be cut, this
one time.** weft now moves a project's address from one worker to the next
without stopping either, but a worker started by the weft you have now does
not know how. When its project's address is set up again, that worker is told
to stop and is killed 10 seconds later. A durable run that can pause carries
on in the new worker. A run that cannot pause ends. If you run `weft
maintenance on` before you update, it waits for your runs to finish, and
nothing is cut.

**On a Mac, run `weft daemon stop` before this update**, after `weft
maintenance on`. weft recognizes the processes it started by when they
started, and it used to write that down in your Mac's own time zone. It now
writes it in UTC, so a worker still running from before the update would be
taken for another program and left running.

**`weft daemon start` no longer installs anything.** It starts weft exactly as
your last `./setup.sh` left it, so it is safe to run whenever weft is down. Run
`./setup.sh` once for this update before you use it. If you passed it
`--rebuild`, `--public-url` or `--no-public-url`, pass those to `./setup.sh`
now. `weft daemon restart` stops weft and starts it again the same way.

**Run ids are printed longer**, as `0195a3b2-7c4d-7a1f` where it was the first
eight characters. Any start of an id, from four characters on, still names a run
when only one matches.

**What is new:**

- If the bucket refused to delete some stored files (`weft status` names them),
  `weft files retry-removals` tries them again.
- If you want to know whether a run with `--seed` could start, add `--check`: it
  checks the seeded run and starts nothing.

## 2026-12-30 (6abc38d3)

**What you need to do:**

**If your program has instances on a cloud install, and they connect accounts
to a service on a private network, fill in `private_hosts` before you update.**
It is a new list in `deploy/terraform/gcp/variables.tf`, of the hosts spelled
the way your instances type them:

```hcl
default = ["idp.corp.example", "10.0.0.5:8443"]
```

weft now calls a private address with an instance's connection only when you
wrote the address in your program or put its host in that list. If a host is
missing, these stop for the instances that use it:

- signing in there, and renewing a sign-in they already have
- the events the service sends them
- runs that were already waiting on it when you updated
- triggers that listen to it. The ones at an address you wrote come back once
  their project is built again, which `weft maintenance off` does

A token server on a private network needs listing even when you wrote its
address in the recipe. For the other addresses of yours that do, go and read
[services on a private
network](docs/src/running/cloud.md#services-on-a-private-network). Your own
connections, and installs on your own machine, need nothing. If you are not
sure what to list, ask us on [Discord](https://discord.com/invite/FGwNu6mDkU).

If you update first, the refusal says "weft did not call '...'" and the
install's log names the entry to add. Add it and run the install workflow
again: nobody has to connect again for their triggers to work.

**If a program of yours has instances and was built long ago, run `weft build`
in its folder.** An instance now connects with the sign-in recipe of the program
your install built. A program built before weft kept recipes has none, and
connecting an account to it is refused with a message that says to build it
again.

**What breaks after this update:**

**An instance connects only to the services your program asks it for.** Those
are the connection fields you wrote `@instance_filled` on. Connecting to any
other service is refused, naming the service.

**weft never calls a link-local address or a cloud's metadata service** to
connect an account or to watch for a trigger. That holds on every install,
listed or not.

**On a cloud install with a proxy set, the calls weft makes with an instance's
connection go direct.** If `HTTP_PROXY`, `HTTPS_PROXY` or `ALL_PROXY` is set for
weft's services, they still use it for your own connections, and the log says so
when they start.

## 2026-12-29 (0.2.296)

**What you need to do:**

**Back up `secrets.env` together with your database.** A local install used
to seal saved connections under a key written in weft's public source, so a
copy of the database was enough to read them. Each install now makes its own
key at its next `./setup.sh` and seals what it already holds again under it.
The key is the `CREDENTIAL_ENCRYPTION_KEY` line of the install's `secrets.env`
(`~/.local/share/weft/secrets.env` for the default install, and
`weft daemon which` prints the path of any other). A database backup opens
nothing without that file. If the file is lost for good, the install no
longer starts on a new key by itself: `weft daemon forget-unreadable` lists
what the new key does not open, asks you to confirm, and forgets exactly
that, and then you connect every service again. An install that already had its own `CREDENTIAL_ENCRYPTION_KEY` keeps
it and nothing is sealed again, and cloud installs, which always had one, do
not change.

**A different key in your shell or `.env` now stops the start.** It used to
replace the key the install kept, which made every saved connection
unreadable. The start now changes nothing and tells you where the kept key
is. An install also refuses to start under a key that does not open what its
database holds, naming the file and what to put back. And a start whose
runtime keeps ending now says why after half a minute of new tries, where it
used to wait three minutes and name the log.

**A token made before this update can no longer switch a trigger off.** A
token covering a whole project could remove that project's triggers, and the
browser extension's "Clear all" did so. That is now an option chosen when the
token is made, and it is off unless you ask: `weft token mint --triggers-off`.
Tokens you already handed out keep working for everything else. Asked to
remove a trigger, they are refused with a message naming the option, and
"Clear all" cancels the waiting runs and leaves your triggers on. If a site or
an extension of yours relied on removing triggers, make it a new token with
the option.

**What breaks after this update:**

**Resetting a cloud install's database now takes two runs of the install
workflow.** A run with `reset_database` on used to wipe at once, and
everything weft had started for your projects (their workers, their infra
nodes' machines and disks) kept running and being billed with nothing left
that knew them. Now the first run only lists them from Google Cloud, by
project, with the disks that hold data marked, and prints a code. The second
run, with `reset_code` set to that code and `reset_leftovers` set to `remove`
or `keep`, does it. `remove` deletes what was listed, then wipes. `keep`
leaves it all running: the infra nodes' machines, addresses and disks get the
label `weft-kept`, weft never deletes them afterwards, and the log ends with
the `gcloud` command that deletes each one. A later reset lists what an
earlier one kept and leaves it alone. For the whole walk, go and read the
reset part of [Running weft in the cloud](docs/src/running/cloud.md).

**`weft-runtime database-history --wipe-older` needs the install config**
(`--config`, or `WEFT_CONFIG`), and takes the decision as `--leftovers
remove|keep` with `--seen <code>`. With no terminal and no decision it lists
and wipes nothing. On a local install it sends you to `./setup.sh`, which
already does this.

**One Google project takes one weft install.** Two in one Google project
delete each other's machines and disks, because both label them the same
way. On a first install, the workflow now stops before creating anything if
the Google project already holds a weft install, and names the account it
found. An install you update is never stopped.

**`./setup.sh` and `weft daemon start` no longer look for the Kubernetes
cluster an older weft ran,** and `./setup.sh --uninstall --purge` no longer
takes `--kind`. If a machine still has that cluster, remove its container
yourself with `docker rm -f -v weft-local-control-plane`.

**What gets better:**

**The graph editor writes to `layouts/` only for what you do.** A drag, a
resize, a fold, a group you delete, Auto Organize and the Simplified view
switch are saved. Opening a program, running it, or a box that grows because
its preview appeared no longer change that folder, so it stops showing up in
`git status` when you only looked.

**A box that grows no longer costs you the places you chose.** The whole view
is still laid out again so that nothing is covered, but on screen only, and
with no undo entry. When the box is back at its old size, your saved places
are back too. The same goes for a program you open whose saved places overlap
at the sizes its boxes have now, and for a node that arrived from the text
with no place yet.

**If you move or delete a box while such a picture is on screen, the whole
picture is saved with it**, so no other box jumps when you let go, and one
undo takes you back to the picture you had before.

**A fold, an unfold and a resize by hand still lay the view out again and
save it**, and the gesture and the new places are one undo.

**A group you resize by hand keeps the size you gave it.** It used to snap
back to the size that just fits its boxes as soon as the view was laid out
again. It still grows when its boxes need more room.

**The arrow keys move a selected box and the move is kept.** It used to be
lost at the next redraw. Each press is saved, and one undo takes back the
presses you made in a row.

**Smaller things.** Clicking a resize handle without dragging saves nothing.
A "comes from" link whose node was deleted while its groups were opening
now tells you so.

**The browser extension asks your runtime for waiting tasks only while you
are using the browser.** It stops as soon as you switch to another program,
and a minute after your last key press or pointer move, so a cloud install
nobody is using can go to sleep. For this the extension holds one more
permission, `idle`.

**A client's token can no longer be guessed on a program's own address**
(`/program/...`). Repeated wrong tokens are now slowed down there like on
weft's other doors. A caller with a right token notices nothing.

The API the CLI and the editor talk to slows down repeated wrong operator
keys the same way: after 30 from one address in a minute, that address gets
`429` until the minute ends. Calls from the install's own machine are never
counted, and wrong keys there and wrong tokens on a program's address are
counted apart, so one never blocks the other.

**The first build after this update takes longer.** weft and your programs
are now built with Rust 1.101, so everything is compiled once again.

## 2026-12-29 (0.2.295)

**What breaks after this update:**

**AirtableSearchRecords and NotionQueryDatabase read one page at a time.**
They lose `maxRecords` and `limit`. They, and SlackGetThread, take `pageSize`
and `pageToken` and give `nextPageToken` and `hasMore`, so a long result is
no longer cut short without a word. A program that wires the old ports fails
to build until you change it.

**A distro key that is too fine is refused.** Keys in a node's `deps.toml`
are spelled one way now: `rocky_9`, `alpine_3_20`. One like `rocky_9_4` used
to match no system and fall to `default` in silence; it now fails naming the
key to write.

**A loop that reads its own result is refused at build.** Such a loop waited on
itself for ever. The message names the loop.

**NotionAppendBlocks refuses both `content` and `blocks`.** It used to write
`blocks` and drop your text. Put the text in `blocks` too.

**What gets better:**

**A conversation goes on when a photo in it is gone.** A photo someone sends is
deleted with the run it arrived in, and the next message of a conversation
that held it used to fail. The model now reads a short note in its place. To
keep the photo as long as the conversation, wire it through `KeepFile` first.

**An answer sent while the database is busy is no longer lost.** A form
answer, a resume or a program call the database did not take is tried again
a few seconds later.

**A busy worker no longer stops a trigger.** A worker that is full, still
starting or stopping counts as no room: the event waits up to 15 seconds,
then goes in its trigger's queue. Only a refusal, or no answer at all,
counts as a failure.

**Stopped queues and stopped runs start again when the project's worker
comes back, three times in a row at most.** A trigger's queue that failures
stopped, and a queued run whose workers could not be reached, each get one
more try every time a worker of the project comes up. If three of those in a
row fail, a worker coming back no longer tries them, so a program that cannot
serve is not started over and over on an install nobody uses. `weft status`
shows it and says what to do: `weft activate` or a new build for a queue, a
new build or `weft workers set` for a run.

**Events are kept across a stop.** Events weft read from a provider's socket
and had not yet handed to a worker are put in their trigger's queue when you
run `weft daemon stop`, update, or when a holder hands the socket over. They
are lost only if the process is killed. The services `weft daemon start`
makes now give the runtime 45 seconds to stop.

**Triggers on one Slack app share one socket**, and a trigger whose worker is
slow no longer holds up the others on it. Slack sends each event to only one
of an app's sockets, so with a socket per trigger some events reached the
wrong one.

**A server-sent-event trigger reads characters split across two chunks**, and
stops with a clear error on a stream that never ends an event.

**Cancelling a sign-in at the provider ends the wait at once**, with the
reason, instead of waiting until the sign-in times out.

**`DELETE /signal-token/signals` tries everything and says what stayed.** It
no longer stops at the first project that refuses. It answers
`{ runIdsCancelled, entrySignalsDropped, failures }`, under 409 or 500 when
something stayed, with a `{ project, error }` for each project whose triggers
are still up and a `{ run, error }` for each run it could not cancel. The
browser extension shows both. A trigger dropped this way goes down through
its activation, and keeps the events it held.

**A route called without `/connect` is told where it is served**, with a 404
that gives the address to call.

**A program stored before an update keeps its identity.** It no longer fails
with `program identity does not match its graph` after an update that changed
how programs are written down.

**A symlink in a project is refused with the way out.** A version holds the
files themselves, so a link is refused; when it is the standard library's
folder, the message names `weft catalog update`, which replaces the link
with the files.

**A worker can ask only about its own project's tasks.**

**`[build.worker] distro`** in `weft.toml` says which release a worker's base
image is when its tag does not (`debian:latest`, an image pinned by digest),
so a node whose packages differ per release gets the right ones.

**WebSearch and KeenableSearch say when a result was cut**, on a new
`truncated` port.

**A live node test is never run twice.** One that an update interrupted says
to run the test again.

**A full file store says so.** The CLI names the full disk instead of
printing a bare HTTP 500.

**A clean or a build that fails after part of it went through answers 500**,
no longer the 503 that means nothing ran.

**Removing an install takes its runtime off the service manager**, so nothing
restarts it afterwards.

## 2026-12-28 (0.2.294)

**What gets better:**

**Nobody can crash a worker with a crafted JSON body any more.** The library
weft reads JSON with crashed the whole process on a small body nested in a
special way. Update if you have a route or a socket open to the internet. A
project keeps the library it was built with until it is built again:
`weft maintenance off` does that for the ones it brings back, and
`weft resync` does it for any other.

**A local install starts again after a Docker cleanup.** `docker image prune
-a` removes the image weft's runtime starts from, and the runtime then
restarted over and over. It now makes the image again by itself.

**A feed entry with no id and no link no longer fires at every poll.** It
was given a new random id each time, so a trigger on that feed took it for a
new entry over and over.

**The VS Code extension is downloaded again instead of built on your
machine** when you run `./setup.sh`: releases had stopped carrying it.

## 2026-11-26 (0.2.293)

**What breaks after this update:**

**A `Route` or a `Socket` must now say who may call it.** It used to let
anyone with the URL call it when `auth` was left out. Now a program that
leaves `auth` out fails to build. To keep one open as it was, write
`auth: "none"` on it; otherwise name the check it should make. Do this
before `weft maintenance off`: it builds every project again, and a project
still missing `auth` stays off until you add it and run `weft resync`.

**`weft token mint --operator` is now `weft token mint-operator`.** Same key,
same `--name` and `--expires`. If a script of yours mints operator keys,
change it to the new command.

**What gets better:**

**A local install comes back by itself after a reboot.** Before the runtime
starts, it now waits for Docker and brings up its database and file store
itself, so a restart of the machine no longer leaves the file store broken
and the runtime restarting over and over. The file store's keys now live in
a Docker volume instead of a file on your disk.

**Piping weft's output into another command no longer prints a crash.**
`weft ... | grep -q X` and `| head` now end quietly.

**Tangle asks you before it mints an admin key for your install.**

**Tangle no longer goes around a block to read a secret.** If you keep a file
or a command away from your assistant (a permission rule, a sandbox), Tangle
will not write a graph or a script that reads it for it; it tells you what it
needed and lets you decide. Run `weft tangle update` in a project to get
this and the change above.

## 2026-11-10 (0.2.292)

**What breaks after this update:**

**If your site imports `InstanceSettings` from `@weft/connect`,
rename it to `DoorSettings`.** The same component now also draws a program's
own connections (below), so it is named after the door you hand it. The
`InstanceField` type it lists is now `FilledField`.

**What to do once after the update:**

**Restart each local infra node once: `weft infra stop`, then `weft infra
start`.** A door on a local install used to get a new host port every time its
container was made, and after Docker Desktop restarted the containers, weft
kept handing out the old port ("Connection refused" while `weft infra status`
said running). Now weft picks a door's host port the first time and keeps it
until the node is terminated, so restarts, upgrades and Docker's own restarts
all keep the same address. An infra node already running keeps its old random
port until its containers are made again, which the stop and start does. Then
copy the door into your frontend's `.env` one last time (`weft infra env`).

**Nothing else to do for these:**

- **The update no longer loops on large programs.** The boot carries stored
  documents in batches of at most about 64 MB instead of 500 rows, so a
  project with programs of several MB each no longer sends one write over
  Postgres' 1 GB limit and retries it on every boot. If you lowered the batch
  size in your own copy of weft to get past it, drop that change.
- **`weft daemon start` on macOS** waits until launchd has really removed the
  old runtime before starting the new one, instead of failing with
  `launchctl bootstrap` exit 5. If launchd never lets go, it says which
  command to run by hand.
- **A local infra service that runs outside Docker says when its port is
  taken.** If another program holds the port weft keeps for it, the start
  fails naming the port and how to find who holds it, the same as a
  container does, instead of showing the service as exited.
- **An infra machine on a GCP install keeps its internal address** when a
  change of machine type, disks or GPU replaces it. The first apply after the
  update reserves the address the machine already has, so a frontend that
  copied it keeps working, and every later replacement comes back on it.

**New:**

- **A program's own connections from its website.** `weft token mint
  --connections` makes a key that can only list, store and remove the
  connections one program picks on the install. Your site's server holds it
  (never a browser) and mounts `DoorSettings` with a `ProgramDoor` behind its
  own admin check, so an admin can paste the program's API keys from the
  site. The key never passes through a run, so it never lands in a run's
  journal. For the steps, go and read [from your own website's admin
  page](docs/src/build/connections.md#from-your-own-websites-admin-page).
- **A field an instance fills may stay empty** when the program gives it
  `null` as the value an instance with none gets
  (`spreadsheet: @instance_filled(null)`, or
  `account: @instance_filled(null)` for a connection): an instance that
  leaves it empty no longer has its run refused. The node gets a `null`
  there: one that needs the field skips, and one that takes it as optional
  runs and reads the `null`. For the details, go and read
  [a field an instance may leave empty](docs/src/running/instances.md#a-field-an-instance-may-leave-empty).

## 2026-11-06 (0.2.291)

**What breaks after this update:**

**A pasted connection now offers ways to log in.** An access node of your
own that declares `acquisition: { "kind": "static", "fields": [...] }` no
longer loads: its fields go into a way, and its guide moves from
`ownPage.guide` onto the way:

```json
"acquisition": { "kind": "static", "ways": [
  { "fields": [{ "name": "key", "label": "API key" }],
    "guide": { "link": "https://...", "steps": ["Create a key.", "Paste it below."] } }
] }
```

A service can offer several ways (a subscription and an API key, say), each
with its own `id`, `label`, fields and guide, and mark a way `localOnly`: it
is offered only on a local install, and a cloud install refuses a connection
made with it. Your connections are carried over by the update, and so is one
you copy in from an older weft with `weft migrate connections`: each is
recorded as made with the one way, `default`. `weft connect` asks which way
when there are several, or takes `--way <id>`, and the connect form in the
editor and the browser shows the choice. For the whole shape, go and read
[pasting a key](docs/src/connections/declaring-a-service.md#pasting-a-key).

**If a project keeps its own copy of the standard nodes, run `weft catalog
update` and then `weft resync` in its folder after `weft maintenance off`.**
The copy under `nodes/base_catalog/` still has its access nodes in the old
shape above, so they no longer load, and a project using one stays down after
`weft maintenance off`. `weft catalog update` replaces the copy with this
weft's (any edit you made in there is lost), and `weft resync` builds the
project again.

**A bus now ends once nobody is on it and no node can still join it, not when
the node that made or joined it returns.** Every node that registered a name
on a bus (`open_bus`, `pending_bus`, `join_bus`) is a member until its body
returns, and then its name leaves and nothing else happens, even if it failed.
A node can still join while the bus's marker is on a wire to a node that has
not started, in a loop that has not ended, or in the input of a node that is
still running (or paused on a wait) and has not used the bus yet. When the bus ends, it ends finished, or failed with the
error of the last member to leave if that one failed. A node
that makes a bus can return at once, and the nodes it handed the bus to still
get to join it. Two kinds of node need a change:

- One that relied on its return to end a bus another node is still on (a
  guest whose exit told the host the conversation was over): call
  `bus.close()` before it returns, or put a `CloseBus` after it in the graph.
- One that reads or waits on a bus before joining it: call `join_bus` first.
  Once your node reads or waits on the bus, it no longer keeps the bus open, so
  the bus can end before you join, and the join is refused with `bus is closed; cannot
  register`.

For the whole rule, go and read
[how a bus ends](docs/src/nodes/streams-and-buses.md#how-a-bus-ends).

**A `package.toml` with a key weft does not know no longer loads.** It holds
`[package]` with `name` and `uses`, and `[dependencies]`; anything else (a
misspelled `use`, say) leaves the package's nodes out, and a program using
one fails naming the key (``unknown field `use` ``).

**For your own nodes:**

- `ctx.open(&access).await?.way()` says which way a connection was made with.
- `ctx.renew(&access)` renews a connection whose values the service refused:
  once however many nodes ask, and only while the connection still holds what
  your firing was handed, so a provider whose refresh token rotates can be
  shared by many nodes. For how, go and read
  [when the service refuses the values](docs/src/connections/using-one-in-a-node.md#when-the-service-refuses-the-values).
- A pasted login that expires (a login file holding a refresh token) can be
  kept alive by weft: give its way a `renewal`, and weft renews it like a
  sign-in. Tokens that say their expiry only inside themselves are read with
  `jwtExpiry`. For both, go and read
  [a pasted login weft keeps alive](docs/src/connections/declaring-a-service.md#a-pasted-login-weft-keeps-alive).
- `bus.until_end(&mut state)` waits for a bus to end, pausing like a read,
  for a node that stays on a bus it has nothing to read on. It is in
  [how a bus ends](docs/src/nodes/streams-and-buses.md#how-a-bus-ends) too.
- `ctx.is_setup()` says whether the body runs in a setup (right after its
  infra is applied) or a real run, and `ctx.firing_key()` is the same every
  time a firing's body runs again and different on every loop iteration and
  run: send it to a service that must not see your call twice. For both, go
  and read [which firing am I](docs/src/nodes/ctx.md#which-firing-am-i).
- An infra unit can be one process on the machine weft runs on
  (`Unit.process`, local install only), with the programs it needs checked
  before it starts. A need of it can carry a `recipe`, and weft then installs
  the program itself, once, into a folder every install on the machine
  shares; `weft deps-install` runs those recipes too. For how, go and read
  [a process on your machine](docs/src/nodes/infrastructure.md#a-process-on-your-machine).
- An endpoint can live inside another infra node's endpoint
  (`EndpointTarget::Within`), for a server a node starts inside a Computer.
  For how, go and read
  [a server inside another infra node](docs/src/nodes/infrastructure.md#a-server-inside-another-infra-node).
- A rule can ask whether the program is built for a local install
  (`{ "kind": "local_install" }`); `weft validate` and the editor leave it
  unanswered. If a rule mixes that with a value a wire brings, the build
  settles what it can and the rest is checked again when the node fires. For
  how, go and read
  [a rule that asks which install](docs/src/nodes/metadata.md#a-rule-that-asks-which-install).
- A node can declare named lists (`lists` in its `metadata.json`), and a
  node it is wired into can refuse a value found in one:
  `"noneOf": { "list": "reservedToolNames", "ofNodeWiredInto": "agent" }`
  reads the list off whichever node is wired into its `agent` input, and
  `noneMatch` refuses a text one of a list's regexes matches (a list marked
  `"optional": true` may be left out by the node wired in). A value
  that arrives on a wire is checked when the node fires. For how to write
  the rule and its message, go and read
  [a list another node declares](docs/src/nodes/metadata.md#a-list-another-node-declares).
- A package can call another package's Rust code: name it in `uses = [...]`
  in `package.toml`. For how, go and read
  [packaging](docs/src/nodes/packaging.md#using-another-packages-code).
- If your node builds the form it asks a person at run time, `weft::signal`
  has it as data (`Form::for_person`, `FormField::choice` with
  `ChoiceOption`, `.required()`, `.answering_for(key)`), and `ConfigForm`
  builds one from a node's own settings, as HumanQuery does. For how, go and
  read [asking a person](docs/src/nodes/triggers.md#asking-a-person).
- A `[[needs]]` entry can say how to get a program no package manager has
  (`how = "curl -fsSL ... | bash"`), which the person reads where the need is
  reported missing, in place of "install it by hand".
- `state.wait(field, FirstOf::either(a, b))` waits on two signals and ends
  with whichever answers first, taking the other down (a form withdrawn once
  what it asks about needs no answer). For how, go and read
  [waiting on whichever comes first](docs/src/nodes/durable-execution.md#waiting-on-whichever-comes-first).

**The rest:**

**Weft drives coding agents.** `ClaudeCode`, `Codex` and 23 more agent nodes,
one conversation each, on your machine or inside a Computer: `AskAgent`
talks to the agent, `AnswerAgent` puts its questions and permission requests
to a person, `CloseBus` on the agent node's `stream` ends that node's part of the run, and
`nodes/base_catalog/agents/conversation.weft` is a ready loop of them. In an existing project,
run `weft catalog update` to get them. For how, go and read
[Driving a coding agent](docs/src/build/coding-agents.md).

**`CloseBus` ends a bus**, for a bus that outlives the nodes sending on it:
put it after the last of them. While anybody is on the bus it ends finished;
if nobody is on it any more, it ends the way its last member left, so a
producer that failed still reads as failed.

**A bus that ended while its run was paused stays ended after the pause.**
A node handed its marker afterwards reads it to its end, and the node that
made it gets it back, instead of failing with "not a live bus".

**The browser extension shows a conversation in a form**, message by
message, shows a choice's options with their descriptions, and keeps Submit
off until every required field has an answer.

**A Computer forwards requests to a program started in it**, at
`/apps/<name>/`, for a node that runs a server inside the computer. If the
program also wrote down how it starts, the computer starts it again each time
the computer starts.

**Terminating a node that lives inside another removes it from there.**
`weft infra terminate` of an agent node deletes its whole conversation, on
your machine and inside a computer, where weft asks the computer to remove it
(`DELETE /apps/<name>`); `weft infra stop` keeps everything. For what stays
and why, go and read
[stop and terminate](docs/src/build/coding-agents.md#stop-keeps-the-conversation-terminate-deletes-it).

## 2026-11-03 (0.2.290)

**What breaks after this update:**

**A node picks up after a pause from a state it saves, instead of running
its body again over a record of what it did.** `ctx.run` and
`ctx.await_signal` are gone. A node that waits now keeps a state and waits
through it:

```rust
#[derive(Default, Serialize, Deserialize)]
struct Approval { posted: Option<Posted>, manager: Option<Value> }

let mut state = ctx.keep(Approval::default()).await?;
let posted = state.once(|s| &mut s.posted, async |_| post_buttons(&ctx).await).await?;
let manager = state.wait(|s| &mut s.manager, form).await?;
```

`once` runs its work only while its field is empty, `wait` waits only while
its field is empty, and both save the state. A wait with a call to make if
the run is cancelled is `state.wait(field, kind.cancel_with(call))`. Your own
nodes need this change before they build again.

**Every call where a run can pause takes the state.** Bus reads
(`cursor.next(&mut state)`, `next_json`, `next_message`, `next_bytes`),
`bus.wait_for(name, &mut state)`, stream pulls (`gen.next(&mut state)`,
`try_next(&state)`, `drain(&mut state)`) and `ctx.yield_downstream(output, &mut
state)`, and the program-call helpers that wait in a loop (`infra.start`,
`request_start`, `rebake`, `follow_command`, a build or run that follows,
`resync`, `resume_resync`, `remove`). A node whose work cannot be picked up
from the middle (a provider session, an answer to a caller) passes
`&mut ctx.hold()` instead: while a `ctx.hold()` value of the firing exists,
no wait of that firing pauses (its `state.wait` and helpers' waits included);
each waits open in its call, as in a run that cannot pause, up to the
trigger's `holdSecs` with nobody on the line, then gives up. `ctx.create_bus` now takes the output port its marker goes out on.

**A node reads a bus through one reader, and reads directly only where a
pause cannot catch it out.** `bus.cursor()`, `cursor_at(offset)` and
`cursor_from_start()` return a `Result`, and opening a second reader on a bus
the body already opened one on fails the node, naming both lines. The first
time a run of the body reaches a place it can pause (a bus read, a stream
pull, `state.read`, `state.wait`, a yield; a place is its line and the bus,
stream or state field it reads, so buses read in turn at one line are a place
each), no direct read (a bus reader's
`next`, `next_json`, `next_message` or `next_bytes`, a stream's `next`,
`try_next` or `drain`) may have happened before it in that run, except inside
a `state.once` that finished; otherwise the node fails there, naming both
lines (`read directly (not through its state) at ... before it ...`). The
check runs on every run, so a body that takes another path on its resume
fails where the paths split. Reads made while the firing holds its run
(`ctx.hold()`) are exempt while it holds; once the hold is dropped, its last
held read counts as a direct read for every place after. `bus.wait_for` is not
a read. If you need a
message again after a pause, read it with the new
`state.read(|s| &mut s.field, &mut reader)`, which hands back the item in the
field when it is filled and reads into it otherwise, saving it with the rest
of the state at the next save (a pause, `save()`, or the end of a `once` or
`wait`). `state.once`'s work now gets the state,
`state.once(|s| &mut s.f, async |st| { .. })`, so a finished phase of reads
can go inside it. A message's kind and JSON value come from the new
`BusEntry::as_json()`. For the rule and the shapes it allows, go and read
"Reading a bus or a stream across a pause" in the node docs.

**A run paused before this update fails when it picks up**, naming the node
and saying to start it again with `weft run --seed=<run>`, which reuses what
it already did. Runs that are not paused are not affected.

**Local infra is named after its install, so two installs on one machine
running the same project no longer share a container or a database.**
Before, they shared one name, so the second could not start, or started its
database on the first one's data. Your local databases keep their data: the
first time an install starts an infra node after this update, it copies each
disk from its old volume into one under the new name, then removes the old
volume. Infra still running from before keeps running, but weft can no longer
reach its doors: a node calling it fails, saying to run `weft infra stop`
then `weft infra start`, which moves it over. If two installs on the machine
ran the same infra on one old volume, weft cannot tell whose data it holds, so
the start refuses and names the command to settle it: `weft infra take-disk
<volume>`, run under the install whose data it is. A start also refuses a
volume that has this install's name but belongs to another install.

**A connection now carries its service in its type.** Before, wiring a
Mistral connection into a fal node compiled, and the node sent the Mistral key
to fal. A connection is now typed with its service, `Access[fal]`: each access
node takes and puts out its own service's (a node of yours that declares a
`service` types its connection input with it), every catalog node's connection
input names the service it takes (a union like `Access[openai] | Access[anthropic]` when
it takes several), and the compiler refuses any other. A bare `Access` takes
any service, but a bare `Access` no longer fits an `Access[fal]` input, so if a
group or included file of yours passes a connection through a port typed
`Access`, write the service on it (`db: Access[postgres]`). A connection of
another service arriving at a node's input when it runs fails the node, naming
both.

**Route and Socket check their callers themselves; ApiKeyAuth and HmacAuth
are gone.** `auth` on a `Route` or `Socket` is now a setting: `"none"` (the
default), `"api_keys"` (what ApiKeyAuth did: `X-Api-Key`, or a Bearer
token), `"hmac_sha256"` (what HmacAuth did: `X-Signature` over
`<timestamp>.<body>`), `"hmac_sha1"`, `"hmac_sha512"`, `"ed25519"` or
`"ecdsa_p256"` (the same layout, with that algorithm), `"oidc"`, or a whole
verify block for any other scheme. The
keys or the secret live in a connection of the route's own, picked on each
install, so each gated route needs it once after this update: `weft connect
<route> --grant <id>` picks the connection the old auth node used (`weft
connect --list` shows its id), or `weft connect <route>` stores a new one. A
route whose `auth` names a scheme and has no connection fails to activate,
saying so. `weft connect` now takes the node as its argument
(`weft connect <node>`), and `--node` is gone.

**A node's rules on values are written with one kind, `value`.** A node
`metadata.json` using `config_present`, `config_nonempty`, `config_equals`,
`config_in_set`, `config_matches`, `config_item_count`, `config_items_fit`,
`config_in_range` or `config_field_in_set`, or an input's `minItems`, now
fails to load, naming `value`. Write `{ "kind": "value", "field": "x" }`
with the checks you need (`nonempty`, `equals`, `oneOf`, `matches`, `count`,
`range`, `length`, `unique`, `each`); `minItems: 2` becomes a rule refusing
`not { "kind": "value", "field": "x", "count": { "min": 2 } }`. A node's own
rule `input_source_type` fails to load too: type the input with its service
instead (`"type": "Access[slack]"`).

**A node's rules now hold for values that arrive on a wire.** A rule in a
node's `metadata.json` that the compiler could not decide, because its value
comes from another node, is now checked before the node runs, with the value
that arrived. A program that compiled and ran with a wired value breaking a
rule now fails at that node with the rule's own message, and a wired `_error`
does not catch it. Fix the value upstream.

**A blank optional text counts as not given.** An optional input that takes
text (`String`, or a union with `String` in it, like `String | List[String]`)
that arrives empty or only spaces is treated as absent: the node gets no value
(or the input's default), and a node needing one of several inputs counts it
as missing. So these nodes now skip instead of failing: GmailSend when `to`,
`cc` and `bcc` are all blank or missing, or `text` and `html` both are;
GmailLabel when `add` and `remove` both are; NotionAppendBlocks when `content`
is blank and `blocks` is missing.
If your program relied on that failure, check for the skip instead.

**A `datetime` setting must be a moment with its zone**, like
`2026-09-03T11:00:00+02:00`. WaitUntil's and GoogleCalendarListEvents' dates are
held to it: a written one at compile time, a wired one before the node runs.

**A bus that ended failed now fails the node reading it**, with `the bus
ended failed: <why>`, instead of reading as a clean end.

**A message on a bus goes out to a caller with its files as links and its
secrets revealed.** A bus carries no type, so `Stream` reads each message's
markers instead: a stored file in it goes out as a link, and a secret as its
value. Before, either one was refused.

**For your own nodes:**

- `storage.put_from_url(url, mime, filename, keep)` takes the file's type
  second (`None` takes the server's).
- A `PollDelta` takes `paging` (`None` for a list that fits one answer).
- `client::cursor_paged` hands its request closure the cursor
  (`|cursor| ..`), and `CursorPaging.param` is an `Option` (`None` when the
  cursor goes in the body).

**The rest:**

**`weft test-node` takes several packages or nodes at once**
(`weft test-node slack telegram`) and builds them together.

**Poll triggers no longer lose a burst.** A trigger polling a list that
comes in pages (Gmail's, Notion's, Airtable's new-item triggers) follows the
pages until it meets an item it has seen, and fires every new one, instead
of firing only the first page. More than 50 pages of new items between two
polls fails the poll, firing nothing, and the log says so.

**A cancelled run stops waiting on a slow server.** Every request a node
sends through weft's clients, an infra endpoint's call, a storage read or a
write of bytes or a stream, a provider socket and a bus read now end the moment the run is
cancelled, so nodes that did not watch for a cancel themselves (an HTTP
request, a text-to-speech call, an embedding) no longer keep a cancelled run
alive.

**A node can clean up what it made at a provider, however it ends.**
`ctx.after_node(CancelCall::delete(url).always(), &access)` puts the call
on the run's record and sends it once when the node ends, even after a
crash. The ElevenLabs nodes use it for the files they upload for a job, so
a cancelled or crashed run no longer leaves them in your account.

**A durable run's record is written faster again.** Since costs and secrets
got tables of their own, every write of a run's record paid for saving them
even when it had none; it now does that work only when the run reported a
cost or holds a secret.

**A bus or a stream no longer keeps a run from pausing.** When every node
waits and one of them waits on something outside the run (a timer, a form),
the run pauses with its buses open; the next worker opens them again with the
same members, and every node carries on where it stopped. A node that paused
behind messages the bus no longer holds when it comes back (an ephemeral bus
keeps none over a pause, and any bus drops what falls out of its window) fails
saying so, instead of skipping them. A node holds one name per bus. A node
reading a whole stream with `drain` can pause too: weft saves the items it
was holding with the node's state, and the resumed `drain` starts from them
and takes the rest, so a node draining a stream fed by a node waiting on a
person no longer keeps the worker up for as long as that person takes. A
pausing run writes its buses' open journal windows at once, instead of
waiting for each window to run out (a second by default) before it lets go
of its worker.

**A node that saves a state runs again from it when its worker dies**,
instead of being failed, in a durable run.

**A run stays on its worker a while before it pauses.** A trigger's new
`pauseAfterSecs` (default 10, `0` pauses at once as before, at most 3600, and
`weft run --pause-after-secs` for one run) is how long a run that can pause
stays on its worker, quiet, once every node it is running waits, before it
pauses: a wait's answer that arrives in that time goes straight into the
waiting call, so a run fed by frequent messages no longer pauses and resumes
for each one. A run now pauses in one way only: every node it runs waits,
the window runs out, and every waiting call pauses together. A hand-back (the
cloud's 59-minute limit, a worker stopping, maintenance) pauses at once.

**A caller on the line is never cut off by a wait.** While a route's caller
is connected, a wait holds the run on its worker for as long as the caller
stays (`holdSecs` only counts once nobody is on the line, or with `0`, which
still refuses such a wait at once). At a cloud install's 59-minute limit on
one connection, a route with `outlivesCaller` on gives the nodes its run is
running 5 seconds to end, then ends its caller's connection with a `504`
(the reason, saying to reconnect, is on the run's record for `weft logs`) and
the run goes on in a fresh worker (a node still running then runs again from its saved
state, or fails as cut short if it keeps none); with it off, the run is
cancelled as before.

**`ctx.projects().declare` without an id** takes one from the call, so a call
carried again after a lost answer finds the project the first one made.

## 2026-11-02 (0.2.289)

**A group's or a loop's `@file` value now shows and edits in the editor.** A
value written on a group's or a loop's port with `@file` (or a text `@asset`)
shows the file's content in the box's config strip, like a node's field does,
and editing it saves to the file. The badge beside it switches between `@file`
and `@asset`.

**Two commands publishing the same file at once no longer fail.** When two
`weft` commands uploaded a file with the same content at the same moment, the
second could stop with "the unfinished upload ... could not be picked up". It
now waits for the first to finish and uses that file.

## 2026-11-02 (0.2.288)

**What breaks after this update:**

**A build no longer copies a `@file`'s text into the program.** The program
names the file by a hash of its content, the version stores the file, and the
worker that runs the program reads it, so a large SQL script or prompt no
longer makes every copy of the program large. A text `@asset` is stored the
same way. `weft maintenance off` stores the text an older build kept for a
text `@asset` read as a `String` and builds it again as usual; one read as
another type (a `Number`, a JSON shape) no longer says what the file held, so
that project is not built again, and the lift names the file: run `weft
resync` in its folder.

**`weft status` asks the install in a POST.** Only a CLI from this update can
ask an install from this update, which `./setup.sh` gives you both of.

**The rest:**

**`weft activate` says which triggers it leaves behind** the build it used,
and `weft activate --no-build` turns triggers on with the build the install
has registered without building the folder (for a deploy's exit trap).

**`weft status --json` says `on` for each trigger copy**, true when it is on,
behind the build or not.

**A 502, 503 or 504 that weft did not write says what it most often means**
(the dispatcher's copy ran out of memory) and how to raise it, and a read is
asked once more first.

**`weft tree` and `weft freeze` no longer sync the folder.**

**A worker that ran out of memory says so** in the error of the node it was
running, with how full it was and `weft workers set --memory`.

**A run carried on while its files could not be read waits instead of
failing.** When the store (or the broker) does not answer as a worker picks a
run up again, the run stays queued, unclaimed, and the worker counts as busy:
the run is handed out again after a pause that grows to a minute, for as long
as that lasts, and `weft status` shows the last error under the project's
workers. `weft workers set` hands it out again at once. A file that is gone
for good still fails the run, naming `weft resync`.

**On a cloud install, a build's files may take up to a quarter of the
dispatcher's memory**: a larger one fails on its own instead of stopping the
copy serving every other request.

## 2026-11-01 (0.2.287)

**What breaks after this update:**

**A file's scope now says only how long it lives, never who may read it.**
Every run of every project in your account can read every stored file, for as
long as it exists. A run's file is deleted when its own time runs out or when
its run is deleted (its keep time running out, `weft clean`, `weft rm`),
whichever comes first; it is no longer deleted when its run ends. A project's
file is deleted when its own time runs out or when its project is deleted,
whichever comes first, and so is an instance's file, which lives inside its
project. A shared space's file is deleted only by hand or when its own time
runs out. Run files stay on disk as long as their runs are kept, so an
install that keeps many runs keeps more files. The files nodes make (downloads,
generated pictures and audio, transcripts) no longer carry a 30-day time of
their own: they last as long as their run.

**Keep File means something else.** `scope: project`, now the default, copies
the file into the project's files, so it outlives the run that made it.
`scope: run` leaves the file where it is and only sets its time: `ttlDays` is
how many idle days it lives, and empty or `0` gives it none. A program that
relied on the old default (`run`, keeping a run file past its run's end) now
copies into the project; set `scope: run` to keep the old place.

**The `run-file-kept-past-run` warning is gone,** with the `fileScopeFrom`
and `keepsInputsPastRun` keys of a node's `metadata.json`. A node that sets
either no longer loads: remove the key.

**The rest:**

**On a cloud install, an update stops the old weft's copies.** They used to
decide for themselves that they had been replaced. The install workflow now
deletes the older revisions of weft's own services once the new ones serve,
which stops those copies: each finishes what it was answering, closes what it
held open and gives back the work it was in the middle of, and the editor and
the workers reconnect to the new copies by themselves (you may see the
editor's live view reconnect during an update). If you roll a revision out by
hand outside the workflow, the older copies keep running until the next
workflow run or until you delete their revisions yourself.

**Part of a loop's body runs on its own.** `--from`, `--target`, `--emit`,
`--before`, `--group` and `--feed` now take a node or a group inside a loop's
body. A run that starts and ends inside the body runs that part once, inside
the loop's first iteration (`#0`), and you hand it what the loop would have
(the item, the index). A run that holds one end of a loop without the other is
refused, naming the loop. `weft run` checks where a run starts and ends before
it builds anything, so a cut it cannot make costs no build.

**A command following something during an update carries on.** A `weft`
command following a task, an infra command, a maintenance lift or a node's
tests while a copy of weft stops (an update, or a cloud copy scaled away) is
answered at once and asks again on a running copy, instead of losing its
connection. A worker waiting on something weft is doing for it does the same.

**The editor's stored-file picker lists every file of your account,** not only
the current project's, since any run can read any of them.

## 2026-11-01 (0.2.286)

**The editor extension ships again.** 0.2.285 never reached the stores: its
webview bundle failed to build. This release carries everything 0.2.285 lists
below. Nothing to do beyond updating as usual.

## 2026-11-01 (0.2.285)

**What breaks after this update:**

**A database's password is handed over once to whoever takes it.** `weft infra
env` writing it into a file, or the card's copy button, now hands it over the
way a run storing it does: the card shows it as handed over from then on, and
its Reset button mints a new one.

**`weft infra env --as` names the secret it writes.** On a card with more than
one secret (a database with a `login` role), `--as` used to take whichever one
still showed its value; it now refuses and lists them, and `--set
NAME=Label` picks one.

**Tangle's specialists write `cd` and ffmpeg a little differently.** After
`weft tangle update` in a project, a specialist changes folder only as `cd
./<folder>`, and names each ffmpeg or ffprobe input's format right before it
(`ffmpeg -f mp4 -i clip.mp4 ...`); any other form is refused, with a message
showing this one. In return they may now search the project with `grep` and
`rg`, look at media with `ffprobe` and make it with `ffmpeg` into their own
scratch folder, read a database with a read-only `psql` transaction (`psql
<connection> -c "BEGIN TRANSACTION READ ONLY" -c "<one SELECT, SHOW or
EXPLAIN>"`), and stop a run they started with `weft stop`, without asking you.
The commands they may run are now read the way your shell reads them, bash or
zsh, so a line that only looked harmless is refused.

**On Linux, weft's internal port no longer listens on every address of your
machine.** It listens on loopback and on the one address Docker gives your
containers for this machine, which weft asks Docker each time it starts, so
nothing on your network reaches it any more.

**The rest:**

**A PostgresDatabase makes the roles your program needs.** Since the program
signs in as `app`, which is no superuser, a database that kept tenants apart
with roles of its own could no longer make them, `set role` to them, or let a
site sign in as one, and a setup step writing past a `FORCE` row-level
security policy was refused. List them in the node's new `roles` input: on
every start the database makes each one, grants it to `app` (so `set role`
works), lets one marked `login` sign in through the pooler with a password of
its own, handed out once like the program's (`weft infra env <node> --into
.env --set SITE_PASSWORD="<role> password"` takes it, and its Reset button on
the card mints a new one), and lets one marked
`bypassRowLevelSecurity` write past every policy. Roles you made by hand keep
what they own; list them under the same names and the database takes them
over, except that a `login` role gets a password of its own, so whatever signs
in as it needs the new one from the card. Taking a role off the list takes back
what it gave: `app` can no longer `set role` to it, and it signs in and passes
row-level security no more; the role and what it owns stay. Changing the list
restarts the database.

**A cloud dispatcher fits in its memory, and keeps the memory you give it.**
On Cloud Run a role's files are held in its memory, and the dispatcher kept
up to 1GiB of a build's files there, and 64 programs whatever their size;
past 512Mi a resync failed with `Service Unavailable`. It now keeps at most
64MiB of those files there and about 90MiB of programs. The dispatcher gets
1Gi by default, and each role's memory is a repository variable on your fork
(`WEFT_DISPATCHER_MEMORY`, `WEFT_BROKER_MEMORY`, `WEFT_LISTENER_MEMORY`,
`WEFT_SUPERVISOR_MEMORY`, and `WEFT_HOLDER_MEMORY` for the holders): a value set by hand in the Cloud Run console used
to be put back to 512Mi by every install run, and now the install sets yours.

**A fork's deploy no longer compiles the weft CLI.** The install workflow now
keeps the CLI it used in your install, and the deploy workflow downloads it
from there first, checking its sha256, before weft's release and before
compiling it. Run `weft ci add` again in each project to get the new deploy
workflow, and the install workflow once, to store the CLI.

**The first project of standard nodes after a cloud update starts at once.**
The install already built the standard worker, and that project built it
again, waiting about three minutes; it now runs on the one the install built.

**A node can hand a stored file to its project's own container.** On a local
install an `internal_link` points at `127.0.0.1`, which inside a container is
the container itself, so a download from there failed. A node's code now asks
for `container_link(&file)`, which a project's own container opens on any
install.

**`weft daemon start` on a Mac says why launchd refused.** The error now
carries everything `launchctl` printed and its exit status, where it used to
end at `launchctl bootstrap failed:`. What fails before the runtime even
starts (a secrets file it cannot read, a binary gone) now lands in the
install's log, and so does a runtime's panic after its log has rolled over,
which used to go to a file nobody reads.

## 2026-11-01 (0.2.284)

**What breaks after this update:**

**A shared trigger whose runs reach something per instance is refused.**
A trigger every instance shares fires runs for no instance, so until now every
fire of one wired into a per-instance part was refused at run time ("... exists
once per instance, so this run needs to know which instance it is for"). The
compiler now refuses the trigger (`shared-trigger-reaches-per-instance`),
naming what it reaches and why each is per instance: the editor shows the
error, and the trigger cannot be turned on or fired until it is fixed, while
the rest of the program runs. Make the trigger per instance too, or keep what
is per instance out of what it runs. A route or a socket is not refused, since
each call can name its instance. Under a file included at several sites, only
the site that reaches something per instance is refused: the same trigger under
another include of the file still turns on.

**A loop output nothing inside the loop writes is refused**
(`loop-output-unwritten`), and so is any run that reaches the loop. A gathered
one would be a list of nothing but nulls, and a carried one would never change,
so it is almost certainly a port the loop forgot to write. Write the output
inside the loop, or remove the port.

**If a program of yours had its shared runs refused because a file it includes
is also included under a per-instance part, run `weft resync` in it** once you
are on this version, so its triggers run the new build. Until now, including a
file inside a group with a per-instance part made that file per instance
everywhere, so a shared route that included the same file had every run
refused. Each include now decides for itself.

**What now works:**

**The graph shows an included file's nodes per instance where they are.**
Walked into from the entry file, a file included at several sites shows each
node per instance at a site where an instance's value reaches it and shared at
one where none does, even before the install knows about it.

**A loop with no outputs ends.** Until now one over an empty list, and one over
a list with items, was declared stuck (`... never started, waiting on its scope
to open`).

**A run whose trigger has `recorded: false` can be tagged**, and a stop by that
tag reaches it. Tagging writes down the run's start, a small row that goes when
the run's keep period ends.

**A file stored for its run only, then written somewhere that outlives the run,
is warned about** (`run-file-kept-past-run`): `scope: run` keeps the file, but
only its own run can read it, whatever `ttlDays` says. Store it with
`scope: project` if a later run needs it.

**A bad fire payload names every missing and unknown field at once**, and so
does every other check of a value against a record type (a typed route body, a
node's declared output), with the field names now in single quotes.

## 2026-11-01 (0.2.283)

**What breaks after this update:**

**`weft run` starts the run through a task on the install.** The install
answers the start at once and the command follows it, so a CLI from before
this update cannot start a run on an install after it, and the other way
round: update the CLI with the install (`./setup.sh` does both). What the
command prints is the same, plus a line every half minute while the run is
being prepared (reading the seed run's results, checking the files they
name, waiting for the project's lock). The start goes on if the command
stops, and the same request sent again never starts a second run.

**Every CLI request now has a time limit.** Two minutes for an ordinary
request, or a long look's hold and half a minute; a request the install
answers only once its own work is done (an infra start, `weft rm`, a bake,
a connection) still has none. A look that runs out is said and asked again,
so a copy of the install replaced in the middle of a request is noticed
instead of leaving `weft infra upgrade` or a build silent for an hour. If
you wrapped weft in a script that relied on a request waiting longer than
that, it now gets an error saying the install did not answer in time.

**If you script `weft ... --json`, check the exit code** (or the one line's
`"phase": "error"`) before reading fields such as `.triggers`: on any
failure the command prints that error line and exits with a failure code.
The deploy workflow `weft ci add` writes now does this; run `weft ci add`
again to get it.

**What is new:**

**`weft status` shows the fires and calls a trigger drops.** A fire refused
before any run starts (the program cannot run a part the fire reaches, the
trigger takes no work, it has no armed program) was answered as handled and
only logged, so a trigger could drop every fire for days with nothing in
`weft status`. Each trigger now says how many fires and calls it dropped in
the last minute or two and why the last one was dropped, and the editor
marks it `dropping`.

**`weft resync` refuses before taking anything down when a trigger could
not come back here.** A trigger whose connection needs the service to send
events to your weft, on an install the internet cannot reach, used to be
refused only once it was already down, and stayed down. The resync now asks
before it takes anything down, and names each such trigger and the fix.
It also says where it is every half minute, including which triggers it is
turning back on and what their setup waits on.

**A stale bake says what moved.** `weft run --fire` refused after an update
saying the code changed, when only weft had: an update builds every program
again. It now says whether the graph, a node's code or only the program's
worker changed, and still names `weft bake`. A stored bake that no longer
reads no longer fails the read of the others; a fire that needs it names it.

**A run a program starts is started once.** A program's call that starts a
run and is sent again (its answer lost on the way) now answers the run it
started instead of starting a second one.

**A schema change that gives up waiting on a lock says what held it** and
how to find it.

## 2026-11-01 (39a50c84)

**Triggers come back after an update again.** Since 0.2.281, the triggers
`weft maintenance on` took down could stay down: `weft resync` warned "a
resync or the maintenance lift activated outside the task that drives it;
this is a bug in weft" for each of them, and running it again changed
nothing. Both `weft maintenance off` and the `weft resync` that brings back
what a lift left now bring them back. If you updated to 0.2.281 or 0.2.282
and your triggers are still down, run `weft resync` in the project once you
are on this version. A trigger renamed or removed since it was last on is no
longer brought back with the others: the lift says it is no trigger of the
program any more and forgets it, where it used to fail the whole group with
it.

**A resync no longer waits forever on a run that already ended.** A run that
ended in the moment a resync (or a deactivate) started waiting on it was never
heard ending, so the wait never finished and the new version never took over.

## 2026-10-31 (0.2.282)

**What breaks after this update:**

**Credentials a caller sends a route moved from `headers` to `credentials`, as
secrets.** `authorization`, `proxy-authorization`, `cookie`,
`weft-instance-token`, and any header the route's `auth` reads, now come out
of a `Route` or a `Socket` on `credentials`, typed
`Dict[String, Secret[String]]`, and never on `headers`. A program that still
looks one up on `headers` finds it missing. Hand them to a node that takes a
secret: an `HttpRequest`'s `headers` does, and sends them revealed. If you
wire them into a plain `String` port, the build refuses it. Until now those
values were scrubbed out of the run's record as text, which also meant a run
that paused and carried on got the scrubbed text back instead of the
credential. A secret's value is kept sealed beside the run's record and comes
back after a pause.

**`weft run --fire` refuses a credential header on a `Route`**
(`authorization`, `proxy-authorization`, `cookie`, `weft-instance-token`, and
any header the route's `auth` reads a credential from, like `X-Api-Key`),
naming it: only a real call turns those into secrets. Call the route for real
(`weft activate` prints its URL), or leave the header out.

**A secret reaches outside weft only where a type declares it.** `HttpRequest`
sends a secret in its `body` revealed when what you wire into `body` declares
where it is (`-> (object: { token: Secret[String] })` on the `JsonObject` you
build it with); a body without a secret builds and runs as before. A secret
inside a plain `JsonDict` now fails the node that would send it, naming the
input and where the secret is: `HttpRequest` (`body`, `headers`), `Reply`,
`Stream`, an `ExecPython` input, and any node of yours that reveals through
`ctx.reveal_in` or the new `ctx.reveal_input`.

**`MintInstanceToken`'s `token` is a `Secret[String]`.** The run's record and
search hold its marker, never the token. A `Reply` or a `Stream` sends it to
the browser revealed if you wired it straight into `body`. If you put it
inside a `JsonObject`, declare the object's type with the secret in it
(`-> (object: { token: Secret[String] })`); left as a `JsonDict`, the `Reply`
or `Stream` fails naming where the secret is, rather than sending the browser
its marker. A program that wired `token` into a plain `String` port is
refused when you build.

**Also in this release:**

**New: `Secret[T]`**, for a value a run's record must never show. A node makes
one with `ctx.secret` and reads one with `ctx.reveal`, and an `ExecPython`
output declared `Secret[String]` makes one of what its script returns. For
what fits a secret, go and read the types page.

**A value the HTTP API answers may be a secret's marker**
(`{"__weft_secret__": {"secretId": "..."}}`): `POST /runs/{id}/values`,
`GET /runs/{id}/replay` (with or without `?with_values=true`) and the live
stream show the marker, never the value.

If a project's runs stop being recorded after the update, its worker was
built by the previous weft: run `weft resync` on it (the broker's log names
the project).

## 2026-10-31 (dbefc004)

**What you have to change after this update, if you use a PostgresDatabase:**

- **Clients outside the program sign in as `app`, no longer as `weft`.** The
  password, host and port stay the same; `weft infra env <node> --into .env
  --set DATABASE_USER=User` writes the user again.
- **A frontend's pool must expect a connection idle for a minute to close.**
  The database now closes it. Set the pool's idle timeout under a minute, or
  have it test a connection before using it.
- **An extension that needs the superuser goes in the node's new `extensions`
  setting** (`["pg_trgm", "postgres_fdw"]`). The superuser makes each one on
  every start, and the program, signed in as `app`, uses it.

**A PostgresDatabase no longer runs out of connections when the program
scales.** Postgres serves a fixed number of connections, while its clients
keep changing: workers scale, a change of worker settings runs old and new
workers side by side, and a frontend connects too. Each worker used to keep up
to 20 connections open whether it used them or not, so once enough workers ran
at once, Postgres answered `too many clients` to them and to everything else
using that database. A PostgresDatabase now runs a pooler in front of Postgres,
in the same unit. The pooler never opens more connections than Postgres takes,
and a client that finds them all busy waits for one, so a run waits instead of
failing. Watching queries (PostgresWatchQuery) get a quarter of the
connections the pooler opens (what is left after 3 kept for the superuser and
2 spare), at least one, so a crowd of them never leaves the other queries
without a connection, or the other way round. If you want to see who holds the
connections, the node's card now shows them: Postgres's own by user and state,
each of the pooler's two shares with its clients served and waiting, and the
clients by address.

Your existing PostgresDatabase nodes get the pooler on their next `weft infra
upgrade`. When the database starts again it gets a new role, `app`, which
becomes the owner of everything the superuser owned in it (except objects an
extension made). After that:

- **Through the pooler a client reaches this one database only**, so a client
  that also used `postgres` or another database made beside it can no longer
  reach those. The superuser `weft` can only sign in from inside the unit. An
  extension listed in `extensions` that this Postgres does not have fails the
  start, and `weft infra status` names it.
- **A database whose name the pooler cannot read as written gets a second
  name for clients.** Your database keeps its name and its data. When the
  name is letters, digits, `_` and `-` only, at most 57 characters, and none
  of `pgbouncer`, `all`, `sameuser`, `samerole`, `samegroup` or
  `replication`, clients use it as before; otherwise they sign in by a name the
  pooler makes from it (`db_my_app_1a2b3c4d`), which the connection carries
  and the card shows under Database. A client of yours outside the program
  takes it from there.
- **The database closes a connection that sat idle for a minute.** That gives
  back a connection held by a worker that lost its CPU between requests, or by
  an old worker a rollout left behind. If a client of yours keeps a connection idle on purpose (one that `LISTEN`s), have it lift that
  limit for its own session when it connects, the way PostgresWatchQuery does:
  `SELECT set_config('idle_session_timeout', '0', false) FROM pg_settings
  WHERE name = 'idle_session_timeout'`.
- **The least `memory` is 565Mi** (it was 886Mi). At 1Gi Postgres serves 23
  connections, at 2Gi 59, at 4Gi 131.
- **A new database needs Postgres 14 or later.** One you already have on an
  older Postgres keeps running, but it cannot close idle connections, so its
  card and `weft infra status` warn of it and list the commands that dump it
  and restore it into a new node on 17.

**Every Postgres node closes a pooled connection that sat idle for 5
seconds**, and never hands out one idle for longer, whichever database it talks
to.

**A stopping worker gives back what its runs shared** (`ctx.shared`) as soon
as its last run has ended, instead of when the process goes, so a pool's
connections return to the database while the worker writes its last records.

**On Cloud Run, a change of worker settings retires the old workers.** Once
the new settings serve, weft moves the calls the old ones took to them and
removes that program's revisions under any other settings, so their copies stop
instead of running beside the new ones. Which settings are current is decided
from what the project has stored, so a dispatcher copy that briefly still held
the old settings and brought them back up never wins: that revision takes no
calls and scales to zero. It goes at the next settings change or activation,
unless it is the service's latest, which Cloud Run does not let anyone delete;
then it goes once a later settings change or build replaces it.

**When an infra node's setup fails, you are told why.** `weft infra start`,
`weft activate` and the other commands that wait on a setup used to answer
`infra setup failed` and nothing else; they now give the error the setup run
failed with (a trigger's setup the same), as `weft runs` shows it.

**A unit that knows why it is not ready says so in `weft infra status`.** When
a container's health check answers an error with a reason in its body (JSON
`{"error": "..."}`, or plain text), the status shows that reason after the
status code.

**A node's fake tests hold a published connection to its service's values.**
A value the service does not declare, or a required one missing, fails the
run the way the access store refuses it on an install; before, the fake rig
stored anything and only a real run found out.

## 2026-10-31 (ed587b61)

**On a cloud install, how many holders run follows how busy they are**, not
only how many triggers they hold. Each holder averages its CPU over a minute
and tells weft the number when it has moved 10 points, and weft runs as many
holders as those numbers added up need at 50% each, never fewer than one per
200 triggers. A holder that reaches 70% hands part of its triggers over, and a
holder weft starts for the load gets triggers handed to it by a busy one. A
load that holds steady writes nothing, so your database still sleeps. The two
shares are new settings of the install, `holders.highCpuPercent` (70) and
`holders.targetCpuPercent` (50); on Google Cloud you set them with
`holder_high_cpu_percent` and `holder_target_cpu_percent` in
`deploy/terraform/gcp/variables.tf`. The target must stay at least 20 under
the high mark, and `terraform apply` refuses a pair that is not.

## 2026-10-31 (0.2.281)

**An activation finishes even when the request that asked for it does not.**
`weft activate` now hands the activation to the install, which carries it out
on its own and goes on from where it was if the dispatcher copy doing it
stops; the command follows it to its end, and looks again through a dropped
connection. Before, a dispatcher copy that went away mid-activation left the
triggers turning on, holding everything that arrived, until something noticed.
`weft status` now says how long a trigger has been turning on and what it waits
on. An activation an older weft had left half done when you update is ended
the way a stuck one always was. Update your weft CLI with the install
(`./setup.sh` does both on a machine; for a cloud install, `./setup.sh --cli`
from the commit it runs): an older CLI's `weft activate` activates nothing and
answers that it has to be updated.

**On a cloud install, an update's old copies step aside.** A copy of the old
weft that still had an event stream or a worker's line open used to keep
taking work beside the new one, sometimes for most of an hour. It now
finishes what it was answering and stops as soon as Cloud Run sends the
requests to the new revision, and the editor and the workers reconnect to the
new one by themselves: you may see the editor's live view reconnect during an
update. Which revision is current is Cloud Run's answer; if it
refuses to give it (the roles' service account cannot read its own service),
nothing steps aside and the install's alert says so.

**A cloud install of any age updates.** The install workflow could not update
an install last updated before 2026-10-27: Terraform refused its first step
with "Moved resource instances excluded by targeting". It now goes through
whatever weft renamed in its Terraform since. Run the workflow as usual.

**A cloud install whose database an older weft built can start fresh.** Before
it deploys anything, the install workflow now checks the install's database.
If an older weft built it, from before the database's history last started
over (when executions were renamed runs), the workflow stops there, leaving
the install as it was, and names its new `reset_database` input. Run it again
with that input on to wipe the database and build the new weft's in its place:
this deletes every project's run history, versions and stored connections, so
deploy each project again with `weft activate --on prod` and make its
connections again with `weft connect --on prod`. A role booting on such a
database now names this way out on the cloud, where it used to name only
`./setup.sh`.

## 2026-10-31 (0.2.280)

**A project with nodes of its own compiles from a cold cache once** after this
update: weft no longer builds with `--cfg tokio_unstable`, which changes how
everything compiles. After that first build it builds incrementally again. The
stock worker, which every project that uses only weft's own nodes runs, is
rebuilt once with the new version, as on every update, and those projects
compile nothing. A worker built by the previous weft is refused when it claims
a run or reads a run's record, and the broker's log names `weft resync` for its
project.

**Reading a long run back takes the same memory however long the run is.**
Opening a run in the editor, `weft events`, `weft logs` and following a run read
its record a page at a time, and forget a node once it has finished and a
loop's iteration once nothing in it is still running. The one thing that still
grows is what a loop gathers, which it hands on whole when it ends. A run
started with `--seed` reads the runs it reuses the same way, keeping only the
nodes it takes from each. A worker driving a run forgets the same way, so it
holds as much on a loop's sixty-thousandth iteration as on its first (what the
loop gathers aside). It reads a run's record a page at a time too, and when it
answers a wait it reads only what landed since it last looked.

**A fast run no longer cuts off the people following it.** `weft run`, `weft
wait` and the editor used to stop with "live updates interrupted" or "Lost the
live connection" when a run sent a burst of events. A run's follower now gets
the run's history and then its live events on one stream, each event once; if
it falls behind, weft catches it up from the record, and if the connection
drops, it carries on from the last event it got.

**A value travels once.** The editor's live events and a run's replay used to
carry a copy of every value each time it was shown (a firing's input, the
output it handed out). They now say where the run's record keeps it, and the
editor reads a node's values when you open its inspector or a debug preview
shows them. `weft events`, `weft run` and a program reading a run see the
values as before.

**weft no longer needs `--cfg tokio_unstable`.** If you build weft yourself, a
`RUSTFLAGS` of your own works again, and a node can set `RUSTFLAGS` in its
`deps.toml` `[build.env]` again. On a local install and in `weft test-node`,
every `[build.env]` variable now reaches the compile: a local build used to drop
the ones cargo reads for itself (`RUSTFLAGS`), and `weft test-node` dropped
`[build.env]` entirely. If your custom worker Dockerfile template
(`[build.worker] dockerfile_template`) has the line
`ENV RUSTFLAGS="{{worker_rustflags}}"`, delete it: weft refuses a template that
still has it, and the error names the line. A project whose nodes set `[build.env]` now compiles in a compile cache
kept for those nodes and their values, so building it no longer makes the next
build of every other project start from scratch. On a local install,
`weft clean --images --all` removes those caches.

**A node that does heavy work in one go no longer puts its run at risk**: the
worker renews its lease from a thread of its own. Such work still slows the
worker's other calls and runs, so it belongs in `tokio::task::spawn_blocking`;
for how, go and read "Five things that would have bitten you" in Your first
node.

**Reading what an instance spent no longer reads every run's record.**
`ctx.costs()` and the `InstanceCosts` node read a table with one row per cost,
written together with the run's record, and answer the same records in the
same order. A run's costs are still deleted with the run (its keep time running
out, `weft clean`, `weft rm`), so a total only counts the runs weft still
keeps: a cap over all time needs runs kept `forever`. The update reads every
stored run's record once to fill the table, so it takes longer on an install
with a lot of history.

**A NUL character in a node's data no longer fails a write.** A trigger whose
setup produced a NUL character could never be baked, and an infra spec, its
health rules or a connection's spec holding one failed to save. These are now
kept exactly, NUL included.

**If you read weft's HTTP API yourself:** `GET /runs/{id}/replay` and `GET
/events/run/{id}` now name each value by where the record keeps it (`{"from":
"row", ...}`); add `?with_values=true` to get the values written in, as before.
`POST /runs/{id}/values` reads back the values some events name.
`/events/run/{id}` takes `after=<seq>:<index>:<k>` (the end of an event's
`eventId`) to start past an event you hold, and sends an SSE event named
`caught_up` once the history is sent. `GET /runs/{id}/events` writes `total`
after `events`. Corruption notices (`journal_corruption`) now arrive in order
with the rows, carrying a `journal:` event id, instead of at the end with an id
of their own.

## 2026-10-31 (ae995e3a)

**Decision models, as nodes.** A new `decision` package asks OpenRouter's
decision models a typed question and gets probabilities back, with no reply
to parse: Decide: Yes or No, Decide: Pick One, Decide: Score and Decide: Find
in Image, fed by an OpenRouter Decision Model node wired from the OpenRouter
Access you already have. They are often cheaper than an LLM for routing,
guardrails and checks around LLM or human steps. What the model judges is the
inputs you add to the node (`DecisionYesNo(ticket: String, photo: Image)`):
each is a value made of JSON, a file, or a list of files, and a file inside a
record is refused when you build, so give each file its own input. Calls on
weft's own OpenRouter key are measured like any other.

**If you write nodes:** a `validate` rule can now ask about the inputs a
program added: `custom_inputs_declared` (it added any) and `custom_inputs_fit`
(each one fits one of the types `oneOf` lists), with `{customInputs}` and
`{names}` in the message. And `weft test-node` now refuses to run when a node
of the package it tests failed to load, naming it, instead of reporting the
rest of the package green.

## 2026-10-30 (671e50f4)

**Long runs open quickly, and weft keeps answering while they do.** Opening a
long run in the editor, `weft events`, `weft logs` and `weft node-state` took
longer the longer the run was: a run of 135,000 events took close to a minute,
and the whole of weft stopped answering meanwhile. The same run now opens in
about three seconds, and everything else keeps answering. A long loop no
longer slows down the further it gets either.

**weft gives memory back.** It used to keep the memory of its largest replay
until it was restarted; it now returns it within seconds.

**A durable run carries on when its worker loses weft's broker.** If a worker
cannot write a durable run's record for over a minute, the run now moves to
another worker and carries on from what was recorded, the way it does when a
worker dies, instead of failing. A fast run still fails.

**Every project's worker compiles from scratch once** after this update.

**If you build weft yourself, or customize how workers build:**

- weft now builds with `--cfg tokio_unstable`, which the checkout's
  `.cargo/config.toml` sets, so build from the checkout (`./setup.sh` does). A
  `RUSTFLAGS` of your own replaces that setting: add `--cfg tokio_unstable` to
  it.
- A custom worker Dockerfile template (`[build.worker] dockerfile_template`)
  has to keep the line `ENV RUSTFLAGS="{{worker_rustflags}}"` before its
  `cargo build`.
- A node can no longer set `RUSTFLAGS` in its `deps.toml` `[build.env]`: a
  flag its code needs goes in its build script (`cargo:rustc-cfg=...`).

## 2026-10-30 (0.2.279)

**Run `weft resync` in every project with a trigger on after this update.**
A trigger now reads as behind when anything in front of it changes (a node
whose value feeds one of its inputs or its gate), since that runs at its setup
and a resync is what runs it again. Before, only an edit to what its fires
run did. Every trigger that is on reads as behind once after the update,
because its fingerprint is now worked out over both.

**A new type, `Json`, holds any JSON value**: text, a number, a boolean, null,
or a list or object of those at any depth. Every type made of JSON fits into
it (`List[List[Number]]` does); a file, a stream or a connection never does,
and a `Json` value goes into anything narrower only through a `Cast`. A
`Route`'s `body` and a `Socket`'s `inbound` items can now be declared `Json`
(or `List[...]`) to take a body or a message that is a list or a bare value;
the default stays `JsonDict`. A request with no body (a `GET`, or a fire with
no `body`) now closes `body` on a `text` or `bytes` route too, where it used to
arrive as an empty text or an empty file, and a json body that is `null` is now
a value: it comes out on a `body` declared `Json` (or `... | Null`), and
closes `body` otherwise. A json route now refuses a body that does not fit
with the type's own message (`body does not fit JsonDict: ...`), and a fired
run's string body on a json route is a JSON string, held to the type like any
other. `LlmInferenceJson`'s `response` can be declared any JSON-made type, and
`HttpRequest`'s `body` too: declared `Json`, a JSON list comes out as the
list, and declared a type that takes no text (a record, `List[...]`), the
response is parsed and a wrong shape fails naming the field. `HttpRequest`
now refuses a response carrying a stored-file object.

**A `Cast` into `String` turns a list or an object into its JSON text.** The
build allowed it before, but the run then failed.

**An install remembers its named tunnel.** A `weft daemon start` or `restart`
from a shell without `WEFT_PUBLIC_TUNNEL_TOKEN` and
`WEFT_PUBLIC_TUNNEL_HOSTNAME` used to replace your stable address with a quick
tunnel; it now opens the named tunnel the install last ran. If a start says
the install's record has no hostname (one an older weft wrote), run
`./setup.sh --public-url` once from the checkout whose `.env.local` names the
tunnel. To go back to a quick tunnel, run `./setup.sh --no-public-url`, then
`./setup.sh --public-url`. Each named tunnel's container is made again once,
on the first start after the update.

## 2026-10-30 (7a1dcb43)

**A NUL character in a run no longer breaks search, or the runs beside it.**
Text a node picks up from a scraped page or a PDF can hold the invisible NUL
character, which Postgres refuses. One run carrying it made every later
`weft runs --search` and `--through` fail with `invalid byte sequence for
encoding "UTF8": 0x00`, and if it ended on an error holding one, the other
runs ending in the same batch were stopped with it. Now an error, a reason or
a search entry is written without the character, and a value that has to come
back exactly (a payload, an answer, a run's starting values, a trigger's
state) keeps it. An install that is already stuck searches again after
`./setup.sh`.

**The Postgres nodes read and write pgvector columns.** A `vector` or
`halfvec` column reads back as a list of numbers, and a list of numbers
writes into one. PostgresInsertRow and PostgresUpdateRows check that they can
read every column of the table back before they write, so a column they
cannot read (a `sparsevec`, for example) refuses the write instead of storing
the row and then failing. A `real` column now reads as `0.1` instead of
`0.10000000149011612`.

## 2026-10-29 (0.2.278)

**If a program hands tools to an LLM node, it may not compile after this
update.** The `tools` input of `LlmInference`, `LlmInferenceJson` and
`LlmStream` now takes a `List[LlmTool]`, and the `LlmTool` node hands out
that type. Three shapes need a change:

- A group that takes the tools as `tools: List[JsonDict]` gets a type
  mismatch: declare it `tools: List[LlmTool]`.
- One `LlmTool` wired straight into `tools` now goes through a `List`
  (`tools = List`, `tools.dog = dog.tool`, then `ask.tools = tools.list`).
- `ComputerTools` is gone: each computer action node now describes its own
  tools, and the premade computer agent gathers them itself. Drop the
  `tools = ComputerTools` and `agent.tools = tools.tools` lines; the agent
  offers Anthropic's names, and `calls.tools.openai` in a copy of
  `agent.weft` offers OpenAI's.

Then run `weft resync` in the project.

**A `?` on a group's input no longer compiles.** A group input passes what
reaches it straight to the nodes inside, so it was never optional itself, and
the `?` did nothing. The build now refuses it with
`optional-pass-through-port`: remove the `?` from the group's header (an
included file's too, and a loop's on any port the loop neither iterates nor
carries), and if a node inside should run without the value, put the `?` on
that node's input.

**A group can now describe itself on a metadata port.** Write `*tool:
LlmTool` in a group's or a loop's outputs and its value in the body
(`self.tool = { "name": "search", ... }`), or gather it from other metadata
ports (`self.tools = [...search.tools, fetch.tool]`). A wire from that port is
written into the input it points at before anything runs, so it may point
back up the graph without making a cycle. The new `Dispatch` node sends a
value to the branch that claims it: wire each tool group's `*tool` into a
`List` for the model's `tools` and into a `Dispatch` inside the loop over
the model's calls, and each call reaches the group that performs it. For
the whole picture, go and read [metadata
ports](https://weavemindai.github.io/weft/language/groups.html#metadata-ports).

## 2026-10-28 (341192de)

**The folders weft compiles in stop growing with every update.** Each
program weft compiles for a project now notes which compiled pieces and
source crates it used, and after every build weft keeps in its compile
folders (`~/.local/share/weft/worker-target/` and
`~/.local/share/weft/worker-crates/`) only what a program still on the
machine was built from. Before, every update left a full copy of weft's
libraries behind in each of them. The first project build after you update
clears out what older versions left, which can free tens of gigabytes. If
you build weft from source, `./setup.sh` now also removes from the
checkout's `target/` every compiled piece a newer build of it replaced, and
`WEFT_TARGET_CAP_GB` is gone.

## 2026-10-28 (0.2.277)

**If a project has its own nodes, or its own copy of the standard nodes, it
may not compile after this update.** weft moved to newer versions of the
libraries a node's code can use, and a node that asks for an older one no
longer fits. The project then stays down after `weft maintenance off`,
with the compile error. To bring it back:

- In the project, run `weft catalog update`, which refreshes the copy of
  the standard nodes under `nodes/base_catalog/` (any edit you made there
  is overwritten).
- In each of your own packages, change `reqwest = "0.12"` to `"0.13"`,
  `reqwest-middleware = "0.4"` to `"0.5"` and `minillmlib = "0.6.0"` to
  `"0.6.1"` in its `package.toml`, where it asks for them.
- A node that sends text over a socket writes
  `SocketMessage::text(value)` where it wrote
  `SocketMessage::Text(value)`.
- Then run `weft resync` in the project.

**If your cloud install keeps its database on Cloud SQL, the next run of
the install workflow restarts that database once.** Until now the workflow
set its `max_connections` to 250 whatever the tier. Now it leaves Cloud
SQL's own number for the tier (50 on `db-g1-small`) unless you set the
fork's `WEFT_CLOUD_SQL_MAX_CONNECTIONS`, and every copy of weft's
dispatcher and broker reads that number when it starts and takes an equal
share of it. If you want more copies running at once, there are two new
repository variables, `WEFT_DISPATCHER_MAX_COPIES` (2 when unset) and
`WEFT_BROKER_MAX_COPIES` (4 when unset); for how the share is worked out,
go and read [how many connections the install
takes](https://weavemindai.github.io/weft/running/cloud.html#how-many-connections-the-install-takes).

**If your cloud install runs infra nodes, stop and start each one after
the update** (`weft infra stop --infra <node>`, then `weft infra start
--infra <node>`). Their machines still run the agent of the weft that
started them, and the new weft cannot read its answers: until you do,
that node shows as failing with the same advice, and the rest of the
project carries on.

When weft's own database is busy, weft now waits instead of failing:
requests, runs and resyncs hold back and go on once a connection is free.
`weft status` says so with a `database: busy` line naming what to raise,
and the log says it once a minute. When the database cannot be reached
at all, the log says that rather than that it is busy.

If weft's own database disappears without closing its connections (its
machine stops, or the network to it breaks), weft now notices within about
a minute. Requests and runs waiting on it fail as "the database could not
be reached" and go on once it answers again. Until now a request could
hang for about fifteen minutes, and the connection that hears the
database's changes never noticed at all.

A Postgres infra node now sets Postgres up for its `memory` setting and
keeps the container to it, so a database short of memory has a process
killed instead of taking the machine down. When that happens, `weft
status` and the editor say so and to give it more memory. It now takes at
least 886Mi; a node set lower is refused when it starts. A query script
that should give up rather than wait on a lock can start with `SET
lock_timeout = '5s';`.

If you build weft from source, it now needs Node 22.12 or newer.

## 2026-10-27 (0.2.276)

**If you have nodes of your own, changed one of the standard library's,
build with `--referenced` or run live node tests, install Rust before you run
`./setup.sh`.** On your machine weft now compiles a project's worker, and a
live test's server, with your own Rust, and the install finds it on the
`PATH` you run `./setup.sh` with. Get it from [rustup.rs](https://rustup.rs/).
Those builds compile side by side in up to four compile caches of about 2GB
each under `~/.local/share/weft/worker-target/`, plus one more they all
start from, shared by every install on the machine. If you want more or fewer, set `WEFT_COMPILE_LANES` in the
shell you run `./setup.sh` and `weft` from.

**The install on your machine now asks for a key.** Until now any web page
open in your browser, and anyone else on your machine, could drive your
local install's API without a credential. Now it asks every caller for an
operator key, as a cloud install always has, and a web page can neither send
it one nor read its answers. `./setup.sh` gives the install a key of its
own. The CLI reads that key by itself and the editor extension asks the CLI
for it, so you never log in, and `weft login` refuses an install on this machine. If you set
the editor's `weft.dispatcherUrl` to another install on this machine, the
editor sends that install's key. If a script of yours calls the local API by hand, it now has to send
`Authorization: Bearer <key>`: for where the key lives, go and read [the key
the install's API asks
for](https://weavemindai.github.io/weft/running/architecture.html#the-key-the-installs-api-asks-for).
Routes, fire URLs, the browser extension and your frontends use their own
tokens and are not affected.

**After `weft maintenance off`, run `weft catalog update` and then `weft
resync` in each project's folder.** The `[system.build]` and
`[system.runtime]` tables of a node's `deps.toml` are gone, and a
`deps.toml` that still has one fails the whole build, naming the node type.
Each project's copy of the standard library (`nodes/base_catalog/`) still
has one, in `ExecPython`, so `weft maintenance off` cannot build those
projects and leaves them down. `weft catalog update` replaces the copy with
this weft's (any edit you made in there is lost), and `weft resync` builds
the project and brings back what maintenance took down. Add `--on <target>`
to the resync for a project on a cloud install.

**A node of your own that declares system packages has to move to
`[[needs]]` too.** What used to read

```toml
[system.runtime.apt]
default = ["python3"]
```

now reads

```toml
[[needs]]
name = "python3"
check = ["python3", "--version"]
[needs.install.apt]
default = ["python3"]
[needs.install.brew]
default = ["python"]
```

`check` is a command that exits 0 when the machine has it. If the package
needs something to compile (the old `[system.build]`), add `stage =
"build"`. If you had a `yum` entry, name it `dnf`. For the whole shape, go and read [what a node
needs from the
machine](https://weavemindai.github.io/weft/nodes/packaging.html#what-a-node-needs-from-the-machine).

**Every project's worker is built once more after the update**, because a
worker is now named by its node packages' names and contents rather than by
where they sit. The `weft resync` that brings a project back does that
build. A project with no nodes of its own (built without `--referenced`)
compiles nothing. On your machine it runs the standard worker that
`./setup.sh` downloads with the release. On a branch, or a commit with no
release, `./setup.sh` builds the CLI from source, and the install then
compiles the standard worker once when it starts, with the Rust that build
already needs. On a cloud install all such projects share one image, built
once, unless the project sets `[build.worker]`. That setting
(`base_image`, `dockerfile_template`) now shapes a cloud install's images
only: a build on your machine ignores it.

**Your programs run on your machine, not in a container.** On a local
install a project's worker is now a plain process in the project's folder,
so its nodes can open your files and start the programs you have installed.
They run as you, so a project can read and change whatever you can. A
cloud install keeps running workers as containers. On your machine,
infrastructure nodes, the database and the file store still run in
Docker. The update removes the worker containers and images the old weft
left in Docker, and from then on `./setup.sh` also removes the worker
programs nothing uses any more, an older weft's standard worker among them.
A worker's log (under `workers/logs/` in the install's folder) is deleted
when the worker stops; if one dies while it runs, its last lines go to `weft
daemon logs`.

**New: `weft deps-install`.** When a node your program uses needs a program
your machine does not have, `weft run`, `weft activate` and `weft resync`
now refuse before anything starts and name the command to run, like `weft
deps-install ExecPython`. It shows the install command for your system and
runs it once you say yes. For its flags, go and read [the
CLI](https://weavemindai.github.io/weft/running/cli.html#what-nodes-need-from-your-machine).

**New: `FolderWatch`.** A trigger that starts a run each time a file is
created, changed or removed in a folder on your machine, with the file's
path. It works on a local install only. What happens in the folder while
weft is stopped or in maintenance fires once the trigger is back, and what
happens while you have the trigger down behind a door that refuses never
does. For how it behaves, go and read [watching a
folder](https://weavemindai.github.io/weft/language/triggers-and-routes.html#watching-a-folder).

**A poll trigger brought back from behind a door that refuses, or after its
`--door-for` window ended, now starts from wherever its feed is.** Before,
it delivered everything the feed had queued since its cursor. If weft itself
was stopped or in maintenance, the trigger still delivers what its feed
queued meanwhile once it is back.

**On a cloud install, the operator key the install workflow gave you now
lives in a secret named `<name>-install-key`.** The install workflow renames
it by itself and the key stays the same, so nothing changes for you unless a
script of yours reads the old `<name>-bootstrap-operator-key` secret by name.
The key is the install's own, read from that secret, so `weft token revoke`
cannot retire it. `weft token ls` still lists a key named `bootstrap`: that
is the row an older weft wrote for the same key. Revoke it if you want the
list to hold only keys you minted; the install's key keeps working through
its secret either way.

## 2026-10-26 (caf76429)

**`weft maintenance off` is faster and shows what it is doing.** It used to
bring projects back one after another, printing one line and then nothing
until the end, even when a project's images took many minutes to build. Now
every project comes back at the same time, and so do the infra copies and
triggers of different instances in one project. While it runs you see a line
per project with its step and a clock, plus where each image's build log is.
Each project's result prints as soon as that project is done. On a local install, the build log now
fills while the build runs, so `tail -f` on it works and the spinner shows the
latest line. `weft maintenance on` also shows a spinner while it takes things
down. Nothing to do on your side.

## 2026-10-26 (a8eef1b0)

**`weft target export` checks a large program's connections again.** On a
program with many included files, the check that every connection is picked
on the target failed with `length limit exceeded`, printed as if there were
connections to fix. The check now runs on your machine against what the
install keeps, so no size of program stops it, and a check that cannot run
says so plainly instead of listing gaps.

## 2026-10-25 (c2d4bc11)

**A domain you give a cloud install becomes its address.** Once Google has
issued the domain's certificate, every link the install hands out uses the
domain instead of the `run.app` address: sign-in callbacks, webhook
addresses, file links, `weft target export`. The `run.app` address keeps
answering, so nothing already handed out breaks. If you already have an
install domain, run `weft domain list --on <target>` once after the update:
it checks the certificate, and the domain becomes the address there and
then. Then add `https://<your domain>/access/oauth/callback` to the allowed
redirect URLs of each provider app you sign in through, and run `weft target
export` again for any site that talks to the install. `weft domain list`
shows where each certificate stands and prints those steps.

**New: `weft migrate connections` and `weft migrate files`.** They copy saved
connections and stored files from one install to another (`--to <target>`),
so moving an app from your machine to the cloud no longer means making every
connection again. Name what to copy with `--all`, `--id`, `--since`/`--until`,
`--service`/`--project` or `--prefix`; `--dry-run` shows it first.

**New: a cloud install can have a Postgres of its own on Cloud SQL.** Set
the fork's repository variable `WEFT_DATABASE` to `cloud_sql` and the install
workflow makes one in the install's region and network, for a busy program
that would run past a hosted free plan. It bills every hour it runs. An
install already on another Postgres moves to it with its data: run `weft
maintenance on`, set the variable, run the workflow, then `weft maintenance
off`. Without the variable, nothing changes.

## 2026-10-25 (ccabce57)

**On a cloud install, rebuild your CLI before `weft maintenance off`.** What
`off` answers changed shape, and a CLI from before this release cannot read
it: run `./setup.sh --cli` from the new commit first, then `weft maintenance
off --on <target>`. The cloud upgrade steps now say so in that order. On your
machine, `./setup.sh` already does this.

**Something that cannot come back no longer keeps the install in
maintenance.** `weft maintenance off` now ends the maintenance once it has
tried every project, even when a project's build, infra or triggers fail, and
it exits successfully. Everything else comes back, and `off` names what did
not and why. If the message says the project's copy of the standard nodes is
older than this weft, run `weft catalog update` in its folder (it replaces
`nodes/base_catalog/`, so any edits you made in there are lost); otherwise
fix what it says. Then `weft resync` there brings back what the update took
down and says what it brought back. If you want some of those triggers left
off, run `weft deactivate` on them before the resync. In `weft maintenance
off --json`, the `lifted` field is gone, because a report now always means
the maintenance is over; a project whose `failed` list is not empty still has
down what the maintenance could not bring back in it (everything it took down
there, when the entry is its build). `weft resync --json` says what it brought back in
`broughtBack`.

**Saving a file and running a command at once no longer fails with a 409.**
On a local install the runtime uploads a saved file while the command you run
next uploads the same bytes, and the second one could be refused with
`already exists (completing)`. It now waits for the other upload to land and
carries on. A folder deleted or moved just as a sync ends is also no longer
made again as an empty one.

**Running pytest in a node's folder no longer rebuilds its images.**
`.pytest_cache/` is now left out of versions and of what decides whether an
image builds again.

**A build checks every file it takes from the install's cache.** A copy that
does not match the version is fetched again. Before, a copy damaged on disk
could give the same version a different image, and that build failed.

**Images are named after the version's file fingerprints.** A build from a
version names its worker and infra images from the fingerprints the version
already stores, so one version always gives the same images. Because the
names changed form, every image builds once more after this update, and a
node package's recorded live test passes count as out of date once.

## 2026-10-24 (0.2.274)

**Update the CLI and the install together.** The requests and answers between
them changed shape, so a CLI and an install from either side of this update do
not understand each other. `./setup.sh` updates both on your machine; for a
cloud install, run its install workflow as well. `./setup.sh` migrates the
database: each project's head moves to the copy that programs write into, and
the first command you run in your folder starts it from that head.

**Your folder is now a copy the install keeps in step with its own.** Every
command that builds, and `weft tree`, `checkpoint`, `branch` and `freeze`,
syncs the folder first and says what it moved. On your machine, the runtime
also watches every folder you have run one of those in: a save reaches the
install about a second later, and when a program writes into your project,
the files land in your folder. On a cloud install the sync before a command
is the only one. If a file changed both in your folder and in the install,
your file is kept and the install's is written beside it as
`<stem>.weft-conflict-<8 characters>.<ext>`, which is never compiled and never
in a version. Builds and runs go on with your file. If you want the install's
version, run `weft resolve <file> --keep incoming`; if you want yours, `weft
resolve <file> --keep folder` deletes the conflict copy. On your machine, a
project on a Windows drive under WSL (`/mnt/c/...`) is refused, since WSL tells Linux
nothing about changes there; move it under `~/`. For the whole story, go and
read [your folder is a copy](docs/src/running/versions.md#your-folder-is-a-copy).

**A version is recorded when you do something with the code** (a run, a
build, an activate, a bake, a resync, an infra start or upgrade, a
checkpoint), never on a save, and recording the same files again gives the
version they already are. `weft build` now adds to the version tree too.
`layouts/` is now part of every version, so going back to one puts the
graph's boxes where they were.

**`weft branch` no longer refuses when your folder holds changes no version
records, and `--discard` is gone.** It records what your folder holds as a
version first, moves the folder, writes the files, and prints the
`weft branch <id>` that comes back. In the editor's **Runs** view (by
version), **Load this version** on a version or a run does the same. Each
folder now has its own head, and `weft tree` lists every working copy with
where its head is and the conflict copies it holds. `weft tree --json` no longer
has `head` or `diskVersion`: `activatedVersions` is now at the top level,
`workingCopies` lists every working copy (each with `headVersion`, `headRun`
and `workingVersion`), and `workingCopy` is the id of this folder's. That
copy's `workingVersion` is always set: it equals `headVersion` when nothing
changed since, and otherwise is the id the files would have as a version,
which may not be recorded yet (in that case `diskVersion` used to be `null`).

**A command that builds no longer compiles anything itself.** The install
compiles the version it recorded, so a compile error a build prints comes
from it. `weft run --check` still compiles on your machine. `@asset` is
resolved by the install too: a file the version holds is used as it is, and a
file outside it (an absolute path, `~/...`) is read off your machine by a
local install and refused by a cloud one, which tells you to move it under
`assets/`.

**A program can now do to any project of its owner what you do with the
CLI**: write its files (`ctx.project(id).code()`), checkpoint, switch, build
and run it, turn its triggers on, bake, resync, start, stop and upgrade its
infra, read and stop its runs, and change its instances, tokens, frontends
and workers, with the same refusals the CLI gets. It cannot start a run of its own project, resync
it or remove it, and each refusal says why (a run's refusal comes before anything is
recorded as a version or built). If it copies
files the owner already holds, such as another project's standard library,
`edit().blob(path, hash)` names each by the hash `state()` gave, so the copy
is one write with nothing downloaded. For every call, go and read [the
ctx](docs/src/nodes/ctx.md#your-project-and-the-owners-other-projects).

**If `weft prune` refuses because of a working copy's head**, the refusal now
names both ways out. `weft branch <version> --copy <copy>` moves another
working copy to a version outside that history, and `weft forget-copy <copy>`
records its files as a version and removes it, where `<copy>` is a folder's
absolute path or `program`. This update turns each project's head into a
program copy, so a prune of the history holding that head names `program`,
and your folder too once you have run a command in it, since a folder starts
on the head of the copy that changed last. Running `weft branch <version>` in the folder and `weft
forget-copy program` clears both. A program can do the same with
`ctx.project(project).forget_working_copy(copy)`, `copy` being a working
copy's id. A frozen example's refusal now names `frozenFrom`, the key as the
example file spells it. For the details,
go and read [cleaning up](docs/src/running/versions.md#cleaning-up).

**If a node of yours calls `ctx.node_state(run, node)`**, it is now
`ctx.run_by_id(run).node_state(node)`. The standard library's
`GetNodeState` changed the same way, so if your project keeps its own copy of
the catalog (`nodes/base_catalog`), run `weft catalog update`.

**Run `weft tangle update` in each project**, so Tangle knows how `weft
branch` works now and what a node can do to other projects.

## 2026-10-24 (0.2.273)

**Updating weft now happens in maintenance.** Run `weft maintenance on`, which
takes down every trigger that is on and stops your infra, then update
(`./setup.sh`, or the cloud's install workflow), then `weft maintenance off`,
which builds those projects again on the new weft, starts that infra again on
the new build and then brings back exactly those triggers. While the install
is in maintenance, what arrives for the triggers it took down is refused (an
event is dropped, a live call is answered `503`), and what they held before
is kept and runs after `weft maintenance off`. Add
`--on <target>` for a cloud install. `./setup.sh` and the workflow now refuse
to replace a weft that has something on, naming these three steps.

**This one update is different**, because the weft you update from has no
`weft maintenance` yet. Just update (`./setup.sh`, or the workflow), then in
each project that is switched on, run, adding `--on <target>` for a cloud
install:

1. `weft catalog update`, if the project keeps its own copy of the catalog
   (`nodes/base_catalog`);
2. `weft infra upgrade --all`, if it has infra;
3. `weft resync --all`.

From the next update on, `weft maintenance off` rebuilds the projects and
brings back their infra and triggers by itself.

The catalog copy needs updating because the nodes that check signatures changed
shape, so the old copy of them no longer loads, and `weft validate` tells you
when the copy is stale. Until you resync, the worker the previous weft built
keeps running, and this weft no longer reads some of what it sends. That
worker answers its callers with its own error, `503 the caller could not be
checked; try again in a moment`; the install's log names the project and says
to run `weft resync`, and so does the worker's log. `weft status` shows which
projects are behind.

`weft resync` now checks, before it takes any trigger down, that the new build
can set up and fire every trigger it brings back. If one needs a node that
does not load (an old catalog copy, say), it takes nothing down and prints the
loader's message, which says what to run. If a resync ever stops because its
build cannot run its triggers, it stops at once rather than trying again, and
tells you what works: `weft resync --resume` would reuse the same build, so
fix the source, then run `weft cancel-activate` and `weft activate`.

**`weft status` shows your running infra as `behind the source` after this
update.** weft's own engine runs each infra node's setup, so a new weft can
change what that setup writes, and a copy set up by the previous one is behind
until it is set up again. `weft infra upgrade` does that, taking down the
triggers that depend on the copy while it restarts. Until you run it, the copy
keeps running as it was.

**If a route of yours is gated by `JwtAuth`:** that node is gone. Gate the
route with an access node of your own whose `verify` block is `oidc`;
[Verifying requests](docs/src/connections/verifying-requests.md) shows one. Its
recipe declares a required `audience` field, and its `jwksUrl` must be
`https`.

**If a node of your own checks webhook signatures:** the `verify` block has a
new shape (`signature`, `timestamp`, `secret`), and the old keys
(`signatureHeader`, `timestampHeader`, `prefix`, `packed`) are refused with the
block printed back in the new shape. Connections you already have are carried
over on their own. The new shape can sign any header or body field, decode a
`whsec_` secret, read several signatures, and check SHA-512, so schemes like
Whop's, Svix's and Resend's can be expressed. The full reference is
[Verifying requests](docs/src/connections/verifying-requests.md).

**If you write an access node with OAuth:** a recipe can now rename the app's
id and secret on the wire (`clientParams`), send `extraParams` on every token
call, read its token, expiry, scopes and refusal from wherever the provider
puts them, and run one more call right after the code exchange
(`afterExchange`). A recipe whose token can be renewed but whose answer says
nothing about when it expires is refused at connect, instead of dying silently
an hour later.

**The first start after this update takes a little longer.** weft now keeps a
version on every JSON document it stores, and this start carries every older
row to today's shape, printing its progress. Nothing to do on your side. A
weft older than this one refuses to start on a database this one has
upgraded, and says so.

`weft events --node`, `weft logs`, `weft wake` and `weft freeze --expect` now
read a node's name in the program the run actually ran, so a node you have
moved since is still found by its old name on an old run. `weft events
--iteration` now needs `--node`, and `weft wake --iteration` picks one
iteration when several wait at the same node. `weft runs --through` finds
nodes inside an included file by the name you write (`one.strip`).

A project opened through a symlinked folder (on macOS, anything under
`/var`) gave the nodes of an included file a different name than the build
did, so `weft events --node` found nothing for them. That is fixed.

A connection you do not name is named after its app, or its service, and
`weft connect --list` shows both the account and the name.

Saved examples (`examples/*.json`) now carry a `specVersion`. An older file
still reads as it is, and takes today's shape the next time weft writes it
(`weft run --save`, `weft freeze`).

Tangle now shapes a program you will keep growing (more channels, sources or
customers) around one general shape that each case plugs into, rather than a
copy per case, and tells you where the next case will go. It also knows the
sign-in keys a service you connect through your own node can declare. Run
`weft tangle update` in each project to get it.

## 2026-10-22 (0.2.272)

weft installs with one line: `curl -fsSL https://weft.weavemind.ai/install.sh | bash`
puts it in `~/weft` and runs the installer, and running the line again updates
it. An existing checkout keeps working as before with `./setup.sh`.

`./setup.sh` no longer scrolls Docker and cargo output past you: each long step
shows a spinner with the time so far and the last line it printed, and a step
that fails shows the end of its output and the file holding all of it.
`--verbose` brings the full output back.

`weft new` without `--assistant` now asks which coding assistant you use (the
ones found on your machine first) and offers to remember it, then prints the
command that opens the project. Without a terminal to ask on, it refuses and
names the flag; `--assistant none` is how to make a project with no Tangle.
`--assistant none --remember` now clears your saved default instead of saving
"none", so the next `weft new` asks again.

## 2026-10-22 (32351dec)

Tangle keeps its messages short and plain while it works: a sentence or two
on what it is doing, with no node names, SQL or file paths unless you asked
for them, and its end-of-work report says what the program now does for you
instead of walking through its inside. An existing project gets this with
`weft tangle update`.

## 2026-10-21 (0.2.271)

Every project's worker is rebuilt once, the first time it starts after this
update: a fix changed how a program's code is fingerprinted. That fix is for
an `@include` whose file does not compile. Re-running part of such a program
from frozen values used to fail with `missing implementation
'IncludedGroup'`; it now runs.

If you wrote a node of type `LoopIn`, `LoopOut` or `IncludedGroup` by hand, or
named a node or group `IncludedGroup`, the compiler now refuses it. Those are
the nodes weft makes itself, at a loop's edge and where an include sits, and
the message says what to write instead: a `Loop`, or `name =
@include("file.weft")`.

In the editor, a node you add, paste or duplicate is named after its type with
no number first (`text`, then `text2`), and every name it makes up is
camelCase, the same as the compiler expects.

`weft resync`, `weft deactivate` and `weft rm` follow their task with a new request, so
update the CLI and the runtime together, which `./setup.sh` does.

## 2026-10-21 (5eafc84b)

If you are on a Mac, `weft test-node` works again. Since 2026-09-19 it failed
before any test ran, with `no method named set_tcp_user_timeout` in
`weft-engine`. Nothing to do beyond `./setup.sh`.

Tangle now copies a catalog node into your project's `nodes/` and changes the
copy when the node is close to what you need but misses something (a Google
permission, a parameter, a slightly different behavior), instead of telling
you weft cannot do it. Run `weft tangle update` in each project to get it.

## 2026-10-20 (0.2.270)

**This release wipes your install's database, so connect your services again
afterwards. Your projects then need changes: an execution is now a run, every
name follows one casing rule, and several nodes and CLI flags changed. Work
through the lists below in order.**

When you run `./setup.sh`, it finds that your install's database was built
before this release and asks before wiping it. Your run history, versions,
stored connections, tokens and instance values go, with the install's stored
files and its projects' running infra. Your project folders stay, and `weft run` registers
them again. Other installs on the machine are not touched until you run
`./setup.sh` in their checkout. If there is no terminal to ask on, run
`./setup.sh --yes`. If you answer no, nothing is installed. If you only want the
CLI (`--no-daemon`, or `--cli` without `--daemon`), that is refused on such a
database, since it would put the new CLI in front of the old runtime.

If you run weft on Google Cloud, `./setup.sh` cannot wipe that database, and
the runtime refuses to start on one built before this release. Put the address
of an empty database in the `WEFT_DATABASE_URL` secret (and
`WEFT_DATABASE_LISTEN_URL`, if you use it), then merge upstream into your fork
and run the install workflow again, which also lets the files bucket answer
range requests and page uploads. Then run `./setup.sh` in your weft checkout
on that same commit, so your CLI matches the install. Everything else the
install kept went with the old database: operator keys apart from the first
one, tokens, domains, frontends, and every project's registration. So log in
again with the first operator key (go and read [run the
workflow](docs/src/running/cloud.md#run-the-workflow)), add your domains and
frontends again, run `weft target export <target> --github` in each project,
and run `weft infra start --on <target>` and `weft activate --on <target>` in
each one once.

What to rename in your projects and files (each is refused, mostly with an
error naming the new spelling, until you do):

- In the CLI, `weft executions` is `weft runs`, and every `<execution-id>`
  argument is a run id.
- If a program wires a node's `error` output, rename it `_error`. Every node
  has `_error` now: wired, the node's failure comes out on it and the run goes
  on; unwired, the failure fails the run. For what goes there and what does
  not, go and read [when a node fails](docs/src/language/how-a-program-runs.md#when-a-node-fails).
- `AnthropicProvider`, `OpenAIProvider` and `OpenRouterProvider` are each two
  nodes now: an Access node holding the connection (`openrouter =
  OpenRouterAccess`) and a Model node taking its `access` and a `model`
  (`OpenRouterModel { access: openrouter.access, model: "z-ai/glm-5.3"
  }.provider`). One Access feeds every Model of that service.
- `parseJson` is gone from `LlmInference`, whose `response` is now always
  text. If you want parsed JSON, use `LlmInferenceJson`, and declare the shape
  you expect on it (`LlmInferenceJson -> (response: Verdict)`): an answer that
  does not fit fails the node. Go and read [saying what a broad output
  holds](docs/src/language/types.md#saying-what-a-broad-output-holds).
- `LlmModerate` takes `access` (an OpenAI Access node's) in place of
  `provider`.
- A `Route` gives the request's body whole on one `body` output. If you
  declared body fields as outputs (`Route -> (body: JsonDict, photo: File)`),
  declare them inside `body` (`Route -> (body: { photo: File })`) and read
  `post.body.photo`. Every other output you add must be a capture of the
  path, typed `String`: the `params` output is gone, so for `cards/{id}` you
  declare `-> (id: String)`. A body that does not fit the type you declared,
  or carries a key it does not name, is answered `400` (end the type with `..`
  to take extra keys). Go and read [answering on a
  URL](docs/src/language/triggers-and-routes.md#answering-on-a-url).
- `FetchToStorage`, `KeepFile` and `TextToFile` take `ttlDays` (it was
  `ttl_days`), and a loop's settings are `maxIters` and `trimOnMismatch`.
- `MustOverride` is gone. Where you typed a port with it, write a type
  variable (`T`) and the port takes what is wired to it.
- A `?` on an input the node requires is a compile error, and a node whose
  wired inputs all carry `?` is refused with `run-undecided` until you gate it
  with `_should_flow`, drop one `?`, or add `@require_one_of`.
- A group port that feeds a wired input inside must be connected, even when
  that input has a default (`required-port-unmet`).
- `DeactivateTriggers`, `StopInfra` and `TerminateInfra` lose `triggers` and
  `graceMinutes` and take `door`, `doorForMinutes` and `held` instead, with the
  same meaning as the CLI flags below.
- These nodes now hand back their result in a different form:
  - `S3ListObjects` reads one page (it read every page): wire `lastKey` into
    the next call's `startAfter` while `hasMore` is true.
    `GoogleDriveListFiles` and `GoogleCalendarListEvents` page the same way
    with `nextPageToken` and `pageToken`, 25 by default, and
    `GoogleSheetsRead` and `GoogleSheetsLookup` with `offset`, `maxRows` and
    `nextOffset`.
  - `CrawlSite`'s `pages` is one stored file, a JSON line per page, and
    `MistralParseDocument`'s `markdown` and `pages` are files too.
  - `GmailGet`, `GmailNewEmail` and `FetchPage` cut a long text and say so on
    `bodyTruncated` or `truncated`.
  - `WebSearch`'s `results`, `GoogleCalendarListEvents`' `events`,
    `S3ListObjects`' `objects` and `InstanceCosts`' `records` are typed
    records, so reading a field they do not declare is refused when you build.
- A saved `examples/<name>.json` that uses an old spelling (`frozen_from`,
  `gave_up`, `keep_for`) is refused, and the error names each new spelling.
- In `access-apps.json` (on a cloud install, the `WEFT_ACCESS_APPS` secret),
  `auth_url` is `authUrl`, `token_url` is `tokenUrl`, and under `events`,
  `signing_secret` is `signingSecret`, `public_key` is `publicKey` and
  `push_email` is `pushEmail`; the `_setup_events` note is `_setupEvents`.
  `client_id` and `client_secret` keep OAuth's spelling. Until the file is
  renamed, its shared connections stop working, and the error names each old
  key, where it is, and its new spelling.
- Run `weft tangle update` in each project, so its assistant learns all of
  this.

What to change in the nodes you wrote:

- In a node's `metadata.json`, every key is camelCase: `requires_infra` is
  `requiresInfra`, `free_text` is `freeText`, and so on. For the copy of the
  standard nodes under `nodes/base_catalog`, run `weft catalog update` in the
  project. A node using one of these keys fails to load, and the error says
  what to do:
  - `features.catchErrors`: remove it, since every node has `_error`. A node
    that declares an output called `_error` is refused.
  - `features.optionalCustomInputs` is `features.join`.
  - `requiredWhenWired`: remove it. Any optional input is required once wired
    now (below).
- If your node declared a `journalEphemeral` input so its users choose how its
  bus is recorded, remove it and set `features.journalSettings`, which gives
  the node `journalEphemeral` and `journalWindowMs` (read with
  `ctx.journal_policy()`). Without it, the input is an ordinary one and the bus
  keeps the default. A trigger with `liveConnection` gets both already, and
  declaring them there is refused.
- `MustOverride` is gone here too: type the port with a variable, and if you
  want to limit what it may be, give it a bound under `typeParams`. Go and
  read [typeParams](docs/src/nodes/metadata.md#typeparams).
- In Rust, `ExecutionContext` is `RunContext`, `ctx.execution_id` is
  `ctx.run_id`, and `ctx.tag_execution` is `ctx.tag_run`.
- On a storage handle, `presign`, `public_link`, `caller_link` and
  `external_url` are gone. Use `internal_link` for code inside the install,
  `external_link` for anything outside it (both answer `{ url, public }`), and
  `external_file` to send a file to a service. A file input no longer comes
  with a link already made. Go and read [handing a file
  out](docs/src/nodes/storage.md#handing-a-file-out).
- In an `ExecPython` script, a file's `url` is gone: fetch the bytes from
  `photo['internalUrl']`, and hand another service `photo['externalUrl']`
  when `photo['public']` is true.
- A package's `build.rs` now runs for the package's own library crate. Its
  `cargo:rustc-link-arg` lines no longer reach the worker binary, so name a
  native library with `rustc-link-lib` and `rustc-link-search` instead, and a
  `[build-dependencies]` section in a package with no `build.rs` at its root
  fails the build. Go and read [a build script](docs/src/nodes/packaging.md#a-build-script).
- A bus ends finished only when the node's body returned `Ok`; any other end
  closes it failed, and its readers are told. If your node opens a bus later
  than it starts, use `ctx.pending_bus`.

What to change in your commands and scripts:

- `weft deactivate`, `weft resync` and `weft infra stop`, `terminate` and
  `upgrade` no longer take `--mode`, `--grace`, `--running-policy` or
  `--drain-timeout`. Each answers three questions instead: `--door
  take|hide|refuse` (with `--door-for <minutes>`), `--held keep|drop` and
  `--running wait|cancel`. `--mode park` is `--door take`, `--mode hibernate
  --grace 30` is `--door hide --door-for 30`, and `--mode wipe` is `--door
  refuse --held drop --running cancel`. `--running wait` has no cap any more,
  so `--drain-timeout` has nothing to replace it. Go and read [taking triggers
  down](docs/src/running/lifecycles.md#taking-triggers-down-three-questions).
- `weft activate`, `weft bake` and `weft infra start` no longer take
  `--running-policy` or `--drain-timeout`: drop them.
- They never ask now, and with no flags they lose nothing: what arrives is
  held, what was held is kept, and the command waits for the runs going to
  finish. Before, off a terminal `weft deactivate` and `weft resync` wiped
  everything and cancelled the runs, so if a script relied on that, pass
  `--door refuse --held drop --running cancel`.
- `weft activate --reactivate-choice` is `--held run|drop`:
  `execute_parked_keep_suspended` is `--held run`, the default, which releases
  what the triggers held while they were down, paced at half each trigger's
  limits, and `wipe_all` is `--held drop`, which deletes it and cancels the
  runs paused on it. `keep_suspended_only` has no equivalent.
- A plain `weft resync` now moves only the program's own triggers. If you
  want every instance's too, as it did before, pass `--all`.
- `weft infra upgrade` now replaces only the infra that is running, and
  starts nothing that is stopped. If you want stopped infra up too, run `weft
  infra start` first.
- `weft cancel-running` is gone. A take-down that waits on runs now carries on
  on the install: Ctrl+C stops following it, and `weft stop <run>` ends one run
  now.
- `weft infra node-stop <node>` is `weft infra stop --infra <node>`, and
  `node-terminate` is `weft infra terminate --infra <node>`.
- `weft run` exits `10` when the run it follows fails or is cancelled, and
  `0` only when it completed.
- In `weft run --from node='{...}'`, a port you hand a value now takes that
  value and no wire into it runs. Before, the value was only a backup, and a
  wire's value won.
- If a script reads a route's failure: a caller whose run ends before
  answering now gets `{"error": "Something went wrong", "runId": "..."}`, not
  the reason. Every answer carries the run's id in a `Weft-Run-Id` header, and
  `weft logs <run id>` shows the reason. Go and read [when a run ends before
  it answers](docs/src/language/triggers-and-routes.md#when-a-run-ends-before-it-answers).
- If a script reads weft's JSON (`--json`, the API), the fields are
  camelCase now: `runId`, not `execution_id`. Values from a fixed list stay
  snake_case (`waiting_for_input`).
- If a project deploys with the workflow `weft ci add` wrote, run `weft ci
  add --cloud gcp` in it again and commit the new
  `.github/workflows/deploy.yml`: the old one passes `--mode park` and
  `--reactivate-choice`, so it fails. If you edited the file, weft leaves it
  alone and says so: move your changes out, delete it, run the command, and
  put them back. The new workflow runs `weft infra upgrade --all`, then `weft
  resync --all`, and never turns anything on, so before a project's first
  deploy run `weft infra start --on <target>` and `weft activate --on
  <target>` once by hand. Go and read [deploy the
  frontend](docs/src/running/cloud.md#deploy-the-frontend).

What behaves differently with no error to tell you:

- An optional input that is wired now waits for its value, and the node skips
  if that wire closes. If you want the node to run without it, write `?` on
  it where you use the node (`SlackSendMessage(threadTs?: String)`). Go
  and read [optional and required
  inputs](docs/src/language/syntax.md#optional-and-required-inputs).
- A group, or an included file, opens on the first value that reaches it
  instead of waiting for all its inputs, so a node inside that nothing feeds
  starts at once. With no gate, it skips when every wire into it closes with
  nothing on it. Go and read [when a group
  starts](docs/src/language/groups.md#when-a-group-starts).
- An LLM call sends only the settings you set. Before, an unset temperature
  went out as `0.7`, and an unset reasoning as a request for none. Now the
  provider's own defaults apply, so a model that reasons by default reasons.
  Set `reasoning: false` on `LlmParams` if you want it off.
- When an infra copy turns `flaky`, the health check takes down the triggers
  whose runs reach it, holding what arrives and cancelling the runs that
  reach it, and brings them back once it is healthy. If you want other rules,
  write them on the node's `InfraSpec`. Go and read [when a unit stops being
  ready](docs/src/nodes/infrastructure.md#when-a-unit-stops-being-ready).
- A json `Socket` with no type declared on `inbound` takes only JSON objects.
  Any other message is answered `{"error": "..."}` and the session goes on.
- Every file link is a download now: opened in a tab, it saves the file under
  its name, while an `<img>`, `<video>` or `<audio>` tag still shows it.
- In the editor, the Specs menu, **Run from a spec…**, **Run from here…** and
  **Run this group** are gone. For starting partway in, one group, or a saved
  example, use `weft run --from`, `--group` or the example's name. Go and read
  [run part of the graph](docs/src/build/the-graph.md#run-part-of-the-graph).

What is new:

- One bottom bar in the editor: select boxes and **RUN N TARGETS** runs them,
  greyed out with weft's reason when the run cannot start. Select a trigger or
  an infra node and the bar offers its own buttons. `weft run --check` gives
  the same answer in a terminal.
- `weft wait <run>` waits for a run to end and says how in its exit code.
  `weft node-state <run> <node>` and the `GetNodeState` node read where one
  node of a run stands, and `GetRunId` gives a node its own run's id. `weft instances` lists a project's
  instances. Go and read [waiting on a run](docs/src/running/cli.md#waiting-on-a-run).
- A visitor of your site can upload a file of any size through an upload slot
  (the `UploadSlot` node, `upload_slot` on a storage handle in Rust,
  `uploadFile` in `@weft/connect`).
  Go and read [a file from a page's
  visitor](docs/src/nodes/storage.md#a-file-from-a-pages-visitor).
- A file link stays the same for a while, so a page that asks again keeps its
  video playing, and it answers range requests, so a video seeks. The
  `LinkOptions` node sets how long links to a file live, `DeleteFile` deletes
  one, and `Reply` can answer a file with a redirect (`answerAs: "redirect"`).
- `Route` and `Socket` take `whenCallerIsSlow` and `whenChunkFails`, and
  `journalWindowMs` beside `journalEphemeral`. Go and read [slow
  callers and messages that cannot be
  made](docs/src/language/triggers-and-routes.md#slow-callers-and-messages-that-cannot-be-made).
- A `.weft` file that does not compile, or a node package that does not
  compile, no longer stops everything: a command refuses only when what it
  needs uses the broken part, and names it. The worker is built without a
  package that fails. Go and read [when a package does not
  compile](docs/src/nodes/packaging.md#when-a-package-does-not-compile).
- Editing a file while a command builds no longer fails it.
- Each trigger runs its own cut of the program, and `weft resync` moves only
  the triggers whose cut or code changed.
  `--all` reaches the program's triggers and every instance's at once.
- The `Computer` package gives a program a desktop, a terminal and a browser
  in one container, with a node per action; include its agent loop with
  `@include("__catalog/base_catalog/computer/agent.weft")`. `TextPreview` shows the start and end of a long
  text.
- If you want phones and other devices on your network to open your install
  and its file links, start it with `WEFT_NETWORK_ADDRESS` set to this
  machine's address on that network; go and read [devices on your own
  network](docs/src/build/public-address.md#devices-on-your-own-network).
- `weft infra env --door` writes where an infra node answers into an env
  file.
- ElevenLabs images and videos are priced, and `InstanceCosts` takes a `run`
  and counts the calls it has no price for.
- A new named install takes its ports from 15000 to 32767; one that exists
  keeps its ports.
- The compiler warns `not-camel-case` on a node, group or port name you
  chose that is not camelCase, with the spelling to use. The program still
  runs.

If you work on weft itself:

- Integration tests live in one binary per crate: add a test as a module in
  `tests/integration/`, or in `tests/db/` if it needs Postgres. The
  `db-tests` feature is gone; `scripts/run-db-tests.sh` runs those through
  nextest's `db` profile.
- If you add a dependency or change its features, run `cargo hakari generate
  && cargo hakari manage-deps`. CI fails if `crates/weft-workspace-hack` is out
  of date.
- If you want only the tests your change can break, keep `--workspace` and
  filter: `cargo nextest run --workspace -E 'rdeps(weft-compiler)'`. Building
  with `-p` compiles a second copy of weft's crates. Go and read
  [tests](CONTRIBUTING.md#tests).
- `./setup.sh` never wipes `target/`: past 30 GB it drops incremental
  directories, then executables a newer build replaced. Removing an install
  removes its images.

## 2026-10-13 (0.2.269)

**Each branch of a checkout can now run its own install. If your checkout is
not on `main`, or you keep a public tunnel's token in `.env`, there is
something to do.**

If you run weft from a checkout on a branch other than `main`, it now uses
that branch's own install. weft stops with an error until you run
`./setup.sh` there, and the install it sets up starts empty. Your projects
stay on your default install. If you want to keep working with them, check
out `main` or set `WEFT_INSTALL=default`.

If you keep `WEFT_PUBLIC_TUNNEL_TOKEN` and `WEFT_PUBLIC_TUNNEL_HOSTNAME` in
`.env`, move both lines into a `.env.local` beside it, then run `./setup.sh`
again. Every checkout made with `scripts/add-worktree.sh` links to that same
`.env`, so a branch you run `./setup.sh --public-url` on would try to open the
same tunnel, and weft refuses to start a second install on a token
another install already uses. `.env.local` belongs to that checkout alone, and
what it sets wins over `.env`.

What you will notice:

- A branch's install lives under `~/.local/share/weft/installs/`, with its
  own runtime, database and files. For how weft picks the install, go and read
  [Working on several branches at once](CONTRIBUTING.md#working-on-several-branches-at-once).
- If you want to know which install a command would act on, run
  `weft daemon which`.
- When you are done with a branch, `scripts/remove-worktree.sh` removes its
  worktree and its install.
- On a branch, `./setup.sh` installs neither the VS Code extension nor the
  browser extension. If you want to try a branch's VS Code extension,
  `scripts/dev-editor.sh` opens a VS Code window running it from source. If
  the branch's extension is 0.2.269 or newer, that window uses the CLI of that
  checkout's install.
- If you want a public address for a branch, run `./setup.sh --public-url`
  there: it opens the tunnel that branch's `.env.local` names, or else a
  random address that changes each time the tunnel restarts.
- `scripts/run-e2e.sh` runs 4 tests at once by default (it was 16).
- A second `scripts/run-e2e.sh` on the same machine now waits for the first
  instead of refusing.

## 2026-10-12 (0.2.268)

**On Google Cloud, an install nobody is using now lets its database sleep,
and the install workflow must be run again.**

weft no longer looks at its database on a timer. It reads it when something
happens: a run working, a timer or poll you set coming due, a call arriving, a
person answering, or a failure to deal with. A trigger that holds a connection
open, a run waiting on a person, and a quiet caller all leave the database
asleep. Locally nothing changes for you.

What you have to do on a Google Cloud install: run the install workflow
again. It adds a second Cloud Tasks queue, a Pub/Sub topic for the processes
that hold connections, and the `wake_attempts` setting (how many times a
failing timer, poll or renewal is tried before its trigger is given up, 20 by
default). `./setup.sh` upgrades the database on its own.

What you will notice:

- `weft status` lists what weft keeps failing to do under `waiting on weft:`,
  with what happens next, until it works again: a part of weft it cannot
  reach, a background job, the infra supervisor, queued runs its workers
  cannot take, news it could not send, leftovers of removed projects.
- A trigger whose timer, poll or renewal keeps failing is given up after its
  tries, with the reason on its node. `weft resync`, or reconnecting its
  connection, brings it back.
- A resync now runs on its own. It takes down only the triggers that are on,
  brings back exactly those, and refuses builds and other activations while it
  holds the project. If it stops, it goes on by itself once what it waited on
  is back; otherwise `weft resync --resume` takes it up, and
  `weft cancel-activate` gives it up and says which triggers stay down.
- `weft activate` after a park or hibernation asks what to do with the work
  the triggers kept; a resync, an infra upgrade and the CI workflow keep it
  without asking.
- A live caller whose run ends early gets `500` (the program failed), `504` (a
  time limit) or `503` (weft or a person stopped it); a socket closes with
  `1011` or `1013`.
- A live node test can now wait on a signal (a node that polls a job until it
  is done), up to the platform's limit on one request.
- On Google Cloud, the install emails you when weft's own work stays stuck
  (about $0.35 a month). It goes to the first person holding Owner on the
  project, or to the repository secret `WEFT_ALERT_EMAIL` if you add one; set
  `alerts_enabled = false` in `deploy/terraform/gcp/variables.tf` to turn it
  off, and `alert_after_minutes` (5 by default) sets how long a failure weft
  still retries waits before it emails.
- A `weft rm` that fails partway leaves the project marked as being removed:
  `weft status` and the editor say so, every verb refuses with the same line,
  and running `weft rm` again finishes it.
- A trigger that holds a connection open stops, with the reason on its node,
  when only a person can fix its connection; reconnecting the account brings
  it back. A busy or rate-limited service is still retried.
- A node may now emit on a plain output, wait on a signal, and emit more; an
  output sent before the wait is not sent again when the run resumes.
- The cost of a call whose price arrives later (an ElevenLabs dub read back
  after its run waited) is now recorded instead of being booked as unknown.

**Dub Audio (`ElevenLabsDub`) has moved to ElevenLabs's new dubbing API:
update the programs that use it.**

ElevenLabs has marked the dubbing route the node used as legacy, so the node
now uses the new one, where each dub is a project on the ElevenLabs account.

What you have to change:

- If a program dubs a video and expects a video back, or expects an mp3: the
  dub now always comes back as the audio track alone, in FLAC, because that is
  the only output the new API gives. The old route gave back an MP4 for a
  video and an MP3 for audio, so `mimeType` and `filename` change too.
- Take `numSpeakers` and `dropBackgroundAudio` out of your `.weft` files: the
  new API has neither.
- `dubbingId` is now `projectId`. The node used to leave every dub on the
  ElevenLabs account; now it deletes the project once the dub is stored. If
  the node runs on your own key and you want to keep the project, wire
  `projectId`.
- If a program gives a three-letter language code like `spa`, change it to
  the two-letter one, `es`. The new API takes language tags, which use a
  language's two-letter code when it has one, with a region added if you want
  one (`es-MX`).

New inputs:

- `model`: the default, `dubbing_v1`, costs $0.50 a minute as before and dubs
  into 29 languages. If you want one of 92 languages, or ElevenLabs's newer
  model, which it says preserves voice and emotion, pick `dubbing_v2`, at
  $2.20 a minute.
- `keyterms` takes names the dub should get right in the transcription and
  the translation.
- `cloningStrength` (dubbing_v2 only) sets how closely the dubbed voices copy
  the speakers.
- `sourceUrl` takes a public link instead of a file, and ElevenLabs downloads
  the recording itself.
- `transcript` (ElevenLabs Enterprise) takes your own transcript, with its
  translations if you have them, instead of ElevenLabs's.
- `reference` puts your own label on a project you keep.

**New ElevenLabs nodes make images and videos.**

Five new nodes call ElevenLabs's Image & Video API:

- **Generate Image** (`ElevenLabsGenerateImage`) makes an image from a prompt,
  or edits images you give it.
- **Generate Video** (`ElevenLabsGenerateVideo`) makes a video from a prompt,
  and can open and end on images you choose.
- **Video From References** (`ElevenLabsVideoFromReferences`) makes a video
  that uses images, clips or sounds you give it.
- **Lip-Sync Video** (`ElevenLabsLipSync`) makes the person in a picture speak
  an audio track.
- **Run Template** (`ElevenLabsRunTemplate`) runs a published ElevenLabs Flows
  template, yours or one shared with you. Add one input port for each of the
  template's inputs and one output port for each output you want back, each
  named by its id in the template. If you do not know the ids, declare any one
  output and run: the node checks your ports before anything is paid, and its
  refusal lists the template's inputs and outputs with their types.

To use them, you need your own ElevenLabs account on a Pro plan or above, and
an API key with ElevenLabs's Image & Video permission. Connect that key in
weft as your own ElevenLabs connection, with "Images and video" ticked. To
see what these calls cost, look at your usage in your ElevenLabs account:
ElevenLabs does not report a cost per generation, so weft records none.

**A new Dialogue node, and Speak to File takes every setting of
ElevenLabs's speech route.**

The new **Dialogue** (`ElevenLabsDialogue`) node turns a script of lines, each
with its own voice, into one audio file of them talking together. It uses
`eleven_v4` unless you pick `eleven_v3`, and like Speak to File it runs on the
built-in connection. Speak to File (`ElevenLabsSpeakFile`) now picks its model
from ElevenLabs's own list of models that speak text, so a new model shows up
without a weft update.

Both nodes take:

- a language, whether numbers are spelled out, a seed, and the text just
  before and after this clip, so the delivery flows into the clips around it;
- pronunciation dictionaries;
- stitching: each node gives out a `requestId`. If you want a later clip to
  carry on from this one, wire that id into the later node's
  `previousRequestIds`. If you are redoing an earlier clip that leads into
  this one, wire it into that node's `nextRequestIds`. Both nodes must be of
  the same kind;
- audio effects: a filter, the distance from the microphone, a room's reverb,
  a background noise and a place between left and right;
- speaking a professional voice clone with its instant clone (`usePvcAsIvc`),
  which ElevenLabs says can sound more expressive and answer faster;
- zero retention, on Enterprise accounts;
- every output format ElevenLabs has, wav and alaw included.

Speak to File also takes the style and speaker boost voice settings and
Japanese normalization, and Dialogue takes stability and similarity for the
whole script.

If a node you wrote calls ElevenLabs's text to dialogue route, or the
streamed or timestamped text to speech routes, it now runs on the built-in
connection too, instead of asking for your own key, because weft now prices
those routes.

**The other ElevenLabs nodes take more of ElevenLabs's settings, and give
big results as JSON files.**

Most settings ElevenLabs offers on these nodes' routes are now inputs; the
ones it has deprecated are not. Most combinations ElevenLabs would refuse are
refused before anything is paid for: when the program is built if you wrote
the values, and when the node runs if they are wired.

A result that grows with the length of the recording or the call (a
transcript, word timings, a conversation) now leaves the node as a JSON file,
because a value passed between nodes is capped at 100 KB. Small results (a
language, a duration, an id) stay plain values.

- **Transcribe File** (`ElevenLabsTranscribeFile`) now defaults to `scribe_v2`
  (it was `scribe_v1`) and also offers `scribe_v2_medical`. ElevenLabs has
  deprecated `scribe_v1` and no longer documents `scribe_v1_experimental`, so
  if a program names either, change it to `scribe_v2`. The `text`, `words`,
  `entities`, `editedTranscript` and `channels` outputs are gone: they now come
  out together as one `transcript` JSON file (the edited copy under
  `editedText`), so a program that reads any of them reads the file instead.
  New: telling speakers apart, speaker
  roles, key terms, entity detection and redaction, subtitle and document
  exports (srt and others), an edited copy of the transcript following an
  instruction you write in plain words, separate channels, a public link
  instead of a file, and video files.
- **Transcribe** (`ElevenLabsTranscribe`, live) takes the commit strategy and
  the voice detection settings, extra languages, key terms, entity detection,
  a transcript edit, background filtering and μ-law audio, and sends word
  timings, entities and edits along with each segment. The live bus of
  segments is now called `segments` (it was `transcript`), and at the end the
  whole session's text, entities and edited copy come out as one `transcript`
  JSON file, in place of the `text`, `entities` and `editedText` outputs.
- **Music** (`ElevenLabsMusic`) now defaults to `music_v2_5` (it was
  `music_v1`), which answers a 48 kHz, 192 kbps mp3 where `music_v1` answered
  44.1 kHz at 128 kbps; `music_v2` is offered too. ElevenLabs has deprecated
  `music_v1`, so if a program names it, change it to `music_v2_5`. New: a
  composition plan instead of a prompt, lyrics, a seed, finetunes, the output
  format, storing the song so a later plan can build on it, and C2PA signing.
  A new `songId` output names the song.
- **Sound Effect** (`ElevenLabsSoundEffect`) takes the output format and the
  model.
- **Speak** (`ElevenLabsSpeak`, streaming) takes the voice settings, a
  language, number spelling, a seed, SSML, pronunciation dictionaries, the
  chunk schedule and more output formats, and can send the timing of every
  character it speaks. ElevenLabs has deprecated `eleven_turbo_v2_5`, so the
  list no longer offers it; if a program names it, change it to
  `eleven_flash_v2_5`, the replacement ElevenLabs suggests.
- **Change Voice** (`ElevenLabsChangeVoice`) picks its model from ElevenLabs's
  own list of voice changing models, and takes the voice settings, a seed, raw
  PCM input, zero retention and every output format.
- **Isolate Voice** (`ElevenLabsIsolateVoice`) takes raw PCM input. Its result
  is now typed and named as the mp3 ElevenLabs sends back
  (`isolated_take.mp3`), where it used to keep the input's type and name
  (`isolated_take.wav`).
- **Design Voice** (`ElevenLabsDesignVoice`) takes the output format,
  loudness, a seed, guidance, quality, a reference recording and its strength,
  and gives out the line the previews speak. Its previews now default to
  `mp3_44100_128`, where ElevenLabs's own default, which the node used before,
  is `mp3_44100_192`; set `outputFormat` to keep the old quality.
- **Remix Voice** (`ElevenLabsRemixVoice`) is new: it turns a voice you already
  have into new previews from a description of the changes, and Create Voice
  saves the one you pick, as it does a designed one.
- **Create Voice** (`ElevenLabsCreateVoice`) and **Clone Voice**
  (`ElevenLabsCloneVoice`) take labels; Create Voice also gives out the
  voice's preview link and labels, and Clone Voice whether the voice needs
  verifying.
- **Align** (`ElevenLabsAlign`): the word timings, now with each word's loss,
  and the timing of every character come out together as one `alignment` JSON
  file, in place of the `words` and `characters` outputs.
- **Create Agent** (`ElevenLabsCreateAgent`) takes the language model (picked
  from ElevenLabs's list), tools, a knowledge base, built-in tools, the voice
  model and settings, timeouts, data to collect, evaluation criteria and which
  settings a call may change, plus JSON inputs for every other setting.
  `builtInTools` starts with `end_call`, so an agent created by an unchanged
  program can now hang up on its own; remove `end_call` from it if you do not
  want that.
- **Agent Call** (`ElevenLabsAgentCall`) takes per-call changes (first
  message, prompt, language, voice), a ring timeout, call recording and
  answering-machine detection, now calls from Exotel numbers too, and gives
  out the call id of a SIP call.
- **Get Conversation** (`ElevenLabsGetConversation`) also gives out the
  collected data, the evaluation results, the summary title, the success
  score, the duration, why the call ended, its cost in US dollars, and an
  OpenTelemetry trace of the conversation. Its `transcript` is now a JSON file
  holding the text and the turns, in place of the `text` output and the list
  of turns, and `conversation` is a JSON file, written only when something
  reads it.

**weft records ElevenLabs costs more exactly.**

- v4, v3 and Multilingual v2 speech: $0.08 per 1,000 characters (was $0.10).
- v4 Turbo, Flash and Turbo: $0.04 per 1,000 characters (was $0.05).
- v3 Conversational: $0.04 per 1,000 characters (was $0.10).
- Audio in opus, wav or alaw is recorded at its real length. Before, all three
  were read as if they were 128 kbps mp3, so alaw was recorded at half its
  length, opus at a quarter to one and a half times its length depending on
  its bitrate, and wav at up to six times its length.
- Music with no output format chosen was recorded as a 128 kbps file, so a
  song from `music_v2` or `music_v2_5`, which answer at 192 kbps, was recorded
  at one and a half times its length. It is now recorded at its real length.
- Batch transcription (Transcribe File) now records the key terms, transcript
  edit, entity detection and speaker role add-ons, each channel of a
  multichannel recording, and the length ElevenLabs reports, so a
  transcription from a link is no longer recorded as one minute. Live
  transcription (Transcribe) already recorded key terms and entity detection:
  key terms are now $0.08 an hour (was $0.05), entity detection 30% of the
  base rate (was $0.07 an hour), and a transcript edit adds $0.12 an hour.
- If a node you wrote calls ElevenLabs's legacy dubbing route (`/v1/dubbing`
  without `/project`), it now asks for your own ElevenLabs key: weft no longer
  prices that route.

**A node's picker can show only the items that match a filter.**

If you write a node whose `remote_select` should show only some of the items a
service lists, add `where` to the list source: an item is kept only when the
value at each named field (a dotted path like `limits.tier` reaches inside it)
equals the one you give. Speak to File uses it to list only the ElevenLabs
models that speak text: `"where": { "can_do_text_to_speech": true }`.

**When ElevenLabs refuses a call, the error says why.**

The error now shows ElevenLabs's own message instead of its whole reply. When
a setting does not fit the model, it names the setting the way ElevenLabs
spells it (`body.veo-3.1-generate-001.duration_secs` for the node's
`durationSecs`) and says what is wrong with it.

If a node you wrote checks replies with `json_call`, `get_json`, `post_json`
or `checked_send`, it now reads two more error shapes from any service: it
quotes a `detail` object's `message`, and turns FastAPI's list of field errors
(`{"detail": [{"loc": ..., "msg": ...}]}`) into one line naming each field and
what is wrong with it. `put_response` used to quote the raw reply; it now
reads every error shape those four read.

## 2026-10-11 (0.2.267)

**On Google Cloud, a run waiting on a person lets the database sleep.**

A run that cannot pause (a route still answering its caller, a trigger with
`recorded: false`, a live stream between nodes) keeps its question in its
worker while it waits. Until now that kept the database awake for the whole
wait. Now nothing touches the database until the answer or a cancel arrives:
the answer reaches the worker through a news topic weft creates in your
Google project. Upgrade as usual (merge upstream into your fork and run the
install workflow again): it creates the topic and the rights that go with it.

A worker on Google Cloud can keep one connection to weft for at most an
hour. If every run on it is still waiting at that point, the worker stops:
runs that can pause carry on elsewhere, and a run that cannot pause ends,
saying which limit ended it. To wait longer, make the run one that can pause.

**Five instance nodes lost "Instance" from their names.**

`StartInstanceInfra`, `StopInstanceInfra`, `TerminateInstanceInfra`,
`ActivateInstanceTriggers` and `DeactivateInstanceTriggers` are now
`StartInfra`, `StopInfra`, `TerminateInfra`, `ActivateTriggers` and
`DeactivateTriggers`. Rename them in your `.weft` files. Their `instance`
input is now optional: if you leave it unwired, the node acts on the
program's own copies, the ones every instance shares.

**GmailSend can send from another address.**

The new optional `from` input sends from one of the account's "Send mail as"
addresses set up in Gmail; any other address fails naming the ones that work.
To read that list, the Google connection needs "Read mail" or "Organize mail"
ticked. Replies are unchanged: they need one of those two or "Read mail
headers".

**A program built before this version needs one rebuild.**

How a waiting node receives its answer changed, so a worker built before this
version fails when a waiting node gets its answer. Resync each program once:
`weft resync` if its triggers are on, `weft build` otherwise. Either one
builds the worker again on this version of weft and moves the program to it.

**Skipping a question ends the node that asked it.**

When a person skips a waiting question (Skip in the browser extension, or
`POST /signal/{token}/skip`), the node that asked now ends skipped: its
outputs close and the nodes reading them skip too. It used to answer the
question with null, so if your program reads a null answer as "skipped", it
now sees the node skipped instead. Skipping a trigger is refused with a `409`;
it used to fire the trigger.

**A Google connection can hold Gmail alone.**

The connect check now asks Google who the account is, through two permissions
every connection asks for ("Know who you are" and "See your email address"),
instead of reading Drive. So a connection with only Gmail, or only Calendar,
ticked now passes. If you run your own shared Google app, its `covers` does
not need to list those two.

**Node authors: inputs can be required only when wired.**

`requiredWhenWired: true` on an input means: left unwired, the node runs
without it; wired, a wire that delivers nothing skips the node. It is for an
input whose absence means something, like the instance nodes' `instance`.

**Builds no longer hold one request open.**

`weft build`, `run`, `activate`, `resync` and `infra start` used to keep one
request open to the install for the whole build. The install now answers as
soon as the builds start, and the CLI follows each one to its end. If a cloud
install does not answer, the error names that install instead of telling you
to start the local daemon. Update the VS Code extension too: it needs this
version.

**A route's limits can overshoot briefly after a quiet spell.**

When a worker copy wakes after a quiet spell, its first calls are decided on
what it heard before it went quiet, until weft's broker answers it: under a
second normally, a few seconds when the broker was asleep too. During that
window, copies waking at the same moment can each let in up to the full
`callsAtOnce`. We chose this so the first call after a pause never waits for
the broker to start.

**The editor's activate button names the triggers that are off.**

When some triggers are off while the others run, the second button now says
which ones ("Reactivate a, b" or "Reactivate a, b and 3 more") instead of
"Reactivate the rest".

## 2026-10-09 (extension 0.2.266): weft no longer needs Kubernetes

**Breaking: your run history does not come along.**

Weft used to run on a local Kubernetes cluster. It now runs as one process
next to Docker on your machine, and on Google Cloud as Cloud Run services plus
one small VM. The database behind it starts over with this version, so the old
one cannot be carried forward.

If you installed weft before this version, `./setup.sh` finds the old install
and stops to ask before it goes on:

```
an older weft (the one that ran on a local Kubernetes cluster) is on this machine,
and this version cannot carry it forward. It is going to be wiped: the projects on
your disk are not touched, but their run history, versions and stored connections are.
  Do you want to proceed? [Y/n]
```

If you say yes, it wipes the old install (`scripts/scrub-old-install.sh`) and
carries on with a normal install. If you say no, nothing is touched and nothing
is installed.

What goes:
- The old cluster.
- Every project's run history and versions.
- Your stored connections: you connect your accounts again the first time a
  program asks.
- Every container, volume and image the old weft made, your programs' own
  infrastructure (and its data) included.
- Every named install on the machine (a test cell, say), with its database.
  The question lists the ones it found.

What stays:
- Your project folders. `weft run` in each one registers it again.
- Whether you turned on a public address with `--public-url`.
- The assistant you picked for `weft new`.

If you would rather wipe first by hand, or `./setup.sh` runs without a
terminal to ask on, run `scripts/scrub-old-install.sh` yourself, then
`./setup.sh`. On a machine that never had the old weft, or that was already
wiped, `./setup.sh` is a normal install or update and asks nothing.

**"Member" is now "instance", everywhere.**

What used to be a program's members are now its instances: separate copies of
part of a program, each under its own id. One per person is one way to use
them, one per session another, several per person a third; which person owns
which instances is kept in your program's own database. Every name changed
with it, and the old ones are gone:
- `@per_member` is `@per_instance`, and `@member_filled` is `@instance_filled`.
  Change them in your `.weft` files.
- The `members` catalog package is `instances`, and its nodes follow:
  `CurrentInstance`, `MintInstanceToken`, `WipeInstance`, `ListInstances`,
  `ListInstanceInfra`, `InstanceInfraStatus`, `StartInstanceInfra`,
  `StopInstanceInfra`, `TerminateInstanceInfra`, `ActivateInstanceTriggers`,
  `DeactivateInstanceTriggers`, `GetInstanceValues`, `SetInstanceValues` and
  `InstanceCosts`.
- The headers are `Weft-Instance` and `Weft-Instance-Token`. If your backend or
  frontend sends the old ones, rename them there.
- The `--member` flag is `--instance` on every command, and
  `--all-members` is `--all-instances`.
- A member token is now an instance token: it acts inside one instance of the
  program.

The page is now [programs with instances](docs/src/running/instances.md).

The name "instance" used to mean a named install (a second weft on the same
machine, such as a test cell). That is now called an install: the field in
`~/.local/share/weft/config.json` is `install`.

**weft moves to new ports.**

Weft now answers at `http://127.0.0.1:14111` (it was 9999). Open the dashboard
there, and point anything you configured by hand at it. The VS Code extension
follows on its own unless you set `weft.dispatcherUrl` yourself (if yours
still says the old `http://localhost:9999`, it is ignored and the extension
offers to remove it). The browser
extension remembers the address with each token you saved, so remove those
tokens and add them again.

If you use a Cloudflare tunnel, point it at `127.0.0.1:14112` (it was 9998).

If you want weft on another port, set its variable once when you run
`./setup.sh` (`WEFT_PUBLIC_PORT`, `WEFT_OUTSIDE_PORT`, `WEFT_INTERNAL_PORT`
or `WEFT_POSTGRES_PORT`). Weft saves the ports it runs on in
`~/.local/share/weft/ports.json`, so the port stays moved on later runs and
the CLI and the VS Code extension find it there.
`WEFT_SEAWEED_PORT` moves the object store, and is read on every run.

**A node the worker was running is never run again by itself.**

If a worker went away while a node was running, the next worker used to run
that node again from the top, so an email, a post or a paid call could happen
twice. Now it fails the node instead, saying the worker went away and the node
was not run again. Check what the node did, then re-run from there with
`weft run --seed`, which reuses every node that completed. A node that was
waiting on an answer still carries on when the answer comes, as before.

**Nodes that catch their failures say so with `catchErrors`.**

If you wrote a node with an optional `error` output and `ctx.catch_into_error`,
change it: remove the `error` output from its `metadata.json`, add
`"catchErrors": true` under `features`, and let `run` return its errors as any
node does (`ctx.catch_into_error` is gone). Weft adds the `error` output
itself, and a failure goes there when a program wires it. A node with `catchErrors`
that still declares `error` is refused when it loads. Programs need no change.

**Conversations are kept in a file only.**

The AI nodes (`LlmInference`, `LlmStream`) and `ChatHistoryAppend` no longer
have a `history` input or output. If a program wires `history`, wire
`historyFile` instead: each call adds its turn to that one file and passes the
same file on. If a call gets no file and its `historyFile` output is wired, it
starts a new one. The graph shows each change to the file under "Files
edited" on the node that made it.

**A node changes a stored file with `edit`.**

`ctx.storage(scope).edit(&file, |old| ...)` changes a file in place without
losing another write's change. `replace` still overwrites.
`replace_stream` is gone. Every stored file value now carries a `version`. A
seeded run that would reuse a node whose file was edited since is refused,
naming the node, the port and the file, and offering `--emit` or
`--seed-before`.
