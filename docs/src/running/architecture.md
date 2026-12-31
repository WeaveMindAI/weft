# How the runtime is built

The runtime has four roles, each with one job.

| | What it does | What it never does |
|---|---|---|
| **Worker** | Runs your compiled program | Touch Postgres: it goes through the broker |
| **Dispatcher** | Decides what runs, and answers every request about a project or a run | Run your node code |
| **Listener** | Holds the timers, the open sockets and the subscriptions | Run your node code, or know which project it serves |
| **Supervisor** | Creates and watches the machines and containers your program asked for | Run your node code, or change a project's infrastructure while another supervisor is changing it |

The dispatcher, listener and supervisor, together with the broker, are parts of one
binary, `weft-runtime`, and on your machine one `weft-runtime` process runs
all of them. On a cloud install each is a Cloud Run service of its own,
which scales with its own load and down to zero between calls. Triggers that
keep a connection open run separately, on holders: for how they work, see
[the listener](#the-listener), and for what they cost, see
[what you get](cloud.md#what-you-get). Workers are always
separate: one per program, started by the runtime.

Anything that has to survive a crash goes into Postgres, and every role reads
it back from there.

```mermaid
flowchart TD
    UI["CLI / editor / webhooks"] --> D["Dispatcher"]
    D --> L["Listener"]
    D -->|"run this, hand it this event"| W["Worker: your compiled program"]
    C["Live caller"] --> W
    L -->|"an event"| W
    D -.->|"queued work"| S["Supervisor"]
    D --> PG[("Postgres")]
    L --> B["Broker"]
    S --> B
    W --> B
    B --> PG
```

## Where a run lives

Whether a run survives its worker dying is set by its trigger's `durable` input,
or for a run you start by hand, by `weft run --durable` or `--fast`. For
what it does, go and read [how a run is
kept](../language/triggers-and-routes.md#how-a-run-is-kept), and for when each
kind of run waits for the database, [when a run waits for its
writes](the-journal.md#when-a-run-waits-for-its-writes).

Once a run has written anything, it has one row in the database, and the row
says where the run is: waiting for a worker, running on the worker it names,
parked on a wait with no worker, or ended.

When a trigger starts a run (a caller on a `Route` or a `Socket`, or an event
such as a timer, a subscription or a webhook), the run starts on the worker
that took the call or the event, and its row names that worker from its first
write. Every other run starts as a queued row: a run you start with
`weft run`, a paused run picking back up, a run another worker handed back,
and the setup runs that `weft activate` and `weft infra start` make. The
dispatcher hands a queued run to a worker, which claims it (the row names that
worker from then on) and carries it on from its record.

If the worker is still starting, that is no fault: the run waits 40 seconds
and joins that same start.

If the worker answers that it is busy (its own `503`: its memory is nearly
full, or it is stopping), that costs the run no try. It waits and is handed
out again, for as long as the workers keep answering busy. Each wait is as
long as the run has been turned away so far, at least 5 seconds and at most
a minute.

If the workers keep that up for longer than the install's alert delay
(`alert_after_minutes`, 5 minutes by default), `weft status` lists it under
`waiting on weft:`, ending in ``this project's worker has answered busy for
<time> (memory full); raise its memory (`weft workers set --memory
<size>`)``, and on Google Cloud the install sends an alert email. The line
goes away once none of the project's queued runs is still waiting on its
workers (answered busy, refused, or not reached at all) and a run of the
project has since left the queue: either the last one that was waiting
(it reached a worker, it ended, or you cancelled it) or one started after
the last failure. Changing the project's worker settings clears it too, and
tries every queued run again from the start.

Whether an answer counts as a refusal depends on who gave it:

- The worker: any error it answers other than its busy `503`.
- The platform, answering in the worker's place: any `4xx` except `404`,
  `408` and `429`. A `404`, `408`, `429` or `5xx` from it is no answer.
- Google Cloud, when weft asks it to create the worker: a `400`, `401` or
  `403`. A `429`, a `5xx` or a timeout is no answer.
- weft itself, when the project's worker settings together are a shape no
  platform could run.

The run is handed out again 5 seconds after the first refusal and 20
seconds after the second, and the third cancels it, with a reason naming
who said the last no: `its worker refused it 3 times: <error>`, `the
platform refused weft's calls for it 3 times: <error>`, or `its project's
worker settings kept it from any worker 3 times: <error>`. The `<error>`
says what the last no was: the worker's or the platform's status and
answer, or which worker setting no platform could run. If nothing answers at
all, the run is handed out again 5 seconds later, then 20. If the third
try gets no answer either, the run is not ended: it stays queued and waits
until a worker of its project comes alive or a build of the project
registers, and then its tries start over. Either way, `weft status` shows
the error under `waiting on weft:`. If you change the
project's worker settings (`weft workers set` or `reset`), every run still
queued is handed out at once, with its tries forgotten.

If a trigger starts a fast run and its worker dies straight away, the run may
never show up in `weft runs`, because a fast run's record trails a few
milliseconds behind it and may not have reached the database yet.

## Where a call goes

If a caller uses the project's own address, it reaches your program's worker
straight, with nothing of weft's in between. On your machine the worker running the project's current program
opens the project's own port itself, so `http://127.0.0.1:14200/cards` is the
worker answering. For how that port is picked, go and read [answering on a
URL](../language/triggers-and-routes.md#answering-on-a-url). On a cloud install
each project is a Cloud Run service of its own, open to every caller, and that
service's address is the project's address. A `weft domain add --for api`
domain sends its calls straight to that service. `weft activate` prints the
address, and `weft status` shows it. For how a browser opens a socket on a
route that checks callers, go and read [answering on a
socket](../language/triggers-and-routes.md#answering-on-a-socket).

The address an install shares between its projects (`/connect/local/<project id>/...`,
the tunnel's hostname, the install's own domain) still works: the dispatcher
picks the project by the id in the address and the program by the route, from
routes it holds in memory, and passes the call on. It adds headers giving the caller's address and
the `Host` they sent, and the worker trusts those headers only
when the call carries weft's own key. The dispatcher checks nothing else
and writes nothing.

Once a call reaches the worker, the worker does the checking: which route the
call is for, whether its trigger is on, the instance it names and the route's
limits on how many calls it takes, and it asks the broker to check the route's
credentials when the route asks for one. The worker holds the project's routes
in memory, and the broker tells it the moment one changes. Unless the route
asks for a credential or the call carries an instance token (which names the
[instance](instances.md) the call is for), nothing reaches the database before
the run starts.

If a route's trigger is down, however it was taken down, or still being set
up, the worker answers `503` with a `Retry-After` at once, so a client that retries
gets through once the trigger is on. When a new version of the program takes
over, on your machine weft starts the new version's worker first. Once that
worker is up, the old one hands it the project's port still open, so no
caller is refused or kept waiting while it moves. The old worker keeps the
runs it has and the calls it was already answering, and stops once it has
nothing left to do. If the old worker cannot hand the port over, because an
older weft built it for example, it closes the port and the new one opens it
again. Callers are then refused for the instant between the two.

If the new version's worker cannot start, or cannot take the port, the port
stays with (or goes back to) the old worker, the project keeps answering on
the version before, and `weft status` says why. The port changes hands even
while your nodes keep every thread of the old worker busy. A caller that had
been taken on by the old worker by then is still answered there once a thread is
free. After a minute with none free, its connection is closed, and it has to
call again.

If the old worker gives weft no answer at all, weft goes on asking it. As soon
as it answers, or is killed because it hangs, the new worker takes the port.

On your machine, weft tells a worker that hangs from one that is only busy by
asking it. Each worker answers weft on a port of its own, from a thread your nodes
never run on, so it answers even while a node has every other thread
busy, and it goes on answering after it was told to stop, until its last run
has ended. weft asks every 30 seconds. When a worker gives no answer, weft asks
it again every 5 seconds, and kills it after six questions in a row with no
answer, so a worker that hangs is gone after about a minute at most. Its
durable runs carry on in another worker and its fast runs end. If the project's own worker was the one that hung, another
takes its place at the same address. If a worker does answer, weft never kills
it for being slow, however long its runs last.

If your nodes hold every thread of a worker for a minute or more, by computing
without a pause or in a loop that never ends, the worker is stuck: it still
answers weft, and none of its runs move. weft cannot tell a long computation
from an endless loop, so it leaves the worker alone, and `weft status` shows it
with its process id and for how long. If it is computing, it goes on by itself
once that is done. If it never ends, fix the node and run `weft resync`: the
new version takes the project's calls at once. If you want the stuck worker
gone, `weft stop <run>` each of its runs you do not want carried on, then
`kill -9 <pid>` with the id `weft status` gave you. Its other durable runs carry
on in another worker, and its fast ones end.

If a route still belongs to another version of the program than the one at
the project's address (a new version is taking over), the call gets the same
`503` and `Retry-After`, and lands on the new version once it holds the
route.

## What happens when an event arrives

When a timer fires or a subscription delivers something, the listener holding
it hands the event straight to the worker of its project, through the same
door callers use: the worker checks whether the trigger takes work now and
the trigger's limits, and works out what the run reads. If the trigger is
down and set to hold what arrives (for those settings, go and read [taking
triggers down](lifecycles.md#taking-triggers-down-three-questions)), if it is
past its limits, or if what the run
reads is not ready (its
infrastructure is down, its instance has not given a value it needs), the
event waits in the trigger's queue, and the dispatcher hands it over again
once it can run. Otherwise the
worker starts the run as a fast or durable run, whichever its trigger asks
for, and writes what happens into [the journal](the-journal.md) as it goes.

A submitted form or a provider's push arrives at the install's own address. The
dispatcher reads the signal's row, which says whether the event starts a run
or answers one that waits, and asks the listener nothing. If it starts a run,
the dispatcher hands it to the worker the same way. If it answers a run that
waits (a form, a person's reply), the dispatcher resumes that run. If you
send an event to the address of a route or a socket without `/connect` in
front, it is refused with a message naming the address to call: a route
answers its caller live, so it only runs when it is called there. When the
listener cannot reach the worker (the project has no address now, the call
fails or goes unanswered), the event waits in the trigger's queue the same way.

A trigger's queue holds up to 1000 events. If an event has to wait and the
queue is full, nobody takes it, and whoever handed it over is told so. What
happens to it then depends on where it came from:

- If it is a form somebody submitted, the sender gets a `503` whose body says
  the event was not taken because the trigger's queue of waiting events is
  full, and to send it again later. A call to a route never waits in this
  queue: its caller is answered live.
- If it is a provider's push, every trigger the push feeds is offered it
  before the provider is answered. If any of them did not take it, the
  provider gets a `503` whose body says how many did not and why, so it sends
  the push again. The triggers that took it the first time recognize it then
  (see [a provider's push](#a-providers-push) below), and only the others
  start a run.
- If its trigger remembers how far it has read (a polled feed, a watched
  folder, a stream that numbers its items, an event stream whose events carry
  an `id`), the trigger stays where it was, and weft asks it for the event
  again as soon as the queue has room: a polled feed is polled then, a
  watched folder offers the change again, a stream is asked from the last
  item it handed on. This happens once each time room appears after the
  queue was full, however many events left it. Until the asking has reached
  the trigger, its row in the database says it is still owed. So if the
  asking gets lost (the process holding its connection is restarting, say),
  it is made again: by that process the next time it looks at what it holds,
  or by the dispatcher the next time it looks at the queues, which it does at
  once when it knows an asking failed. And whatever happens, the event is
  offered the next time the trigger looks anyway: at its next poll, at the
  next change in the folder, at its next connection. Nothing here runs on a
  timer, so a full queue never keeps an idle install awake.
- If it is a timer's tick, that tick is skipped. A repeating timer moves on to
  its next moment; one set for a single moment does not fire.
- If its source cannot be asked again, the event is lost, and the listener's
  log says so (`weft daemon logs` on your machine; on a cloud install, [the
  holders' logs](cloud.md#when-something-goes-wrong)). That is a WebSocket's
  message, an item of a stream with no numbers, an event-stream event with no `id` of its own, the first event
  of an event stream that had sent no `id` yet (there is nothing to ask again
  from), and an event of an event stream whose source numbers its events but
  does not keep them (for how weft finds that out, go and read
  [server-sent events](../nodes/triggers.md#server-sent-events)).

### A provider's push

A provider does not wait long for its answer. Slack gives up after 3 seconds
and sends the push again, and a provider that keeps getting late answers
stops sending. A worker that is asleep takes longer than that to start, so
the dispatcher does not make the provider wait for it.

It offers the push to every trigger it feeds at the same time, so a slow one
holds back none of the others. It waits for the workers until 2 seconds after
the push arrived, then answers the provider. Before the offer, the broker
checks the push's signature and the listener says which triggers it feeds;
both normally take milliseconds, and neither is cut short: if one of them is
slow, the answer is late by as much. When the 2 seconds are up:

- If a trigger's worker has already said what became of the event (a run
  started, or the event had to wait), nothing more is written for it.
- If a trigger's worker has not answered yet, the dispatcher puts the event
  in that trigger's queue and answers `200`: the event is in the database, so
  it is safe. The offer that was already on its way to the worker carries on.
  When the worker answers that the run started, the event leaves the queue.
  While that offer is going, nobody else hands the queued event over, so the
  slow worker and the queue never start two runs of it, for a fast run
  either.
- If that trigger's queue is full, the provider gets the `503` described
  above.

If the events ahead of it in the queue are still waiting, they go first as
usual, and the new one waits its turn behind them.

If the provider sends the same push again while the first copy is still in a
trigger's queue, that trigger is not offered it a second time. The dispatcher
sees the copy in the same read it already makes for every event, and answers
`200`.

If the provider sends it again while the first copy is still on its way to
the worker and in no queue (the queue was full when its 2 seconds ended, say),
the worker answers that it is already being handed that event. That is no
proof the event is kept, so the dispatcher waits out the 2 seconds and then
looks once: if the event is in the queue by then, or its run is recorded, it
answers `200`, and otherwise `503`, so the provider sends it again.

When an event that was queued this way leaves the queue, the same offer hands
over whatever queued up behind it.

If the dispatcher stops after it answered `200` and before the worker did
(a crash, or a cloud instance going away), the event stays in the queue. Its
hold runs out after 30 seconds, and the dispatcher's next look at the queues
hands it over again. Putting an event in a queue books that look, so an
install that went to sleep is woken for it. In that case the event waits
about 30 seconds, plus the time the install takes to wake.

Whoever handed the event over keeps its call to the worker open until the
run ends, so the platform counts the run as work: Cloud Run keeps giving the
worker CPU, and a local install does not stop it as idle.

An event can be handed over twice. A listener that dies right after handing
one over, before it wrote down how far it had read, offers the same event
again when it is back. A provider whose push got a `503` sends it again too.
So every event that can be told apart gets a name: a timer's moment, a polled
item's id, a file with the size and time it was found at, a stream event's
`id` together with what the event says, an item's number on a stream that
numbers them, a provider's push by the id the provider gave it. The id of the
run comes from that name, and the same event always asks for the same run.

A push from a service that declares no id for its events (`eventId` in its
[events recipe](../connections/events.md)) is named after what it says
instead: its body and its named fields. Two such pushes that say exactly the
same count as one event when they arrive in the same five minutes of the
clock (the slices start at :00, :05, :10 and so on), which covers a provider's
first retries, and as two events otherwise. So a retry that crosses the edge
of a slice starts a second run, and two real events that say the same thing
inside one slice start only one.

If the trigger is `durable`, the run starts once per event: a durable run is
written to the database before the worker accepts it, so the second hand-over
finds the run already there and starts nothing. An event still waiting in the
trigger's queue is recognized the same way. A fast run is written down only
after it started, so a second hand-over is recognized only while the first run
is still going on the same copy of the worker. A fast run starts twice when
both of these happen: whoever handed the event over never learned that the
worker took it (it died before noting it, or the worker's answer was lost),
and by the time it offers the event again the first run has ended, or the
offer reaches another copy of the worker. If a run must never happen twice for
one event (it charges a card, it sends a message), make its trigger `durable`.

An event with no name (a submitted form, a stream event that carries no `id`)
is a new event every time it arrives, so if the sender delivers it twice, two
runs start.

## The worker

A worker runs one compiled program and serves many runs at once. The
program is named after a hash of what went into it, such as weft's engine, the Rust
version weft pins, and each node package by its name and its content (never by
where the package sits in the project). So two projects that compile to the
same thing share one program, and every project whose nodes are all the
standard library's, unchanged, runs the same one: the standard worker. A
project built with `--referenced` compiles a program of its own, since it
leaves out the nodes it does not use.

On your machine a worker is a plain process, and it runs in the project's
folder, so its nodes open your files and start your programs the way
anything else you run does. If the project has several folders on this
machine (two checkouts of it, say), the worker runs in the one changed most
recently. Every worker program lives in `~/.local/share/weft/workers/<hash>/`,
where every install on the machine finds it, and one that has to be compiled
is compiled there with your own Rust toolchain. The standard worker is there before any project asks for it:
for the default install, `./setup.sh` downloads it along with the published
CLI when your checkout is exactly a commit CI has built for this kind of
machine, and otherwise (on a branch's install too) the install compiles it
once when it starts. A project with nodes of
its own compiles them, and reuses whatever earlier builds on this machine
already compiled. If you have not installed Rust yet, go and read the
[install page](../start/install.md).

A project's build and a live node test's server each compile in a compile
lane: a compile cache of its own, about 2GB, under
`~/.local/share/weft/worker-target/`, shared by every install on the
machine. Every lane starts from a copy of
`~/.local/share/weft/worker-target/seed/` (one more cache of the same size),
so a project's first build compiles only its own nodes. The seed is the
cache this machine compiled the standard worker in, or, when the standard
worker was downloaded, a copy of the first lane to finish a build: that one
first build compiles everything once. There are four lanes, and a fifth build waits
for one to be free. A project's build says so in the runtime's log (`weft
daemon logs`), `every compile lane of this machine is busy; a build waits
for one`, and a live test on your terminal, `every compile lane of this
machine is busy with other builds; waiting for one (WEFT_COMPILE_LANES sets
how many)`. If you want more builds at once and have the disk, set
`WEFT_COMPILE_LANES` in every shell you run `./setup.sh` from, since each
setup hands the install whatever that shell has, and in the shells you run
`weft test-node` from, since the CLI compiles test servers itself.

A build uses every core, at a lower priority than everything else on the
machine (and, on Linux and macOS, behind everything else for the disk), so
the runtime, your running programs and your editor stay responsive while it
compiles. If you want builds to compete at normal priority, on a machine
that does nothing but build say, set `WEFT_BUILD_PRIORITY=normal` the same
way as `WEFT_COMPILE_LANES`.

If you want to spend less disk, `WEFT_COMPILE_LANES=1` keeps one lane and
the seed. Builds then take turns: when several agents ask for builds at
once, one compiles and the others wait for the lane, then compile only what
the build before them did not already leave in it. A build of a program
this machine already has takes no lane at all, and neither does a run, so
running code is never held up. Two asks for the same program at once, from one
install or from two, are one compile: the second waits for it and uses it.
Each program weft compiles notes which
compiled pieces and which source crates its build used, and after each
build, weft keeps in that lane, in the seed and in the shared source crates
(`~/.local/share/weft/worker-crates/`) only what some program still on this
machine was built from. When a program goes (a project removed, a weft
update replacing the standard worker), what only it used goes at the next
build.

On a cloud install the worker is an image instead, and the `[build.worker]`
section of `weft.toml` says how that image is built:

- `base_image`: the image it starts from, `debian:trixie-slim` unless you
  name another.
- `dockerfile_template`: the path, from the project's folder, to a
  Dockerfile weft uses instead of its own. It has to keep the `{{...}}`
  placeholders weft's own Dockerfile uses, and if it drops
  `{{install_runtime_system_packages}}`, the cloud refuses every program
  whose nodes need a program installed.
- `package_manager`: how your nodes' needs are installed on it (`apt`,
  `dnf`, `apk` or `brew`). weft guesses it from the image's name, so if the
  name does not say Debian, Ubuntu, Alpine, a Red Hat family distro, Python
  or Homebrew, set it, or the build is refused. When you set it, it wins
  over the guess.
- `distro`: which release the image is, written as the key a node's
  `deps.toml` names its packages under (`debian_13`, `ubuntu_24_04`,
  `rocky_9`; for how a key is spelled, go and read
  [what a node needs from the machine](../nodes/packaging.md#what-a-node-needs-from-the-machine)). weft reads the release from the image's
  tag when the tag names one (`debian:bookworm-slim`, `ubuntu:24.04`). If
  the tag names none (`debian:latest`, no tag, an image pinned by digest
  alone), weft does not guess. Nodes whose packages are the same on every
  release still install. If one of your nodes names different packages for
  different releases, the build is refused and tells you to set `distro`.
  If you set it to another release than the tag of an official image says
  (`debian:bookworm-slim` with `debian_13`), weft refuses to load the
  project: delete `distro`, or change `base_image` to that release. If the tag
  is wrong about the image, name the image by its digest alone
  (`debian@sha256:...`) and `distro` decides. weft goes by the last part of the
  image's name, wherever the image is kept: `debian`, `ubuntu`, `alpine`,
  `rockylinux`, `almalinux`, `centos`, `fedora`, `amazonlinux`, `oraclelinux`
  and `python` count as the official images. So if your own registry has a
  `registry.example.com/debian:12` whose `12` is your own numbering, name that
  one by its digest too. `distro` also decides for an image with any other name
  (`acme/debian-tools:12`) and when you set `dockerfile_template`. The fast build that starts from
  weft's prebuilt builder image is only used when the release is known to
  be `debian_13`, so if you pin `debian:trixie-slim` by digest alone, set
  `distro = "debian_13"` to keep it.

If a project sets any of these, the cloud builds an image just for it,
even when all its nodes come from weft's standard library. On your machine the section
changes nothing about how the worker runs, because it runs with whatever the
machine has, but weft still refuses a `distro` that contradicts the image's tag. If your
machine is missing something your nodes need, `weft deps-install` installs
it. If you also deploy the project, leave the section in: the cloud reads
it from this same `weft.toml`.

A worker gets none of the runtime's environment except `PATH` and `HOME`,
so a variable you exported in your shell (an API key, say) never reaches
your nodes. That `PATH` is the one your shell had when you last ran
`./setup.sh`. If you install a program into a
folder that was not on it then, run `./setup.sh` again for the workers to
find it.

If you want to see what a worker printed, it is in
`workers/logs/weft-w-<project id without dashes>-<more>.log` in the
install's folder (`~/.local/share/weft` for the default install), while the
worker runs. weft deletes that file, and the folder the worker keeps its
temporary files in (`workers/scratch/<the same name>`), every time it stops
a worker, whatever the reason. A worker that fails
to start has its last lines in the error instead. For one that dies while it
runs, weft notices the next time it calls it or comes to stop it as idle,
and copies its last lines into the runtime's log (`weft daemon logs`) under
`a worker had ended on its own before weft stopped it`. One still running
but not answering is stopped and started again, with its last lines under
`a worker stopped answering; starting it again`.

If the project has no folder on this machine (none at all, or only on
another machine), its worker does not start, and the error says `project <id>
has no folder on this machine, and a worker on a local install runs in its
project's folder; open the project from its folder on this machine`.

On your machine there is one worker per project, program and worker
settings; changing the project's worker settings (`weft workers set`) starts
a fresh one for the calls that follow. The one at the project's address runs for as long
as any of the project's triggers takes work. Any other starts when a run needs
it and stops after thirty seconds with nothing to do, unless the project keeps
copies warm with `weft workers set --min-instances`. To change the thirty seconds, set
`platform.workerIdleStopSeconds` in the install's `config.json`
(`~/.local/share/weft/config.json`) and restart the daemon.

On a cloud install a worker is a Cloud Run service, run from an image
built in the cloud. Cloud Run starts more copies of it when calls pile up and removes idle ones when it decides to,
down to none, so a project nobody calls costs nothing. If you keep copies
warm with `--min-instances`, those are billed even while idle. If you want to
change how many calls Cloud Run sends one copy at once (`--concurrency`), the most
copies Cloud Run may start (`--max-instances`), or a copy's CPU and memory
(`--cpu`, `--memory`), `weft workers set` changes them for one project. On
your machine none of these four does anything: there is no Cloud Run sending
calls or starting copies, and weft puts no CPU or memory limit on a worker.
If a node of yours talks to something every copy draws on (a
database's connections), plan for as many copies as `--max-instances` allows, plus the
old ones during a change: for what that asks of the node, go and read
[sharing something between runs](../nodes/ctx.md#sharing-something-between-runs).

New worker settings start a new Cloud Run revision. Once it serves, weft hands
it the calls the old settings took and deletes the revisions of the
same program under other settings, so their copies stop and give back what
they held, and each run still on them is handed back the way it is on any stop
([what happens when something dies](#what-happens-when-something-dies)). Which
settings are the new ones is read from what the project has stored, never
from which revision is newest. A revision of another program stays until weft
forgets that program's image. If deleting one fails, it takes no calls and its
copies scale to zero once nothing calls them; the next activation or settings
change deletes it, and weft logs an error naming the `gcloud run revisions
delete` command that deletes it now. The one revision Cloud Run never lets
anyone delete is the service's latest: when a dispatcher copy that still held
the old settings brought them back up after the change, that revision takes no
calls and goes once a later settings change or build replaces it.

On a cloud install, if a run keeps working after its caller has gone (a Route
with `outlivesCaller` that replies and carries on), the nodes it was running
when the caller left finish on that copy, and the rest of the run moves under
a call weft holds open (for how, go and read [how a run is
kept](../language/triggers-and-routes.md#how-a-run-is-kept)). Cloud Run
throttles the CPU the moment the answer goes out, so if those last nodes are
heavy, turn on `weft workers set --cpu-always-allocated true`. With it, the
copy is billed for as long as it is up.

A thing a worker's runs share (`ctx.shared`, such as a pool of database
connections) lives in the worker too: it goes once no run has used it for
five minutes (`weft workers set --shared-idle-seconds` changes that), and at
the latest when the worker stops. For how a node asks for one,
go and read [the ctx](../nodes/ctx.md#sharing-something-between-runs).

A worker keeps, between runs, what its runs read of the program's
infrastructure and connections: where each piece answers, the connections the
broker handed it, and the ones an infrastructure node published. That rarely
changes between runs, so after the first run a call no longer asks the broker
where things answer or for its connections, and starts its run straight away.
Whenever one of those changes (a piece restarts somewhere else, a connection
is replaced), the broker tells the worker, which drops what it kept and asks
again. Two exceptions: a credential weft hands to a single run is never kept, and a
credential that expires is kept only until it is due a refresh.

If a run may need more than an hour on a cloud install, go and read [how a
run is kept](../language/triggers-and-routes.md#how-a-run-is-kept).

## When a worker is full

A worker takes a set number of calls and events at once. Unless you set it,
that is one for every MiB of the worker's memory (on your machine, the
machine's), and never fewer than 64. If you want another number for a project, `weft workers set
--max-runs-at-once` sets it. A run handed to the worker from the queue (a `weft
run`, a resume) is not counted.

If a call arrives while the worker is full, it waits up to 30 seconds
(`--max-queue-wait-seconds`) for a run to end, before any of its body is read.
At most as many calls can wait as the worker takes at once. A call that waited the whole time, or found no room to wait,
gets a `503` saying `This worker is busy right now; try again in a moment.`,
with a `Retry-After`. An event waits the same way, but for 15 seconds at most
however high you set the wait, because whoever hands it over stops waiting for
the worker's answer after 30. One that waited too long goes in its trigger's
queue, where it waits until a worker has room for it.

A full worker, one still starting and one stopping all count as no room, never
as a failure. Only an event the worker refused, or one no worker answered at
all, counts as one, and a few of those in a row stop the trigger's queue. A
stopped queue starts again when the project's worker comes back, as well as on
`weft activate`, a new build or a change of the worker settings. If the event
fails again each time, the worker coming back starts the queue three times at
most: after that only those do, so a program that cannot serve
is not started over and over on an install nobody uses. `weft status` shows the
failure and says so.

If the database falls behind, runs take longer to end (for why, go and read
[when a run waits for its writes](the-journal.md#when-a-run-waits-for-its-writes)),
the calls queued behind them wait longer, and one that waits past
`--max-queue-wait-seconds` gets the same `503`.

The same `503` comes back while memory is more than 90% full, because one run
too many would get the whole worker killed, and every run on it with it. On a
cloud install that is the copy's own memory; on your machine it is the
machine's, whatever is using it. The runs already on the worker carry on. If
you see it often on a cloud install, lower `--max-runs-at-once`. Cloud Run
never sends one copy more than `--concurrency` calls at once (80 unless you
change it), so a lower `--max-runs-at-once` only helps if it is below that. You
can also lower `--concurrency` itself, or give each copy more memory with
`weft workers set --memory`. On your machine, free some memory or lower
`--max-runs-at-once`.

## The dispatcher

It never sees your `nodes/` directory. Your CLI reads your local catalog and
compiles the program before submitting it, so the dispatcher only ever handles
a compiled definition.

The next request may land on another copy of the dispatcher, so it keeps
nothing in memory that another copy would need.

What it does keep is a copy of the rows a call reads every time and that
rarely change: a tenant's routes, the install's domains, a project's worker
settings, which of its infrastructure is up, the connections the install
picked for it and what each instance provides. Every write to those rows makes
Postgres tell every copy of the dispatcher, which drops what it held and reads
it again on the next call, and anything it is about to refuse (no such route,
infrastructure not running) it checks against the rows first. While its
connection that hears those announcements is down, it keeps nothing and reads
every time.

The dispatcher's background work (handing runs to workers, answering what a
program asks of weft, registering triggers) waits on rows in the database, and
Postgres announces each one as it is written. A dispatcher that is up hears
that and starts at once, on your machine and on a cloud install alike. On a
cloud install, where the dispatcher can be at zero, whichever part of weft
wrote the work also calls it to start one.

If you are watching a run in the editor, or waiting on one to end, you hear
about it roughly 10 milliseconds after its rows are written. The broker gathers
which runs got rows and which ended, and tells the dispatcher in one statement
once the write has committed. It announces after the write rather than inside
it, because Postgres makes every write that announces something commit one at
a time, so announcing from inside each write would
line up every write in the database behind the others.

Some work has no write to announce it. A worker that dies just stops
renewing its lease, and only the clock can show that. So the dispatcher
works out the earliest moment a lease could run out, and looks again exactly
then. On your machine that is a timer in the process. Each piece of
background work there also looks on an interval of its own (15 seconds for
the one that notices dead workers, 30 or 60 seconds for most others) in case
an announcement was lost.

A cloud install has no such timer. The dispatcher writes the moment into the
database and books one Cloud Tasks wake for it. When the moment changes, it
books the new wake before it deletes the old one, so a crash at the wrong
time costs one wasted wake, never a missed one.

On a cloud install, if whoever wrote the work cannot reach the dispatcher,
it books a Cloud Tasks wake to call it instead, which Cloud Tasks retries
for up to ten minutes. Until a call gets through, `weft status` lists the
dispatcher under `waiting on weft:`. After ten minutes, the next write for
the dispatcher, or the next part of weft to start, calls it again.

If a piece of background work itself fails on a cloud install, weft books
it again 1 second later, then 5, then 20. If the fourth try
fails too, it stops trying and writes the error to `weft status`, under
`waiting on weft:`. It runs again the next time weft writes work for it,
and once more each time a copy of its service starts, and the line goes
once a try works. That last one is for a fresh install, where Google takes
a minute or two to apply the permissions the install was just given: work
that failed in that window runs again the next time something wakes the
service. Each failed try still answers Cloud
Tasks' call as handled, so the queue does not call it again on its own.
Cloud Tasks only retries a call whose failure could not even be written
down, because the database did not answer. On your machine a failed piece
of background work only logs the error, and runs again at its next
interval or the next write for it.

When a run a worker drives gets an answer or is cancelled, weft announces it
through the install's news (the `weft-news` topic on a cloud install), in
batches. If a batch is refused, weft tries it again after half a second, 2
seconds and 5 seconds, then marks it refused, and `weft status` shows `weft
could not tell the install's news (a cancel or an answer reaching a run a
worker drives); those runs hear of it late` under `waiting on weft:`. Each
time news is written, and when a weft process starts, weft first sends the
new news on its own, so refused news never holds it up, then tries the
refused news again one piece at a time, stopping at the first piece refused
again. The line goes once no refused news is left.

## The listener

One listener serves every project on the install. Each kind of trigger says
what it needs between two events, and the listener does exactly that:

- **A form or a webhook** needs nothing: it is called from outside, and the
  listener only turns the call into a message.
- **A schedule, a delay or a poll** needs a timer. It asks for its next wake,
  and the install's alarm delivers it (a table in Postgres on your machine,
  Cloud Tasks on a cloud install), even across a restart of the runtime.
- **An event the program sends itself** needs nothing either: the dispatcher
  puts it straight in. One sent for a later date waits as a row in the database,
  and the same alarm wakes the dispatcher when the date comes, which moves the
  event into its trigger's queue. If weft has that trigger down (an update, say),
  the event waits with no alarm set, until the trigger is on again, you turn it
  off yourself, or a build without it is registered.
- **A stream or a socket** needs an open connection, so it needs a process
  that stays up between events. weft calls that process a holder, and it runs
  the listener's code. On
  your machine that is the runtime's one process. On a cloud install the
  holders run in a pool, as many as those connections need and none when
  there are none. Each holder claims the triggers it holds, so no two
  holders hold the same one. A claim lasts until its holder lets go, so there
  is nothing to renew: a holder calls weft only when it has something new to
  say, and Pub/Sub tells it when the triggers to hold change. Since claims never run out,
  a holder that crashed would keep its triggers for good, so each holder
  keeps a dead man's switch: a Cloud Tasks check set three minutes ahead,
  which it moves forward every minute. A holder that dies stops moving it,
  the check goes off, and the broker frees everything that holder claimed,
  for another holder to take. A holder that cannot move its check in time
  lets go of everything and exits before the check goes off, so its
  triggers are never handed to another holder while it still holds them. A
  holder that is shut down gives its triggers up at once. How many holders
  run follows how busy they are too. Each holder samples its CPU every ten
  seconds, averages the last minute, and tells weft that number when it has
  moved 10 points from the one it said last, plus once more a minute after
  it took triggers or handed some over, since the old number was measured
  on what it held before. weft adds up the numbers of the holders that hold
  triggers (a crashed one counts until its dead man's switch frees them, since that
  work still needs a holder) and runs as many holders as the sum needs at
  50% each, never fewer than one per 200 triggers and never more holders than
  triggers. It stops none while triggers are on their way from one
  holder to another, or while a holder that took some has not said its new
  number yet. A holder whose average reaches 70% hands part of its triggers
  over, keeping as many as should bring it back to about 50%, and takes no
  new ones until it says less than that. A holder weft started for the load
  holds nothing at first, so once it has said its number, the first holder
  over 50% to notice hands it the triggers that bring it nearest 50%, at
  least one; the broker gives them to that spare alone, so two holders never
  pile their work onto one spare.
- **An event subscription** needs a holder only when it dials out to the
  service. On a cloud install, when the service can push the subscribed events
  for one account, weft subscribes with the service instead and renews that
  on a timer, so nothing stays open for it. A subscription to every account
  of your app always dials out.

If the wake of a schedule, a delay, a poll or a subscription renewal keeps
failing (the broker or the service does not answer, or the event it picked
up cannot be handed on), the alarm delivers it again, waiting longer each
time. The listener gets 20 tries at it, and a delivery uses one only when it
gets an answer other than a 5xx: one with no answer at all (the listener
down) or a 5xx (from the listener or from something in front of it) uses
none. After 20 failed tries the listener gives the trigger
up and stops waking it, and its node shows `its wake failed each of the 20
times the listener handled it, the last with: <error>`. If the last one did
what the wake was for but could not set the wake after it, the node shows
`its wake was handled, but the wake after it could not be set on the last of
the 20 times the listener handled it, so nothing wakes it again: <error>`
instead. On your machine the 20 tries take about an hour when the listener
answered every one, and up to about 95 minutes when an outage had already
stretched the wait between tries to its longest, 5 minutes. On a cloud install the count is `wake_attempts` in
`deploy/terraform/gcp/variables.tf`. If the broker answers that only a
person can fix the trigger's connection (it is gone, it needs reconnecting,
or the service refused what was asked, a missing permission for instance:
a 400, 404, 409 or 410), the trigger is given up at once.

A trigger that keeps a connection open (a socket, a stream, an SSE
subscription, a service's events, a webhook subscription it keeps renewed)
retries on its own when that connection fails, and its live panel shows
`reconnecting since <time>: <error>` meanwhile. If the failure is one only a
person can fix (the same broker answers, a credential refused right after it
was fetched, or a setup error that would fail the same way every time), it
stops instead: its live panel shows `stopped: <why>`, and the reason stays on
its node. A service that is busy or limiting how often you call it is still
retried.

If you want a stopped or given-up trigger back, fix what stopped it and
register it again. If it was its connection, reconnecting that connection is
enough: weft brings back every trigger that uses it, the ones that keep a
connection open included. If it was anything else (say, a setup error),
fix the cause and register it again: if `weft status` then shows
the trigger as behind, `weft resync` does that; if not, run `weft deactivate
--trigger <name>` and then `weft activate --trigger <name>`. `weft activate`
alone does not bring it back, even with `--trigger`, because the trigger
still counts as on.

A trigger that acts as one of your connections keeps that connection's
credentials for as long as it is registered. If you reconnect the
connection, rotate it or remove it, weft registers again each trigger that
uses it and that no holder holds, and tells the holders to drop what they
kept for it, so nothing goes on with the old credentials. A token refresh
does neither: what was kept already says when it stops being good, and is
fetched again before then.

If you want a new kind of trigger, you only write listener code: the listener
is the only role that tells kinds apart.

## The supervisor

It applies your infrastructure and watches whether what it created is
healthy. Each piece of infrastructure your program asks for (a database, a
model server) is a unit: on your machine a set of Docker containers, on a
cloud install a Compute Engine machine of its own, with its disks and GPUs.

Two supervisors changing the same project at once would overwrite each other,
so before it changes anything a supervisor takes an exclusive lease on the
project. It keeps renewing that lease while the work runs, and if it expires
another supervisor picks the project up. When a supervisor takes up
projects, it takes the ones with something due now first (a command waiting,
a retry whose moment came).

Inside the one supervisor that holds a project, the work on different copies
runs side by side: three instances started together come up together. Work on
the same copy runs in the order it was asked for, so a stop asked after a start
waits for that start.

A supervisor can still die between changing something and recording that it
did. The next one works out what to do from what is actually running, rather
than trusting the record.

On your machine the supervisor looks at the health of what it runs every
thirty seconds. On a cloud install nothing looks while everything is fine, so
infrastructure that runs fine costs no look at all and lets the rest of the
install sleep: the agent on each machine watches its unit right there, for
free, and asks for a look when how the unit stands changes (a container
stopped, a check started failing or passing again), and Compute Engine's own
record of a machine stopping or failing asks too. Once something is not fine,
the supervisor's next look is booked for the exact moment it needs one, such
as when a unit that stopped being ready would count as flaky. The node's
health rules decide what the supervisor does about an unhealthy unit; with
none written, it takes down the triggers that depend on it and brings
them back once it is healthy again. If a rule's action fails, it is tried
again after 5 and then 10 seconds. At the third failure the supervisor gives
up on it and `weft status` lists it under `waiting on weft:`. It tries again once
the units report a change, once they are all healthy, once you start, stop,
upgrade or terminate the project's infra, or once you run `weft infra look`.

The supervisor's own pass over a project can fail too: it could not look at
the project's health, could not delete what the host still holds for copies
that are gone, or ran a command and could not write down how it ended. If
it could not list what the host holds (an error starting `could not list
what the host holds to delete what its gone copies left`) or could not read
which projects it owns (`could not read what it owns to look at its
health`), the whole pass fails, and every project it holds counts a failed
pass. `weft status` shows it under `waiting on weft:` as `weft's supervisor
could not get through this project's infra`. On your machine the line ends
`(tried again at the supervisor's next look)`, and the supervisor never
gives up: its next look tries the project again. On a cloud install the supervisor tries the project again 5 seconds
after the first failure and 10 seconds after the second, and the line ends
with how many passes failed in a row and when it tries again, for example
`(failure 1 in a row; tried again in 5 s)`. At the third failure the
supervisor stops trying, and the line ends ``(failed 3 times in a row, so the
supervisor stopped trying; `weft infra look` tries again)``. A pass over
the project that goes through starts the count again from zero, and so does
a `weft infra look`, which gives the project a fresh round of three tries. The line goes once a pass over the project works.

When a project is removed, the supervisor deletes what the infra host still
holds of it, disks included. A removed project has no status of its own, so
if that fails, every project's `weft status` shows it under `waiting on
weft:` as `weft's supervisor could not delete what the infra host still
holds of removed projects (their disks included)`. The error names each
removed project, what went wrong, and what happens next. On your machine it
ends `(tried again at the supervisor's next look)`. On a cloud install the
supervisor tries again 5 seconds after the first failure and 10 seconds
after the second, and at the third the error ends `(failed 3 times in a
row, so the supervisor stopped trying; its next pass tries again)`. From
then on every pass of the supervisor tries again, and `weft infra look` in
any project starts one. The line goes once the host holds nothing of any
removed project.

A command (a start, a stop, an upgrade) whose run or whose ending keeps
failing would be taken up again forever, so the supervisor gives it up once
it has taken it up 3 times without it ending. This holds on your machine
too. The command ends failed with `the supervisor took this command up 3
times and it never ended (its run, or the write of how it ended, kept
failing), so it gave the command up; issue it again`, the commands it was
holding back go ahead, and `weft status` lists it under `waiting on weft:`
until the ending of a later infra command of the project is written. If you
want it done, fix the cause and issue the command again.

## The broker, and who may talk to what

Only the dispatcher and the broker hold a database connection; the listener,
the supervisor and every worker go through the broker.

Each of those processes keeps one WebSocket open to the broker, and every call
it makes rides that one connection, numbered and answered in whatever order
they finish. A call the broker holds until something happens (new journal
rows) costs nothing while it waits, so a worker takes one seat at the broker
however many calls its runs hold open, and a call whose caller stops waiting
is dropped at the broker too. The broker also pushes down the same connection
the changes a worker keeps a copy of (see [the worker](#the-worker)), and,
for a run the worker drives, its cancel and every answer handed to it. A
connection with nothing to do for a minute closes, and opens again on the
next call, so an idle process holds nothing open at the broker, except a
worker. A worker driving runs keeps its connection open, to hear their
cancels and answers, and an idle one reports to the broker every second
(that it is alive, and how many runs it drives), so its connection opens
again within a second of closing. On Google Cloud a connection is cut after
an hour, the most Cloud Run lets one request last, and the broker says so
when it opens. A busy worker opens a second connection once the first is 30
minutes old (or, if it was idle then, as soon as it gets busy), and moves
over once the broker answers on it. The first connection keeps delivering until then,
so the worker misses nothing and does not have to read the database again to
catch up. A worker whose runs all only wait (on a person's answer, or on the
next message from a caller on a socket) opens no new
connection, because a broker copy that has not met that worker may read the
database to check who it is. Instead, once its connection is within a
minute of the cut and its runs only wait, it stops the way it does when
Cloud Run stops it. The runs that can pause are
handed back for a fresh worker to carry on, the others end with a message
naming the limit, and the worker exits, so the next request starts a new
one. When the connection breaks, it comes back by
itself: a call not yet sent goes out on the new one if it is back within the
call's wait. Past that, or when a sent call got no answer, two kinds of call
are made again because doing so is safe: a batch of records (a batch that
arrives twice is stored only once), and a read of a run's history. A call the broker says it could not even start
(every one of its database connections busy) is sent again too, since nothing
of it ran. Any other call fails the way a request whose connection reset
does, since it may have landed. Uploads and downloads of files stay ordinary
requests, so a big file never holds up the calls behind it.

The broker checks every request. The caller proves who it is with a token its
platform gave it: on your machine, one the runtime signed when it started the
worker; on a cloud install, one Google signed for the account the caller
runs as, weft's own or the program's. The broker works out from that token
whose install the caller belongs to and which role it plays, and it checks
that the caller may touch what it asked for. Your
program's worker runs node code that anyone may have written, so weft gives it no
database connection, and the broker lets it touch its own project only. On
your own machine that is no wall: the worker runs as you, and can read
whatever you can, the install's `secrets.env` included.

The broker also handles storage and connection work, including OAuth exchanges
and subscription setup. Your worker calls providers itself, so a slow provider
never holds up the broker for everyone else.

### The key the install's API asks for

The API the CLI and the editor talk to (registering projects, building,
running, connections, infra) asks every caller for an operator key, on your
machine as on a cloud install. It also sends no CORS headers, so a web page
open in your browser can neither send it a key nor read what it answers.

On your own machine you never log in, though. When the install is set up it
makes a key of its own, `WEFT_INSTALL_KEY` in its `secrets.env`, a
file only your user can read (`~/.local/share/weft/secrets.env` for the
default install; `weft daemon which` prints another install's folder). The
CLI reads it from there whenever it calls an install on this machine,
whatever the target is called, so `weft login` refuses one: there is
nothing to log in to. The editor gets the
key by asking the CLI (`weft target key`). If you call the API from a script
of your own, send `Authorization: Bearer <that key>`; without it, or with a
key the install does not know, the answer is `401` with ``unauthorized:
this install takes an operator key; for a target, `weft login <target>`;
for this machine's own install, the CLI sends the key in its secrets.env,
which `./setup.sh` writes``.

If you call a cloud install with a key it does not know, it counts that
against the address you call from. After 30 of them in one minute, every
call from that address gets `429` with `Retry-After` until the minute ends,
even one with a right key, so a key cannot be found by trying. A key the
install knows is never counted. Calls from the install's own machine are
never counted either, so a script of yours with an old key cannot lock the
CLI or the editor out of a local install. This count is kept apart from the one for wrong tokens on the
addresses other people call, so neither blocks the other.

This key lives in `secrets.env`, not in the install's database, so `weft
token ls` does not list it and `weft token revoke` cannot retire it. If you
want a new one, delete its line from `secrets.env` and run `./setup.sh`
again. The keys you mint with `weft
token mint-operator` are rows, and those you can list and revoke.

The addresses other people call check their own credential instead, and
answer any origin: a fire URL checks the token inside it, the browser
extension sends its signal token, a frontend's calls carry the frontend's
token, and a route asks for whatever its auth says. For the rest of the boundaries, go and read the [security
policy](https://github.com/WeaveMindAI/weft/blob/main/SECURITY.md).

## What happens when something dies

A worker that dies takes its fast runs with it. The exception is a run that
paused: every node still running in it was waiting (on a timer, a form, a bus
or a stream), each saved its state, and its whole record was written before it
let go, so a new worker picks it up when the wait ends. That exception does
not hold for a run that cannot pause (a caller still on the line, or
`recorded: false`): such a run holds its worker instead. Nobody can
tell which of a fast run's nodes ran after the last row that reached the
database, and running it again could repeat them, so a fast run whose worker
died ends cancelled and is not run again, with this reason: `the worker running this run went away; a fast run lives in its
worker's memory, so it is not run again (make its trigger durable for a run
that survives its worker)`.

A lost fast run is not marked cancelled the moment its worker dies: the
dispatcher notices and ends it. Every worker reports that it is alive through
the broker once a second, and counts as gone 15 seconds after its last report.
The dispatcher ends a run once its worker has been gone for another 15
seconds, and it looks again exactly when the first such worker's extra 15
seconds run out, so a fast run ends about 30 seconds after its worker last
reported. Its journal holds what reached the database
before the worker died.

A worker whose runs are all only waiting on something outside them (a
person's answer while the run cannot pause, or the next message of a caller
on a socket) stops reporting, so the database is not woken every second for
a wait that can last hours. Its last report says it is alive until the first
of those waits would give up, plus 15 seconds. A wait on a person gives up
when its `holdSecs` runs out, unless a caller is on the line. A wait while a
caller is on the line, and a wait for a caller's next message, have no time
limit of their own, so the worker's last report covers it until the
run's hour ends or the route's or socket's `maxSessionSecs` runs out (the
longest one connection may stay open; unset, there is none), whichever
comes first. On your machine a run has no hour limit, so for a route or
socket without `maxSessionSecs` the worker keeps reporting every second. The
worker reports again as soon as one of its runs moves (that first wait
giving up included) or a new run comes, saying again how long it is alive
for. The answer or the cancel that ends
the wait is written by the dispatcher, which also tells the broker copy
holding the worker's connection, without going through the database (on
Google Cloud, over Pub/Sub). That broker copy stays up for the length of the
wait, and pushes the answer or the cancel down the worker's connection, and
only then does the worker read it. Nothing else reads while a run waits: the
worker read its answers once as the run started waiting, and the broker
reads only for the calls a worker makes. So the database sleeps for as long
as the run waits, and wakes for the answer, the cancel, or the run's end,
or when the connection breaks, after which the worker reads once, for all
its runs together, to catch up. On Google Cloud such a wait lasts at most until the worker stops before
its connection is cut, within the hour (see [the
broker](#the-broker-and-who-may-talk-to-what)). If the worker dies during the wait, its
runs are ended (or carried on, if durable) about 30 seconds after that
first wait would have given up.

In that same check, a durable run whose worker died is queued again, and the
dispatcher hands it to another worker at once, which carries it on from its
record. A node that had started but not finished is failed on the new worker
rather than run again, apart from a node that saved a state, which runs again
from its last save, and some pure nodes. For which ones, and what to do about
a failed node, go and read [surviving a
restart](../nodes/durable-execution.md#when-the-worker-dies-mid-run).

On a cloud install, when Cloud Run replaces a worker or scales one away, it
sends the worker `SIGTERM`, the signal that asks a process to stop on its own,
and kills it 10 seconds later. Every run on the worker then leaves it if it
can:

- A run that can pause starts no new node. Once each node it is running has
  ended or is waiting inside the run (on a bus, a stream or a yield), it
  pauses: every waiting node saves its state, its record is written whole,
  and it is handed back, so another worker carries it on straight away, buses
  included. A node still running 5 seconds after the `SIGTERM` is stopped
  where it is, and the next worker treats it as if the worker had died: it
  runs again from its last save if it saved a state, and is failed otherwise.
- Two kinds of run cannot pause: an unrecorded run, and a run whose caller is
  still on the line, whatever its route's `outlivesCaller` says. Each keeps running,
  starting new nodes as usual, until the platform stops the process. If it has
  not ended by then, that is the same as its worker dying: a fast run ends
  cancelled, and a durable one is carried on by another worker. An unrecorded
  run that nothing had written down yet leaves no trace.

At the same moment the worker stops accepting connections. A call that was
already in, but whose run had not started yet, gets a `503` saying `this copy
of the program is stopping; try again in a moment`, so the client can retry
and reach another copy.

If you restart the daemon on your own machine, the new daemon sends the same
`SIGTERM` to every worker the old one left running and forgets each once it
has exited, so their runs go the same way, with one difference: there is no
time limit here, so a run that cannot pause is finished where it is. Only a
worker that [hangs](#where-a-call-goes) is killed.
When the new daemon sets up a project's own address again, the old worker
hands the project's port to the new one first, the same way a new version
takes over. The old worker starts the run of every caller it had already taken
before it stops, for up to a minute, and only then do the 5 seconds its running
nodes get begin. A worker started by weft 0.2.296 or older cannot hand its port
over: it is told to stop and killed 10 seconds later, which ends a run on it
that cannot pause. If you update [with `weft maintenance on`
first](cli.md#updating-weft), no run is left on it by then. If you would rather not wait for an old worker to exit,
`kill -9 <pid>` stops it now, and the runs still on it end as if it had
died; the daemon's log (`~/.local/share/weft/runtime.log`) names each such
worker with its pid.

If a worker cannot get a batch of records written, the runs in that batch end
failed, except a durable run whose batch got no answer at all, which is handed
back to another worker (for both, go and read [when a write of the record
fails](the-journal.md#when-a-write-of-the-record-fails)).

If a worker freezes or loses its connection to the broker, it stops reporting,
and its runs go the way a dead worker's do: about 30 seconds later a durable
run moves to another worker and a fast run ends. The run's row carries a
number that goes up every time a worker takes the run or loses it, and the
broker refuses any write made under another number. So from then on the frozen worker's writes to that run
are refused, and it drops the run.

If a dispatcher dies while it hands a queued event to a worker, the event
stays in its trigger's queue. The dispatcher had marked it as held for 30
seconds before calling the worker, and it marks it again every 10 seconds for
as long as the hand-over runs, so no other dispatcher takes the event in the
middle. The marks are stamped and read on the database's clock, so two
dispatchers whose own clocks disagree still agree on who holds the event. If
one of those renewals cannot be written, the next one, 10 seconds later, is
still inside the 30; only two in a row stop the hand-over. Once a mark is 30
seconds old with nobody renewing it, any dispatcher hands the same event over
again, the events behind it still waiting their
turn. If the worker had already started the run, it is recognized the way
[an event handed over twice](#what-happens-when-an-event-arrives) is; if the
worker is still deciding on the first hand-over, it says so and the event
stays in the queue for a later try. A dispatcher takes an event off the queue
only while its own mark is the one on it. Nothing checks the queue on a timer
while it is empty: the look at the end of those 30 seconds is booked only when
an event is held.

## Running it somewhere new

If you want weft on another platform, write a crate that implements the traits below, from
`crates/weft-platform-traits`: everything that depends on where weft
runs sits behind one of them.

| Interface | What it answers |
|---|---|
| `Runner` | How a program's workers are started and reached |
| `InfraHost` | Where infrastructure units run, and how they are watched |
| `ImageBuilder` | How staged source becomes a worker (a program on your machine, an image on a cloud install) or an infrastructure image |
| `MachineNeeds` | Which of the things a program's nodes need are missing on the machine its workers run on, and what the refusal tells the person to do about them |
| `Alarm` | How a wake set for later is delivered |
| `CallerIdentity` | Who is calling an internal endpoint |
| `IdentityTokens` | How a role proves who it is to another |
| `FrontendHosting` | Where a project's frontend runs, when the install hosts it |
| `DomainHosting` | What stands in front of the install's own domains and holds their certificates |
| `HolderPool` | How many holders run, for the triggers that keep a connection open |

`CallerIdentity` and `IdentityTokens` live in `crates/weft-process`, because a
worker uses them too.

Files go through one more trait, `ObjectStore`. If your platform's store
speaks S3 and you can hand it a key pair, you implement nothing: the S3
client (`object_store_for`) talks to it, the way it talks to SeaweedFS on your
machine. GCP has its own (`GcsObjectStore`), because it reaches Cloud Storage
as the runtime's own service account and has Google sign the links, so no key
exists for an organization's policy to forbid.

Two platforms exist: `weft-platform-local` (your machine: workers as
processes; infrastructure, the database and the object store in Docker) and
`weft-platform-gcp` (Cloud Run, Compute Engine, Cloud Build, Cloud Tasks). The
install's config names one, and `crates/weft-runtime/src/platform.rs` is the
one place that reads which.
