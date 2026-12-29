# weft-e2e: Layer-4 end-to-end tests

A test is plain Rust that prepares a fixture, drives it through the dispatcher's
public API exactly as the outside world sees it, and asserts. Gated behind the
`e2e` feature (off by default), so `cargo test --workspace` compiles but runs
none of it.

## Run

Always through the runner:

```bash
scripts/run-e2e.sh                          # every test
scripts/run-e2e.sh live_chat loops          # every test in these files
scripts/run-e2e.sh live_chat::websocket_echoes_with_turn_counter   # one test
scripts/run-e2e.sh --failed                 # the tests that did not pass last time
scripts/run-e2e.sh -j 8                     # 8 tests at once instead of 4
scripts/run-e2e.sh --keep-going             # keep going after a failure, to see them all
scripts/run-e2e.sh --clean                  # only remove what failed runs kept
```

The runner tests the install of the checkout you run it from: the default
install on `main`, the branch's own install anywhere else (what `weft daemon
which` names). It brings that install to current code once (`setup.sh --cli
--daemon`), builds the one test binary once, then runs every TEST on its own,
side by side, longest first (by how long each took last time). The build is
the one `cargo nextest run --workspace` makes, with this crate's `e2e` feature
on, so if you ran the unit tests first it compiles this crate and nothing
else. Everything a
run keeps lives in the install's own folder, under `e2e/` (for the default
install, `~/.local/share/weft/e2e/`): each test's output lands in
`e2e/run/<file>::<test>.log`, and the summary prints one line per test with
how long it took.

If you want more tests at once, raise `-j`. Everything runs on your machine,
so past a point that only makes each test slower: watch the
per-test times in the summary grow when you raise it. The default is 4,
because tests started failing under load at more, and other worktrees may be
building beside you.

If you want to know where a slow test spends its time, read its log: every
`weft` command it ran and every wait it sat through is a line of its own
(`[e2e] 38.3s: weft infra start`, `[e2e] waited 4.0s for: run ... to
reach a terminal status`).

If you want to know what happens when something fails: the test keeps what it
made (its projects, its cell if it had one), the runner stops starting new
tests and lets the running ones finish, and it writes a post-mortem next to the
log (`<file>::<test>.post-mortem/`: every container of the install, the runtime's
log, the install's list of the worker processes it runs (`workers/running.json`),
and the logs of the worker processes and infra containers of every project the
test kept). The
install is left as it was, so you can poke at it. What
the failure kept stays until the next run starts: every run begins by removing
what earlier failed runs on the same install kept (cells, projects and
connections the suite made, and the fixture copies), then runs `weft clean
--images --all`. Projects are told apart by their `e2e_` name; cells and
connections by the ledger every test writes them into while they live
(`e2e/kept/` in the install's folder), so a run on one branch never removes
what a run on another kept. The `weft clean` step reaches past the suite: it removes
every worker and infra image no project of the install references (yours too,
once nothing runs them), the worker programs no install on the machine holds
(except the ones kept for the next run, below),
and the shared build crates no program on the machine was built from, and it drops every
runtime image, and every builder base, node-test image, standard worker image
and image compile cache an older weft left, that no install on the machine
records using. While some install has no record yet, it removes nothing of
that kind, and it never removes a cache a build is using right now. `--clean` does only this, without bringing the install to
current code first, so a failure's runtime is still the one that failed.
`--failed` re-runs just the tests that did not pass: the ones that failed, the
ones the stop kept from starting, and, if you pressed Ctrl-C, the ones it cut
short. Ctrl-C stops every running test (and what each one started) before the
runner lets go of the install, so nothing keeps running into the next run.

The runner needs bash 5.1 or newer. Only one run (or `--clean`) holds the
machine at a time, from any checkout: a second one says which run it is
waiting for, then starts when that one ends.

Every run ends with the same `weft clean --images --all`, pass or fail. When a
whole run passes, every test removed its own projects, cells and connections.
When some failed, what they kept stays (the reclaim keeps every worker and
image a project still points at) and the rest goes.

One thing is kept on purpose: the worker programs the tests' projects
compiled. A worker's name is a hash of everything it is built from, so if
neither the fixture nor the code a worker links changed since the last run, a
test finds its worker already built and compiles nothing. The runner sets
`WEFT_KEEP_WORKERS_GB` to 10 for every `weft clean` it starts, and the first
of them writes that size down on the machine
(`~/.local/share/weft/workers/spare-room`). From then on, when a project is
removed, the runtime leaves its worker in `~/.local/share/weft/workers/` with
the time in a `last-used` file beside it, and removes the least recently used
of those workers once together they take more than the size.

If you want a different size, set `WEFT_KEEP_WORKERS_GB` yourself before the
run. If you want the disk back, run `weft clean --images --all` by hand: with
the variable unset it removes every kept worker and the size, so the machine
keeps none until the next e2e run. `./setup.sh` leaves them alone.

## Credentials, and what the runner provides for you

Everything a local machine can serve, the runner provisions itself: the store's
Postgres (the install's own, at the address in its `secrets.env`), and an S3
endpoint (the machine's object store container, with a bucket per install:
`weft-e2e` for the default one, `weft-e2e-<name>` for a branch's, which stays
across runs because it belongs to the install rather than to the suite). You
set nothing for those.

What is left is the external services, which come from the
environment. The tests read the repo root's `.env.local` (this checkout only),
then its `.env` (shared by every worktree), both gitignored; `.env.local` wins
over `.env`, and anything you already exported wins over both.

They are named `WEFT_E2E_<SERVICE>_<FIELD>`:

| Service | Variables |
|---|---|
| Slack | `WEFT_E2E_SLACK_BOT_TOKEN`, `_APP_TOKEN`, `_SIGNING_SECRET`, `_CLIENT_ID`, `_CHANNEL_ID` |
| Google | `WEFT_E2E_GOOGLE_CLIENT_ID`, `_CLIENT_SECRET`, `_REFRESH_TOKEN` |
| Telegram | `WEFT_E2E_TELEGRAM_TOKEN`, `_CHAT_ID` |
| Email | `WEFT_E2E_EMAIL_USER`, `_PASSWORD`, `_IMAP_HOST`, `_IMAP_PORT`, `_SMTP_HOST`, `_SMTP_PORT` |
| ElevenLabs | `WEFT_E2E_ELEVENLABS_API_KEY` |
| OpenRouter, your own key (`llm_stream_tool`; spends money) | `OPENROUTER_API_KEY` |
| A GCP install (`gcp_install`, spends money on your cloud) | `WEFT_E2E_GCP_URL`, `_OPERATOR_KEY`, `_PROJECT`, `_REGION`; and, on this machine, a project whose `weft.toml` has a target at that address, with `weft login <that target>` done, because the CLI the test drives finds its key there |

A test whose variables are absent **skips** rather than fails, through
`env_or_skip` / `env_group_or_skip`, so a partial `.env` still gets you a
useful run. A test never reads the environment itself (one of the crate's own
tests fails if one does), so every credential goes through those two. It also means a green suite does not prove the skipped ones
work: check the output for what skipped before you trust it.

This is a different mechanism from the node self-tests, which read
`WEFT_NODE_TEST_*` and can also use a connection you signed into in the editor.
Theirs is documented in [Testing a node](https://weavemindai.github.io/weft/nodes/testing.html#live-tests).

## When the install looks wrong, fix the source

The rule and its whole list of never-dos live in
[CONTRIBUTING](../../CONTRIBUTING.md#working-on-your-install), because it holds
for every part of this repo, not just this suite.

The one thing worth repeating here: time is never a reason to deviate. A
reinstall is slow (the runtime image, per-fixture worker compiles), and that is
expected. Take the slow reproducible path, so a fresh
machine and CI end up with the same working system you have.

```bash
./setup.sh                       # bring the install to the current code
```

`--uninstall --purge` exists for a genuine clean slate and takes every project,
run and stored credential on the machine with it. It is not the way to
apply a change.

If a test needs a capability the toolkit lacks, see "Add a test". Never patch
a test to tolerate the wrong state.

## Add a test

If you are about to add one, first ask whether a lower layer can prove it: a
node's own logic, a compiler message, a wire shape, a cut, an engine decision
a rig can drive all have tests of their own, and those are where the test
goes. An e2e is the last resort, for a mechanism end to end (a bus across
nodes, files through storage, a resync, a trigger's life on a real
listener), and it has to prove something no other e2e proves: if one already
goes through that path, extend it instead. A node being new is never a reason
for an e2e by itself.

Add `tests/e2e/<area>.rs` and a `mod <area>;` line in `tests/e2e/main.rs`
(every e2e test is one binary, each file a module of it; the runner asks the
binary for its tests, so there is no other list to update). Its tests are
named `<area>::<test>`. Shape:

```rust
#![cfg(feature = "e2e")]
use weft_e2e::{ensure, project::Project, run};

#[tokio::test]
async fn my_scenario() -> anyhow::Result<()> {
    let disp = ensure::up().await?;                                // the install under test
    let mut project = Project::prepare("my_fixture", disp).await?; // fixtures/my_fixture -> isolated project
    let settled = run::run_and_settle(&mut project).await?;        // drive it
    settled.completed()?;                                          // assert (folds the replay log)
    settled.assert_input("out", "data", &serde_json::json!("x"))?;
    project.finish().await                                         // removes it (pass only; a fail keeps it)
}
```

A **fixture** is `fixtures/<name>/` with a `weft.toml` + a `src/main.weft`; a
custom node goes under `fixtures/<name>/nodes/<node>/`. If several fixtures
need the same node, commit it once under `fixtures/_nodes/<node>/` and symlink
it into each fixture's `nodes/` (as `test_sse_trigger` is): the catalog and the
rig's copy both follow the link. The fixture's `[package]` name
must start with `e2e_`: that is how `--clean` tells test projects from yours,
and `Project::prepare` refuses a fixture without it. The id does not matter,
the rig gives every copy a fresh one. For a runtime value baked into the graph,
put a `__E2E_TOKEN__` placeholder in `src/main.weft` and call
`project.substitute_in_main(...)` before building.

To write the `.weft` graph itself, see the language reference under
`../../docs/src/language/` (and `../../docs/src/nodes/` for custom nodes). Get the project
right there; a malformed `src/main.weft` fails at build, not as a test assertion.

**If a test needs something the toolkit doesn't have, extend the toolkit
(`src/`), not the test.** Keep test bodies about WHAT they assert; the HOW (HTTP,
SQL, processes) lives in the toolkit so it stays DRY and reviewable.

### Five minutes, at most

No test may run longer than 5 minutes. The runner stops one that does,
with everything it started, and reports it as `SLOW` rather than `FAIL`,
with a line at the end of its log saying so (`TEST_LIMIT` in
`scripts/run-e2e.sh`). If you are writing a test that needs longer, it is
doing too much: split it. And if one of your waits could hang (an infra
start, a trigger that never fires), keep its own deadline well under the
cap, so it fails naming what it waited on instead of being cut off.

### Your test runs beside the others

Every test runs at the same time as a few others, on the same install, so a
test may only touch and count what it made itself. In practice:

- Assert on your own project, your own run, your own workers. A query over a whole
  table ("how many links exist", "how many workers run") counts your
  neighbours too; scope it to your run id or your project.
- Never delete anything you did not create, and never clean up at the start of
  a test. A failed test's leftovers are evidence, and the next run removes them.
- End a passing test with `project.finish()` (and `cell.finish()` if it made a
  cell). A failing test skips that on purpose.
- Fakes bind a port the system picks. Never pick a fixed port.
- Make connections through `access::connect_direct` (and wrap
  a grant you seed by hand in `access::SeededGrant`): a connection carries no
  name that says it is a test's, so those record it in a ledger, and the next
  run removes what a failed test left in it.

### When your test needs its own install: a cell

A few things belong to the whole install, and a test that changes one of
them needs an install to itself. Today that means restarting the runtime
(`runtime_restart`), or putting the whole install in maintenance
(`maintenance`).

If your test needs that, start a cell: a whole install of its own (its own
runtime process, Postgres and ports) on the same machine. It starts from the
runtime and the standard worker already there, and everything else in the toolkit follows its
dispatcher there:

```rust
use weft_e2e::{platform::Platform, project::Project, Cell};

let cell = Cell::start().await?;                         // an install of this test's own
let disp = cell.dispatcher();
let platform = Platform::connect(&disp).await?;          // this cell's worker processes and infra containers
let mut project = Project::prepare("reach_out_feed", disp.clone()).await?;
// ... drive, assert ...
project.finish().await?;
cell.finish().await                                      // removes the cell (pass only)
```

A cell costs its own startup, so a test that does not watch anything
install-wide stays on the install under test.

## Toolkit

| Module | What it does |
| --- | --- |
| `ensure` | Reach the install under test (the runner brought it up); wait for health; read a credential or skip. |
| `cell::Cell` | A whole install of a test's own; see above. |
| `project::Project` | Fixture -> isolated project: `prepare`, `build`, `activate`, `weft(args)`, `substitute_in_main`, `finish`. |
| `run` | `run_and_settle`, `start`, `wait_for_triggered_run`, `SettledRun::observe`. |
| `assert` (`SettledRun`) | `completed`, `failed_with`, `assert_input/output/skipped`, `assert_loop_iterations`. |
| `signal` | Discover + fire signals: `SignalScope`, `fire_token`. |
| `live` | Live caller: `open_ws`, `http_request`, `http_json`, `browser_post_json`. |
| `human` | Human-in-the-loop: `wait_for_form_by_node`, `answer_form`. |
| `fakes` | Servers the system dials OUT to: `SseFake`, `PollFake`, `BytesFake`, `QueueFake`, `ChatFake`. |
| `infra` | Infra lifecycle: `start_and_wait_running`, `terminate_and_wait_gone`. |
| `storage` | `list`, `download`, `assert_file_contents`. |
| `platform::Platform` | Reaches BEHIND the API on purpose (below). |

Driving each trigger kind: **plain** `run::run_and_settle`; **HTTP**
`activate` + `live::http_json`; **WebSocket** `activate` + `live::open_ws`;
**human form** `human::wait_for_form_by_node` + `answer_form`; **dial-out
(SSE/poll)** a `fakes::*` + `substitute_in_main` +
`wait_for_triggered_run`; **infra** `infra::start_and_wait_running` +
`terminate_and_wait_gone`.

## Platform layer

The toolkit above tests the PROGRAM (what a `.weft` does, via the public API).
`platform` tests the SYSTEM underneath (crash recovery, what the install
keeps on the machine) by reaching behind the API the way an operator would:
it signals the worker processes the runtime started, found in the install's
worker registry (`kill_workers`, `stop_workers`), lists the worker programs
the install holds (`worker_programs`), and lists infra containers with
Docker. A test that seeds rows opens a database directly through
`platform::database`.
**None of it ships**: `platform` compiles only under `e2e`, and this crate is
never built into anything shipped. Scope is LOCAL reliability only (crash and
restart on one machine). The API-driving client
sends a plain operator key: the install's own for an install on this machine
(`Dispatcher::for_install`), or one a test holds for another, like a cloud
install (`Dispatcher::with_key`).

No silent retries (a transient failure is a real bug). Always end a
passing test with `project.finish()`.
