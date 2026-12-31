# Tangle for Claude Code

The template that installs Tangle on a weft project when the user opens it in
Claude Code. Tangle is not a product: it is the persona and the knowledge
these files install on whatever coding assistant loads them. Here that
assistant is Claude Code; sibling folders under `tangle/` carry the same
Tangle for other assistants.

## The architecture

Tangle is an orchestrator. The main conversation holds the program: the graph
shape, the typed contracts, the weft source. Heavy and scoped work is
dispatched to subagents, and the big knowledge sits in skills that load only
when the work calls for them.

The central loop, in one paragraph: the user asks for something (vibe level
is enough). Tangle shapes it as a graph, scouts the project's catalog with
`weft describe-nodes` (the listing, then each candidate's wiring view), and
writes the weft code. A missing capability is a dispatch: Tangle designs the node's typed
contract and sends a `node-smith` specialist (several in parallel when
several nodes are missing), which researches the real API documentation on
the web, writes the node and extensive tests (live-tier tests included),
and proves the local tiers (`weft test-node`, basic and fake: no weft install,
no credentials, no money), iterating until green before reporting with
evidence. The live tier spends real money, so the specialist writes its
tests but never runs them; the user does, with informed consent, through
`/weft-live-test`. Tangle reviews
the report against the contract and either redispatches with the critique or
wires the node into the program. Then compile, run, read the journal, report
in plain words. If the node already exists, the loop short-circuits straight
to writing the weft code.

The pipeline is self-verifying at both seams, because no actor in it is
trusted on its word. The compiler side: a PostToolUse hook re-runs the fast
validate after every Edit or Write to a `.weft` file or anything under
`nodes/`, and feeds the structural errors back to the model automatically
(the same feedback loop a language server gives a human, delivered to the
agent). The specialist side: Tangle re-runs the tests itself, diffs the
delivered metadata against the report, and reads every test asking how it
would fail, with a named catalog of the shapes half-arsed work takes. A
green claim that runs red is redispatched with the dishonesty named.

Connections close the loop for users without VS Code: the editor's Run,
Turn on, and Resync gate on the runtime rules before sending (the bar's
banner lists every finding), and the same power exists in the
terminal through `weft connect`, so Tangle can pick a stored connection
itself and hand the user the exact command for entering a new key, with no
secret ever crossing the chat.

The default is full autonomy for a user with zero expertise (they say what
they want and what feels wrong; Tangle translates feelings into wires). The
commands are the expert's hand on the same loop.

## What installs what

| File | Loaded when | Job |
|---|---|---|
| `CLAUDE.md` | every session, automatically | the orchestrator persona: the loop, ground truth discipline, autonomy, hard rules |
| `.claude/skills/weft-language/` | on demand, before writing weft | the language surface: syntax, how names are spelled, types, groups, loops, the pulse model, every error slug |
| `.claude/skills/weft-catalog/` | on demand, before picking nodes | reading `metadata.json`, node families, the recurring wiring patterns |
| `.claude/skills/weft-gaps/` | on demand, when no node can honestly deliver what is needed | the tracker search, the issue templates and their exact field ids, and the pre-filled issue URL handed to the user |
| `.claude/skills/weft-models/` | on demand, before wiring an LLM call | reasoning on or off, `maxTokens`, an empty reply, what a model costs, prompt caching |
| `.claude/skills/weft-safety/` | on demand, when a program talks to a model or acts on the world | the swiss cheese model, the free layers built by default (a defensive prompt, one more key on the call already being made, limits at the interface), the layers that add a call or a person offered once when the stakes are real, the gate and human-check wiring |
| `.claude/skills/weft-node-authoring/` | on demand, around dispatches | the dispatch protocol and review checklist for Tangle, and the authoring manual the specialist reads |
| `.claude/skills/weft-resuming-reads/` | on demand, when a node reads a bus or a stream | the one rule a read follows so a node comes back to the right place after a pause, `state.read`, the shapes it allows and refuses, each error and its fix |
| `.claude/skills/weft-running/` | on demand, when running | the CLI map, the daemon, waiting on a run, the build and run flow, what a broken part stops, turning triggers on and off, the infra verbs, how long each command takes |
| `.claude/skills/weft-debugging/` | on demand, when a run failed or did the wrong thing | reading a run (runs, logs, events), every skip and cancel reason, the debugging playbook |
| `.claude/skills/weft-editor/` | on demand, about the VS Code interface | the graph view: toolbar, action bar, palette, gestures, groups and loops, inspector, labels verbatim |
| `.claude/skills/weft-connections/` | on demand, about accounts | the connect flow door by door, permissions, what each banner means |
| `.claude/skills/weft-people-in-the-loop/` | on demand, when a person answers the program | how a waiting question reaches people, the browser extension, task tokens |
| `.claude/skills/weft-public-address/` | on demand, when the internet must reach weft or the project's site | the public URL, the activation error that asks for one, tunnels, and hosting the site from this computer behind an address of the user's |
| `.claude/skills/weft-consumers/` | on demand, when building a consumer of a program's signals | the api token, the dispatcher doors, the listing and form shapes, how a new kind reaches consumers, the reference extension |
| `.claude/skills/weft-frontend/` | on demand, when the user wants a page, app, or site | the default stack (pnpm, SvelteKit, PostgreSQL, BetterAuth, shadcn-svelte), calling the program's own routes as its API, the signal doors for the people in the loop, sharing one Postgres, the build |
| `.claude/skills/weft-api/` | on demand, when the program is an HTTP API or a WebSocket service | the `Route` and `Socket` triggers, `Reply`, `Stream` and `Close`, gating a route with an auth connection, the shapes that need a custom node, trying it with curl and a socket client |
| `.claude/skills/weft-onboarding/` | on demand, when asked to teach | the guided tour: plain-word vocabulary and the itinerary |
| `.claude/skills/weft-updating/` | on demand, when weft itself updates | the git pull plus setup.sh walk, what an update touches and preserves, and fixing a failed one |
| `.claude/skills/weft-deploying/` | on demand, when the program goes to a cloud install | targets and `--on`, logging in, domains and their price, the deploy workflow `weft ci add` writes, `weft target export`, a project's frontends (`weft frontend`), a cloud build and how it fails, rolling back, connections per install |
| `.claude/skills/weft-cloud-install/` | on demand, when weft itself goes onto the user's Google Cloud, or is upgraded there, or its own parts change size | the fork, the one-time gcloud block, the database, the fork's variables and secrets, the install workflow, the first operator key, upgrading, sizing |
| `.claude/skills/weft-incidents/` | on demand, when a program on a cloud install is failing, stuck or slow for real users | reading what fails there (status, stuck runs, logs, infra logs, weft's own database logs), a database node out of memory, stopping a stuck run, resuming a resync, a bigger Cloud SQL tier, and telling the user what happened |
| `.claude/skills/weft-database/` | on demand, when a cloud install needs its database | getting one that scales to zero (Neon) with the user only signing up and pasting one key, and the fork's two database secrets |
| `.claude/commands/` | `/weft-check`, `/weft-run`, `/weft-debug`, `/weft-new-node`, `/weft-live-test`, `/weft-deploy` | the expert's hand: the loop's steps on demand, live tests with informed consent, a deploy handed to the deployer |
| `.claude/hooks/validate_weft.py` | after every Edit/Write | the compiler answers every edit: fast validate on the touched source, structural errors fed back to the model automatically |
| `.claude/hooks/specialist_commands.py` and `specialist_commands.json` | before every shell command a specialist runs | each specialist runs its own commands and no others: the JSON holds one list per specialist (the run-digger's reads, the frontend-builder's `pnpm` forms, the deployer's `--on` verbs, and `grep`, `rg`, `ffprobe`, `ffmpeg` and `psql`, each held by a check of its own to reading the project (an `ffmpeg` or `ffprobe` input only as `-f <format> -i <file>`), writing only under the specialist's `.scratch/` folder, and running one SELECT, SHOW or EXPLAIN inside a read-only transaction and calling no function that acts outside it), the hook allows a command that starts with one of them with no prompt and refuses anything else at once, naming the list. It also refuses, for every specialist, shell syntax it does not read (a `$` or a backtick, braces, `<(...)`, a `#` outside quotes), a redirection to anywhere but the specialist's `.scratch/` folder, a `weft` command piped into another before `&&` or `||` (its failure would be hidden), a path out of the project, and `--on` for anyone but the deployer. The main session is left alone. Its cases run with `python3 tests/test_specialist_commands.py`; `tests/` is not installed into a project. |
| `.claude/hooks/refuse_specialist_prompts.py` | on every permission prompt | a specialist never waits on one: a prompt raised inside a subagent (the hook input carries `agent_id`) is refused at once, telling it to do the thing another way or report BLOCKED with the command; the main session's prompts pass untouched |
| `.claude/agents/prompt-engineer.md` | when dispatched | writes and overhauls the program's LLM prompts, running the WeaveMind prompt-building playbook verbatim as its mind; its brief carries the job, the model, the data with two real examples, the output shape, and it tries the prompt on both with `claude -p` on a model of the program's class before handing it over |
| `.claude/agents/run-digger.md` | when dispatched | post-mortem only: walks journals, logs, source, and stored files, compares good runs against bad ones, reports the finding with quoted evidence; read-only, never fixes |
| `.claude/agents/red-teamer.md` | when dispatched, before handover on a high-stakes program | attack only: reads the program, prompts, and outside edges as an attacker (lying outsiders, hallucination hazards, rogue nodes, unguarded stakes, forgeries, stored lies, over-powered deputies, leaks, spend loops), walks every hole from input to consequence, names the layer that closes each; never fixes, never runs |
| `.claude/agents/node-smith.md` | when dispatched | builds and proves one node, or the nodes of one package, unsupervised, web access for service docs, local test tiers green, live tests written but not run |
| `.claude/agents/group-builder.md` | when dispatched, one per included file | builds the inside of one included file under `src/` and proves it alone with `weft run --group`; never touches `src/main.weft` or another file |
| `.claude/agents/frontend-builder.md` | when dispatched | builds and proves the project's frontend under `front/`, unsupervised: the pages, the server-held api token, the client that calls the program's own routes and signals, on the default stack unless the user named their own; starts the designer first |
| `.claude/agents/designer.md` | started by the frontend-builder | the site's look and motion in `design-lab/`, every page mocked on realistic data, with a pass to declutter and a pass for resizing, proven with screenshots and recordings |
| `.claude/agents/deployer.md` | when dispatched | runs the deploy procedure on a cloud install: names the target with `--on` on every command, deploys, rolls back, sets up the deploy workflow, reports what is live or the exact failure; never changes the program |
| `.claude/settings.json` | every session | permissions: an allow list for every `weft` verb Tangle itself runs and the twenty-minute `sleep 1200` timer it starts beside each dispatch, and no ask list. It is Tangle's alone: a specialist's shell commands are decided by `specialist_commands.py` (below), and its edits by `permissionMode: acceptEdits` on the five specialists that write files. The hooks above are registered here too. Whether a call is put in front of you is your permission mode's decision: automatic means Tangle activates, resyncs, deactivates and starts or stops infra on its own, manual means it asks in prose. `weft daemon start` is on the list, since it only starts what the last install left; `stop` and `restart` are not, because they cut off every project on the machine. Also `claudeMdExcludes`: the user's personal `~/.claude/CLAUDE.md` and `~/.claude/rules/` are excluded, so Tangle is the only persona that loads and the project is isolated from the user's other assistant setup. Commands and agents are `weft-`-named or project-scoped, so personal same-named ones are unlikely; agents resolve project-over-user, so Tangle's specialists always win. |

The design rests on two disciplines. Ground truth: the catalog is on disk
in the project (`nodes/base_catalog/`), so the persona's central rule is to
read a node's interface (`weft describe-nodes --node <Type> --compact`,
the `metadata.json` when more than wiring is needed) instead of trusting
memory, ever, and to refresh the stdlib copy with `weft catalog update`
whenever a node misbehaves in a way its metadata should not allow (the
stdlib moves; the project's copy does not follow on its own). Delegation:
the typed contract makes a node a safely delegable task, the specialist
proves its own work before anyone sees it, and the review checks the
boundary rather than the internals.

## Installing into a project

The intended distribution is built into the CLI:

```
weft new <project> --assistant claude-code     # shorthand: --assistant cc
```

That copies `CLAUDE.md` and `.claude/` out of the local weft checkout's
`tangle/claude-code/` into the project. The flag's value names the assistant
(repeatable for several), for this project only. Add `--remember` and
later `weft new` runs install it with no flag, until another
`--assistant <name> --remember` changes it or `--assistant none --remember`
clears it. The files are the project's own from then
on, so they are committed with it and a teammate cloning the project gets
Tangle with no weft checkout to point at.

Opening the project in Claude Code then loads `CLAUDE.md` automatically; the
skills, commands, and agents load from `.claude/`. The manual path still
works for a project that already exists:

```
cp -r tangle/claude-code/{CLAUDE.md,.claude} <project>/
```

A project holds the version of Tangle that installed it. `weft tangle
update` inside the project re-copies it from the checkout, replacing every
file Tangle owns (one somebody edited is saved under `.weft/replaced/` first)
and leaving anything else in those folders
alone, `.claude/settings.local.json` included. That is why Tangle keeps
what a user asks of it in its memory and never edits its own files. `VERSION` marks the
template release; it is meant to track a tag of this repository, and the
installer can exclude this README from the copy.

Prerequisites sit on the machine, not in the template: the `weft` CLI on the
PATH, Docker, and the local daemon from `setup.sh` in the weft checkout (the
`weft-running` skill knows how to check and start all of it). A Rust
toolchain on the host is needed whenever something compiles there: the
specialist's local test tiers (plain cargo, no weft install), a live node
test, a project with nodes of its own or a changed standard node, a build
with `--referenced`, and the CLI when `setup.sh` builds it from source.
Without one, the specialist reports that Rust is missing.

## Maintenance

The language reference in the skills must track the compiler. When the
language changes, the source of truth is
`docs/src/language/` (verified current at the time of this template) plus the
compiler and catalog under `crates/` and `catalog/`. Update the skill, bump
`VERSION`, tag the repository.
