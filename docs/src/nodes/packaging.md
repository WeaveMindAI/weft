# Packaging

Several nodes that belong together, sharing code and dependencies.

```text
slack/
  package.toml
  api.rs                shared code
  metadata.json         optional defaults for every node here
  access/
    metadata.json
    mod.rs
  send_message/
    metadata.json
    mod.rs
    deps.toml
```

`package.toml` is short:

```toml
[package]
name = "slack"
# uses = ["other"], when you call another package's code (see below)

[dependencies]
# cargo deps every node here gets
```

Its presence is what makes the folder a package, and the members are found by
looking rather than listed.

## Shared code

Any `.rs` at the package root becomes a module, and a node reaches it as
`super`:

```rust
use super::api;
```

That is where the request-building and the error-reading for one service goes,
written once instead of in every node that talks to it.

Each package compiles as its own crate, so editing one node recompiles that
package and relinks, rather than rebuilding the world.

A shared file whose name is not a valid Rust identifier fails at build time
naming the file.

## Using another package's code

If your nodes need code another package already has, name that package in
`uses`, and you can call its shared files as a crate named after it. The agents
package does this to install its server inside a computer with the same code
`RunCommand` runs commands with:

```toml
[package]
name = "agents"
uses = ["computer"]
```

```rust
use computer::apps;
use computer::command::{self, Ran};
```

What you can call is the other package's shared `.rs` files and whatever they
make `pub`. Don't reach for its nodes' code: a build only compiles the nodes a
program uses, so that code is missing from most builds.

The used package brings its own `[dependencies]` with it, so you don't repeat
them. If you change it, every package that uses it rebuilds as well.

If what a package uses can't be found or built, that package is left out with
a reason naming its `package.toml`, and the rest of the project still loads.
That happens when:

- The used package isn't in the project, or was itself left out. This is
  what you'll see if you copied `agents` into a project without `computer`:

  ```text
  node 'ClaudeCode' failed to load: parse: nodes/agents/package.toml: the
  package 'agents' uses the package 'computer' (`uses` in this file), and
  this project has no package of that name that loads; add the 'computer'
  package to the project's nodes, or take it out of `uses`. `weft
  describe-nodes` lists every folder left out, and why
  ```

- Packages that use each other in a ring, or a package that uses itself.
  The error spells out the ring (`a uses b uses a`).
- A single node folder with no `package.toml`. It has no shared files, so
  there is nothing to call.
- The used package has a name Rust can't take (`type`, `my-tools`), or one
  of your own `[dependencies]` already takes that name.

`package.toml` takes no keys besides `name`, `uses` and `[dependencies]`, so
a typo like `use = [...]` fails the same way, naming the key it doesn't
know.

## Defaults

A `metadata.json` at the package root is a partial document every node
inherits, key by key, with the node's own value winning.

Put `types`, `tags`, an `icon`, a `color` or a `service` recipe there once.

`type`, `label` and `description` can never be defaults. They are one node's
identity, and the compiler refuses a package file carrying any of them:

```text
package-level metadata.json must not set `type`: it is one node's identity,
not a package default
```

The merge is shallow: a node's `types` replaces the package's rather than
adding to it.

## When a folder does not load

If a node or a package has something wrong with it, only that folder is left
out. Every other node still loads, and a program that never uses the broken
one still compiles. A program that does use it fails with the reason:

```text
node 'Poll' failed to load: package name 'feed' is used by more than one
folder (nodes/rss/feed, nodes/mine/feeds); ...
```

Names have to be unique across all your node folders: a node type, a service,
and a package name (a package is named by its `package.toml`, a bare node by
its folder). If two folders claim the same name, both are left out and each
error names the other, so you pick which one to rename.

If you write a `package.toml` before any of its nodes, the package just waits,
and it loads once a node folder with a `metadata.json` and a `mod.rs` is there.
`weft describe-nodes` lists everything that was left out, and why.

## deps.toml

Per node, and every section is optional.

```toml
[dependencies]
reqwest = { workspace = true }

[[needs]]
name = "ffmpeg"
check = ["ffmpeg", "-version"]

[needs.install.apt]
default = ["ffmpeg"]

[needs.install.brew]
default = ["ffmpeg"]

[build.env]
SOME_PATH = "{{catalog_path}}/vendor"
```

| Section | What it is for |
|---|---|
| `[dependencies]` | Cargo crates this node needs |
| `[build-dependencies]` | Cargo crates for the package's `build.rs` (see [a build script](#a-build-script)) |
| `[[needs]]` | Something the machine has to have: a program the node starts, or a library its package needs to compile (see [what a node needs from the machine](#what-a-node-needs-from-the-machine)) |
| `[build.env]` | Environment during `cargo build`. `{{catalog_path}}` expands to the path of your node's folder inside the build. A value reaches cargo exactly as you wrote it, spaces, quotes, `$` and backslashes included, on a local install and in a cloud image alike. It has to stay on one line, and a name has to be letters, digits and underscores |

Any other section fails the build, with an error naming the node type and the
key.

`[build.env]` only sets variables. If you need build logic, write a build
script.

Cargo reads these variables too, so `RUSTFLAGS` works. If you set
`-C target-cpu=native`, it compiles for the machine doing the build: on a local
install that is the machine the worker runs on, but a cloud install builds the
worker on one machine and runs it on another, which may not have every
instruction the build used.

If a project uses a node that sets `[build.env]`, it compiles in a compile
cache kept for those nodes and their values, apart from the one every other
project shares, so its first build compiles more. On a local install,
`weft clean --images --all` removes those caches.

## What a node needs from the machine

If your node starts a program (`python3`, `ffmpeg`), or its package needs a
library to compile, that has to be on the machine the worker runs on, which
on a local install is your own computer. Declare each one with a
`[[needs]]` entry:

| Key | What it says |
|---|---|
| `name` | Required. What the user is told the node needs |
| `check` | Required. A command that exits 0 when the need is met. Its first word is looked up on the `PATH`, and a check still running after ten seconds counts as unmet |
| `stage` | `"run"` (the default) for what the node starts while it runs, `"build"` for what its package needs to compile, like a C library's headers |
| `[needs.install.<manager>]` | The packages that meet it. Managers are `apt` (Debian, Ubuntu), `dnf` (Fedora, RHEL), `apk` (Alpine) and `brew` (macOS) |
| `how` | How a person gets it when no package manager has it, such as a vendor's own installer (`curl -fsSL https://example.com/install.sh \| bash`). Wherever the need is reported missing, this is said in place of "install it by hand" |

Under each manager, `default` names the packages for every system that
manager serves. If one release's package names differ, give that release its
own key: the `ID` from its `/etc/os-release`, an underscore, and the release
its `VERSION_ID` names. That is the first number (`debian_12`, `fedora_40`,
and `rocky_9` for Rocky 9.4), or the first two for Ubuntu and Alpine
(`ubuntu_24_04`, `alpine_3_20`). weft looks for that exact key first and falls
back to `default`. A key written more finely (`rocky_9_4`) would match no
system, so the catalog refuses the node and says which key to write.

A need here cannot have a `recipe` (weft installing the program itself): the
catalog refuses the node, because a node runs in a worker, which never gets the
folder weft installs into on its `PATH`. Only a program an infra node runs
as a process can have one (go and read [needs weft installs
itself](infrastructure.md#needs-weft-installs-itself)).

A local install runs the `run` checks of a program's nodes before the
program runs, activates or resyncs, and refuses it when one fails. For what
the person sees then, and how `weft deps-install` fixes it, go and read
[what nodes need from your
machine](../running/cli.md#what-nodes-need-from-your-machine). Nothing
checks a `build` need before your package compiles, though: if one is
missing, the package fails to compile and the build leaves it out (see
[when a package does not compile](#when-a-package-does-not-compile)).

On a cloud install the worker is an image, and its build installs the same
packages: `run` needs into the image the worker runs in, `build` needs into
the one that compiles it, with the entry for the image's package manager.
The image starts from `debian:trixie-slim` unless the project's
`weft.toml` names another in `[build.worker] base_image` (for that setting,
go and read [the worker](../running/architecture.md#the-worker)), so the
entry is usually `apt`. If your `apt` entry has keys but neither
`debian_13` nor `default`, the cloud build fails naming the node. If the
project's base image does not say which release it is (`debian:latest`, an
image pinned by digest) and your entry has a key for one release, the build
is refused until the project's `weft.toml` says the release in
`[build.worker] distro`. If a need
has no entry for the image's package manager at all, nothing on a cloud
install can provide it, so a cloud install refuses any program that uses
that node. The same goes for every `run` need when
the project's own `[build.worker] dockerfile_template` drops weft's
`{{install_runtime_system_packages}}` line, which is where those packages
are installed.

If the program is gone by the time your node starts it (somebody
uninstalled it after the check), fail with
`weft::error::need_missing("<the need's name>")`, the way `ExecPython` does
for `python3`. weft adds your node and the way to meet the need on that
install, so the person reads the same lines a refused run shows.

## A build script

If your package needs one, put `build.rs` at the package root (for a node with
no `package.toml`, in its own folder). It runs when cargo builds your package's
crate, and the `[build-dependencies]` of every node's `deps.toml` in the
package are its dependencies. A `[build-dependencies]` section in a package
with no `build.rs` at its root fails the whole build, naming the package.

Your package is a library crate, so its build script reaches only what cargo
lets a library's build script reach:

| The script | It reaches |
|---|---|
| Prints `cargo:rustc-env=...` or `cargo:rustc-cfg=...`, or writes files to `OUT_DIR` | Your package's own code |
| Prints `cargo:rustc-link-lib=...` or `cargo:rustc-link-search=...` | The worker binary that links your package |
| Prints `cargo:rustc-link-arg=...` | Nothing: the worker binary never sees it |

So if your package links a native library, name it with `rustc-link-lib` and
`rustc-link-search` rather than passing raw linker arguments.

## When a package does not compile

If one package's Rust does not compile, its script fails, or one of its
dependencies does not build, weft builds the worker without that package rather
than failing the whole build. That needs cargo to print an error that traces
to the package: when it stops before blaming any (crates.io or the network
unreachable, the machine out of disk), the whole build fails and says so, and
building again once that is over tries every package. The command you ran (a `weft run`, say) still does its job if it does not
need that package,
and ends with a warning naming the package and the first error cargo printed:

```text
the worker was built without it, so nothing that uses its nodes runs: package
'media' didn't compile: error[E0308]: mismatched types; its full errors are in
the build log: <where the log is>
```

A run whose nodes never use the package runs as usual. A run, a trigger firing or a
trigger setup that needs one of its nodes is refused before it starts, with
the same reason. The package is built again once its files change, so fix
it and run the command again.

## What you get without asking

`weft`, `tokio`, `serde`, `serde_json`, `async-trait`, `anyhow` and `tracing`
are always there. So is `weft-providers`.

`weft` also re-exports `serde_json`, `reqwest`, `reqwest_middleware`,
`async_trait` and `inventory`, so you can name those types without declaring a
dependency on them.

## Local images

An infra node's containers are built from Dockerfiles in its own folder:

```text
postgres/database/
  metadata.json       "images": ["images/credential"]
  mod.rs
  images/credential/
    Dockerfile
    bootstrap.py
```

The path is relative to **the node's own directory**, not the package root, and
the last segment becomes the name you reference in the spec.
