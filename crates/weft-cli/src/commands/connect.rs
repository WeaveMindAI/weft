//! `weft connect`: manage a node's service connection from the terminal,
//! with the same abilities as the editor's Connect panel: list the stored
//! connections and pick one, connect a new account through the shared or
//! the own door (paste a key, run a browser sign-in, mint an app, use the
//! paste section of a consent service), upgrade an exclusive grant,
//! disconnect the node, or forget a stored connection for good.
//!
//! Every choice has a flag (see [`ConnectOpts`]) so scripts and AI runs
//! never hang on a prompt; interactively the command walks the same
//! decisions as menus. The pick is kept by the install, per place of the
//! node (`weft_core::picks`), never written in the source: a connection's
//! id means nothing on another install, so `--on <target>` picks for that
//! one. `--service <service>` picks one for the whole project, which every
//! node that needs the service uses when it has none of its own. Pasted secrets go terminal -> store and never touch the source.

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use serde_json::Value;
use uuid::Uuid;
use weft_core::picks::{ChangePicks, InstallPicks, PickInput, ServicePickInput};
use weft_core::run_spec::InstanceFieldRef;
use weft_core::access::spec::{
    percent_encode, AccessSpec, AppRegistration, CredentialField, Door, GrantCoexistence, LoginWay,
};
use weft_core::access::wire::{
    BeginOAuth, CompletedConnect, ConnectDirect, DoorsAnswer, DoorsRequest, DoorsStatus,
    GrantSummary, MintAppRequest, MintAppResponse, SharedAppChoice, SharedDoorPick, StartedOAuth,
};

use crate::client::DispatcherClient;
use crate::commands::Ctx;
use crate::prompt::{confirm, is_interactive, prompt_line};

#[derive(clap::Args, Debug)]
pub struct ConnectOpts {
    /// The node to manage (an access node, or a Route or Socket checking
    /// its callers): its id, or `path/to/file.weft:id` when the same id
    /// exists in more than one included file. Optional when the project
    /// has exactly one node that takes a connection.
    pub node: Option<String>,
    /// Act on the project's connection to this service (`slack`) in place
    /// of one node's: every node that needs the service uses it, unless it
    /// has a connection of its own. Lists, picks, connects and disconnects
    /// with the same flags. A node that runs without a connection too
    /// never uses it: pick one on the node itself.
    #[arg(long, conflicts_with_all = ["node", "instance", "move_picks", "forget"])]
    pub service: Option<String>,
    /// Only list the node's stored connections, change nothing.
    #[arg(long, group = "action")]
    pub list: bool,
    /// Pick this stored connection (its id, from --list) for the node.
    #[arg(long, group = "action")]
    pub grant: Option<Uuid>,
    /// Clear the node's picked connection (the stored connection stays).
    #[arg(long, group = "action")]
    pub disconnect: bool,
    /// Delete a stored connection for good (its id, from --list). Every
    /// pick and instance value pointing at it, in every project, goes
    /// with it, so those nodes ask for a connection again.
    #[arg(long, group = "action", conflicts_with = "node")]
    pub forget: Option<Uuid>,
    /// Carry every connection and value the install keeps for the node at
    /// one address over to another, when a node moved in the source (a file
    /// moved into a folder changes every address inside it): `--move
    /// chat.send.agent studio.chat.send.agent`. Takes the program's picks
    /// and every instance's values at once; refused when the new address
    /// already has some, or its node takes different connections.
    #[arg(long = "move", group = "action", num_args = 2, value_names = ["OLD", "NEW"], conflicts_with_all = ["node", "instance"])]
    pub move_picks: Option<Vec<String>>,
    /// Skip the are-you-sure prompt on --forget.
    #[arg(long, requires = "forget")]
    pub yes: bool,
    /// Connect a new account through this door: `shared` (weft's app or
    /// key, one click) or `own` (bring your own credential).
    #[arg(long, group = "action", value_parser = ["shared", "own"])]
    pub door: Option<String>,
    /// Which registered app to use on the shared door (its label), when
    /// the shared door offers more than one.
    #[arg(long, conflicts_with_all = ["list", "grant", "disconnect", "forget", "upgrade"])]
    pub shared_app: Option<String>,
    /// A credential field for the own door, `name=value`. Repeatable.
    /// The field names are the ones the connect form asks for (`weft
    /// connect` prints them when a required one is missing). The value
    /// rides the command line, which other processes on this machine
    /// can read; for a secret prefer the prompt or --set-env.
    #[arg(long = "set", value_name = "NAME=VALUE", conflicts_with_all = ["list", "grant", "disconnect", "forget", "upgrade"])]
    pub set: Vec<String>,
    /// Like --set, but the value is read from the named environment
    /// variable (`name=ENV_VAR`), so a secret never rides the command
    /// line. Repeatable.
    #[arg(long = "set-env", value_name = "NAME=ENV_VAR", conflicts_with_all = ["list", "grant", "disconnect", "forget", "upgrade"])]
    pub set_env: Vec<String>,
    /// Use the paste-a-credential section of a consent service (a ready
    /// token, no app) instead of the app + sign-in path.
    #[arg(long, conflicts_with_all = ["list", "grant", "disconnect", "forget", "upgrade", "mint"])]
    pub paste: bool,
    /// Which way to sign in to use on the own door (its id), for a
    /// service that offers several (`subscription`, `apiKey`). Asked for
    /// when left out on a terminal.
    #[arg(long, conflicts_with_all = ["list", "grant", "disconnect", "forget", "upgrade", "mint", "paste"])]
    pub way: Option<String>,
    /// Mint the provider app automatically (services that support it)
    /// and connect through the fresh credentials.
    #[arg(long, conflicts_with_all = ["list", "grant", "disconnect", "forget", "upgrade"])]
    pub mint: bool,
    /// A name for the new connection, shown in the connection list.
    #[arg(long, conflicts_with_all = ["list", "grant", "disconnect", "forget", "upgrade"])]
    pub label: Option<String>,
    /// Permission ids to request on the own door, comma-separated.
    /// Defaults to the service's default set. The shared door's set is
    /// the chosen app's fixed one, so this flag is refused there.
    #[arg(long, value_delimiter = ',', conflicts_with_all = ["list", "grant", "disconnect", "forget"])]
    pub permissions: Option<Vec<String>>,
    /// Re-run the sign-in on this existing connection (its id) to widen
    /// its permissions (services with one grant per account).
    #[arg(long, group = "action")]
    pub upgrade: Option<Uuid>,
    /// Act inside this instance of the program, on a field marked
    /// `@instance_filled`: list, connect and pick ITS connections, exactly
    /// as its connect page would. For trying a program's per-instance
    /// path from the terminal.
    #[arg(long, conflicts_with_all = ["forget", "upgrade", "mint"])]
    pub instance: Option<weft_core::instance::InstanceId>,
}

impl ConnectOpts {
    /// True when any flag shapes a NEW connection (a credential, an app
    /// choice, a name, ...): the intent is "connect", so the
    /// stored-connections menu is skipped; its pick/quit/forget
    /// branches would otherwise silently drop these flags, typed
    /// credentials included.
    fn shapes_a_new_connection(&self) -> bool {
        self.shared_app.is_some()
            || !self.set.is_empty()
            || !self.set_env.is_empty()
            || self.paste
            || self.way.is_some()
            || self.mint
            || self.label.is_some()
            || self.permissions.is_some()
    }
}

/// One access node of the project: where a connection can be picked.
/// Discovery walks main.weft AND every `@include`d file (recursively),
/// each file visited ONCE: a subgraph included in two places is one
/// node with two places, and the install keeps a pick per place
/// (`weft_core::picks`), so the one this target answers for is the place
/// it is named by ([`AccessTarget::spelling`]).
pub(crate) struct AccessTarget {
    /// The file the node is written in, relative to the project root, the
    /// name a `file:id` qualification and every message use.
    rel_file: String,
    /// The node's id, as the compiler keys it: for a node inside an
    /// included file that carries the file's path (`@src:sweep.key`).
    /// What a person reads and types is `spellings`.
    pub(crate) node: String,
    node_type: String,
    input: String,
    pub(crate) spec: AccessSpec,
    /// The project's declared public app for this service, the own
    /// door's fallback when the user pastes no app.
    project_app: Option<AppRegistration>,
    /// What the node's connection is at the place it is named by: this
    /// install's pick, or what the source says instead.
    pub(crate) picked: Pick,
    /// The program lets the connection stay empty
    /// (`@instance_filled(null)`) and the node needs one: with none, the
    /// node skips as not connected instead of refusing the run.
    may_stay_empty: bool,
    /// The project's connection to its service on this install, which it
    /// uses with none picked of its own. `None` for one that never does
    /// (a recipe that also runs with no connection, a field each instance
    /// fills).
    projects: Option<PickedHandle>,
    /// Every way a person names this node: one per place it is at in
    /// the program (see [`spellings_of`]). A node of the entry file has
    /// one; a node inside a file included twice has two, and both work.
    spellings: Vec<String>,
}

/// `weft connect --move OLD NEW`: the install carries what it keeps at
/// `from` to `to`, and says what moved.
async fn move_picks(ctx: &Ctx, client: &DispatcherClient, from: &str, to: &str, json: bool) -> Result<()> {
    super::ensure::ensure_project_known(ctx).await?;
    let project_id = ctx.project()?.id();
    let body = weft_core::picks::MovePicks { from: from.to_string(), to: to.to_string() };
    // It answers once the triggers that read the moved picks are set up
    // again, however long their setup takes.
    let answer = client.waiting_on_its_work().post_json(&format!("/projects/{project_id}/picks/move"), &serde_json::to_value(&body)?).await?;
    let moved: weft_core::picks::PicksMoved = crate::client::read_answer(answer, "the install's answer to the move")?;
    if json {
        println!("{}", serde_json::to_value(&moved)?);
        return Ok(());
    }
    println!(
        "moved {} pick(s) and {} instance value(s) from '{from}' to '{to}'.",
        moved.picks, moved.instance_values
    );
    if !moved.rearmed.is_empty() {
        println!("The trigger(s) reading it were set up again: {}.", moved.rearmed.join(", "));
    }
    Ok(())
}

/// The `{id, identity}` handle a pick is kept as.
#[derive(Clone)]
pub(crate) struct PickedHandle {
    pub(crate) id: Uuid,
    identity: Option<String>,
}

impl PickedHandle {
    /// Who this pick names, for display.
    fn who(&self) -> String {
        self.identity.clone().unwrap_or_else(|| self.id.to_string())
    }
}

/// What a node's connection is. The install keeps the pick
/// (`weft_core::picks`); the source only says when it is not the
/// install's to keep.
pub(crate) enum Pick {
    /// Nothing picked on this install yet.
    None,
    Handle(PickedHandle),
    /// `@instance_filled`: each instance of the program picks its own
    /// (`--instance`).
    InstanceFilled,
    /// A connection written in the source, the old way, which the
    /// compiler refuses: it has to be erased and picked again.
    WrittenInSource,
}

impl Pick {
    /// The readable handle, when one is picked.
    fn handle(&self) -> Option<&PickedHandle> {
        match self {
            Pick::Handle(h) => Some(h),
            _ => None,
        }
    }
}

pub async fn run(ctx: Ctx, opts: ConnectOpts) -> Result<()> {
    let client = ctx.client()?;
    let interactive = is_interactive();
    let json = ctx.json();
    // --json promises one JSON object per line on stdout, which the
    // menu and the connect walkthroughs cannot keep; only the fully
    // flag-driven actions honor it.
    if json && !(opts.list || opts.grant.is_some() || opts.disconnect || opts.forget.is_some() || opts.move_picks.is_some()) {
        bail!(
            "--json works with the flag-driven actions (--list, --grant, --disconnect, \
             --forget, --move); the connect walkthrough prints for a person"
        );
    }

    if let Some(addresses) = &opts.move_picks {
        let [from, to] = addresses.as_slice() else { unreachable!("clap takes exactly two values for --move") };
        return move_picks(&ctx, &client, from, to, json).await;
    }

    // Forgetting a stored connection is store-wide: it needs no node
    // and works outside any project. When a project IS here, every one
    // of its picks pointing at the deleted row is cleared too, exactly
    // like the interactive menu's forget.
    if let Some(id) = &opts.forget {
        if !opts.yes
            && !confirm(
                &format!(
                    "Forget connection {id} for good? Every project pointing at it will \
                     need a reconnect. [yes/no] "
                ),
                "--yes",
            )?
        {
            if json {
                // Same shape as the accept path, so a consumer can
                // always read `.cleared`.
                println!("{}", serde_json::json!({ "forgot": Value::Null, "cleared": [] }));
            } else {
                println!("kept.");
            }
            return Ok(());
        }
        // The install's picks pointing at it go with it; the ones of the
        // project here are named, so nobody is surprised by a node that
        // no longer has a connection.
        let cleared = picks_pointing_at(&ctx, *id).await?;
        forget_grant(&client, *id).await?;
        if json {
            println!("{}", serde_json::json!({ "forgot": id, "cleared": cleared }));
        } else {
            println!("forgot connection {id}.");
            if !cleared.is_empty() {
                println!("No longer connected: {}.", cleared.join(", "));
            }
        }
        return Ok(());
    }

    // --list works from ANYWHERE: outside a project (or in one that is
    // broken, or has no access node) there is still a store to list,
    // and other commands print `weft connect --list` as a recovery, so
    // it must not die on project discovery. Inside a healthy project
    // the listing below stays scoped to the chosen node's service and
    // marks its pick.
    if opts.list && !matches!(ctx.project_here(), Ok(Some(_))) {
        return print_all_grants(&client, json).await;
    }

    let project = ctx.project()?;
    let root = project.root.clone();
    let catalog = weft_compiler::build::build_project_catalog(&root)
        .map_err(|e| anyhow::anyhow!("catalog: {e}"))?;
    let mut others: Vec<OtherNode> = Vec::new();
    let (mut targets, program) = discover(project, &catalog, &mut others)?;
    // The picks are the install's: the project has to be known there
    // before one can be read or kept.
    super::ensure::ensure_project_known(&ctx).await?;
    let project_id = project.id();
    let stored = install_picks(&client, project_id).await?;
    with_install_picks(&mut targets, &stored)?;
    if targets.is_empty() {
        if opts.list {
            // Nothing to scope the listing to; list the whole store.
            return print_all_grants(&client, json).await;
        }
        bail!(
            "this project has no node that takes a connection (an access node, or a Route or \
             Socket whose `auth` checks its callers), so there is nothing to connect"
        );
    }
    // `--list` never prompts: with several access nodes and no node
    // named, every node's connections are listed in turn.
    if opts.list && opts.node.is_none() && opts.service.is_none() && targets.len() > 1 {
        let mut all: Vec<serde_json::Value> = Vec::new();
        for (i, target) in targets.iter().enumerate() {
            let grants = list_grants(&client, Doorway::Owner, Some(&target.spec.service)).await?;
            if json {
                all.push(serde_json::json!({ "node": target.spelling(), "spellings": target.spellings(), "file": target.rel_file, "connections": grants }));
            } else {
                if i > 0 {
                    println!();
                }
                println!("{}:", describe_target(target));
                print_grants(target, &target.picked, Place { on: ctx.on(), instance: None, service: None }, target.spec.display_label(), &grants);
            }
        }
        if json {
            println!("{}", serde_json::json!({ "nodes": all }));
        }
        return Ok(());
    }
    let target = match &opts.service {
        Some(service) => project_target(targets, service, &stored)?,
        None => {
            let mut target = choose_target(project, &program, targets, &others, opts.node.as_deref(), json)?;
            // Named by one of its places: the pick shown is that place's.
            with_install_picks(std::slice::from_mut(&mut target), &stored)?;
            target
        }
    };
    let service = target.spec.service.clone();
    let label = target.spec.display_label().to_string();
    if let Some(instance) = &opts.instance {
        return as_instance(&ctx, &client, instance, &opts, &target, &label).await;
    }
    // A connection written in the source is the old way, refused by the
    // compiler; the line has to go before anything is picked.
    if matches!(target.picked, Pick::WrittenInSource) {
        bail!("{}", written_in_source(&target));
    }
    // A pick here would sit beside the marker that hands the connection to
    // each instance, and never be read: say what the field is instead.
    if matches!(target.picked, Pick::InstanceFilled) && !opts.list {
        bail!(
            "'{}' is connected separately in each instance of the program (`{}: @instance_filled`); \
             manage one instance's with --instance <id>, or remove the marker to pick one connection for everyone",
            target.spelling(),
            target.input
        );
    }
    let cx = Connecting {
        client: &client,
        project_id,
        target: &target,
        service_label: &label,
        interactive,
        json,
        doorway: Doorway::Owner,
        install: install_named(&ctx, &client),
        place: Place { on: ctx.on(), instance: None, service: opts.service.as_deref() },
    };

    if opts.disconnect {
        cx.clear_pick().await?;
        if json {
            println!("{}", cx.answer(serde_json::json!({ "picked": Value::Null })));
        }
        return Ok(());
    }

    let grants = list_grants(&client, Doorway::Owner, Some(&service)).await?;

    if opts.list {
        if json {
            // One JSON OBJECT per line, per the global --json contract.
            // It names the node it listed for: a caller that named one
            // still has to see which one answered, spelled the
            // way the program spells it, and every other name the node
            // has (a file included twice gives it two), which connection
            // this install has picked for it, if any, and the project's,
            // which it uses with none.
            println!(
                "{}",
                cx.answer(serde_json::json!({
                    "picked": target.picked.handle().map(|h| h.id),
                    "projectConnection": target.projects.as_ref().map(|h| h.id),
                    "connections": grants,
                }))
            );
        } else {
            print_grants(&target, &target.picked, cx.place, &label, &grants);
        }
        return Ok(());
    }

    if let Some(id) = &opts.grant {
        let g = grants
            .iter()
            .find(|g| g.id == *id)
            .with_context(|| format!("no stored {label} connection with id {id} (see --list)"))?;
        let rearmed = cx.pick_grant(g).await?;
        if json {
            println!("{}", cx.answer(serde_json::json!({ "picked": g.id, "rearmed": rearmed })));
        }
        return Ok(());
    }

    if let Some(id) = &opts.upgrade {
        let grant = cx.upgrade(&grants, *id, &opts).await?;
        cx.pick_grant(&grant).await?;
        return Ok(());
    }

    // No action flag: connect a new account when --door said so or any
    // flag SHAPES a new connection (--set, --mint, ...; the menu's
    // pick/quit/forget branches would silently drop them, credentials
    // included), else walk the interactive menu over the stored
    // connections.
    if opts.door.is_none() && !opts.shapes_a_new_connection() {
        print_grants(&target, &target.picked, cx.place, &label, &grants);
        let hint = "--grant <id>, --door shared|own, --disconnect, or --forget <id>";
        let whose = if opts.service.is_some() { "project" } else { "node" };
        let menu = if grants.is_empty() {
            format!("(c)onnect a new account, (d)isconnect the {whose}, (q)uit: ")
        } else {
            format!(
                "Pick a connection [1-{}], or (c)onnect a new account, (d)isconnect the \
                 {whose}, (f <N>) forget one, (q)uit: ",
                grants.len()
            )
        };
        let answer = prompt_line(&menu, hint)?;
        let words: Vec<&str> = answer.split_whitespace().collect();
        match words.as_slice() {
            [] | ["q"] => return Ok(()),
            ["d"] => {
                cx.clear_pick().await?;
                return Ok(());
            }
            ["c"] => { /* falls through to the connect flow below */ }
            ["f", n] if !grants.is_empty() => {
                let g = grant_by_number(&grants, n)?;
                if confirm(
                    &format!(
                        "Forget {} for good? Every project pointing at it will need \
                         a reconnect. [yes/no] ",
                        grant_title(g, &label)
                    ),
                    "--forget <id> --yes",
                )? {
                    let cleared = picks_pointing_at(&ctx, g.id).await?;
                    forget_grant(&client, g.id).await?;
                    println!("forgot it.");
                    if !cleared.is_empty() {
                        println!("No longer connected: {}.", cleared.join(", "));
                    }
                } else {
                    println!("kept.");
                }
                return Ok(());
            }
            [n] if !grants.is_empty() && n.parse::<usize>().is_ok() => {
                let g = grant_by_number(&grants, n)?;
                cx.pick_grant(g).await?;
                return Ok(());
            }
            _ if grants.is_empty() => {
                bail!("'{answer}' is not one of the choices; answer 'c', 'd', or 'q'")
            }
            _ => bail!(
                "'{answer}' is not one of the choices; answer a number, 'c', 'd', \
                 'f <N>', or 'q'"
            ),
        }
    }

    let grant = cx.connect_new(&opts).await?;
    cx.pick_grant(&grant).await?;
    Ok(())
}

/// `weft connect --instance <id>`: the instance's side of one
/// instance-filled connection field, through the instance door (see
/// `instance_values::as_instance`).
async fn as_instance(
    ctx: &Ctx,
    client: &DispatcherClient,
    instance: &weft_core::instance::InstanceId,
    opts: &ConnectOpts,
    target: &AccessTarget,
    label: &str,
) -> Result<()> {
    let project_id = ctx.project()?.id();
    let (json, install) = (ctx.json(), install_named(ctx, client));
    let place = Place { on: ctx.on(), instance: Some(instance), service: None };
    super::instance_values::as_instance(ctx, client, instance, |door| async move {
        let cx = Connecting {
            client: &door,
            project_id,
            target,
            service_label: label,
            interactive: is_interactive(),
            json,
            doorway: Doorway::Instance,
            install,
            place,
        };
        instance_connect(&cx, opts).await
    })
    .await
}

/// The instance's side of `weft connect` (list, pick, connect,
/// disconnect), through the same [`Connecting`] steps at the instance
/// door.
async fn instance_connect(cx: &Connecting<'_>, opts: &ConnectOpts) -> Result<()> {
    let (target, label, json) = (cx.target, cx.service_label, cx.json);
    let node = target.spelling();
    let instance = cx.place.instance.context("an instance's connect runs inside an instance")?;
    if !matches!(target.picked, Pick::InstanceFilled) {
        bail!(
            "'{node}' takes the author's connection, not each instance's; write `{}: @instance_filled` on it \
             to have each instance connect its own",
            target.input
        );
    }
    if opts.disconnect {
        cx.clear_pick().await?;
        if json {
            println!("{}", serde_json::json!({ "node": node, "instance": instance, "picked": Value::Null }));
        }
        return Ok(());
    }
    let grants = list_grants(cx.client, Doorway::Instance, Some(&target.spec.service)).await?;
    if opts.list {
        if json {
            println!("{}", serde_json::json!({ "node": node, "instance": instance, "connections": grants }));
        } else {
            print_grants(target, &instance_pick(cx.client, target).await?, cx.place, label, &grants);
        }
        return Ok(());
    }
    let grant = match &opts.grant {
        Some(id) => grants
            .into_iter()
            .find(|g| g.id == *id)
            .with_context(|| format!("instance '{instance}' has no {label} connection with id {id} (see --list)"))?,
        None => cx.connect_new(opts).await?,
    };
    let rearmed = cx.pick_grant(&grant).await?;
    if json {
        println!("{}", serde_json::json!({ "node": node, "instance": instance, "picked": grant.id, "rearmed": rearmed }));
    }
    Ok(())
}

/// What the instance picked for `target`'s connection field, read off
/// the instance door's own list of the fields it fills.
async fn instance_pick(door: &DispatcherClient, target: &AccessTarget) -> Result<Pick> {
    let fields: Vec<weft_core::instance_door::FilledField> =
        crate::client::read_answer(door.get_json("/instance/fields").await?, "the instance's fields")?;
    let node = target.spelling();
    let value = fields.into_iter().find(|f| f.node == node && f.field == target.input).and_then(|f| f.value);
    Ok(match value {
        Some(handle) => Pick::Handle(picked_handle(&node, &target.input, &handle)?),
        None => Pick::None,
    })
}

/// The ambient state of one `weft connect` invocation, threaded once
/// instead of five parameters through every flow.
struct Connecting<'a> {
    client: &'a DispatcherClient,
    /// The project the pick is kept for.
    project_id: Uuid,
    target: &'a AccessTarget,
    /// The SERVICE's display label ("Slack"), never a connection's name.
    service_label: &'a str,
    interactive: bool,
    /// Under --json prose stays off stdout (one JSON object per line).
    json: bool,
    /// Whose connection this is: the author's (picked on the install)
    /// or one instance's (`--instance`, picked at the instance door).
    doorway: Doorway,
    /// The install the pick is kept on, as a person reads it: its target
    /// and its address.
    install: String,
    /// Where the command acts, which every hint carries.
    place: Place<'a>,
}

/// Where one `weft connect` acts: the install target it was run `--on`,
/// the instance it acts inside (`--instance`), if any, and the service
/// whose connection it manages for the whole project (`--service`), in
/// place of one node's. Every command a message hands back names them, so
/// it runs where this one did.
#[derive(Debug, Clone, Copy)]
struct Place<'a> {
    on: Option<&'a str>,
    instance: Option<&'a weft_core::instance::InstanceId>,
    service: Option<&'a str>,
}

impl Place<'_> {
    /// `weft connect` for `target`, here, followed by `rest`.
    fn connect(&self, target: &AccessTarget, rest: &str) -> String {
        let instance = self.instance.map(|i| format!("--instance {i} ")).unwrap_or_default();
        let whose = self.service.map_or_else(|| target.spelling(), |service| format!("--service {service}"));
        super::weft_on(self.on, &format!("connect {whose} {instance}{rest}"))
    }
}

/// The install `client` speaks to, as a message names it: the target the
/// command was run `--on`, and the address.
fn install_named(ctx: &Ctx, client: &DispatcherClient) -> String {
    match ctx.on() {
        Some(on) => format!("the '{on}' install ({})", client.base()),
        None => format!("the install at {}", client.base()),
    }
}

/// Whose connections `weft connect` manages. The author's go through
/// the store's own routes and the pick is kept by the install; a
/// instance's go through the instance door, exactly as the instance's
/// connect page would, with an instance token the command mints for the
/// purpose, and the pick is the instance's own, stored beside its
/// connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Doorway {
    Owner,
    Instance,
}

/// The connect routes both doorways offer, one name each.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Route {
    Grants,
    Doors,
    Direct,
    Begin,
    Status,
}

impl Doorway {
    pub(crate) fn route(self, route: Route) -> &'static str {
        match (self, route) {
            (Doorway::Owner, Route::Grants) => "/access/grants",
            (Doorway::Owner, Route::Doors) => "/access/doors",
            (Doorway::Owner, Route::Direct) => "/access/connect/direct",
            (Doorway::Owner, Route::Begin) => "/access/connect/begin",
            (Doorway::Owner, Route::Status) => "/access/connect/status",
            (Doorway::Instance, Route::Grants) => "/instance/connections",
            (Doorway::Instance, Route::Doors) => "/instance/doors",
            (Doorway::Instance, Route::Direct) => "/instance/connections/direct",
            (Doorway::Instance, Route::Begin) => "/instance/connections/begin",
            (Doorway::Instance, Route::Status) => "/instance/connections/status",
        }
    }
}

/// Delete a stored connection for good. The ONE path to the delete
/// verb, shared with the menu and `weft test-node`'s ephemeral grants.
pub(crate) async fn forget_grant(client: &DispatcherClient, id: Uuid) -> Result<()> {
    client.delete(&format!("/access/grants/{id}")).await
}

/// The places of the project here whose pick on this install is the
/// connection `id`, spelled: what a forget of it takes away with it.
/// Outside a project, nobody's. A project here that cannot be read, or
/// an install whose picks cannot be read, is an error: the forget would
/// otherwise report that nothing lost its connection without knowing.
async fn picks_pointing_at(ctx: &Ctx, id: Uuid) -> Result<Vec<String>> {
    let unknowable = "cannot tell which nodes use this connection, so nothing was forgotten";
    let Some(project) = ctx.project_here().context(unknowable)? else { return Ok(Vec::new()) };
    project_picks_of(&ctx.client()?, project.id(), id).await.context(unknowable)
}

/// The places of `project_id` whose pick on this install is `id`, and the
/// services it is the project's connection to, each as a person reads it. A
/// project the install does not hold (never run, or removed) has no picks
/// to lose; the marked route is what tells it from any other failure.
async fn project_picks_of(client: &DispatcherClient, project_id: Uuid, id: Uuid) -> Result<Vec<String>> {
    if client.get_json_if_found(&format!("/projects/{project_id}")).await?.is_none() {
        return Ok(Vec::new());
    }
    let stored = install_picks(client, project_id).await?;
    let mut pointing = Vec::new();
    for (service, handle) in &stored.services {
        if projects_handle(service, handle)?.id == id {
            pointing.push(format!("every node using the project's '{service}' connection"));
        }
    }
    for (node, fields) in stored.nodes {
        for (field, handle) in &fields {
            if picked_handle(&node, field, handle)?.id == id {
                pointing.push(node.clone());
                break;
            }
        }
    }
    Ok(pointing)
}

/// The connection an install's pick at `node.field` names. One the CLI
/// cannot read is an error naming the place, never "not connected".
fn picked_handle(node: &str, field: &str, handle: &Value) -> Result<PickedHandle> {
    parse_picked(handle).with_context(|| {
        format!(
            "the install's pick for '{node}.{field}' is not a connection this CLI can read ({handle}); \
             upgrade the CLI or the install so the versions match, or connect '{node}' again"
        )
    })
}

/// The connection an install keeps as the project's to `service`, an
/// error when the CLI cannot read it, as [`picked_handle`]'s.
fn projects_handle(service: &str, handle: &Value) -> Result<PickedHandle> {
    parse_picked(handle).with_context(|| {
        format!(
            "the install's '{service}' connection for the project is not a connection this CLI can read ({handle}); \
             upgrade the CLI or the install so the versions match, or connect it again with `weft connect --service {service}`"
        )
    })
}

/// What `--service <service>` acts on: a node of the program that connects
/// to it, for the service's recipe, holding the project's connection as
/// its pick. A service no node would use the project's connection to is
/// refused, naming the ones some would: a node that also runs with no
/// connection never does, nor a field each instance fills.
fn project_target(targets: Vec<AccessTarget>, service: &str, stored: &InstallPicks) -> Result<AccessTarget> {
    let would_use = |t: &AccessTarget| !t.spec.connection_optional && !matches!(t.picked, Pick::InstanceFilled);
    let services: std::collections::BTreeSet<String> = targets.iter().filter(|t| would_use(t)).map(|t| t.spec.service.clone()).collect();
    let mut target = targets.into_iter().find(|t| t.spec.service == service && would_use(t)).with_context(|| {
        let there_are = match services.is_empty() {
            true => "no node here would use one for any service".to_string(),
            false => format!("the services some node would use one for are: {}", Vec::from_iter(services).join(", ")),
        };
        format!(
            "no node of this project would use a project-wide connection to '{service}' (a node that also runs with no connection, \
             and one each instance connects, never do); {there_are}"
        )
    })?;
    target.picked = match stored.services.get(service) {
        Some(handle) => Pick::Handle(projects_handle(service, handle)?),
        None => Pick::None,
    };
    target.projects = None;
    Ok(target)
}

/// Every pick this install keeps for `project_id`: each node's, by place
/// and field, and the project's, by service.
/// A project the install does not hold is an error: a caller declares it
/// first, or asks whether it is there.
pub(crate) async fn install_picks(client: &DispatcherClient, project_id: Uuid) -> Result<InstallPicks> {
    let answer = client.get_json(&format!("/projects/{project_id}/picks")).await?;
    serde_json::from_value(answer).context("read the install's picks")
}

/// Set each target's pick from `stored`, at the place it is named by, and
/// the project's connection it uses with none. A field the source marks for each instance, or holds a connection
/// written in the old way, keeps what the source says.
fn with_install_picks(targets: &mut [AccessTarget], stored: &InstallPicks) -> Result<()> {
    for target in targets {
        if matches!(target.picked, Pick::InstanceFilled | Pick::WrittenInSource) {
            continue;
        }
        let node = target.spelling();
        target.picked = match stored.own(&node, &target.input) {
            Some(handle) => Pick::Handle(picked_handle(&node, &target.input, handle)?),
            None => Pick::None,
        };
        target.projects = match target.projects_in(stored) {
            Some(handle) => Some(projects_handle(&target.spec.service, handle)?),
            None => None,
        };
    }
    Ok(())
}

/// What the source says about a node's connection, off the value its
/// parse holds there: nothing (the install keeps the pick, read after),
/// each instance's, or one written the old way. The parse is enriched,
/// so "nothing written" arrives as the compiler's install-picked marker;
/// an instance's fallback connection is written in the source like any
/// other.
fn source_pick(written: Option<&Value>) -> Pick {
    match written {
        None | Some(Value::Null) => Pick::None,
        Some(v) if weft_core::picks::is_install_picked(v) => Pick::None,
        Some(v) => match weft_core::instance::as_instance_filled(v) {
            Some(filled) if filled.fallback.is_none() => Pick::InstanceFilled,
            _ => Pick::WrittenInSource,
        },
    }
}

/// What to do about a connection written in the source, the old way:
/// the same words the compiler refuses it with.
pub(crate) fn written_in_source(target: &AccessTarget) -> String {
    format!(
        "'{node}.{field}' holds a connection written in the source ({file}). That was the old way of \
         connecting a node: a connection lives in one install, so its id means nothing on any other. \
         Erase that line, then run `weft connect {node}` again; the pick is kept by the \
         install. See {doc}",
        node = target.spelling(),
        field = target.input,
        file = target.rel_file,
        doc = weft_core::picks::PICKS_DOC,
    )
}

// ── Target discovery ────────────────────────────────────────────────────────

/// A node that is NOT connectable, kept only so a refusal can tell
/// "you typed a name that is not here" apart from "that node needs no
/// connection".
struct OtherNode {
    node: String,
    node_type: String,
    /// A node that would check its callers but whose `auth` is "none".
    checks_no_caller: bool,
}

/// Walk main.weft and every `@include`d file (recursively) and pair
/// each access node with its service recipe and what its source says of
/// its connection (the install's pick is read after, `with_install_picks`),
/// plus the leniently flattened program the names came from. Each FILE is
/// parsed standalone and visited once: a subgraph included from two places
/// is one source file, so its access node is one target with two places.
/// What a person calls that node comes from the WHOLE program, flattened
/// once here: a node has one name per place it is at, and the file walk
/// knows nothing about places (a file reached through a nested include is two sites
/// deep, and the alias it was reached by is only the innermost).
///
/// The flattening is the LENIENT one (lex, parse, includes inlined, no
/// enrich and no validation), because connecting is what you do to a
/// program that is not wired up yet: an unresolved type variable or a
/// mis-typed literal leaves the node list whole, and the places come
/// from the node list alone. A parse error is refused the way the file
/// walk refuses one, naming the file and the line.
fn discover(
    project: &weft_compiler::project::Project,
    catalog: &weft_catalog::FsCatalog,
    others: &mut Vec<OtherNode>,
) -> Result<(Vec<AccessTarget>, weft_core::ProjectDefinition)> {
    let main = project.read_main_weft().map_err(|e| anyhow::anyhow!("read {}: {e}", project.main_weft().display()))?;
    // The compiler and the file walk below both key an included file by
    // its path from the root as the reader resolves it (`from_root`), so
    // the two agree however the root is spelled (a symlink in the way).
    let root = &project.root;
    let (program, parse_errors) = weft_compiler::flatten_lenient(
        &main,
        project.id(),
        weft_compiler::CompileFs::disk(root).anchored_at(Some(&project.src_dir())),
        catalog,
    );
    if let Some(first) = parse_errors.first() {
        bail!(
            "{} does not parse (line {}: {}); fix it before connecting, so the \
             nodes to connect can be read from it",
            first.file.clone().unwrap_or_else(|| project.main_weft().display().to_string()),
            first.span.start_line,
            first.message
        );
    }
    let mut out = Vec::new();
    let mut visited: std::collections::BTreeSet<std::path::PathBuf> = Default::default();
    let entry = read_through_compiler(root, &project.src_dir(), weft_compiler::project::ENTRY_FILE, "the entry file")?;
    collect_targets(entry, root, &program, catalog, &mut out, others, &mut visited)?;
    Ok((out, program))
}

/// One file's pass: parse it standalone (the same per-file view the
/// editor edits), collect its access nodes, recurse into its includes.
/// A file reached again is one file already collected, so nothing is
/// added: its every name came from `program` the first time.
fn collect_targets(
    file: weft_compiler::ResolvedFile,
    root: &std::path::Path,
    program: &weft_core::ProjectDefinition,
    catalog: &weft_catalog::FsCatalog,
    out: &mut Vec<AccessTarget>,
    others: &mut Vec<OtherNode>,
    visited: &mut std::collections::BTreeSet<std::path::PathBuf>,
) -> Result<()> {
    let weft_compiler::ResolvedFile { file: weft_compiler::PlacedFile { identity: canonical, from_root }, content: source } = file;
    if !visited.insert(canonical.clone()) {
        return Ok(());
    }
    // The ids this parse hands out have to be the ones `program` keys
    // its places by, or `spellings_of` finds nothing. An included file's
    // nodes are keyed under the file's body id on both sides; the entry
    // file's are bare on the program side (the build compiles it with
    // no source id), so the entry is parsed bare here too. A main.weft
    // wrapped in one top-level group would otherwise come out as
    // `@src:main.x` against the program's `Untitled.x`.
    let is_entry = weft_compiler::source_name::is_entry(&from_root);
    let source_id = (!is_entry).then(|| weft_compiler::source_name::body_id(&from_root));
    // What names the file to a person, in a message and in `--json`.
    let rel_file = weft_compiler::file_reader::slashed(&from_root);
    let base = canonical
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_default();
    let (definition, diagnostics) = weft_compiler::parse_only(
        &source,
        program.id,
        weft_compiler::CompileFs::disk(root).anchored_at(Some(&base)),
        catalog,
        source_id.as_deref(),
    );
    // The lenient parse answers even on broken source, with a PARTIAL
    // node list; operating on that (and rewriting the file from it)
    // would silently work on half the project. Refuse on PARSE errors
    // only: type-level diagnostics (an unresolved type variable in a
    // subgraph viewed standalone, a mis-typed literal) leave the node
    // list complete and the editor edits such files freely.
    if let Some(first) = diagnostics.iter().find(|d| {
        matches!(d.severity, weft_core::node::Severity::Error) && d.code.as_deref() == Some("parse")
    }) {
        bail!(
            "{} does not parse (line {}: {}); fix it before connecting, so the \
             nodes to connect can be read from it",
            rel_file,
            first.line,
            first.message
        );
    }
    let mut includes: Vec<String> = Vec::new();
    for node in &definition.nodes {
        if let Some(path) = &node.include_path {
            includes.push(path.clone());
            continue;
        }
        let spellings = spellings_of(program, &node.id)?;
        let mut note_other = |checks_no_caller: bool| {
            others.push(OtherNode { node: node.id.clone(), node_type: node.node_type.clone(), checks_no_caller })
        };
        let Some(meta) = weft_core::node::MetadataCatalog::lookup(catalog, &node.node_type) else {
            note_other(false);
            continue;
        };
        // The one answer to which field takes a connection and to which
        // recipe: an access node's own, or the scheme a Route's `auth`
        // names.
        let auth = node.written_value(weft_core::access::callers::AUTH_FIELD);
        let field = weft_core::access::callers::connection_field(meta, auth)
            .map_err(|why| anyhow::anyhow!("'{}': {why}", weft_core::project::plain_id(&node.id)))?;
        let Some(weft_core::access::callers::ConnectionField { input, spec }) = field else {
            note_other(meta.features.checks_callers);
            continue;
        };
        // Through `written_value`, never `config`: a constant written for
        // an INPUT PORT has two homes in source and enrich moves it from
        // one to the other (`normalize_port_literals`).
        let picked = source_pick(node.written_value(&input));
        // Left empty, a node that needs its connection skips; one whose
        // recipe runs without one just runs, and reads as any unpicked one.
        let may_stay_empty = weft_core::instance::may_stay_empty(node, &input) && !spec.connection_optional;
        out.push(AccessTarget {
            rel_file: rel_file.clone(),
            node: node.id.clone(),
            node_type: node.node_type.clone(),
            input,
            project_app: meta.access_apps.get(&spec.service).cloned(),
            spec,
            picked,
            may_stay_empty,
            projects: None,
            spellings,
        });
    }
    for path in includes {
        collect_targets(read_through_compiler(root, &base, &path, "@include")?, root, program, catalog, out, others, visited)?;
    }
    Ok(())
}

/// Read the file a program names from `base`, through the compiler's own
/// resolution, so the walk reaches exactly the file the build includes
/// (a `__catalog/` path included) and refuses what the build refuses.
/// `what` names the file in a refusal (`@include`, the entry file).
fn read_through_compiler(
    root: &std::path::Path,
    base: &std::path::Path,
    path: &str,
    what: &str,
) -> Result<weft_compiler::ResolvedFile> {
    use weft_compiler::FileReader as _;
    weft_compiler::DiskFileReader
        .resolve_and_read(root, base, std::path::Path::new(path))
        .map_err(|e| anyhow::anyhow!("{what}: {e}"))
}

/// Parse a picker config value into the handle it must be.
fn parse_picked(v: &Value) -> Result<PickedHandle> {
    let obj = v
        .as_object()
        .context("the value is not an {id, identity} object")?;
    let id = obj
        .get("id")
        .and_then(Value::as_str)
        .context("the value has no string `id`")?
        .parse::<Uuid>()
        .context("the `id` is not a UUID")?;
    let identity = obj
        .get("identity")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(PickedHandle { id, identity })
}

/// The node `id` the way the PROGRAM spells it, which is the only form
/// a person is shown or asked to type. A node in the entry file is its
/// own name. One inside an included file is named through the site that
/// includes the file (`sweep.key`), once per site it is reached
/// through, because the id it is keyed by carries the file's PATH and
/// the language calls that spelling unspellable on purpose.
fn spellings_of(program: &weft_core::ProjectDefinition, id: &str) -> Result<Vec<String>> {
    let spellings: Vec<String> = weft_core::project::places::every_place(program)
        .into_iter()
        .filter(|place| place.id == id)
        .map(|place| weft_core::project::address_of(program, &place.id, &place.path))
        .collect();
    // Every node the file walk finds is a node of the program, at one
    // place at least; a node with none is a file the walk reached that
    // the program does not, and a name made up here would be one no
    // other command takes.
    anyhow::ensure!(!spellings.is_empty(), "'{}' is at no place in this program", weft_core::project::plain_id(id));
    Ok(spellings)
}

impl AccessTarget {
    /// Every way a person may name this node (see [`spellings_of`]).
    pub(crate) fn spellings(&self) -> &[String] {
        &self.spellings
    }

    /// The connection field.
    pub(crate) fn input(&self) -> &str {
        &self.input
    }

    /// The project's connection in `picks` that it uses with none picked
    /// of its own; `None` for a recipe that also runs with no connection.
    // SYNC: projects_in <-> crates/weft-core/src/picks.rs InstallPicks::handle
    pub(crate) fn projects_in<'a>(&self, picks: &'a InstallPicks) -> Option<&'a Value> {
        picks.services.get(&self.spec.service).filter(|_| !self.spec.connection_optional)
    }

    /// The one spelling to print when only one fits: the first, which
    /// [`Self::answer_as`] makes the one the person asked by.
    pub(crate) fn spelling(&self) -> String {
        self.spellings[0].clone()
    }

    /// Put the spelling the person named this node by first, so every
    /// line printed about it answers in their words: asked for
    /// `two.key`, a node a file included twice is `two.key` in the
    /// answer, never the other call's name.
    fn answer_as(&mut self, asked: &str) {
        if let Some(at) = self.spellings.iter().position(|s| s == asked) {
            self.spellings.swap(0, at);
        }
    }
}

/// A target's one-line description: its names, its type, and (for an
/// included file's node) the file it lives in. The names already say
/// which sites reach it (`nightly.key or manual.key`).
fn describe_target(t: &AccessTarget) -> String {
    let mut s = format!("{} ({})", t.spellings().join(" or "), t.node_type);
    // The compiler keys a node inside an included file by the file's
    // path, and that key starts with `@` (`@src:sweep.key`): the one
    // mark that tells a node not of the entry file apart here.
    if t.node.starts_with('@') {
        s.push_str(&format!(" in {}", t.rel_file));
    }
    s
}

/// Any node of the project, found by the name a person types, the same
/// way `weft connect <node>` finds an access node.
pub(crate) struct ResolvedNode {
    /// The compiled id, the key into `program`.
    pub(crate) node: String,
    /// The name the person asked by (the file qualifier dropped).
    pub(crate) spelling: String,
    pub(crate) node_type: String,
    /// Every access node of the project, to read a traced pick off.
    pub(crate) targets: Vec<AccessTarget>,
    pub(crate) program: weft_core::ProjectDefinition,
}

pub(crate) fn resolve_any_node(
    project: &weft_compiler::project::Project,
    catalog: &weft_catalog::FsCatalog,
    name: &str,
) -> Result<ResolvedNode> {
    let (targets, program) = discover(project, catalog, &mut Vec::new())?;
    let (node, _) = super::resolve_node(project, &program, name)?;
    let node_type = program
        .nodes
        .iter()
        .find(|n| n.id == node)
        .map(|n| n.node_type.clone())
        .context("the resolved node is missing from the program")?;
    Ok(ResolvedNode { node, spelling: super::unqualified(name).to_string(), node_type, targets, program })
}

fn choose_target(
    project: &weft_compiler::project::Project,
    program: &weft_core::ProjectDefinition,
    mut targets: Vec<AccessTarget>,
    others: &[OtherNode],
    node: Option<&str>,
    json: bool,
) -> Result<AccessTarget> {
    if let Some(name) = node {
        let known = targets
            .iter()
            .map(describe_target)
            .collect::<Vec<_>>()
            .join(", ");
        let (id, _) = super::resolve_node(project, program, name)
            .map_err(|e| anyhow::anyhow!("{e:#}; the access nodes are: {known}"))?;
        // A node that IS in the program but takes no connection: say
        // that, rather than listing the connectable ones, which reads
        // as "you typed it wrong" when the real answer is "that one
        // needs nothing from you".
        if let Some(other) = others.iter().find(|o| o.node == id) {
            if other.checks_no_caller {
                bail!(
                    "'{name}' checks no caller (its `auth` is \"none\"), so it takes no connection; set \
                     its `auth` to the scheme its callers use ({}) first",
                    weft_core::access::callers::auth_options()[1..].join(", ")
                );
            }
            bail!(
                "'{name}' is a {} and takes no connection: nothing about it is yours to \
                 pick, so there is nothing to connect here. `weft connect --list` shows the \
                 nodes of this project that do take one",
                other.node_type
            );
        }
        let mut found = targets.into_iter().find(|t| t.node == id).with_context(|| {
            format!("'{name}' takes no connection (the access nodes are: {known})")
        })?;
        found.answer_as(super::unqualified(name));
        return Ok(found);
    }
    if targets.len() == 1 {
        let t = targets.remove(0);
        if !json {
            println!("Managing the one access node: {}.", describe_target(&t));
        }
        return Ok(t);
    }
    // Prompt context rides the prompt's stream (stderr), so a --json
    // run's stdout stays one JSON object per line even when the node
    // has to be chosen interactively.
    eprintln!("Access nodes in this project:");
    for (i, t) in targets.iter().enumerate() {
        let status = match (&t.picked, &t.projects) {
            (Pick::None, Some(p)) => format!("uses the project's connection, {}", p.who()),
            (Pick::Handle(p), _) => format!("connected as {}", p.who()),
            (Pick::None, _) if t.may_stay_empty => "not connected, which the program allows (it skips until one is picked)".to_string(),
            (Pick::None, _) => "NOT connected".to_string(),
            (Pick::InstanceFilled, _) => "each instance connects its own (see --instance)".to_string(),
            (Pick::WrittenInSource, _) => "written in the source the old way: erase that line and connect again".to_string(),
        };
        eprintln!("  [{}] {} - {}", i + 1, describe_target(t), status);
    }
    let choice = prompt_line("Which node? ", "weft connect <node>")?;
    let idx: usize = choice
        .trim()
        .parse()
        .ok()
        .filter(|i| (1..=targets.len()).contains(i))
        .with_context(|| format!("pick a number between 1 and {}", targets.len()))?;
    Ok(targets.remove(idx - 1))
}

// ── Stored connections ──────────────────────────────────────────────────────

/// The tenant's stored connections for one service, typed. Shared with
/// `weft test-node`'s live tier, so the CLI has ONE path to the grants
/// API.
pub(crate) async fn list_grants(
    client: &DispatcherClient,
    doorway: Doorway,
    service: Option<&str>,
) -> Result<Vec<GrantSummary>> {
    let path = match service {
        Some(s) => format!("{}?service={}", doorway.route(Route::Grants), percent_encode(s)),
        // No service: every stored connection, every service (the
        // store models the filter as optional the same way). The
        // store-wide listing `--list` falls back to when no project
        // scopes it, and what the recovery hints other commands print
        // (`weft connect --list`) rely on, so it works from anywhere.
        None => doorway.route(Route::Grants).to_string(),
    };
    // The listing asks the broker which shared keys it holds, which the
    // install waits on for as long as the broker's database turns it away.
    let rows = client.waiting_on_its_work().get_json(&path).await?;
    serde_json::from_value(rows).context("parse the connection list")
}

/// Render the store-wide listing (`--list` with no project to scope
/// it): one line per connection with its service, since no node
/// context exists to mark a pick against.
async fn print_all_grants(client: &DispatcherClient, json: bool) -> Result<()> {
    let grants = list_grants(client, Doorway::Owner, None).await?;
    if json {
        println!("{}", serde_json::json!({ "connections": grants }));
        return Ok(());
    }
    if grants.is_empty() {
        println!("No stored connections yet.");
        return Ok(());
    }
    println!("Stored connections (every service):");
    for (i, g) in grants.iter().enumerate() {
        println!("  [{}] {} - {}  (id {}){}", i + 1, g.service, grant_title(g, &g.service), g.id, no_key_note(g));
    }
    Ok(())
}

/// The trailing note on a runtime-owned row whose key is gone: the
/// row is not a working connection until the key is back.
fn no_key_note(g: &GrantSummary) -> String {
    if g.has_credential {
        return String::new();
    }
    format!(
        "  NO KEY BEHIND IT: add an api_key entry for '{}' to the shared-credentials file, or connect your own",
        g.service
    )
}

fn grant_by_number<'a>(grants: &'a [GrantSummary], raw: &str) -> Result<&'a GrantSummary> {
    let idx: usize = raw
        .parse()
        .ok()
        .filter(|i| (1..=grants.len()).contains(i))
        .with_context(|| format!("pick a number between 1 and {}", grants.len()))?;
    Ok(&grants[idx - 1])
}

/// How a stored connection reads in a list: who the account is, then
/// the name the person gave it, the two columns the editor shows, so
/// two keys to one service can be told apart. A connection with no
/// account to name shows its name alone; one stored without a name (a
/// node published it) goes by `service_label`.
fn grant_title(g: &GrantSummary, service_label: &str) -> String {
    let name = g.label.as_deref().unwrap_or(service_label);
    let title = match &g.identity {
        Some(who) => format!("{who} (named \"{name}\")"),
        None => format!("\"{name}\""),
    };
    // Which way to sign in it was made with, when the service offers a
    // choice (a service with one way names it the default one).
    match g.way.as_deref().filter(|way| *way != weft_core::access::spec::DEFAULT_WAY) {
        Some(way) => format!("{title}, signed in with {way}"),
        None => title,
    }
}

/// Print [`grants_listing`].
fn print_grants(target: &AccessTarget, picked: &Pick, place: Place<'_>, label: &str, grants: &[GrantSummary]) {
    print!("{}", grants_listing(target, picked, place, label, grants));
}

/// The one listing of a node's stored connections, the author's or an
/// instance's, or of the project's to a service (`place`): what it is
/// connected as, then every
/// connection with what it can do and its id.
fn grants_listing(target: &AccessTarget, picked: &Pick, place: Place<'_>, label: &str, grants: &[GrantSummary]) -> String {
    let node = target.spelling();
    let for_instance = place.instance.map(|i| format!(" for instance '{i}'")).unwrap_or_default();
    let who = |p: &PickedHandle| grants.iter().find(|g| g.id == p.id).map_or_else(|| p.who(), |g| grant_title(g, label));
    let mut out = match picked {
        Pick::Handle(p) if place.service.is_some() => {
            format!("The project's {label} connection is {}: every node that needs {label} uses it, unless it has one of its own.\n", who(p))
        }
        Pick::None if place.service.is_some() => {
            format!("The project has no {label} connection, so each node that needs {label} uses the one picked for it.\n")
        }
        Pick::Handle(p) => format!("'{node}' is connected as {}{for_instance}.\n", who(p)),
        Pick::None if target.may_stay_empty => format!(
            "'{node}' has no connection picked{for_instance}, which the program allows: it may stay empty, \
             and the node skips as not connected until one is picked.\n"
        ),
        Pick::None => match &target.projects {
            Some(p) => format!("'{node}' has no connection of its own, and uses the project's {label} connection, {}.\n", who(p)),
            None => format!("'{node}' has no connection picked{for_instance}.\n"),
        },
        Pick::InstanceFilled => {
            format!("'{node}' is connected separately in each instance of the program; see one with --instance <id>.\n")
        }
        Pick::WrittenInSource => format!("{}\n", written_in_source(target)),
    };
    let whose = place.instance.map_or_else(|| "Stored".to_string(), |i| format!("Instance '{i}''s"));
    if grants.is_empty() {
        out.push_str(&format!(
            "{whose} {label} connections: none yet; connect one with `{}`.\n",
            place.connect(target, "--door own")
        ));
        return out;
    }
    out.push_str(&format!("{whose} {label} connections:\n"));
    for (i, g) in grants.iter().enumerate() {
        let who = grant_title(g, label);
        let can = if g.owner.is_platform() && !g.has_credential {
            "runs on the runtime's own key, which is NOT configured".to_string()
        } else if g.owner.is_platform() {
            "uses your credits".to_string()
        } else if g.scopes.is_empty() {
            "full access of its credential".to_string()
        } else {
            let joined = g.scopes.join(", ");
            if g.permissions_verified {
                joined
            } else {
                format!("{joined} (claimed)")
            }
        };
        let mark = match (picked, &target.projects) {
            (Pick::Handle(p), _) if p.id == g.id => "  <- picked",
            (Pick::None, Some(p)) if p.id == g.id => "  <- the project's",
            _ => "",
        };
        out.push_str(&format!("  [{}] {who} - {can}  (id {}){mark}{}\n", i + 1, g.id, no_key_note(g)));
    }
    out
}

impl Connecting<'_> {
    /// A `weft` command for a hint, on the install this one runs on.
    fn weft(&self, verb: &str) -> String {
        super::weft_on(self.place.on, verb)
    }

    /// One `--json` answer: what the command acted on (the node, or the
    /// service it manages for the project), with `said`.
    fn answer(&self, mut said: Value) -> Value {
        match self.place.service {
            Some(service) => said["service"] = service.into(),
            None => {
                said["node"] = self.target.spelling().into();
                said["spellings"] = self.target.spellings().into();
                said["file"] = self.target.rel_file.as_str().into();
            }
        }
        said
    }
}

impl Connecting<'_> {
    /// Point the node, at the place it is named by, at this stored
    /// connection: the install's pick for the author, the instance's
    /// value for an instance; and say so. Answers the triggers the
    /// change set up again. When the write fails the connection still
    /// exists, so the error names the way to attach it without redoing
    /// the sign-in.
    async fn pick_grant(&self, g: &GrantSummary) -> Result<Vec<String>> {
        let rearmed = self.write_pick(Some(g.id)).await.with_context(|| {
            format!(
                "the connection is stored as {}; attach it with `{}`",
                g.id,
                self.place.connect(self.target, &format!("--grant {}", g.id))
            )
        })?;
        if !self.json {
            let on = match self.place.instance {
                Some(i) => format!("for instance '{i}'"),
                None => format!("on {}", self.install),
            };
            let (label, title) = (self.service_label, grant_title(g, self.service_label));
            match self.place.service {
                Some(_) => println!("Every node of the project that needs {label} now uses {title} {on}, unless it has one of its own."),
                None => println!("'{}' now uses {title} {on}.", self.target.spelling()),
            }
            if !rearmed.is_empty() {
                println!("The trigger(s) reading it were set up again: {}.", rearmed.join(", "));
            }
        }
        Ok(rearmed)
    }

    /// Forget the node's pick (the stored connection stays) and say so.
    async fn clear_pick(&self) -> Result<()> {
        self.write_pick(None).await?;
        if !self.json {
            let on = match self.place.instance {
                Some(i) => format!("for instance '{i}'"),
                None => "on this install".to_string(),
            };
            let label = self.service_label;
            match (self.place.service, &self.target.projects) {
                (Some(_), _) => println!("The project now has no {label} connection {on}: a node that needs {label} uses only the one picked for it."),
                (None, Some(p)) => println!("'{}' now has no connection of its own {on}, and uses the project's {label} connection, {}.", self.target.spelling(), p.who()),
                (None, None) => println!("'{}' now has no connection picked {on}.", self.target.spelling()),
            }
        }
        Ok(())
    }

    /// Set (`Some`) or clear (`None`) the node's connection where this
    /// command keeps it: the install's picks for the project, or the
    /// instance's values at the instance door.
    async fn write_pick(&self, connection: Option<Uuid>) -> Result<Vec<String>> {
        let place = InstanceFieldRef { node: self.target.spelling(), field: self.target.input.clone() };
        let (path, body) = match self.doorway {
            Doorway::Owner => {
                let service = self.place.service.map(str::to_string);
                let body = match (service, connection) {
                    (Some(service), Some(connection)) => {
                        ChangePicks { set_services: vec![ServicePickInput { service, connection }], ..Default::default() }
                    }
                    (Some(service), None) => ChangePicks { clear_services: vec![service], ..Default::default() },
                    (None, Some(id)) => ChangePicks {
                        set: vec![PickInput {
                            node: place.node,
                            field: place.field,
                            connection: id,
                            service: self.target.spec.service.clone(),
                        }],
                        ..Default::default()
                    },
                    (None, None) => ChangePicks { clear: vec![place], ..Default::default() },
                };
                (format!("/projects/{}/picks", self.project_id), serde_json::to_value(body)?)
            }
            Doorway::Instance => {
                let body = match connection {
                    Some(id) => weft_core::instance_door::ValuesRequest {
                        set: vec![weft_core::run_spec::InstanceValueInput {
                            node: place.node,
                            field: place.field,
                            value: serde_json::json!({ "id": id }),
                        }],
                        clear: Vec::new(),
                    },
                    None => weft_core::instance_door::ValuesRequest { set: Vec::new(), clear: vec![place] },
                };
                ("/instance/values".to_string(), serde_json::to_value(body)?)
            }
        };
        // It answers once the triggers that read the change are set up
        // again, however long their setup takes.
        let answer = self.client.waiting_on_its_work().put_json(&path, &body).await?;
        Ok(crate::client::read_answer::<weft_core::instance_door::ValuesChanged>(answer, "the install's answer to the change")?.rearmed)
    }

    /// Re-run the browser sign-in on the stored connection `id`, in
    /// place, to widen what it holds: only a service with one grant per
    /// account rotates a grant in place.
    async fn upgrade(&self, grants: &[GrantSummary], id: Uuid, opts: &ConnectOpts) -> Result<GrantSummary> {
        let (label, spec) = (self.service_label, &self.target.spec);
        // Upgrading re-runs a browser sign-in on the existing grant;
        // a pasted-credential service has no sign-in to re-run.
        if !spec.needs_browser_consent() {
            bail!(
                "{label} connections are not browser sign-ins, so there is nothing to \
                 upgrade. To change what a connection holds, connect a new one with \
                 --door own and pick it."
            );
        }
        // The store only rotates a grant in place on a one-grant-per-
        // account service; anywhere else a wider connection is simply a
        // new one. Refuse locally, before any prompting.
        if spec.grants != GrantCoexistence::Exclusive {
            bail!(
                "{label} keeps one connection per consent, so there is nothing to \
                 upgrade in place; connect a new account (--door own|shared) and pick it"
            );
        }
        let g = grants
            .iter()
            .find(|g| g.id == id)
            .with_context(|| format!("no stored {label} connection with id {id} (see --list)"))?;
        // A shared-door upgrade's permission set is the app's declared
        // one (the server replaces whatever a client asks for), so
        // nothing is asked and --permissions is refused.
        let ticked = if g.door == Door::Shared {
            if opts.permissions.is_some() {
                bail!(
                    "--permissions applies to the own door; a shared-door connection \
                     carries the app's declared set"
                );
            }
            Vec::new()
        } else {
            ticked_permissions(spec, opts, self.interactive)?
        };
        let shared_app = if g.door == Door::Shared { g.label.clone() } else { None };
        self.consent_flow(g.door, ticked, shared_app, Some(id), None).await
    }
}

// ── Connecting a new account ────────────────────────────────────────────────

impl Connecting<'_> {
    async fn connect_new(&self, opts: &ConnectOpts) -> Result<GrantSummary> {
        let (client, label) = (self.client, self.service_label);
        let spec = &self.target.spec;
        let doors: DoorsStatus = serde_json::from_value(
            client
                .waiting_on_its_work()
                .post_json(
                    self.doorway.route(Route::Doors),
                    &serde_json::to_value(DoorsRequest { spec: spec.clone() })?,
                )
                .await?,
        )
        .context("parse the doors probe")?;
        let is_consent = spec.needs_browser_consent();
        // An instance always connects an account of its own: the shared
        // key is the author's and spends the author's credits.
        let shared_backed = self.doorway == Doorway::Owner
            && (!doors.doors.shared_apps.is_empty() || doors.doors.shared_credential)
            && spec.doors.contains(&Door::Shared)
            && !(is_consent && doors.consent_blocked.is_some());
        let own_offered = spec.doors.contains(&Door::Own);

        let door = match opts.door.as_deref() {
            Some("shared") => Door::Shared,
            Some(_) => Door::Own,
            None if shared_backed && own_offered => {
                let shared_desc = if is_consent {
                    "sign in through weft's app, one click"
                } else {
                    "use weft's key, spends your credits"
                };
                let choice = prompt_line(
                    &format!(
                        "How do you want to connect {label}?\n  [1] shared: {shared_desc}\n  [2] own: bring your own credential\nDoor [1/2]: "
                    ),
                    "--door shared|own",
                )?;
                match choice.trim() {
                    "1" => Door::Shared,
                    "2" => Door::Own,
                    other => bail!("'{other}' is not a door; answer 1 or 2 (or pass --door)"),
                }
            }
            None if shared_backed => Door::Shared,
            None if own_offered => Door::Own,
            None => bail!(
                "no connect door is available for {label} right now{}",
                doors
                    .consent_blocked
                    .as_deref()
                    .map(|r| format!(" ({r})"))
                    .unwrap_or_default()
            ),
        };

        if door == Door::Shared && !shared_backed {
            bail!(
                "the shared door has nothing behind it for {label} right now{}; connect \
                 with --door own instead",
                doors
                    .consent_blocked
                    .as_deref()
                    .map(|r| format!(" ({r})"))
                    .unwrap_or_default()
            );
        }
        if door == Door::Own && !own_offered {
            bail!("{label} does not offer the own door");
        }
        if door == Door::Own && opts.shared_app.is_some() {
            bail!("--shared-app picks a shared-door app; it does nothing with --door own");
        }
        if door == Door::Shared {
            // The own-door flags would be silently dropped on this path;
            // dropping a pasted credential on the floor is the worst way
            // to ignore a flag.
            if !opts.set.is_empty() || !opts.set_env.is_empty() || opts.paste || opts.mint || opts.way.is_some() {
                bail!("--set/--set-env/--paste/--mint/--way fill your own credential; they do nothing with --door shared");
            }
            if opts.label.is_some() {
                bail!("--label names a connection you create yourself; the shared door names it after its app, or after the service");
            }
            // The shared door's permission set is the chosen app's fixed
            // one (or the runtime credential's full reach); nothing a
            // client asks for widens or narrows it.
            if opts.permissions.is_some() {
                bail!(
                    "--permissions applies to the own door; the shared door's permission \
                     set is the app's declared one (shown beside each app)"
                );
            }
            // Any OAuth2 service signs in through a REGISTERED APP on the
            // shared door (a consent, or a server-to-server exchange), so
            // the app choice keys on is_oauth; only a key service uses
            // the runtime's own credential and has no app to pick.
            let app = choose_shared_app(&doors.doors, opts.shared_app.as_deref(), spec.is_oauth())?;
            if is_consent {
                // The one-time displacement warning the editor shows before
                // a shared-door sign-in; an explicit --door shared already
                // is the acknowledgement.
                if opts.door.is_none() {
                    println!(
                        "Note: with a shared app, someone else in the same workspace using it \
                         too may disconnect this connection. Setting up your own avoids that."
                    );
                }
                return self
                    .consent_flow(
                        Door::Shared,
                        Vec::new(),
                        app.map(|a| a.label.clone()),
                        None,
                        None,
                    )
                    .await;
            }
            // A registered app's exchange lands as the user's own account;
            // only the runtime's own key spends its credit.
            if !spec.is_oauth() {
                println!("One click: calls on this connection spend your credits.");
            }
            return connect_direct(
                client,
                self.doorway,
                ConnectDirect {
                    spec: spec.clone(),
                    door: Door::Shared,
                    values: BTreeMap::new(),
                    label: None,
                    permissions: Vec::new(),
                    registration: None,
                    paste: false,
                    way: None,
                    project_id: None,
                    instance: None,
                },
                app.map(|a| a.label.clone()),
            )
            .await;
        }

        // The own door: one page. A paste section, a mint button, a guide,
        // and the credential fields, exactly the parts the spec declares.
        let ticked = ticked_permissions(spec, opts, self.interactive)?;
        self.own_flow(opts, ticked, &doors).await
    }
}

fn choose_shared_app<'a>(
    doors: &'a DoorsAnswer,
    flag: Option<&str>,
    uses_app: bool,
) -> Result<Option<&'a SharedAppChoice>> {
    if !uses_app {
        if flag.is_some() {
            bail!(
                "--shared-app picks a registered app; this service's shared door uses \
                 the runtime's own credential and no app applies"
            );
        }
        return Ok(None);
    }
    if let Some(wanted) = flag {
        return doors
            .shared_apps
            .iter()
            .find(|a| a.label == wanted)
            .map(Some)
            .with_context(|| {
                let known: Vec<&str> = doors.shared_apps.iter().map(|a| a.label.as_str()).collect();
                format!(
                    "no shared app '{wanted}' (the offered apps are: {})",
                    known.join(", ")
                )
            });
    }
    match doors.shared_apps.len() {
        0 => Ok(None),
        1 => Ok(doors.shared_apps.first()),
        _ => {
            println!("Shared apps:");
            for (i, a) in doors.shared_apps.iter().enumerate() {
                println!("  [{}] {} ({})", i + 1, a.label, a.covers.join(", "));
            }
            let choice = prompt_line("Which app? ", "--shared-app <label>")?;
            let idx: usize = choice
                .trim()
                .parse()
                .ok()
                .filter(|i| (1..=doors.shared_apps.len()).contains(i))
                .with_context(|| {
                    format!("pick a number between 1 and {}", doors.shared_apps.len())
                })?;
            Ok(Some(&doors.shared_apps[idx - 1]))
        }
    }
}

/// The permission set a new connect asks for: the --permissions flag,
/// else (interactively) the catalogue with the defaults offered, else
/// the spec's default set (the same set the editor starts with).
fn ticked_permissions(
    spec: &AccessSpec,
    opts: &ConnectOpts,
    interactive: bool,
) -> Result<Vec<String>> {
    let tickable = spec.tickable_permissions();
    let askable = |id: &str| tickable.iter().any(|p| p.id == id);
    if let Some(ids) = &opts.permissions {
        for id in ids {
            if !askable(id) {
                let known: Vec<&str> = tickable.iter().map(|p| p.id.as_str()).collect();
                let why = if spec.permissions.iter().any(|p| p.id == *id && p.always) {
                    format!("'{id}' is asked for on every connect already; leave it out")
                } else if spec.declares_permission(id) {
                    format!(
                        "'{id}' is an own-account-only capability: it is set up inside \
                         the connected account, never asked for at connect"
                    )
                } else {
                    format!(
                        "'{id}' is not in the {} permission catalogue",
                        spec.display_label()
                    )
                };
                bail!("{why} (the askable ids are: {})", known.join(", "));
            }
        }
        return Ok(ids.clone());
    }
    let defaults = spec.default_permissions();
    if tickable.is_empty() || !interactive {
        return Ok(defaults);
    }
    println!("Permissions to ask for ([x] = in the default set):");
    for p in &tickable {
        let mark = if defaults.contains(&p.id) { "x" } else { " " };
        println!("  [{mark}] {} - {} ({})", p.id, p.label, p.description);
    }
    if let Some(url) = &spec.all_permissions_url {
        println!(
            "  (a permission missing here can be found at {url} and added to the node's metadata)"
        );
    }
    let answer = prompt_line(
        "Permission ids, comma-separated (Enter keeps the defaults): ",
        "--permissions <id,id>",
    )?;
    if answer.trim().is_empty() {
        return Ok(defaults);
    }
    let ids: Vec<String> = answer.split(',').map(|s| s.trim().to_string()).collect();
    for id in &ids {
        if !askable(id) {
            bail!("'{id}' is not in the permission list above");
        }
    }
    Ok(ids)
}

impl Connecting<'_> {
    async fn own_flow(
        &self,
        opts: &ConnectOpts,
        ticked: Vec<String>,
        doors: &DoorsStatus,
    ) -> Result<GrantSummary> {
        let (client, label, interactive) = (self.client, self.service_label, self.interactive);
        let target = self.target;
        let spec = &target.spec;
        // An OAuth2 service signs in through an app either way; only an
        // authorization-code grant also needs a browser (client_credentials
        // exchanges the app's credentials server-to-server, direct path).
        let uses_app = spec.is_oauth();
        let is_consent = spec.needs_browser_consent();
        let mut set = parse_set_values(&opts.set, &opts.set_env)?;

        // The ready-credential section of a consent service: paste a token,
        // no app, no browser.
        if opts.paste {
            let paste_fields = spec
                .own_page
                .as_ref()
                .and_then(|p| p.paste.as_ref())
                .map(|p| p.fields.clone())
                .with_context(|| format!("{label} has no paste-a-credential section"))?;
            let values = collect_field_values(
                &paste_fields,
                &mut set,
                "--set name=value",
                interactive,
                false,
            )?;
            refuse_strays(&set, &paste_fields)?;
            return connect_direct(
                client,
                self.doorway,
                ConnectDirect {
                    spec: spec.clone(),
                    door: Door::Own,
                    values,
                    label: connection_name(opts, label, interactive)?,
                    permissions: ticked,
                    registration: None,
                    paste: true,
                    way: None,
                    project_id: None,
                    instance: None,
                },
                None,
            )
            .await;
        }

        // A pasted-credential service's way to sign in, which decides the
        // guide and the fields below: only one this install offers.
        let way = match spec.ways() {
            [] => {
                if opts.way.is_some() {
                    bail!("--way picks one of a pasted credential's ways to sign in; {label} signs in another way");
                }
                None
            }
            _ => Some(chosen_way(spec, &doors.offered_ways, opts.way.as_deref(), label)?),
        };

        // The generated how-to guide, permissions interpolated, exactly as
        // the own page renders it. Terminal-only: in a pipe it is noise a
        // script would have to skip.
        let steps = spec.guide_steps(way, &ticked);
        if interactive
            && !steps.is_empty()
            && opts.set.is_empty()
            && opts.set_env.is_empty()
            && !opts.mint
        {
            println!("How to create your own {label} credential:");
            if let Some(link) = spec.guide_link(way, &ticked) {
                println!("  {link}");
            }
            for (i, s) in steps.iter().enumerate() {
                println!("  {}. {s}", i + 1);
            }
            // A consent app needs the provider to know where to send the
            // user back; the editor's own page shows this too.
            if is_consent {
                if let Some(uri) = &doors.redirect_uri {
                    println!("  Register this callback URL on the provider's site:\n    {uri}");
                }
            }
        }

        // "Create it for me": mint the provider app and prefill its
        // credentials, exactly like the editor's mint button. Minted values
        // stay their own map so a stray one is blamed on the MINT, never on
        // a --set the user did not pass.
        let mut minted: BTreeMap<String, String> = BTreeMap::new();
        if opts.mint {
            if spec
                .own_page
                .as_ref()
                .and_then(|p| p.mint.as_ref())
                .is_none()
            {
                bail!("{label} has no create-it-for-me mint");
            }
            let req = MintAppRequest {
                spec: spec.clone(),
                permissions: ticked.clone(),
            };
            let answer: MintAppResponse = serde_json::from_value(
                client
                    .waiting_on_its_work()
                    .post_json("/access/mint-app", &serde_json::to_value(&req)?)
                    .await?,
            )
            .context("parse the minted app's values")?;
            println!("Minted a fresh {label} app.");
            minted = answer.values;
        }

        let fields = spec.own_fields(way);
        for f in &fields {
            if let Some(v) = minted.remove(&f.name) {
                set.entry(f.name.clone()).or_insert(v);
            }
        }
        if let Some(stray) = minted.keys().next() {
            let known: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
            bail!(
                "the mint returned a value '{stray}' that {label} declares no field for \
             (the fields are: {})",
                known.join(", ")
            );
        }

        if uses_app {
            if is_consent {
                if let Some(reason) = doors.consent_blocked.as_deref() {
                    bail!(
                        "a browser sign-in cannot run right now ({reason}); if {label} has a \
                     paste-a-credential section, use --paste"
                    );
                }
            }
            // The app, mirroring the editor's own page: the form's fields
            // first (every own field optional at the PROMPT so pressing
            // Enter through all of them is a real answer), then decide.
            // Anything typed means the user's own app, all-or-nothing; an
            // entirely blank form falls back to the project's declared app.
            let typed =
                collect_field_values(&fields, &mut set, "--set name=value", interactive, true)?;
            refuse_strays(&set, &fields)?;
            // The connection's name is asked at most once; the own-app path
            // reuses it for both the app label and the connection label.
            let mut chosen_name: Option<String> = None;
            let registration = if typed.is_empty() {
                // The grant's name IS the app's label on this path, so a
                // user-given --label genuinely cannot apply; refuse it
                // rather than drop it.
                if opts.label.is_some() {
                    bail!(
                        "--label names an app you register yourself; the project's declared \
                     app names the connection. Fill the app fields to use your own."
                    );
                }
                match &target.project_app {
                    Some(app) => {
                        println!("Using the project's declared {label} app.");
                        Some(app.clone())
                    }
                    None => bail!(
                        "{label} needs an app to sign in through and this project declares \
                     none; fill the app fields (or pass --set) to use your own{}",
                        if spec.own_page.as_ref().is_some_and(|p| p.mint.is_some()) {
                            ", or pass --mint to create one"
                        } else {
                            ""
                        }
                    ),
                }
            } else {
                if let Some(missing) = fields
                    .iter()
                    .find(|f| !f.optional && !typed.contains_key(&f.name))
                {
                    bail!(
                        "fill in '{}' to use your own app, or leave every app field blank to \
                     use the project's app",
                        missing
                            .label
                            .clone()
                            .unwrap_or_else(|| missing.name.clone())
                    );
                }
                chosen_name = connection_name(opts, label, interactive)?;
                let mut reg = AppRegistration {
                    label: chosen_name.clone().unwrap_or_else(|| label.to_string()),
                    client_id: typed.get("client_id").cloned().unwrap_or_default(),
                    client_secret: typed.get("client_secret").cloned(),
                    extra: BTreeMap::new(),
                };
                for (k, v) in typed {
                    if k != "client_id" && k != "client_secret" {
                        reg.extra.insert(k, v);
                    }
                }
                Some(reg)
            };
            if is_consent {
                return self
                    .consent_flow(Door::Own, ticked, None, None, registration)
                    .await;
            }
            // client_credentials: the same app, exchanged server-to-server
            // in one request, no browser.
            return connect_direct(
                client,
                self.doorway,
                ConnectDirect {
                    spec: spec.clone(),
                    door: Door::Own,
                    values: BTreeMap::new(),
                    label: chosen_name,
                    permissions: ticked,
                    registration,
                    paste: false,
                    way: None,
                    project_id: None,
                    instance: None,
                },
                None,
            )
            .await;
        }

        // A pasted-credential service: collect the fields and connect in
        // one request.
        let values =
            collect_field_values(&fields, &mut set, "--set name=value", interactive, false)?;
        refuse_strays(&set, &fields)?;
        connect_direct(
            client,
            self.doorway,
            ConnectDirect {
                spec: spec.clone(),
                door: Door::Own,
                values,
                label: connection_name(opts, label, interactive)?,
                permissions: ticked,
                registration: None,
                paste: false,
                way: way.map(|w| w.id.clone()),
                project_id: None,
                instance: None,
            },
            None,
        )
        .await
    }
}

/// The way to sign in to a pasted-credential service a connect fills: the
/// one `--way` names, else the only one this install offers (`offered`,
/// the doors probe's), else the one the person picks. A way this install
/// does not offer is refused, naming the ones that work here.
fn chosen_way<'s>(spec: &'s AccessSpec, offered: &[String], flag: Option<&str>, label: &str) -> Result<&'s LoginWay> {
    let ways = spec.ways();
    if let Some(id) = flag {
        let way = spec.chosen_way(Some(id)).map_err(anyhow::Error::msg)?;
        if !offered.contains(&way.id) {
            bail!("{}", spec.cloud_refusal(way));
        }
        return Ok(way);
    }
    let here: Vec<&LoginWay> = ways.iter().filter(|w| offered.contains(&w.id)).collect();
    match here.as_slice() {
        [] => bail!("{}", spec.cloud_refusal(&ways[0])),
        [only] => Ok(only),
        several => {
            let menu: String =
                several.iter().enumerate().map(|(i, w)| format!("\n  [{}] {}", i + 1, w.display_label())).collect();
            let ids: Vec<&str> = several.iter().map(|w| w.id.as_str()).collect();
            let choice = prompt_line(
                &format!("How do you sign in to {label}?{menu}\nWay [1-{}]: ", several.len()),
                &format!("--way {}", ids.join("|")),
            )?;
            choice
                .trim()
                .parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| several.get(i).copied())
                .with_context(|| format!("'{}' is not one of the ways; answer 1 to {} (or pass --way)", choice.trim(), several.len()))
        }
    }
}

/// The connection's list name: the --label flag, else an interactive
/// prompt, else nothing. Nothing is a name too: the store names an
/// unnamed connection after its app, else its service, which is what
/// the prompt's Enter promises.
fn connection_name(
    opts: &ConnectOpts,
    service_label: &str,
    interactive: bool,
) -> Result<Option<String>> {
    if let Some(l) = &opts.label {
        return Ok(Some(l.clone()));
    }
    if !interactive {
        return Ok(None);
    }
    let line = prompt_line(
        &format!("A name for this connection (Enter for \"{service_label}\"): "),
        "--label <name>",
    )?;
    Ok(if line.trim().is_empty() {
        None
    } else {
        Some(line.trim().to_string())
    })
}

/// One direct connect (paste / shared key / server-to-server). Shared
/// with `weft test-node`'s live tier.
pub(crate) async fn connect_direct(
    client: &DispatcherClient,
    doorway: Doorway,
    req: ConnectDirect,
    shared_app: Option<String>,
) -> Result<GrantSummary> {
    let body = serde_json::to_value(&SharedDoorPick {
        shared_app,
        inner: req,
    })?;
    let done = client.waiting_on_its_work().post_json(doorway.route(Route::Direct), &body).await?;
    grant_of(done)
}

impl Connecting<'_> {
    /// The browser sign-in: begin, open the consent page, poll the parked
    /// outcome every 2s until the callback lands, for as long as the
    /// person takes (a line a minute says it is still waiting; Ctrl+C
    /// stops). Refused with no terminal: a script cannot finish a browser
    /// consent, and a poll nobody watches would wait forever.
    async fn consent_flow(
        &self,
        door: Door,
        ticked: Vec<String>,
        shared_app: Option<String>,
        upgrade_grant_id: Option<Uuid>,
        registration: Option<AppRegistration>,
    ) -> Result<GrantSummary> {
        let (client, label, target) = (self.client, self.service_label, self.target);
        if !self.interactive {
            bail!(
                "{label} needs a browser sign-in, which cannot finish without a terminal. \
             Run `{}` yourself{}",
                self.weft("connect"),
                if target
                    .spec
                    .own_page
                    .as_ref()
                    .is_some_and(|p| p.paste.is_some())
                {
                    ", or connect a ready credential with --paste --set name=value"
                } else {
                    ""
                }
            );
        }
        let req = BeginOAuth {
            spec: target.spec.clone(),
            door,
            registration,
            permissions: ticked,
            // The editor sends no project id on a user connect either; the
            // column means "published by a node in this project".
            project_id: None,
            instance: None,
            upgrade_grant_id,
            // Filled by the dispatcher (it knows its public host).
            redirect_uri: String::new(),
        };
        let body = serde_json::to_value(&SharedDoorPick {
            shared_app,
            inner: req,
        })?;
        let started: StartedOAuth =
            serde_json::from_value(client.waiting_on_its_work().post_json(self.doorway.route(Route::Begin), &body).await?)
                .context("parse the sign-in start")?;
        println!(
            "Finish the sign-in in your browser:\n  {}",
            started.consent_url
        );
        if let Err(e) = open::that_detached(&started.consent_url) {
            println!("(could not open a browser here: {e}; open the address yourself)");
        }
        // The grant is created by the provider's callback hitting the
        // dispatcher, independent of this poll: a Ctrl+C or a network blip
        // here does NOT undo a sign-in that already landed.
        println!(
            "Waiting for the sign-in to land (Ctrl+C to stop waiting; if the sign-in \
         completed anyway, `{}` will list the connection)...",
            self.weft("connect")
        );
        // No deadline: the person may take as long as they like in the
        // browser. The install drops a sign-in nobody finished, and the
        // poll then fails naming it; until then a periodic line says what
        // this is waiting on.
        let started_at = std::time::Instant::now();
        let mut last_said = started_at;
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            if last_said.elapsed() >= std::time::Duration::from_secs(60) {
                last_said = std::time::Instant::now();
                eprintln!(
                    "still waiting for the sign-in in your browser ({} min so far; Ctrl+C to stop waiting)",
                    started_at.elapsed().as_secs() / 60
                );
            }
            let outcome = client
                .waiting_on_its_work()
                .get_json(&format!(
                    "{}?state={}",
                    self.doorway.route(Route::Status),
                    percent_encode(&started.state)
                ))
                .await
                // A dropped poll does not undo a sign-in that already
                // landed; the caller needs to know where to look.
                .with_context(|| {
                    format!(
                        "polling the sign-in outcome failed; if the sign-in completed anyway, \
                         the connection shows in `{}`",
                        self.weft("connect --list")
                    )
                })?;
            let outcome: Option<ConnectOutcome> =
                serde_json::from_value(outcome).context("read the sign-in outcome")?;
            match outcome {
                None => continue,
                Some(ConnectOutcome::Failed { error }) => bail!("the sign-in failed: {error}"),
                Some(ConnectOutcome::Done(done)) => return Ok(done.grant),
            }
        }
    }
}

/// What the sign-in status poll answers once a consent lands (`null`
/// while it is still open): the connection made, or why it was not.
/// The same route also answers a chooser's `{"picked": ..}`, but only
/// under a state `begin_picker` minted; this poll's state comes from
/// the sign-in begin, so that shape never reaches it.
// SYNC: ConnectOutcome <-> crates/weft-access-store/src/flows.rs complete_oauth, take_connect_result (the parked result_json), packages/weft-connect/src/core/wire.ts ConsentOutcome
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum ConnectOutcome {
    Done(Box<CompletedConnect>),
    Failed { error: String },
}

/// The grant out of a connect answer. Pure: the caller prints.
fn grant_of(answer: Value) -> Result<GrantSummary> {
    let done: CompletedConnect =
        serde_json::from_value(answer).context("parse the connect answer")?;
    Ok(done.grant)
}

// ── Field input ─────────────────────────────────────────────────────────────

fn parse_set_values(set: &[String], set_env: &[String]) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    let mut put = |k: &str, v: String| -> Result<()> {
        // A repeated key silently last-winning would drop a credential
        // on the floor; the key is safe to name, the values are not.
        if out.insert(k.trim().to_string(), v).is_some() {
            bail!("'{}' was set twice; pass each field once", k.trim());
        }
        Ok(())
    };
    for (i, raw) in set.iter().enumerate() {
        // The error must never echo the value: a user who forgot the
        // `name=` has just typed a SECRET, and printing it puts it in
        // the terminal scrollback and any captured logs.
        let (k, v) = raw
            .split_once('=')
            .with_context(|| format!("--set takes name=value; argument {} has no '='", i + 1))?;
        put(k, v.to_string())?;
    }
    for raw in set_env {
        let (k, var) = raw
            .split_once('=')
            .with_context(|| format!("--set-env takes name=ENV_VAR; '{raw}' has no '='"))?;
        let v = std::env::var(var.trim()).with_context(|| {
            format!(
                "--set-env {raw}: the environment variable '{}' is not set",
                var.trim()
            )
        })?;
        put(k, v)?;
    }
    Ok(out)
}

/// The values for a declared field list: --set wins, then an interactive
/// prompt per missing field (hidden input for secrets). `all_optional`
/// relaxes every field to Enter-to-skip (the own-app form, where an
/// entirely blank form means "use the project's app"); otherwise a
/// missing required field with no terminal bails naming the flag, and
/// optional fields left blank store nothing, same as the editor's form.
pub(crate) fn collect_field_values(
    fields: &[CredentialField],
    set: &mut BTreeMap<String, String>,
    flag_hint: &str,
    interactive: bool,
    all_optional: bool,
) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for f in fields {
        let optional = f.optional || all_optional;
        let label = f.label.clone().unwrap_or_else(|| f.name.clone());
        let (value, supplied_by_flag) = match set.remove(&f.name) {
            Some(v) => (v, true),
            // An optional field with no --set and no terminal simply
            // stores nothing (the editor's form left blank); only a
            // REQUIRED field is worth failing a scripted run over.
            None if !interactive && optional => continue,
            None if !interactive => bail!(
                "'{label}' has no value; pass {flag_hint} (for '{}') to fill it \
                 non-interactively. The fields this connection asks for: {}",
                f.name,
                fields
                    .iter()
                    .map(|f| match (&f.label, f.optional) {
                        (Some(label), false) => format!("{} ({label})", f.name),
                        (Some(label), true) => format!("{} ({label}, optional)", f.name),
                        (None, false) => f.name.clone(),
                        (None, true) => format!("{} (optional)", f.name),
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            None => {
                let suffix = if optional {
                    " (optional, Enter to skip)"
                } else {
                    ""
                };
                let placeholder = f
                    .placeholder
                    .as_deref()
                    .map(|p| format!(" [{p}]"))
                    .unwrap_or_default();
                // A choice lists what it takes, numbered; the answer is
                // a number, a label or the value itself.
                let choices: String = f
                    .options
                    .iter()
                    .enumerate()
                    .map(|(i, option)| match &option.label {
                        Some(shown) => format!("\n  {}. {shown} ({})", i + 1, option.value),
                        None => format!("\n  {}. {}", i + 1, option.value),
                    })
                    .collect();
                let text = match choices.is_empty() {
                    true => format!("{label}{placeholder}{suffix}: "),
                    false => format!("{label}{suffix}, one of:{choices}\nYour choice: "),
                };
                let typed = if f.secret {
                    secret_line(&text)?
                } else {
                    prompt_line(&text, &format!("{flag_hint} (for '{}')", f.name))?
                };
                (typed, false)
            }
        };
        let value = value.trim().to_string();
        if value.is_empty() {
            // An EXPLICIT --set/--set-env with an empty value is a
            // mistake worth stopping on, even on an optional field:
            // treating it as "not supplied" would silently change
            // which credential or app the flow uses.
            if supplied_by_flag {
                bail!("'{label}' was set to an empty value; omit the flag to leave it unset");
            }
            if optional {
                continue;
            }
            bail!("'{label}' cannot be empty");
        }
        // A choice is settled here, so a wrong one is named before
        // anything is sent: a number or a label typed at the prompt
        // becomes the value it stands for, and a `--set` holds the value
        // itself.
        let value = match f.options.is_empty() {
            true => value,
            false => {
                let chosen = if supplied_by_flag { None } else { f.choice_for(&value) };
                let value = chosen.map(str::to_string).unwrap_or(value);
                f.check_choice(&value).map_err(|why| anyhow::anyhow!("{why}"))?;
                value
            }
        };
        out.insert(f.name.clone(), value);
    }
    Ok(out)
}

/// A --set / --set-env key naming no declared field is a typo worth
/// stopping on: the value would silently go nowhere.
fn refuse_strays(set: &BTreeMap<String, String>, fields: &[CredentialField]) -> Result<()> {
    if let Some(stray) = set.keys().next() {
        let known: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
        bail!(
            "no field named '{stray}' is declared (--set/--set-env); the fields are: {}",
            known.join(", ")
        );
    }
    Ok(())
}

/// prompt_line for a secret: hidden echo. Only ever reached
/// interactively (collect_field_values gates first).
fn secret_line(prompt: &str) -> Result<String> {
    Ok(rpassword::prompt_password(prompt)?.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, optional: bool, secret: bool) -> CredentialField {
        CredentialField {
            name: name.into(),
            label: None,
            optional,
            secret,
            placeholder: None,
            options: Vec::new(),
        }
    }

    /// Two keys to one service read apart: who the account is, then
    /// the name the person gave it; a row without either falls back to
    /// its name, then the service's.
    #[test]
    fn a_stored_connection_shows_its_account_and_its_name() {
        let row = |identity: Option<&str>, label: Option<&str>| GrantSummary {
            id: Uuid::nil(),
            service: "firecrawl".into(),
            project_id: None,
            instance: None,
            identity: identity.map(str::to_string),
            label: label.map(str::to_string),
            way: None,
            scopes: vec![],
            permissions_verified: false,
            owner: weft_core::CredentialOwner::own(None),
            door: Door::Own,
            expires_at: None,
            value_names: vec![],
            has_credential: true,
        };
        assert_eq!(
            grant_title(&row(Some("firecrawl"), Some("acme-scraper")), "Firecrawl"),
            "firecrawl (named \"acme-scraper\")"
        );
        assert_eq!(grant_title(&row(None, Some("Firecrawl")), "Firecrawl"), "\"Firecrawl\"");
        assert_eq!(grant_title(&row(None, None), "Firecrawl"), "\"Firecrawl\"");
    }

    /// The instance's listing is the author's listing, said for the
    /// instance, its hint run inside the instance; each row shows the
    /// account and the name.
    #[test]
    fn an_instance_lists_its_connections_like_the_author() {
        let target = AccessTarget {
            rel_file: "main.weft".into(),
            node: "mail".into(),
            node_type: "MailAccess".into(),
            input: "access".into(),
            spec: serde_json::from_value(serde_json::json!({
                "service": "fakeoauth",
                "acquisition": { "kind": "oauth2", "grant": { "kind": "client_credentials" }, "tokenUrl": "https://p/token" },
                "auth": [{ "kind": "header", "name": "Authorization", "value": "Bearer {token}" }],
            }))
            .unwrap(),
            project_app: None,
            picked: Pick::None,
            may_stay_empty: false,
            projects: None,
            spellings: vec!["mail".into()],
        };
        let g = GrantSummary {
            id: Uuid::from_u128(7),
            service: "fakeoauth".into(),
            project_id: None,
            instance: None,
            identity: Some("ada@example.com".into()),
            label: Some("Fake".into()),
            way: None,
            scopes: vec![],
            permissions_verified: false,
            value_names: vec![],
            owner: weft_core::CredentialOwner::Author,
            door: Door::Own,
            expires_at: None,
            has_credential: true,
        };
        let ada = weft_core::instance::InstanceId::new("ada").unwrap();
        let place = Place { on: None, instance: Some(&ada), service: None };
        let listing = grants_listing(&target, &Pick::None, place, "Fake", &[g]);
        assert!(listing.contains("'mail' has no connection picked for instance 'ada'."), "{listing}");
        assert!(listing.contains("Instance 'ada''s Fake connections:"), "{listing}");
        assert!(listing.contains("ada@example.com (named \"Fake\")"), "{listing}");
        let empty = grants_listing(&target, &Pick::None, place, "Fake", &[]);
        assert!(empty.contains("`weft connect mail --instance ada --door own`"), "{empty}");
        // A connection the program lets stay empty reads as allowed, not missing.
        let allowed = AccessTarget { may_stay_empty: true, ..target };
        let listing = grants_listing(&allowed, &Pick::None, place, "Fake", &[]);
        assert!(listing.contains("for instance 'ada', which the program allows: it may stay empty"), "{listing}");
    }

    #[test]
    fn set_values_parse_and_never_echo_a_secret() {
        let m = parse_set_values(&["key=sk-or-123".into(), "region=eu=west".into()], &[]).unwrap();
        assert_eq!(m["key"], "sk-or-123");
        // The first '=' splits; the value keeps the rest verbatim.
        assert_eq!(m["region"], "eu=west");
        // A bare word is refused WITHOUT echoing it: it may be a pasted
        // secret missing its `name=`.
        let err = parse_set_values(&["sk-live-oops".into()], &[])
            .unwrap_err()
            .to_string();
        assert!(!err.contains("sk-live-oops"), "{err}");
        assert!(err.contains("argument 1"), "{err}");
        // A repeated key is refused by NAME only, never the values.
        let err = parse_set_values(&["key=a".into(), "key=b".into()], &[])
            .unwrap_err()
            .to_string();
        assert_eq!(err, "'key' was set twice; pass each field once");
    }

    #[test]
    fn set_env_reads_the_environment() {
        std::env::set_var("WEFT_CONNECT_TEST_SECRET", "shh");
        let m = parse_set_values(&[], &["key=WEFT_CONNECT_TEST_SECRET".into()]).unwrap();
        assert_eq!(m["key"], "shh");
        let err = parse_set_values(&[], &["key=WEFT_CONNECT_TEST_UNSET".into()])
            .unwrap_err()
            .to_string();
        assert!(err.contains("WEFT_CONNECT_TEST_UNSET"), "{err}");
    }

    #[test]
    fn grant_numbers_are_one_based_and_bounded() {
        let grants = vec![GrantSummary {
            id: uuid::Uuid::nil(),
            service: "s".into(),
            project_id: None,
            instance: None,
            identity: None,
            label: None,
            way: None,
            scopes: vec![],
            permissions_verified: false,
            value_names: vec![],
            owner: weft_core::CredentialOwner::Author,
            door: Door::Own,
            expires_at: None,
            has_credential: true,
        }];
        assert_eq!(grant_by_number(&grants, "1").unwrap().id, uuid::Uuid::nil());
        assert!(grant_by_number(&grants, "0").is_err());
        assert!(grant_by_number(&grants, "2").is_err());
        assert!(grant_by_number(&grants, "x").is_err());
    }

    #[test]
    fn collected_fields_take_set_values_and_refuse_strays() {
        let fields = vec![field("key", false, true), field("region", true, false)];
        // All required values via --set, non-interactive: the optional
        // field left unset stores nothing.
        let mut set = parse_set_values(&["key=k".into()], &[]).unwrap();
        let out = collect_field_values(&fields, &mut set, "--set", false, false).unwrap();
        assert_eq!(out.get("key").map(String::as_str), Some("k"));
        assert!(!out.contains_key("region"));
        refuse_strays(&set, &fields).unwrap();
        // A stray key is refused by name.
        let mut stray = parse_set_values(&["key=k".into(), "nope=v".into()], &[]).unwrap();
        collect_field_values(&fields, &mut stray, "--set", false, false).unwrap();
        let err = refuse_strays(&stray, &fields).unwrap_err();
        assert!(err.to_string().contains("nope"), "{err}");
    }

    #[test]
    fn required_field_with_no_terminal_names_the_flag() {
        let fields = vec![field("key", false, true), field("region", true, false)];
        let mut set = BTreeMap::new();
        let err = collect_field_values(&fields, &mut set, "--set", false, false).unwrap_err();
        assert!(err.to_string().contains("--set (for 'key')"), "{err}");
        assert!(err.to_string().ends_with("The fields this connection asks for: key, region (optional)"), "{err}");
    }

    #[test]
    fn all_optional_relaxes_required_fields_for_the_own_app_form() {
        let fields = vec![
            field("client_id", false, false),
            field("client_secret", false, true),
        ];
        let mut set = BTreeMap::new();
        let out = collect_field_values(&fields, &mut set, "--set", false, true).unwrap();
        assert!(out.is_empty());
    }

    /// What `weft connect` reads off a real project, parsed the way it
    /// parses one. The parse is enriched, so a node with nothing written
    /// carries the compiler's install marker, which is no connection
    /// written in the source: reading it as one refused every
    /// `weft connect --grant` on every access node.
    #[test]
    fn the_source_says_what_the_person_wrote_about_a_connection() {
        let dir = tempfile::tempdir().unwrap();
        let project = weft_compiler::project::Project::init(dir.path(), "picks").unwrap();
        let catalog = weft_compiler::build::build_project_catalog(&project.root).unwrap();
        let read = |source: &str| {
            std::fs::write(project.main_weft(), source).unwrap();
            let (targets, _) = discover(&project, &catalog, &mut Vec::new()).unwrap();
            targets.into_iter().next().expect("the access node is a target").picked
        };
        assert!(matches!(read("ws = SlackAccess\n"), Pick::None));
        assert!(matches!(read("ws = SlackAccess { account: @instance_filled }\n"), Pick::InstanceFilled));
        assert!(matches!(read("ws = SlackAccess { account: {\"id\": \"g-1\"} }\n"), Pick::WrittenInSource));
        assert!(matches!(
            read("ws = SlackAccess { account: @instance_filled({\"id\": \"g-1\"}) }\n"),
            Pick::WrittenInSource
        ));
        std::fs::write(project.main_weft(), "ws = SlackAccess { account: @instance_filled(null) }\n").unwrap();
        let (targets, _) = discover(&project, &catalog, &mut Vec::new()).unwrap();
        assert!(matches!(targets[0].picked, Pick::InstanceFilled) && targets[0].may_stay_empty);
    }

    /// A pick the install keeps that this CLI cannot read is an error
    /// naming its place, never shown as "not connected".
    #[test]
    fn an_unreadable_install_pick_names_its_place() {
        let dir = tempfile::tempdir().unwrap();
        let project = weft_compiler::project::Project::init(dir.path(), "picks").unwrap();
        let catalog = weft_compiler::build::build_project_catalog(&project.root).unwrap();
        std::fs::write(project.main_weft(), "ws = SlackAccess\n").unwrap();
        let (mut targets, _) = discover(&project, &catalog, &mut Vec::new()).unwrap();
        let field = targets[0].input.clone();
        let stored = |handle: Value| -> InstallPicks {
            serde_json::from_value(serde_json::json!({ "nodes": { "ws": { field.clone(): handle } }, "services": {} })).unwrap()
        };
        let id = Uuid::new_v4();
        with_install_picks(&mut targets, &stored(serde_json::json!({ "id": id.to_string() }))).unwrap();
        assert!(matches!(&targets[0].picked, Pick::Handle(h) if h.id == id));
        let error = with_install_picks(&mut targets, &stored(serde_json::json!({ "id": "not-a-uuid" }))).unwrap_err();
        assert!(error.to_string().contains(&format!("'ws.{field}'")), "{error:#}");
    }

    /// A node with no pick of its own uses the project's connection to its
    /// service, and says so; its own pick wins. `--service` reads and
    /// names the project's, and a service no node needs is refused with
    /// the ones some do.
    #[test]
    fn a_node_with_no_pick_uses_the_projects_connection() {
        let dir = tempfile::tempdir().unwrap();
        let project = weft_compiler::project::Project::init(dir.path(), "picks").unwrap();
        let catalog = weft_compiler::build::build_project_catalog(&project.root).unwrap();
        std::fs::write(project.main_weft(), "ws = SlackAccess\n").unwrap();
        let targets = || discover(&project, &catalog, &mut Vec::new()).unwrap().0;
        let (own, whole) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut stored = InstallPicks { services: [("slack".to_string(), serde_json::json!({ "id": whole, "identity": "acme" }))].into(), ..Default::default() };
        let mut found = targets();
        with_install_picks(&mut found, &stored).unwrap();
        assert_eq!(found[0].projects.as_ref().map(|handle| handle.id), Some(whole));
        let here = Place { on: None, instance: None, service: None };
        let listed = grants_listing(&found[0], &found[0].picked, here, "Slack", &[]);
        assert!(listed.starts_with("'ws' has no connection of its own, and uses the project's Slack connection, acme.\n"), "{listed}");

        let for_project = project_target(targets(), "slack", &stored).unwrap();
        let place = Place { on: Some("cloud"), instance: None, service: Some("slack") };
        let listed = grants_listing(&for_project, &for_project.picked, place, "Slack", &[]);
        assert!(listed.starts_with("The project's Slack connection is acme: every node that needs Slack uses it"), "{listed}");
        assert!(listed.contains("`weft connect --service slack --door own --on cloud`"), "{listed}");
        let why = project_target(targets(), "gmail", &stored).err().expect("refused").to_string();
        assert!(why.contains("would use a project-wide connection to 'gmail'") && why.ends_with("are: slack"), "{why}");
        let mut per_instance = targets();
        per_instance[0].picked = Pick::InstanceFilled;
        let why = project_target(per_instance, "slack", &stored).err().expect("refused").to_string();
        assert!(why.ends_with("no node here would use one for any service"), "{why}");

        let field = found[0].input.clone();
        stored.nodes.insert("ws".into(), [(field, serde_json::json!({ "id": own }))].into());
        with_install_picks(&mut found, &stored).unwrap();
        assert_eq!(found[0].picked.handle().map(|handle| handle.id), Some(own));
        let listed = grants_listing(&found[0], &found[0].picked, here, "Slack", &[]);
        assert!(listed.starts_with("'ws' is connected as "), "its own pick wins: {listed}");
    }

    /// The shape an include compiles to: the file `src/sweep.weft` is
    /// one body, keyed by its path, and each `@include` of it is a call
    /// site (both groups, neither a node); a node inside it is keyed
    /// under the file's path.
    fn program_including_sweep(sites: &[&str]) -> weft_core::ProjectDefinition {
        let node = |id: &str, scope: &[&str]| {
            serde_json::json!({
                "id": id, "nodeType": "T", "config": {}, "position": { "x": 0.0, "y": 0.0 },
                "inputs": [], "outputs": [], "scope": scope,
            })
        };
        let nodes = vec![
            node("db", &[]),
            node("@src:sweep.key", &["@src:sweep"]),
            node("@src:sweep.inner.key", &["@src:sweep", "@src:sweep.inner"]),
        ];
        let mut groups = vec![
            serde_json::json!({ "id": "@src:sweep", "kind": "body", "nodeIds": ["@src:sweep.key"] }),
            serde_json::json!({ "id": "@src:sweep.inner", "kind": "group", "nodeIds": ["@src:sweep.inner.key"] }),
        ];
        for site in sites {
            groups.push(serde_json::json!({ "id": site, "kind": "call", "body": "@src:sweep", "nodeIds": [] }));
        }
        serde_json::from_value(serde_json::json!({
            "id": "00000000-0000-0000-0000-000000000000",
            "nodes": nodes, "edges": [], "groups": groups,
        }))
        .expect("the fixture deserializes")
    }

    /// A node inside an included file is keyed by the file's PATH, and
    /// the language calls that spelling unspellable: a person names it
    /// through the site that includes the file. `weft connect` used to
    /// print the key and take nothing else, so the only thing that
    /// worked was `@src:sweep.key`, which no other command accepts.
    #[test]
    fn an_included_files_node_is_named_through_its_site() {
        let p = program_including_sweep(&["sweep"]);
        let spelled = spellings_of(&p, "@src:sweep.key").unwrap();
        assert_eq!(spelled, vec!["sweep.key".to_string()]);
        assert!(!spelled[0].contains('@'), "the compiler's id never reaches a person");
    }

    /// One file included twice is one node at two places, with a name
    /// per place, and both have to work.
    #[test]
    fn a_file_included_twice_answers_to_either_site() {
        let p = program_including_sweep(&["nightly", "manual"]);
        assert_eq!(
            spellings_of(&p, "@src:sweep.key").unwrap(),
            vec!["manual.key".to_string(), "nightly.key".to_string()]
        );
    }

    /// A node nested in a group inside that file keeps the whole tail.
    #[test]
    fn a_nested_node_keeps_the_rest_of_its_address() {
        let p = program_including_sweep(&["sweep"]);
        assert_eq!(spellings_of(&p, "@src:sweep.inner.key").unwrap(), vec!["sweep.inner.key".to_string()]);
    }

    /// A node of the entry file is already written the way it is read.
    #[test]
    fn a_node_of_the_entry_file_is_its_own_name() {
        let p = program_including_sweep(&["sweep"]);
        assert_eq!(spellings_of(&p, "db").unwrap(), vec!["db".to_string()]);
    }

    /// `weft connect <node>` over a real project whose access node lives
    /// in a file included at two sites: each site's name picks it and is
    /// the name it answers in, the compiler's own key and the bare name
    /// are refused with both names that work, and a pick written for one
    /// site (keyed the way `write_pick` keys it) reads back as connected
    /// at that site only.
    #[test]
    fn an_included_access_node_is_named_by_its_site_and_its_pick_reads_back_there() {
        let dir = tempfile::tempdir().unwrap();
        let project = weft_compiler::project::Project::init(dir.path(), "sites").unwrap();
        let catalog = weft_compiler::build::build_project_catalog(&project.root).unwrap();
        std::fs::create_dir_all(project.src_dir().join("lib")).unwrap();
        std::fs::write(
            project.src_dir().join("lib/part.weft"),
            "Group(text: String) -> (access: Access) {\n  key = PostgresAccess\n  self.access = key.access\n}\n",
        )
        .unwrap();
        std::fs::write(
            project.main_weft(),
            "src = Text { value: \"hello\" }\none = @include(\"lib/part.weft\")\none.text = src.value\n\
             two = @include(\"lib/part.weft\")\ntwo.text = src.value\n",
        )
        .unwrap();
        let choose = |name: &str| {
            let mut others = Vec::new();
            let (targets, program) = discover(&project, &catalog, &mut others).unwrap();
            choose_target(&project, &program, targets, &others, Some(name), true)
        };
        for place in ["one.key", "two.key"] {
            let target = choose(place).unwrap();
            assert_eq!(target.spelling(), place, "it answers in the name it was asked by");
            assert!(target.spellings().iter().all(|s| !s.contains('@')), "{:?}", target.spellings());
        }
        for nobodys in ["key", "@src:lib:part.key"] {
            let why = format!("{:#}", choose(nobodys).err().expect("refused"));
            assert!(why.contains("one.key") && why.contains("two.key"), "{nobodys}: {why}");
        }

        let id = Uuid::from_u128(9);
        let mut one = choose("one.key").unwrap();
        let mut two = choose("two.key").unwrap();
        let stored: InstallPicks =
            serde_json::from_value(serde_json::json!({ "nodes": { "one.key": { one.input(): { "id": id.to_string() } } }, "services": {} })).unwrap();
        with_install_picks(std::slice::from_mut(&mut one), &stored).unwrap();
        with_install_picks(std::slice::from_mut(&mut two), &stored).unwrap();
        let place = Place { on: None, instance: None, service: None };
        let listed = grants_listing(&one, &one.picked, place, "Key", &[]);
        assert!(listed.contains(&format!("'one.key' is connected as {id}")), "{listed}");
        let listed = grants_listing(&two, &two.picked, place, "Key", &[]);
        assert!(listed.contains("'two.key' has no connection picked"), "{listed}");
    }

    /// A Route checking its callers is a node to connect, to the recipe
    /// of the scheme its `auth` names; one checking nobody is refused,
    /// saying to set its `auth` first.
    #[test]
    fn a_route_checking_its_callers_connects_to_its_schemes_recipe() {
        let dir = tempfile::tempdir().unwrap();
        let project = weft_compiler::project::Project::init(dir.path(), "gated").unwrap();
        let catalog = weft_compiler::build::build_project_catalog(&project.root).unwrap();
        std::fs::write(
            project.main_weft(),
            "secure = Route { path: \"secure\", auth: \"api_keys\" }\nsigned = Route { path: \"signed\", auth: \"hmac_sha256\" }\n\
             open = Route { path: \"open\", auth: \"none\" }\n",
        )
        .unwrap();
        let choose = |name: &str| {
            let mut others = Vec::new();
            let (targets, program) = discover(&project, &catalog, &mut others).unwrap();
            choose_target(&project, &program, targets, &others, Some(name), true)
        };
        let secure = choose("secure").unwrap();
        assert_eq!((secure.input(), secure.spec.service.as_str()), ("connection", "api_key_auth"));
        assert_eq!(choose("signed").unwrap().spec.service, "hmac_auth");
        let why = format!("{:#}", choose("open").err().expect("refused"));
        assert!(why.contains("checks no caller") && why.contains("api_keys"), "{why}");
    }

    /// A node at no place in the program is refused, never given a
    /// name no other command would take.
    #[test]
    fn a_node_the_program_does_not_place_is_refused() {
        let p = program_including_sweep(&[]);
        let err = spellings_of(&p, "@src:sweep.key").unwrap_err().to_string();
        assert!(err.contains("'sweep.key' is at no place"), "{err}");
    }

    /// The way a connect fills: the one `--way` names, if this install
    /// offers it, else the only one it offers; one it does not offer, or
    /// none at all, is refused naming what works here.
    #[test]
    fn the_way_to_sign_in_is_named_or_the_only_one_offered() {
        let spec: AccessSpec = serde_json::from_value(serde_json::json!({
            "service": "agent", "label": "Agent",
            "acquisition": { "kind": "static", "ways": [
                { "id": "subscription", "label": "Subscription", "localOnly": true, "fields": [{ "name": "token" }] },
                { "id": "apiKey", "label": "API key", "fields": [{ "name": "key" }] }
            ] }
        }))
        .unwrap();
        let offered = |ids: &[&str]| ids.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let both = offered(&["subscription", "apiKey"]);
        assert_eq!(chosen_way(&spec, &both, Some("subscription"), "Agent").unwrap().id, "subscription");
        let cloud = offered(&["apiKey"]);
        assert_eq!(chosen_way(&spec, &cloud, None, "Agent").unwrap().id, "apiKey", "the only one offered");
        let why = chosen_way(&spec, &cloud, Some("subscription"), "Agent").unwrap_err().to_string();
        assert!(why.contains("works only on a local install") && why.ends_with("connect it with 'API key' instead"), "{why}");
        let why = chosen_way(&spec, &cloud, Some("oauth"), "Agent").unwrap_err().to_string();
        assert!(why.contains("no way to sign in named 'oauth'"), "{why}");
        let why = chosen_way(&spec, &[], None, "Agent").unwrap_err().to_string();
        assert!(why.contains("works only on a local install"), "{why}");
    }

    /// A connection made with one of several ways says which, in the list.
    #[test]
    fn a_connection_lists_the_way_it_was_made_with() {
        let mut g: GrantSummary = serde_json::from_value(serde_json::json!({
            "id": Uuid::nil(), "service": "agent", "projectId": null, "identity": null, "label": "mine",
            "way": "subscription", "scopes": [], "permissionsVerified": false, "owner": "author", "door": "own",
            "expiresAt": null
        }))
        .unwrap();
        assert_eq!(grant_title(&g, "Agent"), "\"mine\", signed in with subscription");
        g.way = Some(weft_core::access::spec::DEFAULT_WAY.into());
        assert_eq!(grant_title(&g, "Agent"), "\"mine\"", "a service with one way names no way");
    }

    /// A forget asks the install which of the project's nodes lose their
    /// connection. A project it does not hold loses none; a 404 without the
    /// marker (an install missing the route) stays an error.
    #[tokio::test]
    async fn a_project_the_install_does_not_hold_has_no_picks_to_lose() {
        use axum::{http::StatusCode, response::IntoResponse, routing::get, Json, Router};
        let (held, gone, unmarked, id) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let app = Router::new()
            .route("/projects/{project}", get(move |axum::extract::Path(project): axum::extract::Path<Uuid>| async move {
                match project {
                    p if p == held => Json(serde_json::json!({})).into_response(),
                    p if p == gone => (StatusCode::NOT_FOUND, [("x-weft-not-found", "project")], "no project").into_response(),
                    _ => (StatusCode::NOT_FOUND, "no route").into_response(),
                }
            }))
            .route("/projects/{project}/picks", get(move || async move {
                Json(serde_json::json!({
                    "nodes": {
                        "mine": { "account": { "id": id.to_string() } },
                        "other": { "account": { "id": Uuid::new_v4().to_string() } },
                    },
                    "services": { "slack": { "id": id.to_string() }, "gmail": { "id": Uuid::new_v4().to_string() } },
                }))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = DispatcherClient::new(format!("http://{}", listener.local_addr().unwrap()), None);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        assert_eq!(project_picks_of(&client, held, id).await.unwrap(), vec!["every node using the project's 'slack' connection".to_string(), "mine".to_string()]);
        assert!(project_picks_of(&client, gone, id).await.unwrap().is_empty());
        assert!(project_picks_of(&client, unmarked, id).await.is_err());
    }
}
