# How connections work

A credential never appears in your program. It lives in weft's own store, and
what travels a wire is a reference with nothing secret in it.

## Four things that sound alike

| | What it is | Who writes it |
|---|---|---|
| **The recipe** | How a credential is obtained, how a request is signed, what the permissions are, how events arrive. Pure declaration, no code | Whoever wrote the access node |
| **A registered app** | One OAuth application: its client id, its secret, the permissions it asks for | The operator, in the apps file |
| **A connection** | One account somebody connected. Its sealed values, its permissions, who it belongs to | The person who connected it |
| **The `Access` value** | The reference your program passes around | The runtime, when it builds a node's inputs |

For OAuth the first two are different things: the app is the software asking,
and the connection is the account that said yes. A pasted API key needs no app
and is still a connection, and so is a hostname, a username and a password for
a mail server.

## What actually travels

```json
{
  "__weft_access__": {
    "accessId": "11111111-2222-3333-4444-555555555555",
    "service": "slack",
    "identity": "Acme",
    "requiresPermissions": ["chat:write"]
  }
}
```

The runtime stamps the `requires` lists on **per consuming node**, from what
that node's input said it needed: its `requiresScopes` becomes
`requiresPermissions`, and its `requiresValues` stays `requiresValues`, each
there only when the node asked for some. So the same connection
carries different requirements depending on which node is about to use it.
When that node opens it, a missing stored value is refused, and so is a missing
permission on a verified connection (one whose provider said what it granted),
rather than failing halfway through a call.

## Shared, or your own

| Door | What it is |
|---|---|
| `shared` | One click on a credential weft holds: a registered application, or the runtime's own key, spending its credit |
| `own` | You bring your own. A page with the paste fields, and sometimes a guide or a button that creates the application for you |

`own` is the default. Offering `shared` is something a service's recipe has to
declare, and what sits behind it is whatever the operator put in
[the apps file](the-apps-file.md).

A permission a recipe marks as only working on your own account can never be
served by the runtime's credential. The editor greys that option out and
resolution refuses it.

## A way that stays on your machine

A service whose key is pasted can offer more than one way to sign in, and a
recipe can keep one of them to a local install, so the credential never leaves
your own machine. A Claude subscription's token is one: Anthropic does not let
another product hold a claude.ai login.

On a cloud install, the connect form leaves that way out and `weft connect`
refuses it. `weft migrate connections` skips a connection made with it and
says why. If one is on a cloud install some other way, opening it fails before
its credential is handed to anything:

```text
the 'claude_code' access needs reconnecting: the 'my sub' connection was made on
a local install; signing in to Claude Code with 'Claude subscription' works only
on a local install, so that the credential stays on the person's own machine,
and this install runs on a cloud; connect it with 'API key' instead
```

To declare one, go and read
[declaring a service](declaring-a-service.md#pasting-a-key).

## An instance's own connections

In a program with instances, an access node whose connection is written
`account: @instance_filled` holds no connection in the source: each instance
gets its own, and a run for that instance uses it. For how that works, go and
read
[programs with instances](../running/instances.md#what-an-instance-fills-instance_filled).

## What weft can actually tell you about a credential

Providers differ in how much they admit, and weft records which kind of answer
it got.

| What the provider does | Is it authoritative? |
|---|---|
| States exactly what it granted | **Yes** |
| Lets weft ask the credential to describe itself | **Yes** |
| Confirms only that the credential is alive | No |
| Says nothing at all | No |

That distinction decides what gets blocked. A permission weft **knows** is
missing blocks the node that needs it. A permission that is only claimed, or
unknown, lets the call through, because refusing would block every pasted key
on every service that reports nothing.

Stored values are simpler and have no unknown case: if a node needs
`imapHost` and the connection has not got one, the node never starts.

Connecting also runs the service's own check, but **only when that check is
free**. Anything paid, or ambiguous because it might bill depending on the
account, is skipped, so a bad credential sometimes shows up for the first time
when a node tries to use it.

One thing that is always checked: if you tick permissions and the provider
hands back fewer, the connect is refused naming the one you did not get.

## Refreshing

Lazily, when a node opens the connection, and only if the token expires within
the next minute. There is no background keep-alive.

Two things opening the same connection at once queue behind each other, so it
refreshes once and both get the fresh values.

A node can also ask for a refresh itself, when the service refused the token
it was handed (`ctx.renew`). weft refreshes only while the connection still
holds exactly what that node was handed. So if ten nodes ask at once, there is
one refresh and all ten get its result, and a node that asks after another
node's refresh landed gets the new token without weft calling the provider
again. A provider whose refresh token rotates (each refresh retires the one
before) is safe to share for that reason: weft alone ever holds the refresh
token, so no node can use it up under another.

How it refreshes depends on the recipe. A sign-in sends its refresh token to
the token endpoint, a `client_credentials` app asks for a new token, and a
recipe that declares its own `refresh` call runs that instead. A pasted login
whose way declares a `renewal` (Codex's ChatGPT login) runs that renewal. Whichever it
is, the answer is read the way the recipe says, the new token and expiry are
stored, a new refresh token replaces the old one when the provider rotates
them, and the recipe's captures update what they find. For those keys, go and
read [declaring a service](declaring-a-service.md#reading-the-token-answer).

Only a token with a known expiry is ever refreshed, which is why a connect is
refused when the provider's answer names none and the connection could be
renewed. A recipe whose provider says its tokens never expire declares
`neverExpires`.

If a refresh answer names no expiry, or one weft cannot read (a lifetime of
`0` included), the new token is given the lifetime the provider stated for
the one before it, so the connection is not refreshed again every time a node
opens it.

When a refresh cannot happen, it fails loudly rather than retrying into
nothing:

```text
the 'google' access needs reconnecting: the provider issued no refresh token,
so the expired sign-in cannot be renewed
```

A pasted credential that expired says so too, because there is nothing to
refresh it with.

If the provider is busy or down when weft refreshes (it answers 408, 429 or
a 5xx, or does not answer at all), nothing is wrong with the connection, so
it never asks you to reconnect: the node fails with the provider's own
answer (`token endpoint answered 503 ...`, or `token endpoint unreachable:
...`), and the refresh is tried again the next time the connection is
opened.

## Where the secrets are

Sealed with AES-256-GCM, under a key that belongs to one install: no two
installs share one. Service names, client ids, which permissions were granted
and who owns what stay readable, so weft can query them. Only the credentials
themselves are sealed.

**If you want to know where your key is**, run `weft daemon which` and read its
`secrets:` line. That file is `secrets.env` in the install's folder
(`~/.local/share/weft/secrets.env` for the default install), only your user can
read it, and the key is its `CREDENTIAL_ENCRYPTION_KEY` line. The first
`./setup.sh` of an install makes the key at random and ends by telling you
where it put it. On a cloud install, Terraform makes it and hands it to every
service as a secret.

**If you back up the database, back that file up with it.** A database backup
opens nothing without the key, and the key is nowhere in the database.

**If the install does not start because its key is not the database's**, put
the right key back first. That happens when `secrets.env` was lost or replaced,
or when a database backup was restored beside another install's file.
`weft daemon start` then gives the runtime half a minute of new tries and
stops, with the runtime's own words:

```text
weft's runtime did not start. It last ended saying:
... so nothing was changed and the install did not start.
First, put the right key back. ...
```

Restore `secrets.env` from the backup you took with the database, run
`weft daemon start` again, and nothing is lost.

**If the key is gone for good**, what it sealed cannot be read back by anybody,
and the way on is to forget it:

```bash
weft daemon forget-unreadable
```

It lists what the install's key does not open, by name where a name is stored
in the clear, and says how much the key does open:

```text
This install's key opens 4 of the 7 sealed values it stores. It does not open what these 3 rows hold:
  1 x connection an infra node published (no field asks for it again: run `weft infra rebake <node>` in its project, and the node publishes a new one, or says what its infrastructure needs first)
      node db in project shop
  1 x saved connection (each field that used it asks for a connection again)
      slack "Work" (me@example.com)
  1 x subscription to a service's events (weft subscribes again by itself once the connection its trigger uses opens: at once if that connection stays, else when you connect the service again)
      slack message
Whatever the key opens stays as it is. A run that is waiting and later asks for something forgotten fails then, and has to be started again.
```

If it says the key opens nothing at all, check the key before anything else:
that usually means a wrong or mistyped key, and the right one loses nothing.

Then it tells you that confirming stops the runtime and its workers, and asks
you to type `forget 3` (the count it found). Anything else you type leaves
everything alone. Once you confirm, it stops them, looks again (a running
install may have changed the list, and a changed list is shown and asked about
again), and removes exactly those rows in one step, which either finishes or
leaves the database as it was.

If you are scripting this, the listing prints the words to pass, which carry a
short code of the exact rows listed:

```bash
weft daemon forget-unreadable --confirm "forget 3 9f2c1a7b"
```

Another set of rows has another code, even when the count is the same, so a
script never forgets anything but the list it was written against. Run the
command once without `--confirm` to get the words: with no terminal it prints
the list and them, and forgets nothing.

After that, `weft daemon start` starts the install, and each field that used a
forgotten connection asks for one again in the editor and in `weft connect`.
A connection an infra node published is not picked by any field, so its line
in the list says what to run instead. Nothing runs any of this for you: a
start never forgets anything.

On a cloud install the key is the secret named `CREDENTIAL_ENCRYPTION_KEY`, and
putting it back means giving that secret the value it had. If that value is
gone, the same listing and the same confirmation are in the runtime's own
binary: run `weft-runtime forget-unreadable` once with the environment the
install's services run with (their image, their `WEFT_DATABASE_URL`, their
key). weft has no workflow that does it for you.

**If you want to bring your own key**, set `CREDENTIAL_ENCRYPTION_KEY` in your
shell or your `.env` before the install's first `./setup.sh`. It is 32 bytes in
base64:

```bash
openssl rand -base64 32
```

Once an install has a key it keeps it, and a `./setup.sh` that finds a different one
in your shell changes nothing and tells you where the kept one is. There is no
rotation: no key opens what another sealed.

**If you want to move an install that already has a key to your own**, you
connect every service again, because of that. Stop it with `weft daemon stop`,
put your key on the `CREDENTIAL_ENCRYPTION_KEY` line of its `secrets.env` (and
have the same key, or none, in your shell and `.env`), run
`weft daemon forget-unreadable` and confirm, then `weft daemon start` and
connect each service again.

**If your install is older than its own key**, it sealed under a key written in
weft's public source. The first start after the update seals every stored
secret again under the install's own, in one step that either finishes or
leaves the database exactly as it was, and checks that each one opens under
the new key before it keeps the result. A secret that opens under neither key
stops the start, changes nothing, and names the rows.

## The rest

For connecting one, go and read
[connecting an account](../build/connections.md). For using one inside a node,
[using a connection in a node](using-one-in-a-node.md). For writing a recipe,
[declaring a service](declaring-a-service.md).
