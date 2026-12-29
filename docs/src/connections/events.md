# Events from a service

A trigger that waits for a Slack message, a new row in a sheet, a page changing
in Notion. The service has something to tell you, and there are two roads it
can travel.

## The two roads

**Dial out.** weft makes an authenticated call that hands back a socket
address, connects out, and holds the line. Nothing needs to reach your machine,
so this works from a laptop behind a router.

**Dial in.** The service posts each event to an address you published. That
needs [a public address](../build/public-address.md), and it is the only road a
shared application can use, and the only road most services offer at all.

You never choose. You name a connection and a filter, and the transport follows
from what the service declares and what your environment can serve. On a cloud
install, if the service can push these events for your account, weft
takes the push, so nothing has to stay running between events. Otherwise weft
dials out when it can, because that needs nothing from you.

## What a topic declares

A service declares a map of topics, because one provider can genuinely report
along several independent channels at once.

| Key | What it says |
|---|---|
| `fields` | The named facts of one event, and where each lives in the payload. A dotted path, or `header:X-Some-Header` (a push that sends that header twice with two different values is refused) |
| `account` | Which stored value names the account on a connection, and where the same id sits on an event. That pair is what routes a shared application's events to the right connection |
| `socket` | Present when the service offers dial out |
| `webhook` | Present when the service dials in |

Everything downstream works on the **names**. Subscriptions filter on them and
triggers fan them out, so neither a filter nor a trigger node ever writes a
provider's path.

## Holding a socket

Each message the service sends down the socket is a frame. A `socket` topic
declares how weft gets the socket and how it reads the frames:

| Key | What it is |
|---|---|
| `connect` | The authenticated call that returns the socket's address. weft makes this call again on every reconnect, because each address works only once |
| `urlFrom` | Which of the call's `captures` (the values it keeps from the call's answer) carries the address. Leave it out when the capture is named `url` |
| `replies` | The acknowledgements the service asks for. Each one has a `whenField` and a `frame`: when an incoming frame has a value at `whenField`, weft sends the `frame` template back, with `{value}` replaced by that value |
| `eventPath` | Where the event sits inside a frame. Leave it out when the frame is the event |
| `frames` | Which frames belong to this topic, as conditions on the frame (their shape is below). All of them must hold |
| `multiAccount` | Set it when one socket carries the events of every workspace or account that installed your app. A subscription for one account then hears only the frames that name its account |

**One credential gets one socket.** If two topics of a service open their
socket with the same `connect` call, weft opens that socket once, in the
process that keeps your triggers' connections open, and both topics read from
it. Two connections that use the same credential share the socket too, like
two workspaces that installed one Slack app.

That holds inside one holder, and an install on your machine has one. On a
cloud install with several holders, two triggers on the same Slack app can be
held by different holders, and each holder opens its own socket. Slack sends
each event to only one of those sockets, so a trigger held by the other holder
does not get that event.

This is because of Slack: when an app has several sockets open, Slack sends
each event to any one of them, so with a socket per topic a button click could
land on the socket that reads messages.

If the worker of one trigger on a shared socket is slow to take its events,
the other triggers on that socket still get theirs. Each trigger gets its
events one at a time, in the order they came. weft keeps up to 8 of a slow
trigger's events in memory, and any more go to that trigger's queue in the
database, where they wait until a worker has room. An event that went through
that queue can start its run after one that arrived later.

Those few events in memory are put in the trigger's queue too when weft stops
or hands the socket to another holder, so a restart or an update loses none of
them. They are lost only if the process dies suddenly (it is killed, or the
machine goes down): the provider was already told they arrived, so it does not
send them again.

If your topics share a socket, give each one `frames`, so weft can tell which
topic a frame is for. Slack's topics tell their frames apart by `type`:

```json
"frames": [{ "field": "type", "op": "eq", "value": "events_api" }]
```

A condition is a `field` (a dotted path into the frame), an `op` (`eq`, `neq`,
`contains`, `regex`, `exists` or `not_exists`) and a `value` for the ops that
compare. A frame that matches the `frames` of several topics goes to the
subscriptions of all of them. A topic alone on its socket can leave `frames`
out, and it gets every frame that carries something at `eventPath`.

If topics share a socket and one of them leaves `frames` out, the node is
refused when its metadata loads:

```text
service 'slack' topics 'files' and 'interactions' open their socket with the
same connect call, so they share one socket, and 'files' does not say which of
its frames are its own; declare `socket.frames` on each (conditions on a frame,
such as its type)
```

If a frame arrives that no subscribed topic matches, it starts nothing. If
weft already acknowledged that frame through `replies`, the service will not
send it again, so the listener logs a warning. The warning lists the topics on
the socket and the frame's values at the fields your `frames` conditions check:

```text
a frame the socket acknowledged belongs to no topic a trigger here subscribes
to; it starts nothing
```

You will see this warning when your app is subscribed, at the service, to
events none of your triggers listens for. Either turn those events off in the
app's settings at the service, or add a trigger that listens for them.

## Receiving a push

weft waits at most 2 seconds for the workers of the triggers a push feeds,
whatever they are doing, then answers the provider. For what happens to an event
whose worker was not ready in time, go and read
[a provider's push](../running/architecture.md#a-providers-push).

A `webhook` topic declares how the provider's pushes are handled:

| Key | What it is |
|---|---|
| `verify` | How a push is checked: `hmac`, `signature` (Ed25519 or ECDSA), `oidc`, or `token_echo` (the push carries back a token weft minted). For every key, go and read [checking a signed request](verifying-requests.md) |
| `handshake` | The one-off proof of ownership: echo a field from the body, echo a query parameter, or call a URL back |
| `eventPath` | Where the event sits inside the envelope |
| `routeBy` | `account` (the default: the event names the provider account) or `subscription` (it names an id weft minted when it subscribed) |
| `idPath` | Where a push carries the subscription id weft minted. Needed with `routeBy: subscription`, and with `token_echo` |
| `tokenPath` | Where a push carries the token weft minted. Needed with `token_echo` |
| `eventId` | A list of the places where a push carries the provider's own id for the event, such as `["event_id"]`, or a channel and its message number in two headers. If you want a push the provider sends again to start no second run on a `durable` trigger, declare it. Without it, two pushes count as the same event only when they say exactly the same and arrive in the same five minutes of the clock |
| `decode` | For an event wrapped in base64 or a form encoding |
| `subscribe` | The calls that create, renew and cancel the subscription |

**The secret is never in the recipe.** Every scheme is a protocol with holes,
and the material comes from the operator's application config, or from a token
weft minted. That is what lets a recipe live in source.

## What activation does

For a dial-in topic, **the first subscribe happens then**. So a missing public
address or a provider refusing is that activation's error, not a mystery three
days later:

```text
this trigger cannot be served on the 'slack' connection: the service declares
no transport for this topic
```

And the one you are most likely to meet:

```text
this trigger needs 'slack' to deliver events TO your weft, which requires your
weft to be reachable from the internet, and it is not. If you accept making its
public trigger surface reachable, rerun `./setup.sh --public-url`, then `weft
activate`, or, when the trigger is already on, turn it off and on again
(`weft deactivate --trigger <name>`, then `weft activate --trigger <name>`);
or use a connection that supports dialing out (your own provider app), where the
service offers one. See https://weavemindai.github.io/weft/connections/events.html
```

A decision that a trigger cannot be served is final for that registration.
Retrying would work out the same facts again. Reconnecting the account
re-registers it and works them out afresh.

If a topic is not in the connection's snapshot, the account predates it:

```text
'slack' declares no event topic named 'reactions'; reconnect the account (an
older connection may predate the topic)
```

## Renewal

Most providers expire a subscription. The recipe says the margin, and weft
re-subscribes before the deadline.

**A renewal is a fresh subscribe**, with a new id and a new token, because the
providers surveyed have no extend verb, and reusing the token would make the
old and new channels impossible to tell apart.

If a topic declares no unsubscribe, deactivating cannot hurry it and the
subscription lapses on its own expiry.

## An application-wide subscription

Some apps want the events of every account that installed them rather than one account's. That only
works over dial out, because a push receiver routes each event to one account's
connections and could never deliver "every install of your app".

```text
an app-wide subscription only works over a dial-out transport, and this topic
declares none
```

## Which triggers need a public address

Only the ones where the provider pushes. A timer, a poller, a socket weft dials
out to and a form somebody fills in all work with nothing reachable from
outside.

For the address itself, go and read
[a public address](../build/public-address.md). For declaring a topic, go and
read [declaring a service](declaring-a-service.md).
