# Trying a node again

If a node calls a service that is sometimes busy, write `_retry` on it and weft
tries it again by itself:

```weft
prices = HttpRequest { url: "https://example.com/prices", method: "GET", _retry: 3 }
```

`_retry: 3` means up to three more tries after the first one fails, so four in
all. Without `_retry` a node runs once, and a failure is final.

A new try runs the whole node again from its top. So if a node had already done
something that should not happen twice (it sent a message, then its next call
failed), weft does not try it again, and the error says what the node had done.
For the ways around that, go and read
[what a try had already done](#what-a-try-had-already-done).

If you write `_retry` on a node that sends, charges or creates something, you
accept that it may, rarely, happen twice. When a service answers 503
("unavailable"), weft sends the request again, but that service may have carried
out the first one before it went down: an email goes out twice, or an LLM call
is paid for twice. If that would be a problem, leave `_retry` off that node.

## Which failures are tried again

Only a failure that may pass by itself. Trying a wrong request again gives the
same refusal, so that one fails at once.

| What happened | Tried again? |
|---|---|
| The connection was never made | Yes |
| The service turned the request away for now: a 429, a 529, any 503, or a rate limit or `overloaded` named in the JSON error | Yes |
| The service answered a 408, a 502 or a 504 | Only where doing it twice is safe, see below |
| The JSON error names a failure of the service's own (`server_error`), or says it is not there or ran out of time (`UNAVAILABLE`, `request_timeout`), with any status but a 503 | Only where doing it twice is safe, see below |
| The answer was lost after the request went out (a timeout, a dropped connection) | Only where doing it twice is safe, see below |
| The account has no credit left (`insufficient_quota`, which OpenAI answers with a 429) | No, waiting brings no credit |
| A 500 with no code that says more | No |
| The service refused the request: a 400, a wrong password, a missing record | No |
| The program itself is wrong: a bad setting, a value of the wrong type | No |

When an answer is lost, the service may already have done what you asked. Send
an email twice and somebody gets two emails. So after a lost answer, a 408, a 502
or a 504, weft tries again only when a second go is harmless: the request was a read (`GET`, `HEAD`,
`OPTIONS`), or the node says its work is safe to do twice. If you write nodes,
go and read [failures that may pass](../nodes/values-and-emission.md#failures-that-may-pass)
for how a node says that.

If a request was redirected, the answer comes from the second address and says
nothing about what the first one did. A write that was redirected is therefore
never tried again, even when the second address answers 429.

`HttpRequest` hands any status out as an answer, on `status` and `ok`. With
`_retry` it asks again while the service is busy, and if the last try gets a 429
too, that 429 comes out on `status` and the node succeeds. A `POST` answered by
a 504, which is not tried again, hands its 504 out the same way. It goes by
the status and `Retry-After`, so the rows above about what the JSON error names do not hold
for it: a rate limit answered with a 403 comes out as an answer, and a 429 for
an account with no credit left is asked again. A request that got no
answer fails it, and so does a service asking for more than the node's
[longest wait](#how-long-it-waits).

## What a try had already done

If a node reads a page and then its LLM call is refused, trying again is
harmless, and weft does. If it posted to Slack and then its LLM call is refused,
trying again would post twice, so the node fails at once:

```text
(not tried again: a new try runs the whole node again, and this one had already sent a POST request to 'slack'. ...)
```

These count as already done: a request other than a read, a call that costs
money, a file stored for the project or written over an older one, a caller of
the run taken up. Each counts from the moment it starts, and stops counting only
when the request never connected, or the service that got it refused it or
answered 503. So a node that makes one call is tried again however many
times that call is answered 429 or 503.

A call to your program that changes something (stops runs, sets a value, starts
infra) counts too. Starting a run and declaring a project are the two
exceptions: the run or the project is named after the call, so when the next try
makes the same call again, it finds the one that is already there. If the next
try asks for something else instead, the node fails without making that call.

There are three ways around it:

- If you can split the node, put each call in its own node and write `_retry` on
  each. A node that worked is never run again because a later one failed.
- If you write the node and its work is safe to do twice, say so in its
  metadata with `features.safeToRepeat`.
- If you write the node and its work is not safe to do twice, keep its progress
  with `ctx.keep` and `once`. A new try then carries on after the call that
  worked.

For the last two, go and read
[failures that may pass](../nodes/values-and-emission.md#failures-that-may-pass).

A try that sent on an output, used a bus, or took items off a stream is never
run again, whatever the node says, because the rest of the run already has them.

## How long it waits

Before the second try weft waits at most 1 second, then at most 2, 4, 8 and so
on. Each wait is somewhere between half of that and all of it, picked at random,
so many runs that failed together do not all come back in the same instant.

If the service says how long to stay away (a `Retry-After` header), weft waits
that long instead when it is the longer of the two.

No wait is longer than five minutes unless you say so. If you want a node to
wait longer, write the longest wait in seconds, up to a day:

```weft
report = HttpRequest {
  url: "https://example.com/report",
  method: "GET",
  _retry: { "times": 5, "longestWaitSecs": 3600 }
}
```

If a service asks for more than the node's longest wait, the node fails at once
and the message gives the `longestWaitSecs` that would have waited. If it asks
for more than a day, no setting waits that long, and the message says so.

The wait is a pause of the run, like waiting for a person. Nothing is held
while it waits: after the run's `pauseAfterSecs` its worker is let go, and
another one picks the run up when the timer is over. A restart in the middle
loses nothing.

## What you see

Every failed try is on the run's record with its number, its wait and its
error. `weft follow` prints one as

```text
↻ prices: try 2 of 4 failed, next try in 2 s: the service answered 503 Service Unavailable
```

`weft logs` has each failed try as a warning line, and `weft node-state` shows
the node as `waiting`, with the try and its error. In
the graph the same words are on the node's retry badge and in its inspector.
Whatever a failed try cost still counts.

## When the tries run out

The node fails with its last error and where the tries stand, `(try 4 of 4)`.
Only then does `_error` fire, so `_retry` and `_error` go together: try a few
times, then take the other path.

```weft
answer = LlmInference { prompt: "Name a fruit.", _retry: 3 }
answer.provider = main.provider

second = LlmInference { prompt: "Name a fruit." }
second.provider = other.provider
second._should_flow = answer._error
```

A failure that is not tried again says why in the same place, for example
`(not tried again: this failure would not pass by itself)`.

## What is tried again

One firing of one node. Inside a loop, the iteration that failed tries again and
the others carry on. Nothing downstream ran yet, because a node that failed sent
nothing.

The node starts with the state it last saved, if it saves one. A wait it already
got an answer to (a person who approved) is not asked again.

Cancelling the run cancels the wait.

## Where `_retry` cannot go

The compiler refuses these, and each message says what to do instead.

| Written on | Why not | Do this |
|---|---|---|
| A group, a loop or an included file | Trying the whole thing again would run again every node in it that already worked | Write `_retry` on the node inside whose service can be busy |
| A trigger | Setting one up is not a call that fails for a moment | Write it on the nodes the trigger starts |
| An infra node | The install already waits for its infrastructure to come up | Write it on the nodes that call it |
| A node that answers the run's caller, like `Reply` | An answer partly sent cannot be sent again | Write it on the node that makes the call, before the answer |
| A node that calls no service, like `Text` | It would fail the same way every time | Remove it |
| A node built with a library that can reach outside without weft seeing it, whose metadata does not say what it does there | A new try could do the same thing twice, and weft would not know | If you write the node, add the line the message gives. For which line, go and read [what your own library does](../nodes/values-and-emission.md#what-your-own-library-does) |
| A wire (`call._retry = other.value`) | How often to try is part of the program | Write the number in the node's braces |

Two more are decided when the run gets there, because only the run knows:

- **A run that keeps no record** (`recorded: false` on its trigger). A try
  starts again from the record, so there is nothing to start from. The node
  runs as if it had no `_retry` (`HttpRequest` hands a 503 out), and a failure
  says why it was not tried again. If you want retries on that trigger, set
  `recorded` back to `true`.
- **A run that cannot pause** (its caller is still on the line). It keeps the
  wait on its worker for at most its `holdSecs`. With `holdSecs: 0` the node
  runs as if it had no `_retry`, and a failure names `holdSecs`.

## The values it takes

| Written | Means |
|---|---|
| `_retry: 3` | Up to 3 more tries, 1 to 10. The longest wait is 300 seconds |
| `_retry: { "times": 3, "longestWaitSecs": 600 }` | The same, with the longest wait in seconds, 1 to 86400 |
| nothing | The node runs once |

`_retry: 0` is refused: to not retry, leave the key out.
