---
description: Review the whole uncommitted change, fix cleanly, and repeat on what the fixes changed until a round finds nothing real
---

Review the current uncommitted change and fix everything real in it, round after round, until a round is clean. You run the whole loop yourself; I read the result. The first round casts the widest net you can, because everything it misses costs another round. Every later round is narrow: it reads what changed since the round before, and what that touches.

**What a clean round is.** One that surfaces nothing real, or only what changes no behavior and no fact: comments, wording, formatting, a rename. Apply that polish and stop. Another agent over polish is pure waste.

## The first round

Read the full uncommitted `git diff` yourself, once, every file. Do not review from memory: you would over-focus on what you touched last. Carve the change into well-scoped slices that together cover all of it with no gap.

The code must not move while it is being read. Start `scripts/check-change.sh` (with the `--db` tests the change reaches) in the background if it has not passed on this exact code, run `scripts/review-mark.sh`, then launch every reviewer in ONE message, all of them `code-reviewer`:
- one per slice, with the exact files and line ranges and the context files to open around them. More well-scoped slices beat fewer;
- one on [the life of the thing] and one on [the person using it], over the whole change. These two see what no slice can: the crash between two files, the command the docs promise and nothing answers. On a change that touches only one file or two, give both lenses to one agent.

Give files and line ranges, never pasted diff hunks: the agent reads the files itself. Say in a few lines what the change is for and which decisions are settled, with their reason, so nobody spends a finding on them. They read `.kilo/skills/mode-code/SKILL.md` themselves; pass only the rules of `.kilo/agent/working-partner.md` their slice needs, never the reply or punctuation rules. They detect and do not fix, and they run no suite.

## What to do with the findings

Wait for all of them, and for the check, before you change a line. Run the deciding tests of the `[unproven]` ones together, then validate each: real, or a deliberate choice the agent could not know? Note why you drop one. Shapes drift back: before you walk back a shape, check the comments for an earlier decision, and when you settle one, leave a comment saying why.

Group what is left by cause. Several findings with one cause get one fix, at the level that makes them impossible, and it covers every place the reviewers listed as having the same shape. Then give each group one of three answers:
- **Fix it** when a real user, using weft the way it is meant to be used, can hit it and it hurts them: a wrong result, lost data, a run that hangs, an error that hides the cause, a shape that will force every future change around it. Rare is not a reason to skip.
- **Fail loudly instead** when it really happens but is rare, and handling it fully would take a heavy side path. Detect it and fail with a message saying what happened and what the user does about it. Two conditions: the user can act on it with nothing left behind that they can neither use nor delete, and it fails only what it touches (its node or its run, never the project or the install).
- **Cut it**, with one line of reason, only when it never happens in practice: an operator attacking their own install, conditions that cannot occur together, a limit no real project reaches.

A finding where it is unclear that today's behavior is wrong, or one you would cut but think I might want, goes on a short list for the END. Never stop in the middle to ask, except for a genuine fork under [the fork rule].

## The fixes

The design of every fix is yours: the reviewers each saw a slice, you hold the whole. Before writing one, ask whether the architecture already has the mechanism (a registry, a trait, ConfigBag, the ctx). If it does, connecting to it IS the fix. A fix that makes node authors hand-roll plumbing the language should give them is a bad fix even when it works. Build something new only when nothing fits, reshaped clean per the [decision framework]. A 1000-line reshape that gives the right shape beats a 10-line patch we would regret.

Switch to [code mode]. Walk the design of each fix through the [hole list] before you write it: a fix made in a hurry is where the next round's findings come from. Groups that share no file go to `implementer` agents in one message while you write your own; tell them not to build. When every fix of the round is in, read the round's own diff once (`scripts/review-mark.sh diff`), then run `scripts/check-change.sh` once.

## Every later round

If the round's fixes changed any behavior, they get read by somebody who did not write them. Run `scripts/review-mark.sh diff` and write it to a file in your scratch folder BEFORE you mark again; then mark, and launch `code-reviewer` agents on that diff file, the files it touches and the callers of what it changed: one is enough for a handful of fixes, two or three when they spread over subsystems. Their job is to REFUTE the fixes: what each one breaks, leaves half done, or quietly reverts. Start them as soon as the edits are in, beside the check: both only read.

The same loop then runs over what they find. Reviewing the whole change again is not a later round: it is the first round paid for twice. The one exception is a fix that reshaped the change itself.

If a third round still finds real problems, stop fixing one by one: they share a cause in the design. Name it, redesign that part against the [hole list], and tell me what you changed.

## The end

Install the final code and run the end-to-end tests the change reaches, as `MEMORY.md` lays out; what they show is fixed and reviewed like any other finding. The em dash sweep is part of `scripts/check-change.sh`, over every added line. Then report below the `---` line: each non-trivial bug with a little context (how it worked, where it broke, what you did), trivial ones in one line each, what you cut and why, and the doubtful list, each with what happens today, what a fix would cost and your recommendation.
