#!/usr/bin/env python3
"""PreToolUse hook on Bash: each specialist runs its own commands and no others.

Claude Code's allow list in settings.json covers every agent alike, so a
read-only specialist could otherwise run anything Tangle may run. This hook
gives each specialist its own list instead, kept in specialist_commands.json
beside it: a key per agent name (the `name` in its .claude/agents/ file), and
under it the commands that agent may run, each as the words a command starts
with ("weft events" allows `weft events <run-id> --node x`).

A Bash call from inside a subagent (the hook input carries `agent_type`) is
answered here, before any permission check:
  - every command in the call (split on &&, ||, ;, |, & and the end of a line)
    starts with one of that agent's commands: allowed, with no prompt;
  - anything else: refused at once, with a message naming what that agent
    may run, so it does the thing another way or reports BLOCKED.
The main session's calls carry no `agent_type` and are left alone, and so is
an agent the file does not name: their usual permissions decide.

The shapes refused for every specialist, whatever its list says:
  - any shell syntax the line is not read for (`shell_syntax_refusal` below):
    outside quotes, a `$` in any use (`$NAME`, `$(...)`, `${...}`, `$'...'`,
    `$1`), a backtick, `<(...)` and `>(...)`, an input redirection other than
    a plain `<`, a `{`, `}`, `(`, `)`, `[` or `#`, a `\\` at the end of a line,
    and a word starting with `=` (zsh reads those too); inside double quotes, a
    `$` or a backtick; inside any quotes, a new line;
  - an output redirection, except `2>&1` (it writes nowhere) and `> <file>` or
    `>> <file>` under a folder of the project's `.scratch/`;
  - an input redirection from outside the project (`< /etc/x`, `< ../x`) or
    from a file that holds secrets (`SECRET_FILES`);
  - a `weft` command piped into something and followed by `&&` or `||`: a
    pipe's result is its last command's, so what follows would run on a weft
    command that failed;
  - `--on` or `--dispatcher` on a weft command, unless the agent's entry has
    `"names_targets": true` (only the deployer acts on a cloud install);
  - a `cd` out of the project, or one not written `cd ./<folder> && ...` or
    `cd <full path inside the project> && ...` (both make the shell skip
    CDPATH; the parts after it are checked from that folder), or one whose
    folder holds a `..` or goes through a link inside the project.

An entry may be an object instead of a string:
  {"prefix": "weft test-node", "refuse": [["--tier", "live"], ["--yes"]]}
refuses the command when any of those word sequences appears in it, and
  {"prefix": "kill", "args": "pids"}
allows only plain process ids after the prefix (`kill 4242`, never `kill -9
-1`). A prefix whose last word ends in `@` matches any version (`pnpm dlx sv@`
allows `pnpm dlx sv@0.17.0 create front`). An entry with `"check"` also runs
that tool's own check on the rest of the line (`CHECKS` below), each knowing
the options it allows and refusing every other: `grep` and `rg` search inside
the project and never follow a link out of it (`rg` never with an option that
runs another program, like `--pre`); `ffprobe` reads one file inside the
project and `ffmpeg` reads files inside it, each as `-f <format> -i <file>` so
neither guesses a file's format; `ffmpeg` writes only under the entry's
`"writes_under"` folder; `psql` opens a read-only transaction (`-c "BEGIN
TRANSACTION READ ONLY"`) and runs one SELECT, SHOW or EXPLAIN statement in it.
Postgres refuses every write to the database inside that transaction, a
function the SELECT calls included (`nextval`, say). A function whose effect
lands outside the transaction (ending another session, reading a server file,
`dblink`, an advisory lock, `set_config`) is refused by its name in the
statement (`PSQL_OUTSIDE_EFFECTS`), which cannot see one called from inside
another function or a view.
`ls`, `cat`, `head`, `tail` and `wc` read paths inside the project, never a
file that holds secrets, and `tail` never follows one (`-f` does not end).
After a pipe they, `sort` and `uniq` read the pipe and name no file (`READERS`).
`mkdir -p` makes folders under `.scratch/`.
{"prefix": "lsof", "args": "port"} allows only `lsof -i :<port>` and
`lsof -ti :<port>`, which find the pid a `kill` needs.

A leading `timeout <duration>` is stripped first, the way Claude Code does
before matching its own rules. A malformed hook input is said on stderr with a
non-zero exit, which Claude Code shows as a hook error and then goes on to
its usual permission check. Once the call is known to be a subagent's, whatever
goes wrong refuses it, a list file of the wrong shape included, and so does a
check that takes over half a second (past the hook's own limit the call would
go through).
"""

import glob
import json
import os
import re
import shlex
import signal
import sys
from dataclasses import dataclass, field

LISTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "specialist_commands.json")
PIPES = ("|", "|&")
PID = re.compile(r"[2-9]|[1-9][0-9]{1,9}")
SEPARATORS = {"&&", "||", ";", "&", "\n", *PIPES}
OPERATOR_CHARACTERS = "|&;<>"
TARGET_FLAGS = ("--on", "--dispatcher")
TIMEOUT_DURATION = re.compile(r"^\d+(\.\d+)?[smhd]?$")
# A hook that runs past its own time limit lets the call through, so a check
# reads no more than this and stops itself well before.
LONGEST_COMMAND = 20_000
MOST_PARTS = 50
CHECK_SECONDS = 0.5
TOO_LONG = f"the command is over {LONGEST_COMMAND} characters: put a long text in a file and name the file, or make several calls"
TOO_MANY_PARTS = f"the call holds over {MOST_PARTS} commands: make several calls"
TOO_SLOW = "checking the command took too long: make several calls, or name the files in place of a wildcard (a single plain command: send it again)"


def main() -> int:
    try:
        request = json.load(sys.stdin)
    except json.JSONDecodeError as error:
        print(f"specialist_commands: the hook input is not JSON: {error}", file=sys.stderr)
        return 1
    if not isinstance(request, dict):
        print("specialist_commands: the hook input is not a JSON object", file=sys.stderr)
        return 1

    agent = request.get("agent_type")
    if not request.get("agent_id") or not agent:
        return 0
    try:
        answer = answer_for(agent, request)
    except Exception as error:
        # A hook that crashes lets the call through, so a check that could not
        # be made is a no. Nothing here reads the lists: they may be what broke.
        answer = "deny", (
            f"the command could not be checked ({type(error).__name__}): write it more simply. If a simple one is refused too, "
            ".claude/hooks/specialist_commands.json may be broken: report BLOCKED with the exact command"
        )
    if answer is not None:
        decide(*answer)
    return 0


def answer_for(agent: str, request: dict):
    """The (decision, reason) for a specialist's call, or None to leave the call to the usual permissions. Raises when it cannot tell."""
    lists = load_lists()
    if agent not in lists:
        return None
    entry = lists[agent]
    command = request["tool_input"]["command"]
    if not isinstance(command, str):
        raise TypeError("the Bash call carries no command")
    cwd = request.get("cwd") or os.getcwd()
    reason = refusal(command, entry, cwd, os.environ.get("CLAUDE_PROJECT_DIR") or cwd)
    if reason is None:
        return "allow", f"on the command list of {agent}"
    allowed = ", ".join(prefix_of(item) for item in entry["commands"])
    return "deny", (
        f"{reason}. As {agent} you may run only: {allowed}. "
        "Do it another way, or report BLOCKED with the exact command."
    )


def load_lists() -> dict:
    """The specialists' lists. Raises on a file of any other shape: an empty prefix, say, would match every command."""
    with open(LISTS, encoding="utf-8") as handle:
        lists = json.load(handle)
    for agent, entry in lists.items():
        if not isinstance(entry, dict) or not isinstance(entry.get("commands"), list):
            raise ValueError(f"`{agent}` holds no list of commands")
        for item in entry["commands"]:
            prefix = item.get("prefix") if isinstance(item, dict) else item
            if not isinstance(prefix, str) or not prefix.strip():
                raise ValueError(f"`{agent}` holds a command with no prefix")
    return lists


def decide(decision: str, reason: str) -> None:
    json.dump(
        {
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": decision,
                "permissionDecisionReason": reason,
            }
        },
        sys.stdout,
    )


@dataclass
class Part:
    """One simple command of a call, as the shell runs it."""

    words: list = field(default_factory=list)
    # Each redirection as (operator, file); `2>&1` is ("2>&1", None).
    redirects: list = field(default_factory=list)
    # What follows it: one of SEPARATORS, or None for the last.
    separator: str = None
    # Whether a pipe comes into it.
    piped: bool = False

    def command(self) -> list:
        """Its words with no leading `timeout <duration>`."""
        if self.words[:1] == ["timeout"] and len(self.words) > 2 and TIMEOUT_DURATION.match(self.words[1]):
            return self.words[2:]
        return self.words


class TooSlow(Exception):
    """The check of one command went past CHECK_SECONDS."""


def stop_check(*_):
    raise TooSlow


def refusal(command: str, entry: dict, cwd: str, project: str):
    """Why `command` is refused for this entry, or None when it is allowed. Answers within CHECK_SECONDS."""
    if len(command) > LONGEST_COMMAND:
        return TOO_LONG
    before = signal.signal(signal.SIGALRM, stop_check)
    signal.setitimer(signal.ITIMER_REAL, CHECK_SECONDS)
    try:
        return line_refusal(command, entry, cwd, project)
    except TooSlow:
        return TOO_SLOW
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, before)


def line_refusal(command: str, entry: dict, cwd: str, project: str):
    reason = shell_syntax_refusal(command)
    if reason is not None:
        return reason
    parts, reason = read_parts(command)
    if reason is not None:
        return reason
    if len(parts) > MOST_PARTS:
        return TOO_MANY_PARTS
    reason = hidden_failure_refusal(parts)
    if reason is not None:
        return reason

    # The folders a part may run in. After an accepted `cd` and its `&&`, that
    # folder alone; once anything else joins the parts, the `cd` may have run
    # or not, so every folder the call has been in.
    here, visited, before = [cwd], [cwd], None
    for part in parts:
        for folder in here:
            reason = part_refusal(part, entry, folder, project)
            if reason is not None:
                return reason
        if part.words[0] == "cd":
            if before == "||":
                return "a `cd` after `||` is skipped when the command before it works, and what follows runs in the old folder: start the line with the `cd`"
            if part.piped or part.separator not in ("&&", None):
                return "a `cd` is followed only by `&&` and never sits in a pipe: write `cd ./<folder> && <command>` on one line"
            # Each folder once, or they double at every `cd`.
            here = unique(os.path.realpath(os.path.join(folder, part.words[1])) for folder in here)
            visited = unique(visited + here)
        elif part.separator != "&&" and part.separator not in PIPES:
            here = visited
        before = part.separator
    return None


def unique(items) -> list:
    return list(dict.fromkeys(items))


def read_parts(command: str):
    """The simple commands of a call that `shell_syntax_refusal` let through,
    as (parts, None), or (None, why it is refused)."""
    parts, part, waiting = [], Part(), None
    for text, operator in split_operators(command):
        try:
            words = shlex.split(text)
        except ValueError as error:
            return None, f"the command could not be read ({error})"
        # The text after a redirection starts with its target.
        if waiting == "2>&1":
            if not re.match(r"1([ \t]|$)", text):
                return None, f"of the redirections to a stream only `2>&1` is run, written just so. {OUTPUT_USAGE}"
            words = words[1:]
            part.redirects.append((waiting, None))
        elif waiting is not None:
            if waiting != "<" and text.startswith("!"):
                return None, f"`{waiting}!` writes over a file in zsh, and to a file named `!` in bash: write `{waiting} <file>`"
            if not words:
                return None, f"`{waiting}` names no file"
            part.redirects.append((waiting, words[0]))
            words = words[1:]
        waiting = None
        part.words += words

        if operator in ("<", ">", ">>"):
            stream = re.search(r"(?:^|[ \t])([0-9]+)$", text)
            if stream is not None:
                return None, (
                    f"`{stream.group(1)}{operator}` is never run: a command's errors already come back with its output, "
                    "and `<command> > .scratch/<name>/<file> 2>&1` keeps both"
                )
            # zsh reads `<1-9>` as a pattern.
            if operator != "<" and re.search(r"[^ \t]$", text):
                return None, f"`{operator}` right after a word may belong to it: put a space before the `{operator}`. {OUTPUT_USAGE}"
            waiting = operator
        elif operator == ">&":
            if not re.search(r"(^|[ \t])2$", text) or words[-1:] != ["2"]:
                return None, f"of the redirections to a stream only `2>&1` is run, written just so. {OUTPUT_USAGE}"
            part.words.pop()
            waiting = "2>&1"
        elif operator in SEPARATORS or operator == "":
            before = parts[-1].separator if parts else None
            if part.words or part.redirects:
                part.separator = operator or None
                parts.append(part)
            elif before not in (None, ";", "\n") or operator not in ("", "\n"):
                return None, (
                    "the command has an empty part, before or after a `&&`, `||`, `|`, `;` or `&`: join two commands on one line, "
                    "and start one in the background with your tool's own setting rather than a trailing `&`"
                )
            part = Part(piped=operator in PIPES)
        elif operator.startswith("&>"):
            return None, f"`{operator}` is never run. {OUTPUT_USAGE}"
        else:
            return None, f"`{operator}` is not an operator this check reads: put it in quotes if it is text, or write each operator apart"
    if not parts:
        return None, "the command is empty"
    if parts[-1].separator in (";", "\n"):
        parts[-1].separator = None
    return parts, None


def split_operators(command: str) -> list:
    """The call cut at every run of operator characters and every new line
    outside quotes: each piece of text with what follows it (`""` at the end)."""
    pieces, text, quote, i = [], "", None, 0
    while i < len(command):
        c = command[i]
        if c == "\\" and quote != "'":
            text += command[i:i + 2]
            i += 2
            continue
        if quote is None and (c == "\n" or c in OPERATOR_CHARACTERS):
            end = i + 1
            while c != "\n" and end < len(command) and command[end] in OPERATOR_CHARACTERS:
                end += 1
            pieces.append((text, command[i:end]))
            text = ""
            i = end
            continue
        if c == quote:
            quote = None
        elif quote is None and c in ("'", '"'):
            quote = c
        text += c
        i += 1
    pieces.append((text, ""))
    return pieces


def hidden_failure_refusal(parts: list):
    """Why a call whose `&&` or `||` would read a filter's result as weft's is refused, or None."""
    piped = None
    for part in parts:
        if part.separator in PIPES:
            if part.command()[:1] == ["weft"]:
                piped = " ".join(part.command()[:2])
            continue
        if piped is not None and part.separator in ("&&", "||"):
            return (
                f"after a pipe, `{part.separator}` looks at the result of the pipe's last command, so a `{piped}` that failed goes unseen: "
                f"write `{piped} ... {part.separator} <next command>` with no pipe, or run the piped command in a call of its own"
            )
        piped = None
    return None


def shell_syntax_refusal(command: str):
    """Why `command` holds shell syntax `read_parts` does not read the way bash does, or None.

    `read_parts` below knows words, quotes, the separators and the
    redirections, and nothing else, so anything else bash would act on is
    refused here, before a word is read. The walk follows bash's quoting:
    inside '...' everything is literal up to the next `'`; inside "..." a
    backslash escapes only `"` and `\\`, and a `$` or a backtick is refused;
    outside quotes a backslash escapes the next character. A `$` that bash
    leaves as it is (at the end of the line, before a space, or before the
    `"` that closes its quotes, as in "route$") passes. The line may run in
    zsh as well (the user's login shell), so what zsh alone acts on is
    refused too: `(` and `)` outside quotes (a glob qualifier like
    `*(e:...:)` runs code, and `=(...)` runs a command), and a word starting
    with an unquoted `=` (`=ls` becomes the path of `ls`).
    """
    quote = None
    word_start = True
    i = 0
    while i < len(command):
        c = command[i]
        after = command[i + 1] if i + 1 < len(command) else ""
        if c == "\0":
            return "a null character is never in a command"
        if c == "\r":
            return "a carriage return is never in a command: end each line with a plain new line"
        if c == "\n" and quote is not None:
            return "a new line inside quotes is never run: close the quotes on the line they open on (put a long text in a file and name the file)"
        if quote == "'":
            if c == "'":
                quote = None
        elif quote == '"':
            if c == '"':
                quote = None
            elif c == "\\":
                if after in ("$", "`"):
                    return f"`\\{after}` inside double quotes is read differently by the shell and by this check: put the text in single quotes"
                if after in ('"', "\\"):
                    i += 1
            elif c == "`" or (c == "$" and after not in ('"', " ", "\t")):
                return shell_syntax_message(c, after)
        elif c == "=" and word_start:
            return "a word starting with `=` outside quotes is a path to a program in zsh: put it in quotes"
        elif c == "\\":
            if after == "\n":
                return "a `\\` that carries a command over to the next line is never run: write the command on one line"
            i += 1
        elif c in ("'", '"'):
            quote = c
        elif c == "[":
            return "`[` outside quotes is a pattern each shell reads its own way: put the pattern in quotes, or write the path out"
        elif c in ("`", "{", "}", "#") or (c == "$" and after not in ("", " ", "\t", "\n")):
            return shell_syntax_message(c, after)
        elif c in ("<", ">") and after == "(":
            return f"`{c}(...)` runs a command to make a file: write the file's name out"
        elif c == "<" and after in ("<", ">", "&"):
            return f"`<{after}` is never run: the only input redirection here is a plain `< file` inside the project"
        elif c in ("(", ")"):
            return f"`{c}` outside quotes is shell syntax (a subshell, or in zsh a glob qualifier or `=(...)`, which run code): put it in quotes"
        word_start = quote is None and c in (" ", "\t", "\n", ";", "|", "&", "<", ">")
        i += 1
    return None


def shell_syntax_message(c: str, after: str) -> str:
    if c == "$":
        return (
            f"`${after}` is expanded by the shell before the command runs (a variable, `$(...)`, `${{...}}`, `$'...'` and the like), "
            "which this check cannot follow: write the value out, or put text meant literally in single quotes"
        )
    if c == "`":
        return "a backtick runs a command inside the line: write its output out instead"
    if c == "#":
        return "`#` outside quotes is a shell comment, which this check cannot follow: put it in quotes"
    return f"`{c}` outside quotes is shell syntax (brace expansion or a group): write each word out, or put it in quotes"


def part_refusal(part: Part, entry: dict, cwd: str, project: str):
    """Why one simple command is refused, or None when it is allowed."""
    for operator, path in part.redirects:
        if operator == "<":
            reason = read_refusal(path, cwd, project)
            if reason is not None:
                return f"an input redirection reads only a file inside the project: {reason}"
        elif path is not None and not in_scratch(path, cwd, project):
            return f"`{operator} {path}` is never run. {OUTPUT_USAGE}"
    words = part.command()
    if not words:
        return "the command is empty"

    if words[0] == "weft" and not entry.get("names_targets"):
        for word in words:
            if word in TARGET_FLAGS or any(word.startswith(flag + "=") for flag in TARGET_FLAGS):
                return f"`{word}` acts on another install, which only the deployer does"

    for item in entry.get("commands", []):
        prefix = shlex.split(prefix_of(item))
        if not starts_with(words, prefix):
            continue
        rest = words[len(prefix):]
        if prefix == ["cd"]:
            return cd_refusal(part, cwd, project)
        if isinstance(item, dict):
            if item.get("args") == "pids" and not (rest and all(PID.fullmatch(word) for word in rest)):
                return f"`{prefix_of(item)}` takes only process ids"
            if item.get("args") == "port" and not LSOF_PORT.fullmatch(" ".join(rest)):
                return f"`{prefix_of(item)}` only finds what listens on one port: `lsof -i :<port>`, or `lsof -ti :<port>` for the pid alone"
            for banned in item.get("refuse", []):
                if contains(rest, banned):
                    return f"`{' '.join(banned)}` is refused for `{prefix_of(item)}`"
            return check_refusal(item, rest, part, cwd, project)
        return None
    return f"`{' '.join(words[:3])}` is not on your list{instead(words, entry, cwd)}"


def instead(words: list, entry: dict, cwd: str) -> str:
    """What to type in place of a command on no list, where there is something."""
    if words[0] == "pwd":
        return f" (you are in `{cwd}`)"
    if words[0] == "pnpm" and words[1:] and words[1] in SITE_SCRIPTS:
        return f" (a script of the site runs as `pnpm run {words[1]}`)"
    hint = INSTEAD.get(words[0])
    if hint is None:
        return ""
    tool, text = hint
    return f" ({text})" if any(prefix_of(item).startswith(tool) for item in entry.get("commands", [])) else ""


def cd_refusal(part: Part, cwd: str, project: str):
    """Why a `cd` is refused: it goes to a folder inside the project, written from `./` or in full."""
    folder = part.words[1] if part.words[0] == "cd" and len(part.words) == 2 and not part.redirects else ""
    # A full path is read from the project folder on, whose own path may hold a link.
    start = cwd
    for root in (project.rstrip("/"), os.path.realpath(project)):
        if folder == root or folder.startswith(root + "/"):
            start, folder = root, "./" + folder[len(root):].lstrip("/")
            break
    if (
        folder.startswith("./")
        and not any(c in GLOB for c in folder)
        and ".." not in folder.split("/")
        and not through_link(folder, start)
        and os.path.isdir(os.path.join(start, folder))
        and inside(folder, start, project)
    ):
        return None
    return (
        "`cd` goes only to a folder that exists inside the project, written out with no `..` and no link on the way: "
        f"`cd ./<folder> && <command>`, or the full path (`cd {project}/<folder> && <command>`)"
    )


def through_link(folder: str, cwd: str) -> bool:
    """Whether any piece of `folder`, walked from `cwd` (or from `/`), is a link.

    The shell keeps the folder a `cd` goes to as typed and this check keeps
    it with its links resolved; with no link and no `..` in the way, the two
    are the same folder.
    """
    path = "/" if folder.startswith("/") else cwd
    for piece in folder.split("/"):
        if piece in ("", "."):
            continue
        path = os.path.join(path, piece)
        if os.path.islink(path):
            return True
    return False


def prefix_of(item) -> str:
    return item["prefix"] if isinstance(item, dict) else item


def starts_with(words: list, prefix: list) -> bool:
    if len(words) < len(prefix):
        return False
    for i, want in enumerate(prefix):
        last = i == len(prefix) - 1
        if last and want.endswith("@"):
            if not words[i].startswith(want):
                return False
        elif words[i] != want:
            return False
    return True


def contains(words: list, sequence: list) -> bool:
    n = len(sequence)
    return any(words[i:i + n] == sequence for i in range(len(words) - n + 1))


# The checks an entry names with `"check"`. Each reads the words after the
# entry's prefix and says why they are refused, or None. A tool whose own
# options can run a program, write a file or reach past the project is
# allowed only in the shapes its check knows; any option the check does not
# know is refused, so a new or rare option never slips through.

GLOB = set("*?[")
RG_RUNS = ("--pre", "--pre-glob", "--search-zip", "--hostname-bin")
RG_SHORT_TAKES_VALUE = set("ABCdEefgjmMrtT")
GREP_SHORT_TAKES_VALUE = set("ABCDdefm")
FFPROBE_FLAGS = {
    "hide_banner", "show_format", "show_streams", "show_frames", "show_packets",
    "show_chapters", "show_programs", "show_error", "show_data", "show_private_data",
    "count_frames", "count_packets", "pretty", "sexagesimal", "unit", "prefix",
    "byte_binary_prefix", "bitexact",
}
FFPROBE_VALUES = {
    "v", "loglevel", "of", "print_format", "output_format", "show_entries",
    "select_streams", "read_intervals",
}
FFMPEG_FLAGS = {"hide_banner", "y", "n", "nostdin", "nostats", "stats", "an", "vn", "sn", "dn", "shortest", "re"}
FFMPEG_VALUES = {
    "v", "loglevel", "ss", "t", "to", "sseof", "r", "framerate", "s", "frames",
    "vframes", "aframes", "c", "codec", "vcodec", "acodec", "b", "q", "qscale",
    "crf", "preset", "tune", "profile", "level", "pix_fmt", "ar", "ac", "map",
    "loop", "update", "movflags", "aspect", "g", "threads", "metadata",
}
# An input's format is always named, so ffmpeg never guesses it from the
# file: a playlist or a concat list it guessed would read the files it names.
MEDIA_INPUT_USAGE = "reads an input only as `-f <format> -i <file>`, the format named (`-f mp4 -i clip.mp4`), so it never guesses a file's format"
FFMPEG_FILTER_OPTIONS = {"vf", "af", "filter"}
# Formats that read and write one plain file (or a numbered run of images):
# `lavfi`, `concat`, `tee`, `segment` and the like reach other files.
FFMPEG_FORMATS = {"image2", "mp4", "mov", "webm", "matroska", "gif", "apng", "mp3", "wav", "ogg", "flac", "null"}
# Filters that only reshape what flows through them; `movie`, `drawtext`,
# `subtitles`, `sendcmd`, `metadata` and the like read or write files.
FFMPEG_FILTERS = {
    "scale", "fps", "crop", "pad", "trim", "atrim", "setpts", "asetpts", "select",
    "aselect", "thumbnail", "tile", "format", "aformat", "hflip", "vflip",
    "transpose", "split", "asplit", "palettegen", "paletteuse", "volume",
    "aresample", "loudnorm", "fade", "afade", "reverse", "areverse", "setsar",
    "setdar", "framestep", "null", "anull", "showwavespic", "showspectrumpic",
}
PSQL_FLAGS = set("AtxqXw")
PSQL_VALUES = {"h": "host", "p": "port", "U": "username", "d": "dbname", "c": "command", "F": "field-separator", "R": "record-separator"}
PSQL_LONG_VALUES = {long: short for short, long in PSQL_VALUES.items()}
PSQL_LONG_FLAGS = {"csv", "no-align", "tuples-only", "expanded", "quiet", "no-psqlrc", "no-password"}
PSQL_READ = re.compile(r"(select|show|explain)\b", re.IGNORECASE)
# Functions whose effect lands outside the read-only transaction, where
# Postgres does not refuse it: they end or signal other sessions, reach the
# server's files or another database, take a lock or send a message that
# outlives the statement, change the server or the session, or run SQL
# handed to them as text (which could name any of the others).
PSQL_OUTSIDE_EFFECTS = [
    r"dblink\w*", r"pg_terminate_backend", r"pg_cancel_backend", r"pg_signal_backend",
    r"pg_reload_conf", r"pg_rotate_logfile\w*", r"pg_log_backend_memory_contexts",
    r"lo_export", r"lo_import", r"pg_read_file", r"pg_read_binary_file", r"pg_ls_\w+",
    r"pg_stat_file", r"pg_file_\w+", r"pg_(?:try_)?advisory_\w+", r"pg_notify",
    r"pg_switch_wal", r"pg_create_restore_point", r"pg_logical_emit_message",
    r"pg_backup_\w+", r"pg_promote", r"pg_wal_replay_\w+", r"pg_stat_reset\w*",
    r"pg_\w*replication_slot\w*", r"pg_replication_origin_\w+", r"set_config",
    r"query_to_xml\w*", r"cursor_to_xml\w*", r"ts_stat",
]
PSQL_OUTSIDE_EFFECT = re.compile(r"\b(" + "|".join(PSQL_OUTSIDE_EFFECTS) + r")\b", re.IGNORECASE)
# Connection parameters that hand libpq settings this check never sees: a
# service file can name a key log, and `options` sets the server's own.
PSQL_HIDDEN_PARAMETERS = re.compile(r"(?:^|[?&\s])(service|servicefile|options)\s*=")
PSQL_USAGE = '`psql` runs only as `psql <connection> -c "BEGIN TRANSACTION READ ONLY" -c "<one SELECT, SHOW or EXPLAIN>"`'


OUTPUT_USAGE = (
    "A command's output comes back to you as it is, errors included. To keep it, "
    "write it under a folder of `.scratch/` in the project: `<command> > .scratch/<name>/<file>`"
)
LISTING_USAGE = "`rg --files <folder>` lists every file under a folder, `rg --files -g '*.rs'` the ones of one name, and `ls -a` shows the hidden ones"
SITE_SCRIPTS = ("lint", "preview", "format", "start")
# What to type in place of a command, given only to an agent whose list has
# the command named first.
INSTEAD = {
    "find": ("rg", LISTING_USAGE),
    "jq": ("grep", "narrow the command with its own flags, or pipe it into `grep`"),
    "awk": ("grep", "a pipe may go through `grep`, `sort`, `uniq`, `head`, `tail`, `wc` and `cat`"),
    "tee": ("cat", "`<command> > .scratch/<name>/<file>` keeps the output, and `cat <file>` prints it"),
    "echo": ("cat", "text for a file goes in with your file tool, and text for the reader in your report"),
    "sed": ("head", "`head -n 40 <file> | tail -n 20` prints lines 21 to 40"),
    "less": ("cat", "`cat <file>` prints a file"),
    "more": ("cat", "`cat <file>` prints a file"),
    "npm": ("pnpm", "the site is built with `pnpm`"),
    "npx": ("pnpm", "the site is built with `pnpm`"),
    "ps": ("lsof", "`lsof -ti :<port>` gives the pid of the server on a port, and `kill <pid>` stops it"),
    "pkill": ("lsof", "`lsof -ti :<port>` gives the pid of the server on a port, and `kill <pid>` stops it"),
    "killall": ("lsof", "`lsof -ti :<port>` gives the pid of the server on a port, and `kill <pid>` stops it"),
}
LSOF_PORT = re.compile(r"-t?i ?:[0-9]{1,5}")
# Files that hold keys and passwords, by name, wherever they are in the project
# (`.env.example` and the like hold only the names).
SECRET_FILES = re.compile(r"\.env(?!.*\.(example|sample|template)$).*|secrets\.env|access-apps\.json", re.IGNORECASE)
COUNT = r"[+-]?[0-9]+[bkKmMG]?"
SORT_KEY = r"[0-9]+(\.[0-9]+)?[bdfgiMhnRrV]*"
# The tools that print what they are given: the options each may take, alone
# (`flags`, `long`) or with a value of a set shape (`values`, `long_values`).
# Any other is refused: `sort -o` and `uniq in out` write a file,
# `sort --compress-program` runs a program, `--files0-from` reads a list of
# files, `ls -L` follows links out of the project, `tail -f` never ends.
# A tool with `files` reads files too; the others read only a pipe.
READERS = {
    "ls": {"files": True, "flags": "1aABcCdFgGhiklmnopqrRsStuUxX", "long": {"all", "almost-all", "human-readable", "recursive", "reverse", "directory", "size", "color"}, "long_values": {"color": "never|auto|always"}},
    "cat": {"files": True, "flags": "AbeEnstTuv", "long": {"number", "number-nonblank", "show-all", "squeeze-blank"}},
    "head": {"files": True, "flags": "qv", "long": {"quiet", "silent", "verbose"}, "values": {"n": COUNT, "c": COUNT}, "long_values": {"lines": COUNT, "bytes": COUNT}},
    "tail": {"files": True, "flags": "qv", "long": {"quiet", "silent", "verbose"}, "values": {"n": COUNT, "c": COUNT}, "long_values": {"lines": COUNT, "bytes": COUNT}},
    "wc": {"files": True, "flags": "clLmw", "long": {"bytes", "chars", "lines", "words", "max-line-length"}},
    "sort": {
        "flags": "bdfghiMnrsuV",
        "long": {"reverse", "unique", "numeric-sort", "general-numeric-sort", "human-numeric-sort", "version-sort", "ignore-case", "stable"},
        "values": {"k": f"{SORT_KEY}(,{SORT_KEY})?", "t": "."},
        "long_values": {"key": f"{SORT_KEY}(,{SORT_KEY})?", "field-separator": "."},
    },
    "uniq": {
        "flags": "cdDiu",
        "long": {"count", "repeated", "unique", "ignore-case"},
        "values": {"f": "[0-9]+", "s": "[0-9]+", "w": "[0-9]+"},
        "long_values": {"skip-fields": "[0-9]+", "skip-chars": "[0-9]+", "check-chars": "[0-9]+"},
    },
}


def check_refusal(item: dict, rest: list, part: Part, cwd: str, project: str):
    check = item.get("check")
    if check is None:
        return None
    if check in READERS:
        return reader_refusal(check, rest, part, cwd, project)
    checker = CHECKS.get(check)
    if checker is None:
        return f"the list names a check `{check}` this hook does not know"
    return checker(item, rest, cwd, project)


def reader_refusal(tool: str, rest: list, part: Part, cwd: str, project: str):
    """The tools of READERS: known options only, and either a pipe or files inside the project."""
    known = READERS[tool]
    files = []
    i = 0
    while i < len(rest):
        word = rest[i]
        i += 1
        if word == "--":
            files += rest[i:]
            break
        if word.startswith("--"):
            name, eq, value = word[2:].partition("=")
            if not eq and name in known.get("long", ()):
                continue
            shape = known.get("long_values", {}).get(name)
            if shape is not None and not eq and i < len(rest):
                value = rest[i]
                i += 1
            if shape is None or not re.fullmatch(shape, value):
                return option_refusal(tool, word)
        elif tool in ("head", "tail") and re.fullmatch(r"-[0-9]+", word):
            continue
        elif word.startswith("-"):
            letters = short_letters(word, set(known.get("values", {})))
            shape = known.get("values", {}).get(letters[-1:])
            plain = letters if shape is None else letters[:-1]
            if word == "-" or any(letter not in known["flags"] for letter in plain):
                return option_refusal(tool, word)
            if shape is not None:
                value = word[1 + len(letters):]
                if not value and i < len(rest):
                    value = rest[i]
                    i += 1
                if not re.fullmatch(shape, value):
                    return option_refusal(tool, word)
        else:
            files.append(word)
    if part.piped and files:
        return f"after a pipe `{tool}` reads the pipe and names no file, so not `{files[0]}` (a `|` that is part of a pattern goes in quotes)"
    if files and not known.get("files"):
        return f"`{tool}` reads only a pipe: write `cat {files[0]} | {tool}`"
    if tool == "ls":
        for word in files or ["."]:
            reason = outside(word, cwd, project)
            if reason is not None:
                return f"`{word}` {reason}"
        return None
    if not files and not part.piped and not any(operator == "<" for operator, _ in part.redirects):
        return f"`{tool}` has nothing to read here: pipe a command into it" + (", or name a file" if known.get("files") else "")
    for word in files:
        reason = read_refusal(word, cwd, project)
        if reason is not None:
            return reason
    return None


def option_refusal(tool: str, word: str) -> str:
    if tool == "tail" and "f" in word.lower():
        return f"`tail {word}` never ends: print the last lines with `tail -n 50 <file>`, and run it again later to see what was added"
    return f"`{tool} {word}` is not an option you may use here"


def read_refusal(path: str, cwd: str, project: str):
    """Why printing `path` is refused: it must be inside the project and hold no secret."""
    reason = outside(path, cwd, project)
    if reason is not None:
        return f"`{path}` {reason}"
    root = os.path.realpath(project)
    for match in shell_paths(path, cwd):
        # A file a glob matches is read as an option when its name starts with `-`.
        if match.startswith("-"):
            return f"`{path}` matches `{match}`, which the command would read as an option: write `./{path}`"
        real = os.path.relpath(os.path.realpath(os.path.join(cwd, match)), root)
        if any(SECRET_FILES.fullmatch(piece) for piece in [os.path.basename(os.path.normpath(match)), *real.split(os.sep)]):
            return f"`{match}` holds secrets and is never printed: to check that a name is set in it, run `grep -c '^NAME=' {match}`"
    return None


def mkdir_refusal(item: dict, rest: list, cwd: str, project: str):
    """mkdir: folders under the project's `.scratch/`, to put output in."""
    # `new/../.scratch/x` makes `new` on its way.
    if any(".." in word.split("/") for word in rest):
        return "`mkdir -p` makes every folder on its way, so a path with a `..` is never run: write `mkdir -p .scratch/<name>`"
    if len(rest) > 1 and rest[0] == "-p" and not any(word.startswith("-") for word in rest[1:]):
        if all(in_scratch(word, cwd, project, folder=True) for word in rest[1:]):
            return None
    return "`mkdir` runs only as `mkdir -p .scratch/<name>`, under the project's `.scratch/`"


def in_scratch(path: str, cwd: str, project: str, folder: bool = False) -> bool:
    """Whether `path`, written to from `cwd`, is a file in a folder of the project's
    `.scratch/` (or, with `folder`, such a folder), links resolved."""
    if path.startswith("~") or any(c in GLOB for c in path):
        return False
    scratch = os.path.join(os.path.realpath(project), ".scratch") + os.sep
    target = os.path.realpath(os.path.join(cwd, path))
    return target.startswith(scratch) and (folder or os.sep in target[len(scratch):])


def grep_refusal(item: dict, rest: list, cwd: str, project: str):
    """grep: no option that follows a link out of the project, and every word that reads as a path inside it."""
    for word in rest:
        name = word[2:].split("=", 1)[0] if word.startswith("--") else None
        # grep takes any unambiguous start of a long option (`--deref`).
        if name and "dereference-recursive".startswith(name):
            return f"`{word}` follows links out of the project: search with `-r`, which does not"
        if "R" in short_letters(word, GREP_SHORT_TAKES_VALUE):
            return f"`{word}` holds `-R`, which follows links out of the project: search with `-r`, which does not"
    return paths_refusal(rest, cwd, project)


def rg_refusal(item: dict, rest: list, cwd: str, project: str):
    """rg: no option that runs another program or follows a link out of the project, and every path inside it."""
    for word in rest:
        if any(word == flag or word.startswith(flag + "=") for flag in RG_RUNS):
            return f"`{word}` runs another program: `rg` never does here"
        if word == "--follow":
            return "`--follow` follows links out of the project: `rg` never does here"
        letters = short_letters(word, RG_SHORT_TAKES_VALUE)
        if "z" in letters:
            return f"`{word}` holds `-z`, which runs a decompressor: `rg` never runs another program here"
        if "L" in letters:
            return f"`{word}` holds `-L`, which follows links out of the project: `rg` never does here"
    return paths_refusal(rest, cwd, project)


def paths_refusal(rest: list, cwd: str, project: str):
    """Why a search's words reach outside the project, or None."""
    for word in rest:
        reason = reads_outside(word, cwd, project)
        if reason is not None:
            return f"`{word}` {reason}"
    return None


def short_letters(word: str, takes_value: set) -> str:
    """The option letters of a cluster like `-rnL`, up to the first one that
    takes a value (whatever follows it is that value). Empty for any other word."""
    if not word.startswith("-") or word.startswith("--"):
        return ""
    letters = ""
    for letter in word[1:]:
        letters += letter
        if letter in takes_value:
            break
    return letters


def ffprobe_refusal(item: dict, rest: list, cwd: str, project: str):
    """ffprobe: known options only, and one input inside the project."""
    inputs = 0
    i = 0
    while i < len(rest):
        word = rest[i]
        name = word[1:] if word.startswith("-") and len(word) > 1 else None
        if name in FFPROBE_FLAGS:
            i += 1
            continue
        if name in FFPROBE_VALUES and i + 1 < len(rest):
            i += 2
            continue
        if name == "f" and i + 1 < len(rest):
            if rest[i + 1] not in FFMPEG_FORMATS:
                return format_refusal(rest[i + 1])
            i += 2
            continue
        if name == "i" and i + 1 < len(rest):
            if not format_named(rest, i):
                return f"`ffprobe` {MEDIA_INPUT_USAGE}"
            word = rest[i + 1]
            i += 1
        elif name is not None:
            return f"`ffprobe {word}` is not an option you may use here"
        else:
            return f"`ffprobe` {MEDIA_INPUT_USAGE}"
        reason = media_input_refusal(word, cwd, project)
        if reason is not None:
            return reason
        inputs += 1
        i += 1
    return None if inputs == 1 else "`ffprobe` reads exactly one file"


def ffmpeg_refusal(item: dict, rest: list, cwd: str, project: str):
    """ffmpeg: known options only, inputs inside the project, every output under the entry's `writes_under`."""
    folder = item.get("writes_under")
    if not isinstance(folder, str) or not folder:
        return "the list gives `ffmpeg` no `writes_under` folder"
    under = os.path.realpath(os.path.join(project, folder))
    inputs = outputs = 0
    pending_format = None
    i = 0
    while i < len(rest):
        word = rest[i]
        if word.startswith("-") and len(word) > 1:
            name = word[1:].split(":", 1)[0]
            if name in FFMPEG_FLAGS:
                i += 1
                continue
            if i + 1 >= len(rest):
                return f"`ffmpeg {word}` needs a value"
            value = rest[i + 1]
            if name == "i":
                if not format_named(rest, i):
                    return f"`ffmpeg` {MEDIA_INPUT_USAGE}"
                reason = media_input_refusal(value, cwd, project)
                if reason is not None:
                    return reason
                inputs += 1
                pending_format = None
            elif name == "f":
                if value not in FFMPEG_FORMATS:
                    return format_refusal(value)
                pending_format = value
            elif name in FFMPEG_FILTER_OPTIONS:
                reason = filtergraph_refusal(value)
                if reason is not None:
                    return reason
            elif name not in FFMPEG_VALUES:
                return f"`ffmpeg {word}` is not an option you may use here"
            i += 2
            continue
        if not (word == "-" and pending_format == "null"):
            target = os.path.realpath(os.path.join(cwd, word))
            if any(c in word for c in ":|") or any(c in GLOB for c in word) or not target.startswith(under + os.sep):
                return f"`ffmpeg` writes only under `{folder}/` in the project, and `{word}` is not there"
        outputs += 1
        pending_format = None
        i += 1
    if not inputs or not outputs:
        return "`ffmpeg` here takes at least one `-i <input>` and one output file"
    return None


def psql_refusal(item: dict, rest: list, cwd: str, project: str):
    """psql: connection options and exactly one read-only `-c` statement."""
    commands = []
    positional = 0
    i = 0
    while i < len(rest):
        word = rest[i]
        if word.startswith("--"):
            name, eq, value = word[2:].partition("=")
            if not eq and name in PSQL_LONG_FLAGS:
                i += 1
                continue
            if name not in PSQL_LONG_VALUES:
                return f"`psql {word}` is not an option you may use here. {PSQL_USAGE}"
            if not eq:
                if i + 1 >= len(rest):
                    return f"`psql {word}` needs a value"
                value = rest[i + 1]
                i += 1
            if PSQL_LONG_VALUES[name] == "c":
                commands.append(value)
            else:
                reason = connection_refusal(value)
                if reason is not None:
                    return reason
            i += 1
            continue
        if word.startswith("-") and len(word) > 1:
            j = 1
            while j < len(word):
                letter = word[j]
                if letter in PSQL_FLAGS:
                    j += 1
                    continue
                if letter not in PSQL_VALUES:
                    return f"`psql -{letter}` is not an option you may use here. {PSQL_USAGE}"
                value = word[j + 1:]
                if not value:
                    if i + 1 >= len(rest):
                        return f"`psql -{letter}` needs a value"
                    value = rest[i + 1]
                    i += 1
                if letter == "c":
                    commands.append(value)
                else:
                    reason = connection_refusal(value)
                    if reason is not None:
                        return reason
                break
            i += 1
            continue
        positional += 1
        if positional > 2:
            return f"`{word}` is one word too many. {PSQL_USAGE}"
        reason = connection_refusal(word)
        if reason is not None:
            return reason
        i += 1
    if len(commands) != 2 or not read_only_begin(commands[0]):
        return PSQL_USAGE
    return sql_refusal(commands[1])


def connection_refusal(value: str):
    """Why a connection value (a host, a user, a database name or a whole
    connection string) is refused, or None. libpq decodes `%xx` in a URI's
    parameter names as well as its values, so the value is read decoded."""
    if "%" in value:
        if re.search(r"%(?![0-9A-Fa-f]{2})", value):
            return f"`{value}` holds a `%` that is not followed by two hex digits: write the connection out plainly"
        value = re.sub(r"%([0-9A-Fa-f]{2})", lambda m: chr(int(m.group(1), 16)), value)
    lowered = value.lower()
    if "keylog" in lowered:
        return "a connection that writes a key log is never opened here"
    hidden = PSQL_HIDDEN_PARAMETERS.search(lowered)
    if hidden is not None:
        return f"a connection with `{hidden.group(1)}=` takes settings from somewhere this check cannot read: name the host, port, user and database yourself"
    return None


def read_only_begin(sql: str) -> bool:
    """Whether `sql` opens a read-only transaction, in which Postgres refuses
    every write, and the switch back to read-write once a query has run."""
    return " ".join(sql.strip().rstrip(";").split()).lower() == "begin transaction read only"


def sql_refusal(sql: str):
    """Why one `-c` statement is not a plain read, or None."""
    if "\\" in sql:
        return f"a backslash is never in the statement. {PSQL_USAGE}"
    statement = sql.strip()
    if statement.endswith(";"):
        statement = statement[:-1]
    if ";" in statement:
        return f"the statement is one statement, with no `;` inside it. {PSQL_USAGE}"
    if re.search(r"u&['\"]|\buescape\b", statement, re.IGNORECASE):
        return "a Unicode-escaped name or string (`U&\"...\"`, `UESCAPE`) is never in the statement: write names plainly"
    head = PSQL_READ.match(statement)
    if head is None:
        return PSQL_USAGE
    if re.search(r"\binto\b", statement, re.IGNORECASE):
        return "a `SELECT ... INTO` makes a table, which a read never does"
    if head.group(1).lower() == "explain" and re.search(r"\banaly[sz]e\b", statement, re.IGNORECASE):
        return "`EXPLAIN ANALYZE` runs the statement it explains, which a read never does"
    outside = PSQL_OUTSIDE_EFFECT.search(statement)
    if outside is not None:
        return f"`{outside.group(1)}` acts outside the read-only transaction, so it is never called here"
    return None


def format_named(rest: list, i: int) -> bool:
    """Whether the `-i` at `rest[i]` comes right after `-f <an allowed format>`."""
    return i >= 2 and rest[i - 2] == "-f" and rest[i - 1] in FFMPEG_FORMATS


def format_refusal(value: str) -> str:
    return f"`-f {value}` is not a format you may use here (these are: {', '.join(sorted(FFMPEG_FORMATS))})"


def media_input_refusal(word: str, cwd: str, project: str):
    """Why `word`, as an ffmpeg or ffprobe input, is refused: it must be a plain file inside the project."""
    if any(c in word for c in ":|") or not inside(word, cwd, project):
        return f"`{word}` is not a plain file inside the project, the only input read here"
    return None


def filtergraph_refusal(graph: str):
    """Why a `-vf` / `-af` filtergraph is refused: every filter in it must be one that reads and writes no file.

    ffmpeg reads a backslash differently inside quotes and out, and at each of
    its two levels of escaping, so a filtergraph holding one is refused
    rather than read: quote a value with `'...'` instead.
    """
    if "\\" in graph:
        return "a backslash is never in a filter here: put a value holding `,` or `;` in '...' instead"
    for piece in split_filtergraph(graph):
        name = re.match(r"(?:\[[^\]]*\]\s*)*([A-Za-z0-9_]*)", piece.strip()).group(1)
        if name not in FFMPEG_FILTERS:
            return f"the filter `{name or piece}` is not one you may use here (these are: {', '.join(sorted(FFMPEG_FILTERS))})"
    return None


def split_filtergraph(graph: str) -> list:
    """The filters of a filtergraph (one with no backslash), split on the `,` and `;` that are not quoted."""
    pieces, current, quoted = [], "", False
    for c in graph:
        if c == "'":
            quoted = not quoted
        if c in ",;" and not quoted:
            pieces.append(current)
            current = ""
        else:
            current += c
    pieces.append(current)
    return pieces


def reads_outside(word: str, cwd: str, project: str):
    """Why `word`, read as a path by the tool or the shell, could name something outside the project, or None.

    A search pattern is a word like any other, so only a word that looks
    like a path is held to the project: one starting with `~`; an absolute
    one or one with a `..` step that the shell would expand (`/etc/*`); or
    one that names something on disk outside the project (`/etc/passwd`,
    `../other`, a link out). A pattern such as `/api/v1` names nothing and
    passes. The value of a `--flag=<value>` is read the same way, and so is
    every possible value glued to a cluster of short options: `-rf/etc/x`
    reads as `f/etc/x` and as `/etc/x`, since any letter but the first may
    be the one that takes it.
    """
    if word.startswith("--"):
        _, eq, value = word.partition("=")
        candidates = [value] if eq else []
    elif word.startswith("-"):
        candidates = [word[k:] for k in range(2, len(word))]
    else:
        candidates = [word]
    for candidate in candidates:
        if not candidate:
            continue
        if candidate.startswith("~") or any(c in GLOB for c in candidate) or os.path.lexists(os.path.join(cwd, candidate)):
            reason = outside(candidate, cwd, project)
            if reason is not None:
                return reason
    return None


CHECKS = {
    "grep": grep_refusal,
    "rg": rg_refusal,
    "ffprobe": ffprobe_refusal,
    "ffmpeg": ffmpeg_refusal,
    "mkdir": mkdir_refusal,
    "psql": psql_refusal,
}


def dot_glob(path: str) -> bool:
    """Whether a piece of `path` starts with `.` and holds a glob character:
    bash 3.2 to 5.1 match `..` with `.?` or `.*`, so such a piece may step out."""
    return any(piece.startswith(".") and any(c in GLOB for c in piece) for piece in path.split("/"))


def shell_paths(path: str, cwd: str) -> list:
    """What the shell passes on for `path`: the files a glob matches, or the text as it is when there are none."""
    if not any(c in GLOB for c in path):
        return [path]
    # Python 3.9, which macOS ships, has no `root_dir` for this.
    # A `[` is only text: `shell_syntax_refusal` lets it in only quoted.
    start = "" if path.startswith("/") else cwd.rstrip("/") + "/"
    return [match[len(start):] for match in glob.glob(glob.escape(start) + path.replace("[", "[[]"))] or [path]


def inside(path: str, cwd: str, project: str) -> bool:
    """Whether `path`, read from `cwd`, lands inside the project folder.

    See `outside`, which says why it does not.
    """
    return outside(path, cwd, project) is None


def outside(path: str, cwd: str, project: str):
    """Why `path`, read from `cwd`, is not surely inside the project folder, or None.

    A path holding `*`, `?` or `[` is read the way the shell expands it:
    every file it matches, each with its links resolved, must be inside (so
    `lin*/passwd` through a link to /etc is not), and one that matches
    nothing is the text the shell passes on as it is. `**` is never inside:
    zsh follows links through it in a way this check does not mirror.
    """
    if path.startswith("~"):
        return "is in a home folder, outside the project"
    if "**" in path:
        return f"holds `**`, which each shell reads its own way: {LISTING_USAGE}"
    if dot_glob(path):
        return f"puts a wildcard in a name that starts with `.`, which some shells match to the folder above: {LISTING_USAGE} (in a search pattern, drop the leading `.*`)"
    if sum(any(c in GLOB for c in piece) for piece in path.split("/")) > 3:
        return f"looks through too many folders: {LISTING_USAGE}"
    root = os.path.realpath(project)
    for match in shell_paths(path, cwd):
        target = os.path.realpath(os.path.join(cwd, match))
        if not (target == root or target.startswith(root + os.sep)):
            return "is outside the project" if match == path else f"matches `{match}`, which leads outside the project"
    return None


if __name__ == "__main__":
    sys.exit(main())
