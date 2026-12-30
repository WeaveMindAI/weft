// The decision behind `.opencode/plugins/specialist-commands.ts`: whether one
// shell command a specialist asked to run is on that specialist's own list,
// kept in `specialist_commands.json` beside this file.
//
// A key per agent name (the file name of its `.opencode/agents/` file), and
// under it the commands that agent may run, each as the words a command
// starts with ("weft events" allows `weft events <run-id> --node x`). Every
// command in the call (split on &&, ||, ;, |, |&, & and the end of a line,
// outside quotes) must start with one of them. Refused for every specialist, whatever its list:
//   - any shell syntax the line is not read for (`shellSyntaxRefusal` below):
//     outside quotes, a `$` in any use (`$NAME`, `$(...)`, `${...}`, `$'...'`,
//     `$1`), a backtick, `<(...)` and `>(...)`, an input redirection other than
//     a plain `<`, a `{`, `}`, `(`, `)`, `[` or `#`, a `\` at the end of a
//     line, and a word starting with `=` (zsh reads those too); inside double
//     quotes, a `$` or a backtick; inside any quotes, a new line;
//   - an output redirection, except `2>&1` (it writes nowhere) and `> <file>`
//     or `>> <file>` under a folder of the project's `.scratch/`;
//   - an input redirection from outside the project (`< /etc/x`, `< ../x`) or
//     from a file that holds secrets (`SECRET_FILES`);
//   - a `weft` command piped into something and followed by `&&` or `||`: a
//     pipe's result is its last command's, so what follows would run on a weft
//     command that failed;
//   - `--on` or `--dispatcher` on a weft command, unless the agent's entry has
//     `"names_targets": true` (only the deployer acts on a cloud install);
//   - a `cd` out of the project, or one not written `cd ./<folder> && ...` or
//     `cd <full path inside the project> && ...` (both make the shell skip
//     CDPATH; the parts after it are checked from that folder), or one whose
//     folder holds a `..` or goes through a link inside the project.
//
// An entry may be an object instead of a string:
//   {"prefix": "weft test-node", "refuse": [["--tier", "live"], ["--yes"]]}
// refuses the command when any of those word sequences appears in it,
//   {"prefix": "kill", "args": "pids"}
// allows only plain process ids after the prefix, and
//   {"prefix": "... opencode run --agent trial --title trial", "check": "opencode-trial"}
// is the prompt-engineer's trial (see `trialRefusal`). Every other `"check"`
// runs that tool's own check on the rest of the line (`CHECKS` below), each
// knowing the options it allows and refusing every other: `grep` and `rg`
// search inside the project and never follow a link out of it (`rg` never with
// an option that runs another program, like `--pre`); `ffprobe` reads one file
// inside the project and `ffmpeg` reads files inside it, each as `-f <format>
// -i <file>` so neither guesses a file's format; `ffmpeg` writes only under
// the entry's `"writes_under"` folder; `psql` opens a read-only transaction
// (`-c "BEGIN TRANSACTION READ ONLY"`) and runs one SELECT, SHOW or EXPLAIN
// statement in it. Postgres refuses every write to the database inside that
// transaction, a function the SELECT calls included (`nextval`, say). A
// function whose effect lands outside the transaction (ending another session,
// reading a server file, `dblink`, an advisory lock, `set_config`) is refused
// by its name in the statement (`PSQL_OUTSIDE_EFFECTS`), which cannot see one
// called from inside another function or a view. A prefix whose last word ends
// in `@` matches any version (`pnpm dlx sv@` allows `pnpm dlx sv@0.17.0 create
// front`). `ls`, `cat`, `head`, `tail` and `wc` read paths inside the project,
// never a file that holds secrets, and `tail` never follows one (`-f` does not
// end). After a pipe they, `sort` and `uniq` read the pipe and name no file
// (`READERS`). `mkdir -p` makes folders under `.scratch/`.
// {"prefix": "lsof", "args": "port"} allows only `lsof -i :<port>`
// and `lsof -ti :<port>`, which find the pid a `kill` needs. A leading
// `timeout <duration>` is stripped first.
//
// This is a port of `tangle/claude-code/.claude/hooks/specialist_commands.py`;
// the call is cut at its operators and new lines first (`splitOperators`),
// then each piece is read by `tokenize`, which follows Python's `shlex.shlex(posix=True, punctuation_chars=True)`
// with `whitespace_split = True`.

import { existsSync, lstatSync, readdirSync, readFileSync, readlinkSync, statSync } from "node:fs"
import { basename, dirname, join, relative, sep } from "node:path"

export type Entry = string | { prefix: string; refuse?: string[][]; args?: "pids" | "port"; check?: string; writes_under?: string }
type CheckedItem = Exclude<Entry, string>
export type AgentList = { names_targets?: boolean; commands: Entry[] }
export type Lists = Record<string, AgentList>

const PIPES = ["|", "|&"]
const SEPARATORS = new Set(["&&", "||", ";", "&", "\n", ...PIPES])
const OPERATOR_CHARACTERS = "|&;<>"
const TARGET_FLAGS = ["--on", "--dispatcher"]
const PID = /^([2-9]|[1-9][0-9]{1,9})$/
const TIMEOUT_DURATION = /^\d+(\.\d+)?[smhd]?$/

export const LISTS_PATH = join(dirname(new URL(import.meta.url).pathname), "specialist_commands.json")

export function readLists(path: string = LISTS_PATH): Lists {
  return checkedLists(JSON.parse(readFileSync(path, "utf-8")))
}

// The lists in `value`. Throws on any other shape: an empty prefix, say, would
// match every command.
function checkedLists(value: unknown): Lists {
  const isObject = (thing: any): boolean => typeof thing === "object" && thing !== null && !Array.isArray(thing)
  if (!isObject(value)) throw new Error("it is not an object of lists")
  for (const [agent, entry] of Object.entries(value as Record<string, any>)) {
    if (!isObject(entry) || !Array.isArray(entry.commands)) throw new Error(`\`${agent}\` holds no list of commands`)
    for (const item of entry.commands) {
      const prefix = isObject(item) ? item.prefix : item
      if (typeof prefix !== "string" || !prefix.trim()) throw new Error(`\`${agent}\` holds a command with no prefix`)
    }
  }
  return value as Lists
}

export function prefixOf(item: Entry): string {
  return typeof item === "string" ? item : item.prefix
}

// One simple command of a call, as the shell runs it.
type Part = {
  words: string[]
  // Each redirection with its file; `2>&1` has none.
  redirects: { operator: string; path: string | null }[]
  // What follows it: one of SEPARATORS, or null for the last.
  separator: string | null
  // Whether a pipe comes into it.
  piped: boolean
}

// A part's words with no leading `timeout <duration>`.
const commandOf = ({ words }: Part): string[] =>
  words[0] === "timeout" && words.length > 2 && TIMEOUT_DURATION.test(words[1]) ? words.slice(2) : words

// A check reads no more than this and stops itself, so a command never holds
// up the session. `checkTime` is called wherever the work grows with the
// command or with the project's files.
const LONGEST_COMMAND = 20_000
const MOST_PARTS = 50
const CHECK_MS = 500
class TooSlow extends Error {}
let deadline = Infinity
const checkTime = (): void => {
  if (performance.now() > deadline) throw new TooSlow()
}

// Why `command` is refused for this entry, or null when it is allowed.
export function refusal(command: string, entry: AgentList, cwd: string, project: string): string | null {
  if (command.length > LONGEST_COMMAND) {
    return `the command is over ${LONGEST_COMMAND} characters: put a long text in a file and name the file, or make several calls`
  }
  deadline = performance.now() + CHECK_MS
  try {
    return lineRefusal(command, entry, cwd, project)
  } catch (error) {
    if (!(error instanceof TooSlow)) throw error
    return "checking the command took too long: make several calls, or name the files in place of a wildcard (a single plain command: send it again)"
  } finally {
    deadline = Infinity
  }
}

function lineRefusal(command: string, entry: AgentList, cwd: string, project: string): string | null {
  const syntax = shellSyntaxRefusal(command)
  if (syntax !== null) return syntax
  const parts = readParts(command)
  if (typeof parts === "string") return parts
  if (parts.length > MOST_PARTS) return `the call holds over ${MOST_PARTS} commands: make several calls`
  const hidden = hiddenFailureRefusal(parts)
  if (hidden !== null) return hidden

  // The folders a part may run in. After an accepted `cd` and its `&&`, that
  // folder alone; once anything else joins the parts, the `cd` may have run or
  // not, so every folder the call has been in.
  let here = [cwd]
  let visited = [cwd]
  let before: string | null = null
  for (const part of parts) {
    for (const folder of here) {
      checkTime()
      const reason = partRefusal(part, entry, folder, project)
      if (reason !== null) return reason
    }
    if (part.words[0] === "cd") {
      if (before === "||") {
        return "a `cd` after `||` is skipped when the command before it works, and what follows runs in the old folder: start the line with the `cd`"
      }
      if (part.piped || (part.separator !== "&&" && part.separator !== null)) {
        return "a `cd` is followed only by `&&` and never sits in a pipe: write `cd ./<folder> && <command>` on one line"
      }
      // Each folder once, or they double at every `cd`.
      here = [...new Set(here.map((folder) => realpath(from(folder, part.words[1]))))]
      visited = [...new Set([...visited, ...here])]
    } else if (part.separator !== "&&" && !PIPES.includes(part.separator ?? "")) {
      here = visited
    }
    before = part.separator
  }
  return null
}

// The simple commands of a call that `shellSyntaxRefusal` let through, or why
// it is refused.
function readParts(command: string): Part[] | string {
  const newPart = (piped: boolean): Part => ({ words: [], redirects: [], separator: null, piped })
  const parts: Part[] = []
  let part = newPart(false)
  let waiting: string | null = null
  for (const { text, operator } of splitOperators(command)) {
    let words: string[]
    try {
      words = tokenize(text)
    } catch (error) {
      return `the command could not be read (${(error as Error).message})`
    }
    // The text after a redirection starts with its target.
    if (waiting === "2>&1") {
      if (!/^1([ \t]|$)/.test(text)) return `of the redirections to a stream only \`2>&1\` is run, written just so. ${OUTPUT_USAGE}`
      words = words.slice(1)
      part.redirects.push({ operator: waiting, path: null })
    } else if (waiting !== null) {
      if (waiting !== "<" && text.startsWith("!")) {
        return `\`${waiting}!\` writes over a file in zsh, and to a file named \`!\` in bash: write \`${waiting} <file>\``
      }
      if (!words.length) return `\`${waiting}\` names no file`
      part.redirects.push({ operator: waiting, path: words[0] })
      words = words.slice(1)
    }
    waiting = null
    part.words.push(...words)

    if (["<", ">", ">>"].includes(operator)) {
      const stream = /(?:^|[ \t])([0-9]+)$/.exec(text)
      if (stream) {
        return (
          `\`${stream[1]}${operator}\` is never run: a command's errors already come back with its output, ` +
          "and `<command> > .scratch/<name>/<file> 2>&1` keeps both"
        )
      }
      // zsh reads `<1-9>` as a pattern.
      if (operator !== "<" && /[^ \t]$/.test(text)) {
        return `\`${operator}\` right after a word may belong to it: put a space before the \`${operator}\`. ${OUTPUT_USAGE}`
      }
      waiting = operator
    } else if (operator === ">&") {
      if (!/(^|[ \t])2$/.test(text) || words.at(-1) !== "2") {
        return `of the redirections to a stream only \`2>&1\` is run, written just so. ${OUTPUT_USAGE}`
      }
      part.words.pop()
      waiting = "2>&1"
    } else if (operator === "" || SEPARATORS.has(operator)) {
      const before = parts.at(-1)?.separator ?? null
      if (part.words.length || part.redirects.length) {
        part.separator = operator || null
        parts.push(part)
      } else if (![null, ";", "\n"].includes(before) || !["", "\n"].includes(operator)) {
        return (
          "the command has an empty part, before or after a `&&`, `||`, `|`, `;` or `&`: join two commands on one line, " +
          "and start one in the background with your tool's own setting rather than a trailing `&`"
        )
      }
      part = newPart(PIPES.includes(operator))
    } else if (operator.startsWith("&>")) {
      return `\`${operator}\` is never run. ${OUTPUT_USAGE}`
    } else {
      return `\`${operator}\` is not an operator this check reads: put it in quotes if it is text, or write each operator apart`
    }
  }
  const last = parts.at(-1)
  if (!last) return "the command is empty"
  if (last.separator === ";" || last.separator === "\n") last.separator = null
  return parts
}

// The call cut at every run of operator characters and every new line outside
// quotes: each piece of text with what follows it (`""` at the end).
function splitOperators(command: string): { text: string; operator: string }[] {
  const pieces: { text: string; operator: string }[] = []
  let text = ""
  let quote: string | null = null
  for (let i = 0; i < command.length; ) {
    const c = command[i]
    if (c === "\\" && quote !== "'") {
      text += command.slice(i, i + 2)
      i += 2
      continue
    }
    if (quote === null && (c === "\n" || OPERATOR_CHARACTERS.includes(c))) {
      let end = i + 1
      while (c !== "\n" && end < command.length && OPERATOR_CHARACTERS.includes(command[end])) end++
      pieces.push({ text, operator: command.slice(i, end) })
      text = ""
      i = end
      continue
    }
    if (c === quote) quote = null
    else if (quote === null && (c === "'" || c === '"')) quote = c
    text += c
    i++
  }
  pieces.push({ text, operator: "" })
  return pieces
}

// Why a call whose `&&` or `||` would read a filter's result as weft's is
// refused, or null.
function hiddenFailureRefusal(parts: Part[]): string | null {
  let piped: string | null = null
  for (const part of parts) {
    if (PIPES.includes(part.separator ?? "")) {
      const words = commandOf(part)
      if (words[0] === "weft") piped = words.slice(0, 2).join(" ")
      continue
    }
    if (piped !== null && (part.separator === "&&" || part.separator === "||")) {
      return (
        `after a pipe, \`${part.separator}\` looks at the result of the pipe's last command, so a \`${piped}\` that failed goes unseen: ` +
        `write \`${piped} ... ${part.separator} <next command>\` with no pipe, or run the piped command in a call of its own`
      )
    }
    piped = null
  }
  return null
}

// Why `command` holds shell syntax `readParts` does not read the way bash
// does, or null. `readParts` knows words, quotes, the separators and the
// redirections, and nothing else, so anything else bash would act on is
// refused here, before a word is read. The walk follows bash's quoting:
// inside '...' everything is literal up to the next `'`; inside "..." a
// backslash escapes only `"` and `\`, and a `$` or a backtick is refused;
// outside quotes a backslash escapes the next character. A `$` that bash
// leaves as it is (at the end of the line, before a space, or before the `"`
// that closes its quotes, as in "route$") passes. The line may run in zsh as
// well (the user's login shell), so what zsh alone acts on is refused too:
// `(` and `)` outside quotes (a glob qualifier like `*(e:...:)` runs code,
// and `=(...)` runs a command), and a word starting with an unquoted `=`
// (`=ls` becomes the path of `ls`).
export function shellSyntaxRefusal(command: string): string | null {
  let quote: string | null = null
  let wordStart = true
  for (let i = 0; i < command.length; i++) {
    const c = command[i]
    const after = i + 1 < command.length ? command[i + 1] : ""
    if (c === "\0") return "a null character is never in a command"
    if (c === "\r") return "a carriage return is never in a command: end each line with a plain new line"
    if (c === "\n" && quote !== null) {
      return "a new line inside quotes is never run: close the quotes on the line they open on (put a long text in a file and name the file)"
    }
    if (quote === "'") {
      if (c === "'") quote = null
    } else if (quote === '"') {
      if (c === '"') {
        quote = null
      } else if (c === "\\") {
        if (after === "$" || after === "`") {
          return `\`\\${after}\` inside double quotes is read differently by the shell and by this check: put the text in single quotes`
        }
        if (after === '"' || after === "\\") i++
      } else if (c === "`" || (c === "$" && !['"', " ", "\t"].includes(after))) {
        return shellSyntaxMessage(c, after)
      }
    } else if (c === "=" && wordStart) {
      return "a word starting with `=` outside quotes is a path to a program in zsh: put it in quotes"
    } else if (c === "\\") {
      if (after === "\n") return "a `\\` that carries a command over to the next line is never run: write the command on one line"
      i++
    } else if (c === "'" || c === '"') {
      quote = c
    } else if (c === "[") {
      return "`[` outside quotes is a pattern each shell reads its own way: put the pattern in quotes, or write the path out"
    } else if ("`{}#".includes(c) || (c === "$" && !["", " ", "\t", "\n"].includes(after))) {
      return shellSyntaxMessage(c, after)
    } else if ((c === "<" || c === ">") && after === "(") {
      return `\`${c}(...)\` runs a command to make a file: write the file's name out`
    } else if (c === "<" && ["<", ">", "&"].includes(after)) {
      return `\`<${after}\` is never run: the only input redirection here is a plain \`< file\` inside the project`
    } else if (c === "(" || c === ")") {
      return `\`${c}\` outside quotes is shell syntax (a subshell, or in zsh a glob qualifier or \`=(...)\`, which run code): put it in quotes`
    }
    wordStart = quote === null && [" ", "\t", "\n", ";", "|", "&", "<", ">"].includes(c)
  }
  return null
}

function shellSyntaxMessage(c: string, after: string): string {
  if (c === "$") {
    return (
      `\`$${after}\` is expanded by the shell before the command runs (a variable, \`$(...)\`, \`\${...}\`, \`$'...'\` and the like), ` +
      "which this check cannot follow: write the value out, or put text meant literally in single quotes"
    )
  }
  if (c === "`") return "a backtick runs a command inside the line: write its output out instead"
  if (c === "#") return "`#` outside quotes is a shell comment, which this check cannot follow: put it in quotes"
  return `\`${c}\` outside quotes is shell syntax (brace expansion or a group): write each word out, or put it in quotes`
}

function partRefusal(part: Part, entry: AgentList, cwd: string, project: string): string | null {
  for (const { operator, path } of part.redirects) {
    if (path === null) continue
    if (operator === "<") {
      const reason = readRefusal(path, cwd, project)
      if (reason !== null) return `an input redirection reads only a file inside the project: ${reason}`
    } else if (!inScratch(path, cwd, project)) {
      return `\`${operator} ${path}\` is never run. ${OUTPUT_USAGE}`
    }
  }
  const words = commandOf(part)
  if (!words.length) return "the command is empty"

  if (words[0] === "weft" && !entry.names_targets) {
    for (const word of words) {
      if (TARGET_FLAGS.includes(word) || TARGET_FLAGS.some((flag) => word.startsWith(flag + "="))) {
        return `\`${word}\` acts on another install, which only the deployer does`
      }
    }
  }

  for (const item of entry.commands ?? []) {
    const prefix = tokenize(prefixOf(item))
    if (!startsWith(words, prefix)) continue
    const rest = words.slice(prefix.length)
    if (prefix.length === 1 && prefix[0] === "cd") return cdRefusal(part, cwd, project)
    if (typeof item !== "string") {
      if (item.args === "pids" && !(rest.length > 0 && rest.every((word) => PID.test(word)))) {
        return `\`${prefixOf(item)}\` takes only process ids`
      }
      if (item.args === "port" && !LSOF_PORT.test(rest.join(" "))) {
        return `\`${prefixOf(item)}\` only finds what listens on one port: \`lsof -i :<port>\`, or \`lsof -ti :<port>\` for the pid alone`
      }
      for (const banned of item.refuse ?? []) {
        if (contains(rest, banned)) return `\`${banned.join(" ")}\` is refused for \`${prefixOf(item)}\``
      }
      return checkRefusal(item, rest, part, cwd, project)
    }
    return null
  }
  return `\`${words.slice(0, 3).join(" ")}\` is not on your list${instead(words, entry, cwd)}`
}

// What to type in place of a command on no list, where there is something.
function instead(words: string[], entry: AgentList, cwd: string): string {
  if (words[0] === "pwd") return ` (you are in \`${cwd}\`)`
  if (words[0] === "pnpm" && SITE_SCRIPTS.includes(words[1])) return ` (a script of the site runs as \`pnpm run ${words[1]}\`)`
  const hint = INSTEAD.get(words[0])
  return hint && (entry.commands ?? []).some((item) => prefixOf(item).startsWith(hint[0])) ? ` (${hint[1]})` : ""
}

// Why a `cd` is refused: it goes to a folder inside the project, written from
// `./` or in full.
function cdRefusal(part: Part, cwd: string, project: string): string | null {
  let folder = part.words[0] === "cd" && part.words.length === 2 && !part.redirects.length ? part.words[1] : ""
  // A full path is read from the project folder on, whose own path may hold a link.
  let start = cwd
  for (const root of [project.replace(/\/+$/, ""), realpath(project)]) {
    if (folder === root || folder.startsWith(root + "/")) {
      start = root
      folder = "./" + folder.slice(root.length).replace(/^\/+/, "")
      break
    }
  }
  if (
    folder.startsWith("./") &&
    !GLOB.test(folder) &&
    !folder.split("/").includes("..") &&
    !throughLink(folder, start) &&
    isFolder(from(start, folder)) &&
    inside(folder, start, project)
  ) {
    return null
  }
  return (
    "`cd` goes only to a folder that exists inside the project, written out with no `..` and no link on the way: " +
    `\`cd ./<folder> && <command>\`, or the full path (\`cd ${project}/<folder> && <command>\`)`
  )
}

// The checks an entry names with `"check"`. Each reads the words after the
// entry's prefix and says why they are refused, or null. A tool whose own
// options can run a program, write a file or reach past the project is
// allowed only in the shapes its check knows; any option the check does not
// know is refused, so a new or rare option never slips through.

const GLOB = /[*?[]/
const RG_RUNS = ["--pre", "--pre-glob", "--search-zip", "--hostname-bin"]
const RG_SHORT_TAKES_VALUE = "ABCdEefgjmMrtT"
const GREP_SHORT_TAKES_VALUE = "ABCDdefm"
const FFPROBE_FLAGS = new Set([
  "hide_banner", "show_format", "show_streams", "show_frames", "show_packets",
  "show_chapters", "show_programs", "show_error", "show_data", "show_private_data",
  "count_frames", "count_packets", "pretty", "sexagesimal", "unit", "prefix",
  "byte_binary_prefix", "bitexact",
])
const FFPROBE_VALUES = new Set([
  "v", "loglevel", "of", "print_format", "output_format", "show_entries",
  "select_streams", "read_intervals",
])
const FFMPEG_FLAGS = new Set(["hide_banner", "y", "n", "nostdin", "nostats", "stats", "an", "vn", "sn", "dn", "shortest", "re"])
const FFMPEG_VALUES = new Set([
  "v", "loglevel", "ss", "t", "to", "sseof", "r", "framerate", "s", "frames",
  "vframes", "aframes", "c", "codec", "vcodec", "acodec", "b", "q", "qscale",
  "crf", "preset", "tune", "profile", "level", "pix_fmt", "ar", "ac", "map",
  "loop", "update", "movflags", "aspect", "g", "threads", "metadata",
])
// An input's format is always named, so ffmpeg never guesses it from the
// file: a playlist or a concat list it guessed would read the files it names.
const MEDIA_INPUT_USAGE = "reads an input only as `-f <format> -i <file>`, the format named (`-f mp4 -i clip.mp4`), so it never guesses a file's format"
const FFMPEG_FILTER_OPTIONS = new Set(["vf", "af", "filter"])
// Formats that read and write one plain file (or a numbered run of images):
// `lavfi`, `concat`, `tee`, `segment` and the like reach other files.
const FFMPEG_FORMATS = new Set(["image2", "mp4", "mov", "webm", "matroska", "gif", "apng", "mp3", "wav", "ogg", "flac", "null"])
// Filters that only reshape what flows through them; `movie`, `drawtext`,
// `subtitles`, `sendcmd`, `metadata` and the like read or write files.
const FFMPEG_FILTERS = new Set([
  "scale", "fps", "crop", "pad", "trim", "atrim", "setpts", "asetpts", "select",
  "aselect", "thumbnail", "tile", "format", "aformat", "hflip", "vflip",
  "transpose", "split", "asplit", "palettegen", "paletteuse", "volume",
  "aresample", "loudnorm", "fade", "afade", "reverse", "areverse", "setsar",
  "setdar", "framestep", "null", "anull", "showwavespic", "showspectrumpic",
])
const PSQL_FLAGS = "AtxqXw"
const PSQL_VALUES: Record<string, string> = { h: "host", p: "port", U: "username", d: "dbname", c: "command", F: "field-separator", R: "record-separator" }
const PSQL_LONG_VALUES: Record<string, string> = Object.fromEntries(Object.entries(PSQL_VALUES).map(([short, long]) => [long, short]))
const PSQL_LONG_FLAGS = new Set(["csv", "no-align", "tuples-only", "expanded", "quiet", "no-psqlrc", "no-password"])
const PSQL_READ = /^(select|show|explain)\b/i
// Functions whose effect lands outside the read-only transaction, where
// Postgres does not refuse it: they end or signal other sessions, reach the
// server's files or another database, take a lock or send a message that
// outlives the statement, change the server or the session, or run SQL
// handed to them as text (which could name any of the others).
const PSQL_OUTSIDE_EFFECTS = [
  "dblink\\w*", "pg_terminate_backend", "pg_cancel_backend", "pg_signal_backend",
  "pg_reload_conf", "pg_rotate_logfile\\w*", "pg_log_backend_memory_contexts",
  "lo_export", "lo_import", "pg_read_file", "pg_read_binary_file", "pg_ls_\\w+",
  "pg_stat_file", "pg_file_\\w+", "pg_(?:try_)?advisory_\\w+", "pg_notify",
  "pg_switch_wal", "pg_create_restore_point", "pg_logical_emit_message",
  "pg_backup_\\w+", "pg_promote", "pg_wal_replay_\\w+", "pg_stat_reset\\w*",
  "pg_\\w*replication_slot\\w*", "pg_replication_origin_\\w+", "set_config",
  "query_to_xml\\w*", "cursor_to_xml\\w*", "ts_stat",
]
const PSQL_OUTSIDE_EFFECT = new RegExp(`\\b(${PSQL_OUTSIDE_EFFECTS.join("|")})\\b`, "i")
// Connection parameters that hand libpq settings this check never sees: a
// service file can name a key log, and `options` sets the server's own.
const PSQL_HIDDEN_PARAMETERS = /(?:^|[?&\s])(service|servicefile|options)\s*=/
const PSQL_USAGE = '`psql` runs only as `psql <connection> -c "BEGIN TRANSACTION READ ONLY" -c "<one SELECT, SHOW or EXPLAIN>"`'

const OUTPUT_USAGE =
  "A command's output comes back to you as it is, errors included. To keep it, " +
  "write it under a folder of `.scratch/` in the project: `<command> > .scratch/<name>/<file>`"
const LISTING_USAGE =
  "`rg --files <folder>` lists every file under a folder, `rg --files -g '*.rs'` the ones of one name, and `ls -a` shows the hidden ones"
const SITE_SCRIPTS = ["lint", "preview", "format", "start"]
// What to type in place of a command, given only to an agent whose list has
// the command named first.
const INSTEAD = new Map<string, [string, string]>([
  ["find", ["rg", LISTING_USAGE]],
  ["jq", ["grep", "narrow the command with its own flags, or pipe it into `grep`"]],
  ["awk", ["grep", "a pipe may go through `grep`, `sort`, `uniq`, `head`, `tail`, `wc` and `cat`"]],
  ["tee", ["cat", "`<command> > .scratch/<name>/<file>` keeps the output, and `cat <file>` prints it"]],
  ["echo", ["cat", "text for a file goes in with your file tool, and text for the reader in your report"]],
  ["sed", ["head", "`head -n 40 <file> | tail -n 20` prints lines 21 to 40"]],
  ["less", ["cat", "`cat <file>` prints a file"]],
  ["more", ["cat", "`cat <file>` prints a file"]],
  ["npm", ["pnpm", "the site is built with `pnpm`"]],
  ["npx", ["pnpm", "the site is built with `pnpm`"]],
  ["ps", ["lsof", "`lsof -ti :<port>` gives the pid of the server on a port, and `kill <pid>` stops it"]],
  ["pkill", ["lsof", "`lsof -ti :<port>` gives the pid of the server on a port, and `kill <pid>` stops it"]],
  ["killall", ["lsof", "`lsof -ti :<port>` gives the pid of the server on a port, and `kill <pid>` stops it"]],
])
const LSOF_PORT = /^-t?i ?:[0-9]{1,5}$/
// Files that hold keys and passwords, by name, wherever they are in the project
// (`.env.example` and the like hold only the names).
const SECRET_FILES = /^(\.env(?!.*\.(example|sample|template)$).*|secrets\.env|access-apps\.json)$/i
const COUNT = /^[+-]?[0-9]+[bkKmMG]?$/
const NUMBER = /^[0-9]+$/
const SORT_KEY = /^[0-9]+(\.[0-9]+)?[bdfgiMhnRrV]*(,[0-9]+(\.[0-9]+)?[bdfgiMhnRrV]*)?$/
const ONE_CHARACTER = /^.$/
// The tools that print what they are given: the options each may take, alone
// (`flags`, `long`) or with a value of a set shape (`values`, `longValues`).
// Any other is refused: `sort -o` and `uniq in out` write a file,
// `sort --compress-program` runs a program, `--files0-from` reads a list of
// files, `ls -L` follows links out of the project, `tail -f` never ends.
// A tool with `files` reads files too; the others read only a pipe.
type Reader = { files: boolean; flags: string; long: string[]; values?: Record<string, RegExp>; longValues?: Record<string, RegExp> }
const HEAD_OR_TAIL: Reader = {
  files: true,
  flags: "qv",
  long: ["quiet", "silent", "verbose"],
  values: { n: COUNT, c: COUNT },
  longValues: { lines: COUNT, bytes: COUNT },
}
const READERS = new Map<string, Reader>([
  ["ls", { files: true, flags: "1aABcCdFgGhiklmnopqrRsStuUxX", long: ["all", "almost-all", "human-readable", "recursive", "reverse", "directory", "size", "color"], longValues: { color: /^(never|auto|always)$/ } }],
  ["cat", { files: true, flags: "AbeEnstTuv", long: ["number", "number-nonblank", "show-all", "squeeze-blank"] }],
  ["head", HEAD_OR_TAIL],
  ["tail", HEAD_OR_TAIL],
  ["wc", { files: true, flags: "clLmw", long: ["bytes", "chars", "lines", "words", "max-line-length"] }],
  [
    "sort",
    {
      files: false,
      flags: "bdfghiMnrsuV",
      long: ["reverse", "unique", "numeric-sort", "general-numeric-sort", "human-numeric-sort", "version-sort", "ignore-case", "stable"],
      values: { k: SORT_KEY, t: ONE_CHARACTER },
      longValues: { key: SORT_KEY, "field-separator": ONE_CHARACTER },
    },
  ],
  [
    "uniq",
    {
      files: false,
      flags: "cdDiu",
      long: ["count", "repeated", "unique", "ignore-case"],
      values: { f: NUMBER, s: NUMBER, w: NUMBER },
      longValues: { "skip-fields": NUMBER, "skip-chars": NUMBER, "check-chars": NUMBER },
    },
  ],
])

type Check = (item: CheckedItem, rest: string[], cwd: string, project: string) => string | null

function checkRefusal(item: CheckedItem, rest: string[], part: Part, cwd: string, project: string): string | null {
  if (item.check === undefined) return null
  const reader = READERS.get(item.check)
  if (reader) return readerRefusal(item.check, reader, rest, part, cwd, project)
  const checker = CHECKS[item.check]
  if (!checker) return `the list names a check \`${item.check}\` this plugin does not know`
  return checker(item, rest, cwd, project)
}

// The tools of READERS: known options only, and either a pipe or files inside
// the project.
function readerRefusal(tool: string, known: Reader, rest: string[], part: Part, cwd: string, project: string): string | null {
  const files: string[] = []
  for (let i = 0; i < rest.length; i++) {
    const word = rest[i]
    if (word === "--") {
      files.push(...rest.slice(i + 1))
      break
    }
    if (word.startsWith("--")) {
      const eq = word.indexOf("=")
      const name = eq < 0 ? word.slice(2) : word.slice(2, eq)
      if (eq < 0 && known.long.includes(name)) continue
      const shape = Object.entries(known.longValues ?? {}).find(([option]) => option === name)?.[1]
      const value = eq < 0 ? (rest[++i] ?? "") : word.slice(eq + 1)
      if (!shape?.test(value)) return optionRefusal(tool, word)
    } else if ((tool === "head" || tool === "tail") && /^-[0-9]+$/.test(word)) {
      continue
    } else if (word.startsWith("-")) {
      const values = known.values ?? {}
      const letters = shortLetters(word, Object.keys(values).join(""))
      const last = letters.slice(-1)
      const shape = Object.entries(values).find(([option]) => option === last)?.[1]
      const plain = shape ? letters.slice(0, -1) : letters
      if (word === "-" || [...plain].some((letter) => !known.flags.includes(letter))) return optionRefusal(tool, word)
      if (shape) {
        const value = word.slice(1 + letters.length) || (rest[++i] ?? "")
        if (!shape.test(value)) return optionRefusal(tool, word)
      }
    } else {
      files.push(word)
    }
  }
  if (part.piped && files.length) {
    return `after a pipe \`${tool}\` reads the pipe and names no file, so not \`${files[0]}\` (a \`|\` that is part of a pattern goes in quotes)`
  }
  if (files.length && !known.files) return `\`${tool}\` reads only a pipe: write \`cat ${files[0]} | ${tool}\``
  if (tool === "ls") {
    for (const word of files.length ? files : ["."]) {
      const reason = outside(word, cwd, project)
      if (reason !== null) return `\`${word}\` ${reason}`
    }
    return null
  }
  if (!files.length && !part.piped && !part.redirects.some(({ operator }) => operator === "<")) {
    return `\`${tool}\` has nothing to read here: pipe a command into it${known.files ? ", or name a file" : ""}`
  }
  for (const word of files) {
    const reason = readRefusal(word, cwd, project)
    if (reason !== null) return reason
  }
  return null
}

function optionRefusal(tool: string, word: string): string {
  if (tool === "tail" && word.toLowerCase().includes("f")) {
    return `\`tail ${word}\` never ends: print the last lines with \`tail -n 50 <file>\`, and run it again later to see what was added`
  }
  return `\`${tool} ${word}\` is not an option you may use here`
}

// Why printing `path` is refused: it must be inside the project and hold no
// secret.
function readRefusal(path: string, cwd: string, project: string): string | null {
  const reason = outside(path, cwd, project)
  if (reason !== null) return `\`${path}\` ${reason}`
  const root = realpath(project)
  for (const match of shellPaths(path, cwd)) {
    const name = path.startsWith("/") ? match : match.slice(cwd.length + 1)
    // A file a glob matches is read as an option when its name starts with `-`.
    if (/^[^./]/.test(path) && name.startsWith("-")) {
      return `\`${path}\` matches \`${name}\`, which the command would read as an option: write \`./${path}\``
    }
    if ([basename(match), ...relative(root, realpath(match)).split(sep)].some((piece) => SECRET_FILES.test(piece))) {
      return `\`${name}\` holds secrets and is never printed: to check that a name is set in it, run \`grep -c '^NAME=' ${name}\``
    }
  }
  return null
}

// mkdir: folders under the project's `.scratch/`, to put output in.
const mkdirRefusal: Check = (_item, rest, cwd, project) => {
  // `new/../.scratch/x` makes `new` on its way.
  if (rest.some((word) => word.split("/").includes(".."))) {
    return "`mkdir -p` makes every folder on its way, so a path with a `..` is never run: write `mkdir -p .scratch/<name>`"
  }
  const [flag, ...folders] = rest
  if (flag === "-p" && folders.length && folders.every((word) => !word.startsWith("-") && inScratch(word, cwd, project, true))) return null
  return "`mkdir` runs only as `mkdir -p .scratch/<name>`, under the project's `.scratch/`"
}

// Whether `path`, written to from `cwd`, is a file in a folder of the
// project's `.scratch/` (or, with `folder`, such a folder), links resolved.
function inScratch(path: string, cwd: string, project: string, folder = false): boolean {
  if (path.startsWith("~") || GLOB.test(path)) return false
  const scratch = join(realpath(project), ".scratch") + sep
  const target = realpath(from(cwd, path))
  return target.startsWith(scratch) && (folder || target.slice(scratch.length).includes(sep))
}

// grep: no option that follows a link out of the project, and every word
// that reads as a path inside it.
const grepRefusal: Check = (_item, rest, cwd, project) => {
  for (const word of rest) {
    const name = word.startsWith("--") ? word.slice(2).split("=")[0] : ""
    // grep takes any unambiguous start of a long option (`--deref`).
    if (name && "dereference-recursive".startsWith(name)) {
      return `\`${word}\` follows links out of the project: search with \`-r\`, which does not`
    }
    if (shortLetters(word, GREP_SHORT_TAKES_VALUE).includes("R")) {
      return `\`${word}\` holds \`-R\`, which follows links out of the project: search with \`-r\`, which does not`
    }
  }
  return pathsRefusal(rest, cwd, project)
}

// rg: no option that runs another program or follows a link out of the
// project, and every path inside it.
const rgRefusal: Check = (_item, rest, cwd, project) => {
  for (const word of rest) {
    if (RG_RUNS.some((flag) => word === flag || word.startsWith(flag + "="))) {
      return `\`${word}\` runs another program: \`rg\` never does here`
    }
    if (word === "--follow") return "`--follow` follows links out of the project: `rg` never does here"
    const letters = shortLetters(word, RG_SHORT_TAKES_VALUE)
    if (letters.includes("z")) return `\`${word}\` holds \`-z\`, which runs a decompressor: \`rg\` never runs another program here`
    if (letters.includes("L")) return `\`${word}\` holds \`-L\`, which follows links out of the project: \`rg\` never does here`
  }
  return pathsRefusal(rest, cwd, project)
}

// Why a search's words reach outside the project, or null.
function pathsRefusal(rest: string[], cwd: string, project: string): string | null {
  for (const word of rest) {
    const reason = readsOutside(word, cwd, project)
    if (reason !== null) return `\`${word}\` ${reason}`
  }
  return null
}

// The option letters of a cluster like `-rnL`, up to the first one that
// takes a value (whatever follows it is that value). Empty for any other word.
function shortLetters(word: string, takesValue: string): string {
  if (!word.startsWith("-") || word.startsWith("--")) return ""
  let letters = ""
  for (const letter of word.slice(1)) {
    letters += letter
    if (takesValue.includes(letter)) break
  }
  return letters
}

// ffprobe: known options only, and one input inside the project.
const ffprobeRefusal: Check = (_item, rest, cwd, project) => {
  let inputs = 0
  for (let i = 0; i < rest.length; i++) {
    let word = rest[i]
    const name = word.startsWith("-") && word.length > 1 ? word.slice(1) : null
    if (name !== null && FFPROBE_FLAGS.has(name)) continue
    if (name !== null && FFPROBE_VALUES.has(name) && i + 1 < rest.length) {
      i++
      continue
    }
    if (name === "f" && i + 1 < rest.length) {
      if (!FFMPEG_FORMATS.has(rest[i + 1])) return formatRefusal(rest[i + 1])
      i++
      continue
    }
    if (name === "i" && i + 1 < rest.length) {
      if (!formatNamed(rest, i)) return `\`ffprobe\` ${MEDIA_INPUT_USAGE}`
      i++
      word = rest[i]
    } else if (name !== null) {
      return `\`ffprobe ${word}\` is not an option you may use here`
    } else {
      return `\`ffprobe\` ${MEDIA_INPUT_USAGE}`
    }
    const reason = mediaInputRefusal(word, cwd, project)
    if (reason !== null) return reason
    inputs++
  }
  return inputs === 1 ? null : "`ffprobe` reads exactly one file"
}

// ffmpeg: known options only, inputs inside the project, every output under
// the entry's `writes_under`.
const ffmpegRefusal: Check = (item, rest, cwd, project) => {
  const folder = item.writes_under
  if (typeof folder !== "string" || !folder) return "the list gives `ffmpeg` no `writes_under` folder"
  const under = realpath(join(project, folder))
  let inputs = 0
  let outputs = 0
  let pendingFormat: string | null = null
  for (let i = 0; i < rest.length; i++) {
    const word = rest[i]
    if (word.startsWith("-") && word.length > 1) {
      const name = word.slice(1).split(":")[0]
      if (FFMPEG_FLAGS.has(name)) continue
      if (i + 1 >= rest.length) return `\`ffmpeg ${word}\` needs a value`
      const value = rest[i + 1]
      if (name === "i") {
        if (!formatNamed(rest, i)) return `\`ffmpeg\` ${MEDIA_INPUT_USAGE}`
        const reason = mediaInputRefusal(value, cwd, project)
        if (reason !== null) return reason
        inputs++
        pendingFormat = null
      } else if (name === "f") {
        if (!FFMPEG_FORMATS.has(value)) return formatRefusal(value)
        pendingFormat = value
      } else if (FFMPEG_FILTER_OPTIONS.has(name)) {
        const reason = filtergraphRefusal(value)
        if (reason !== null) return reason
      } else if (!FFMPEG_VALUES.has(name)) {
        return `\`ffmpeg ${word}\` is not an option you may use here`
      }
      i++
      continue
    }
    if (!(word === "-" && pendingFormat === "null")) {
      const target = realpath(from(cwd, word))
      if (/[:|]/.test(word) || GLOB.test(word) || !target.startsWith(under + sep)) {
        return `\`ffmpeg\` writes only under \`${folder}/\` in the project, and \`${word}\` is not there`
      }
    }
    outputs++
    pendingFormat = null
  }
  if (!inputs || !outputs) return "`ffmpeg` here takes at least one `-i <input>` and one output file"
  return null
}

// psql: connection options and exactly one read-only `-c` statement.
const psqlRefusal: Check = (_item, rest) => {
  const commands: string[] = []
  let positional = 0
  for (let i = 0; i < rest.length; i++) {
    const word = rest[i]
    if (word.startsWith("--")) {
      const eq = word.indexOf("=")
      const name = eq < 0 ? word.slice(2) : word.slice(2, eq)
      if (eq < 0 && PSQL_LONG_FLAGS.has(name)) continue
      if (!(name in PSQL_LONG_VALUES)) return `\`psql ${word}\` is not an option you may use here. ${PSQL_USAGE}`
      let value = word.slice(eq + 1)
      if (eq < 0) {
        if (i + 1 >= rest.length) return `\`psql ${word}\` needs a value`
        value = rest[++i]
      }
      if (PSQL_LONG_VALUES[name] === "c") commands.push(value)
      else {
        const reason = connectionRefusal(value)
        if (reason !== null) return reason
      }
      continue
    }
    if (word.startsWith("-") && word.length > 1) {
      for (let j = 1; j < word.length; j++) {
        const letter = word[j]
        if (PSQL_FLAGS.includes(letter)) continue
        if (!(letter in PSQL_VALUES)) return `\`psql -${letter}\` is not an option you may use here. ${PSQL_USAGE}`
        let value = word.slice(j + 1)
        if (!value) {
          if (i + 1 >= rest.length) return `\`psql -${letter}\` needs a value`
          value = rest[++i]
        }
        if (letter === "c") commands.push(value)
        else {
          const reason = connectionRefusal(value)
          if (reason !== null) return reason
        }
        break
      }
      continue
    }
    positional++
    if (positional > 2) return `\`${word}\` is one word too many. ${PSQL_USAGE}`
    const reason = connectionRefusal(word)
    if (reason !== null) return reason
  }
  if (commands.length !== 2 || !readOnlyBegin(commands[0])) return PSQL_USAGE
  return sqlRefusal(commands[1])
}

// Why a connection value (a host, a user, a database name or a whole
// connection string) is refused, or null. libpq decodes `%xx` in a URI's
// parameter names as well as its values, so the value is read decoded.
function connectionRefusal(value: string): string | null {
  let decoded = value
  if (value.includes("%")) {
    if (/%(?![0-9A-Fa-f]{2})/.test(value)) {
      return `\`${value}\` holds a \`%\` that is not followed by two hex digits: write the connection out plainly`
    }
    decoded = value.replace(/%([0-9A-Fa-f]{2})/g, (_, hex: string) => String.fromCharCode(parseInt(hex, 16)))
  }
  const lowered = decoded.toLowerCase()
  if (lowered.includes("keylog")) return "a connection that writes a key log is never opened here"
  const hidden = PSQL_HIDDEN_PARAMETERS.exec(lowered)
  if (hidden !== null) {
    return `a connection with \`${hidden[1]}=\` takes settings from somewhere this check cannot read: name the host, port, user and database yourself`
  }
  return null
}

// Whether `sql` opens a read-only transaction, in which Postgres refuses
// every write, and the switch back to read-write once a query has run.
function readOnlyBegin(sql: string): boolean {
  return sql.trim().replace(/;$/, "").trim().split(/\s+/).join(" ").toLowerCase() === "begin transaction read only"
}

// Why one `-c` statement is not a plain read, or null.
function sqlRefusal(sql: string): string | null {
  if (sql.includes("\\")) return `a backslash is never in the statement. ${PSQL_USAGE}`
  let statement = sql.trim()
  if (statement.endsWith(";")) statement = statement.slice(0, -1)
  if (statement.includes(";")) return `the statement is one statement, with no \`;\` inside it. ${PSQL_USAGE}`
  if (/u&['"]|\buescape\b/i.test(statement)) {
    return 'a Unicode-escaped name or string (`U&"..."`, `UESCAPE`) is never in the statement: write names plainly'
  }
  const head = PSQL_READ.exec(statement)
  if (!head) return PSQL_USAGE
  if (/\binto\b/i.test(statement)) return "a `SELECT ... INTO` makes a table, which a read never does"
  if (head[1].toLowerCase() === "explain" && /\banaly[sz]e\b/i.test(statement)) {
    return "`EXPLAIN ANALYZE` runs the statement it explains, which a read never does"
  }
  const outside = PSQL_OUTSIDE_EFFECT.exec(statement)
  if (outside !== null) return `\`${outside[1]}\` acts outside the read-only transaction, so it is never called here`
  return null
}

// Whether the `-i` at `rest[i]` comes right after `-f <an allowed format>`.
function formatNamed(rest: string[], i: number): boolean {
  return i >= 2 && rest[i - 2] === "-f" && FFMPEG_FORMATS.has(rest[i - 1])
}

function formatRefusal(value: string): string {
  return `\`-f ${value}\` is not a format you may use here (these are: ${[...FFMPEG_FORMATS].sort().join(", ")})`
}

// Why `word`, as an ffmpeg or ffprobe input, is refused: it must be a plain
// file inside the project.
function mediaInputRefusal(word: string, cwd: string, project: string): string | null {
  if (/[:|]/.test(word) || !inside(word, cwd, project)) {
    return `\`${word}\` is not a plain file inside the project, the only input read here`
  }
  return null
}

// Why a `-vf` / `-af` filtergraph is refused: every filter in it must be one
// that reads and writes no file. ffmpeg reads a backslash differently inside
// quotes and out, and at each of its two levels of escaping, so a filtergraph
// holding one is refused rather than read: quote a value with `'...'` instead.
function filtergraphRefusal(graph: string): string | null {
  if (graph.includes("\\")) return "a backslash is never in a filter here: put a value holding `,` or `;` in '...' instead"
  for (const piece of splitFiltergraph(graph)) {
    const name = /^(?:\[[^\]]*\]\s*)*([A-Za-z0-9_]*)/.exec(piece.trim())![1]
    if (!FFMPEG_FILTERS.has(name)) {
      return `the filter \`${name || piece}\` is not one you may use here (these are: ${[...FFMPEG_FILTERS].sort().join(", ")})`
    }
  }
  return null
}

// The filters of a filtergraph (one with no backslash), split on the `,` and
// `;` that are not quoted.
function splitFiltergraph(graph: string): string[] {
  const pieces: string[] = []
  let current = ""
  let quoted = false
  for (const c of graph) {
    if (c === "'") quoted = !quoted
    if ((c === "," || c === ";") && !quoted) {
      pieces.push(current)
      current = ""
    } else {
      current += c
    }
  }
  pieces.push(current)
  return pieces
}

// Why `word`, read as a path by the tool or the shell, could name something
// outside the project, or null. A search pattern is a word like any other,
// so only a word that looks like a path is held to the project: one starting
// with `~`; an absolute one or one with a `..` step that the shell would
// expand (`/etc/*`); or one that names something on disk outside the project
// (`/etc/passwd`, `../other`, a link out). A pattern such as `/api/v1` names
// nothing and passes. The value of a `--flag=<value>` is read the same way,
// and so is every possible value glued to a cluster of short options:
// `-rf/etc/x` reads as `f/etc/x` and as `/etc/x`, since any letter but the
// first may be the one that takes it.
function readsOutside(word: string, cwd: string, project: string): string | null {
  let candidates: string[]
  if (word.startsWith("--")) {
    const eq = word.indexOf("=")
    candidates = eq < 0 ? [] : [word.slice(eq + 1)]
  } else if (word.startsWith("-")) {
    candidates = []
    for (let k = 2; k < word.length; k++) candidates.push(word.slice(k))
  } else {
    candidates = [word]
  }
  for (const candidate of candidates) {
    checkTime()
    if (!candidate) continue
    if (candidate.startsWith("~") || GLOB.test(candidate) || lexists(from(cwd, candidate))) {
      const reason = outside(candidate, cwd, project)
      if (reason !== null) return reason
    }
  }
  return null
}

// Whether any piece of `folder`, walked from `cwd` (or from `/`), is a link.
// The shell keeps the folder a `cd` goes to as typed and this check keeps it
// with its links resolved; with no link and no `..` in the way, the two are
// the same folder.
function throughLink(folder: string, cwd: string): boolean {
  let path = folder.startsWith("/") ? "/" : cwd
  for (const piece of folder.split("/")) {
    if (!piece || piece === ".") continue
    path = join(path, piece)
    try {
      if (lstatSync(path).isSymbolicLink()) return true
    } catch {
      return false
    }
  }
  return false
}

// Whether `path` is a folder, through links.
function isFolder(path: string): boolean {
  try {
    return statSync(path).isDirectory()
  } catch {
    return false
  }
}

// Whether something is at `path`, a dangling link included.
function lexists(path: string): boolean {
  try {
    lstatSync(path)
    return true
  } catch {
    return false
  }
}

const CHECKS: Record<string, Check> = {
  grep: grepRefusal,
  rg: rgRefusal,
  ffprobe: ffprobeRefusal,
  ffmpeg: ffmpegRefusal,
  mkdir: mkdirRefusal,
  psql: psqlRefusal,
  "opencode-trial": (_item, rest) => trialRefusal(rest),
}

// The prompt-engineer's trial runs a second OpenCode in a folder outside the
// project, on an agent the prompt-engineer itself wrote into that folder's
// `opencode.json`. An agent written there with tools would run them there,
// past this plugin and past every rule of this project, so the trial runs
// only when that agent can do nothing: the command carries `--dir` (a
// `/tmp/weft-trial-` folder) and `--model`, nothing else, and the folder's
// `opencode.json` holds one agent, `trial`, whose prompt is a `{file:...}`
// and whose permission is `{"*": "deny"}`.
function trialRefusal(rest: string[]): string | null {
  const usage = "the trial is `... --agent trial --title trial --dir /tmp/weft-trial-<name> --model <provider/model>` and nothing more"
  const flags = new Map<string, string>()
  for (let i = 0; i < rest.length; i += 2) {
    const flag = rest[i]
    if ((flag !== "--dir" && flag !== "--model") || flags.has(flag) || i + 1 >= rest.length) return usage
    flags.set(flag, rest[i + 1])
  }
  const dir = flags.get("--dir")
  if (!dir || !flags.has("--model")) return usage
  if (!dir.startsWith("/tmp/weft-trial-") || dir.split("/").includes("..")) {
    return "the trial folder is a `/tmp/weft-trial-<name>` folder"
  }
  for (const other of [".opencode", "AGENTS.md", "CLAUDE.md", "opencode.jsonc", "config.json"]) {
    if (existsSync(join(dir, other))) return `the trial folder holds \`${other}\`; it holds only \`opencode.json\``
  }
  let config: any
  try {
    config = JSON.parse(readFileSync(join(dir, "opencode.json"), "utf-8"))
  } catch (error) {
    return `the trial folder's opencode.json could not be read (${(error as Error).message})`
  }
  const keys = Object.keys(config ?? {}).filter((key) => key !== "$schema")
  const agents = config?.agent
  const trial = agents?.trial
  const ok =
    keys.length === 1 &&
    keys[0] === "agent" &&
    agents &&
    Object.keys(agents).length === 1 &&
    trial &&
    Object.keys(trial).every((key) => ["mode", "prompt", "permission"].includes(key)) &&
    trial.mode === "primary" &&
    typeof trial.prompt === "string" &&
    /^\{file:[^}]+\}$/.test(trial.prompt) &&
    JSON.stringify(trial.permission) === JSON.stringify({ "*": "deny" })
  if (!ok) {
    return 'the trial folder\'s opencode.json holds one agent, `trial`, with only `mode: "primary"`, a `{file:...}` prompt and `permission: {"*": "deny"}`'
  }
  return null
}

function startsWith(words: string[], prefix: string[]): boolean {
  if (words.length < prefix.length) return false
  return prefix.every((want, i) => {
    const last = i === prefix.length - 1
    if (last && want.endsWith("@")) return words[i].startsWith(want)
    return words[i] === want
  })
}

function contains(words: string[], sequence: string[]): boolean {
  const n = sequence.length
  for (let i = 0; i + n <= words.length; i++) {
    if (sequence.every((word, j) => words[i + j] === word)) return true
  }
  return false
}

// `path` as the shell reads it from `cwd`, its `..` kept: `link/..` is the
// folder above what the link leads to, so a `..` is never taken off as text.
const from = (cwd: string, path: string): string => (path.startsWith("/") ? path : `${cwd}/${path}`)

// A full path with every link resolved, piece by piece as the system walks it
// (Python's os.path.realpath): a part that does not exist is kept as written.
// Links that go round in a circle lead to `/`, which is inside no project.
function realpath(path: string): string {
  let left = path.split("/")
  let real = ""
  let links = 0
  while (left.length) {
    checkTime()
    const piece = left.shift()
    if (!piece || piece === ".") continue
    if (piece === "..") {
      real = real.slice(0, Math.max(0, real.lastIndexOf("/")))
      continue
    }
    let target: string
    try {
      target = readlinkSync(`${real}/${piece}`)
    } catch {
      real += `/${piece}`
      continue
    }
    if (++links > 40) return "/"
    if (target.startsWith("/")) real = ""
    left = [...target.split("/"), ...left]
  }
  return real || "/"
}

// Whether a piece of `path` starts with `.` and holds a glob character: bash
// 3.2 to 5.1 match `..` with `.?` or `.*`, so such a piece may step out.
function dotGlob(path: string): boolean {
  return path.split("/").some((piece) => piece.startsWith(".") && GLOB.test(piece))
}

// The paths a glob names on disk, the way the shell expands it: each piece
// holding `*`, `?` or `[` is matched against the entries of the folders found
// so far, following links as the shell does (Node's own `globSync` does not
// walk into a linked folder), and a hidden entry is matched only by a piece
// starting with `.`.
function expandGlob(pattern: string, cwd: string): string[] {
  let found = [pattern.startsWith("/") ? "" : cwd]
  for (const piece of pattern.split("/")) {
    if (!piece) continue
    if (!GLOB.test(piece)) {
      found = found.map((folder) => `${folder}/${piece}`)
      continue
    }
    const matches = wildcard(piece)
    found = found.flatMap((folder) => {
      checkTime()
      let names: string[]
      try {
        names = readdirSync(folder || "/")
      } catch {
        return []
      }
      return names.filter((name) => (piece.startsWith(".") || !name.startsWith(".")) && matches(name)).map((name) => `${folder}/${name}`)
    })
  }
  return found.filter((path) => {
    checkTime()
    return lexists(path)
  })
}

// Whether a name matches a piece holding `*` and `?`, the only wildcards that
// reach here. It goes back to the last `*` alone, so a piece with many never
// takes long, as the regular expression of `matchesGlob` can.
function wildcard(piece: string): (name: string) => boolean {
  const want = [...piece]
  return (name) => {
    checkTime()
    const has = [...name]
    let i = 0
    let star = -1
    let after = 0
    for (let k = 0; k < has.length; ) {
      if (want[i] === "*") {
        star = i++
        after = k
      } else if (i < want.length && (want[i] === "?" || want[i] === has[k])) {
        i++
        k++
      } else if (star >= 0) {
        i = star + 1
        k = ++after
      } else {
        return false
      }
    }
    while (want[i] === "*") i++
    return i === want.length
  }
}

// What the shell passes on for `path`, as full paths: the files a glob
// matches, or the text as it is when there are none.
function shellPaths(path: string, cwd: string): string[] {
  const matches = GLOB.test(path) ? expandGlob(path, cwd) : []
  return matches.length ? matches : [from(cwd, path)]
}

// Whether `path`, read from `cwd`, lands inside the project folder.
export const inside = (path: string, cwd: string, project: string): boolean => outside(path, cwd, project) === null

// Why `path`, read from `cwd`, is not surely inside the project folder, or
// null. A path holding `*`, `?` or `[` is read the way the shell expands it:
// every file it matches, each with its links resolved, must be inside (so
// `lin*/passwd` through a link to /etc is not), and one that matches nothing
// is the text the shell passes on as it is. `**` is never inside: zsh follows
// links through it in a way this check does not mirror.
function outside(path: string, cwd: string, project: string): string | null {
  if (path.startsWith("~")) return "is in a home folder, outside the project"
  if (path.includes("**")) return `holds \`**\`, which each shell reads its own way: ${LISTING_USAGE}`
  if (dotGlob(path)) {
    return `puts a wildcard in a name that starts with \`.\`, which some shells match to the folder above: ${LISTING_USAGE} (in a search pattern, drop the leading \`.*\`)`
  }
  if (path.split("/").filter((piece) => GLOB.test(piece)).length > 3) return `looks through too many folders: ${LISTING_USAGE}`
  const root = realpath(project)
  for (const match of shellPaths(path, cwd)) {
    const target = realpath(match)
    if (target === root || target.startsWith(root + sep)) continue
    const name = path.startsWith("/") ? match : match.slice(cwd.length + 1)
    return name === path ? "is outside the project" : `matches \`${name}\`, which leads outside the project`
  }
  return null
}

const WHITESPACE = " \t\r\n"
const PUNCTUATION = "();<>|&"
const QUOTES = "'\""
const ESCAPE = "\\"
const ESCAPED_QUOTES = '"'
const COMMENTERS = "#"

// shlex.shlex(command, posix=True, punctuation_chars=True) with
// whitespace_split = True, read token by token as `list(lexer)` does.
export function tokenize(text: string): string[] {
  let pos = 0
  const pushback: string[] = []
  let state: string | null = " "
  const next = (): string => {
    if (pushback.length) return pushback.pop() as string
    return pos < text.length ? text[pos++] : ""
  }
  const skipLine = () => {
    while (pos < text.length && text[pos] !== "\n") pos++
    if (pos < text.length) pos++
  }
  const readToken = (): string | null => {
    let quoted = false
    let escapedState = " "
    let token = ""
    while (true) {
      const ch = next()
      if (state === null) {
        token = ""
        break
      } else if (state === " ") {
        if (!ch) {
          state = null
          break
        } else if (WHITESPACE.includes(ch)) {
          if (token || quoted) break
          continue
        } else if (COMMENTERS.includes(ch)) {
          skipLine()
        } else if (ESCAPE.includes(ch)) {
          escapedState = "a"
          state = ch
        } else if (PUNCTUATION.includes(ch)) {
          token = ch
          state = "c"
        } else if (QUOTES.includes(ch)) {
          state = ch
        } else {
          token = ch
          state = "a"
        }
      } else if (QUOTES.includes(state)) {
        quoted = true
        if (!ch) throw new Error("No closing quotation")
        if (ch === state) {
          state = "a"
        } else if (ESCAPE.includes(ch) && ESCAPED_QUOTES.includes(state)) {
          escapedState = state
          state = ch
        } else {
          token += ch
        }
      } else if (ESCAPE.includes(state)) {
        if (!ch) throw new Error("No escaped character")
        if (QUOTES.includes(escapedState) && ch !== state && ch !== escapedState) token += state
        token += ch
        state = escapedState
      } else if (state === "a" || state === "c") {
        if (!ch) {
          state = null
          break
        } else if (WHITESPACE.includes(ch)) {
          state = " "
          if (token || quoted) break
          continue
        } else if (COMMENTERS.includes(ch)) {
          skipLine()
          state = " "
          if (token || quoted) break
          continue
        } else if (state === "c") {
          if (PUNCTUATION.includes(ch)) {
            token += ch
          } else {
            if (!WHITESPACE.includes(ch)) pushback.push(ch)
            state = " "
            break
          }
        } else if (QUOTES.includes(ch)) {
          state = ch
        } else if (ESCAPE.includes(ch)) {
          escapedState = "a"
          state = ch
        } else if (!PUNCTUATION.includes(ch)) {
          token += ch
        } else {
          pushback.push(ch)
          state = " "
          if (token || quoted) break
          continue
        }
      }
    }
    if (!quoted && token === "") return null
    return token
  }
  const tokens: string[] = []
  while (true) {
    const token = readToken()
    if (token === null) break
    tokens.push(token)
  }
  return tokens
}
