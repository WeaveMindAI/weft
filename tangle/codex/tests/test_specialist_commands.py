"""The cases of .codex/hooks/specialist_commands.py, against the real lists.

Run with `python3 tangle/codex/tests/test_specialist_commands.py`
(standard library only). Each case is an agent from the lists, a command,
and whether the hook allows it.
"""

import contextlib
import importlib.util
import io
import json
import os
import re
import sys
import tempfile
import time
import unittest

HOOKS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".codex", "hooks")
spec = importlib.util.spec_from_file_location("specialist_commands", os.path.join(HOOKS, "specialist_commands.py"))
hook = importlib.util.module_from_spec(spec)
spec.loader.exec_module(hook)
with open(os.path.join(HOOKS, "specialist_commands.json"), encoding="utf-8") as handle:
    LISTS = json.load(handle)

CASES = [
    ("run-digger", "weft events abc --node x --full", True),
    ("run-digger", "weft rm --yes", False),
    ("run-digger", "weft events abc --on prod", False),
    ("run-digger", "weft events abc --json > out.json", False),
    ("run-digger", "weft events abc | jq .", False),
    ("run-digger", "weft events $(cat x)", False),
    ("run-digger", "timeout 15 weft status --json", False),
    ("group-builder", "weft validate --file src/main.weft < src/main.weft", True),
    ("group-builder", "weft validate --file src/main.weft < /etc/passwd", False),
    ("group-builder", "weft validate --file src/main.weft < $HOME/.ssh/id_rsa", False),
    ("group-builder", "weft run --group 'triage={\"text\":\"a && b; c\"}'", True),
    ("node-smith", "weft test-node Gmail --tier live", False),
    ("node-smith", "cd ./.scratch/node-smith && weft infra start", False),
    ("node-smith", "cd /tmp && weft infra start", False),
    ("frontend-builder", "python3 .codex/scripts/stop_server.py --port 5174", True),
    ("frontend-builder", "kill -9 -1", False),
    ("deployer", "weft activate --on prod", True),
    ("deployer", "weft daemon logs --tail 50", True),
    # Stopping a run: whoever starts runs.
    ("group-builder", "weft stop abc", True),
    ("prompt-engineer", "weft stop abc", True),
    ("frontend-builder", "weft stop abc", True),
    ("node-smith", "weft stop abc --on prod", False),
    ("red-teamer", "weft stop abc", False),
    # grep and rg, inside the project only.
    ("red-teamer", "grep -rn 'fn main' src", True),
    ("red-teamer", "grep -rn \"route$\" src", True),
    ("red-teamer", "grep -rn /api/v1 src", True),
    ("red-teamer", "grep -c x src/main.weft && rg -n x src", True),
    ("red-teamer", "grep root /etc/passwd", False),
    ("red-teamer", "grep -r key ..", False),
    ("red-teamer", "grep -r key ~/.ssh", False),
    ("red-teamer", "grep -r key /etc/*", False),
    ("red-teamer", "grep -f /etc/passwd src", False),
    ("red-teamer", "grep --file=/etc/passwd src", False),
    ("red-teamer", "grep -r key {/etc,src}", False),
    ("red-teamer", "grep -r key out", False),
    ("red-teamer", "grep -r key $HOME", False),
    ("run-digger", "rg -n 'TODO' src -g '*.weft'", True),
    ("run-digger", "rg --pre cat x src", False),
    ("run-digger", "rg --pre=cat x src", False),
    ("run-digger", "rg -z x src", False),
    ("run-digger", "rg -iz x src", False),
    ("run-digger", "rg -ez src", True),
    ("run-digger", "rg --search-zip x src", False),
    ("run-digger", "rg --hostname-bin=/bin/sh x src", False),
    ("deployer", "rg -n target weft.toml", True),
    # ffprobe: one file inside the project.
    ("run-digger", "ffprobe -v error -show_format -show_streams -of json -f mp4 -i clip.mp4", True),
    ("run-digger", "ffprobe -hide_banner -f mp4 -i clip.mp4", True),
    ("run-digger", "ffprobe -f mp4 -i /etc/passwd", False),
    ("run-digger", "ffprobe -f lavfi -i 'movie=/etc/passwd'", False),
    ("run-digger", "ffprobe -o .scratch/x.json -f mp4 -i clip.mp4", False),
    ("run-digger", "ffprobe -f mp4 -i file:clip.mp4", False),
    ("run-digger", "ffprobe -report -f mp4 -i clip.mp4", False),
    ("red-teamer", "ffprobe clip.mp4", False),
    # ffmpeg: reads inside the project, writes under .scratch/<agent>/.
    ("designer", "ffmpeg -y -f mp4 -i clip.mp4 -vf 'fps=10,scale=640:-1' .scratch/designer/frames-%03d.png", True),
    ("designer", "ffmpeg -ss 2 -f mp4 -i clip.mp4 -frames:v 1 .scratch/designer/frame.png", True),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -vf \"split[a][b];[a]palettegen[p];[b][p]paletteuse\" .scratch/designer/x.gif", True),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -vf \"select='eq(n,0)'\" .scratch/designer/x.png", True),
    # a backslash in a filter, which ffmpeg and this check would split differently
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -vf 'select=eq(n\\,0)' .scratch/designer/x.png", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -vf \"scale='1\\',movie=/etc/passwd'\" .scratch/designer/x.png", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -af 'volume=1\\,amovie=/etc/passwd' .scratch/designer/x.wav", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -af loudnorm=print_format=json -f null -", True),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 out.png", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 src/main.weft", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 /tmp/x.png", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 .scratch/designer/../../src/main.weft", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 .scratch/frontend-builder/x.png", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -an src/x.wav .scratch/designer/ok.mp4", False),
    ("designer", "ffmpeg -f mp4 -i /etc/passwd .scratch/designer/x.mp4", False),
    ("designer", "ffmpeg -f lavfi -i testsrc .scratch/designer/x.mp4", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -f tee '.scratch/designer/a.mp4|/tmp/b.mp4'", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -vf movie=/etc/passwd .scratch/designer/x.mp4", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -vf 'scale=1:1,metadata=print:file=/tmp/x' .scratch/designer/x.mp4", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 -filter_complex null .scratch/designer/x.mp4", False),
    ("designer", "ffmpeg -report -f mp4 -i clip.mp4 .scratch/designer/x.mp4", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 tcp://example.com:1", False),
    ("run-digger", "ffmpeg -f mp4 -i clip.mp4 .scratch/run-digger/x.png", False),
    # psql: on no list here, since the sandbox a specialist's command runs
    # in has no network, not even to 127.0.0.1.
    ("run-digger", "psql postgresql://app@127.0.0.1:5432/app -c 'SELECT id, status FROM orders LIMIT 5'", False),
    ("run-digger", "psql -h 127.0.0.1 -p 5432 -U app -d app -Atc 'select count(*) from orders;'", False),
    ("run-digger", "psql --host=127.0.0.1 --dbname=app --csv --command='SHOW server_version'", False),
    ("run-digger", "psql -X app -c 'EXPLAIN SELECT * FROM orders'", False),
    ("run-digger", "psql app -c 'SELECT 1; DROP TABLE orders'", False),
    ("run-digger", "psql app -c 'SELECT 1'; psql app -c 'DROP TABLE orders'", False),
    ("run-digger", "psql app -c 'DELETE FROM orders'", False),
    ("run-digger", "psql app -c '\\! rm -rf /'", False),
    ("run-digger", "psql app -c 'SELECT 1 \\g /tmp/x'", False),
    ("run-digger", "psql app -f drop.sql", False),
    ("run-digger", "psql app -o /tmp/out -c 'SELECT 1'", False),
    ("run-digger", "psql app -L /tmp/log -c 'SELECT 1'", False),
    ("run-digger", "psql app -c 'SELECT * INTO copy FROM orders'", False),
    ("run-digger", "psql app -c 'EXPLAIN ANALYZE DELETE FROM orders'", False),
    ("run-digger", "psql app -c 'EXPLAIN (ANALYZE) DELETE FROM orders'", False),
    ("run-digger", "psql app -c 'WITH d AS (DELETE FROM orders RETURNING *) SELECT 1'", False),
    ("run-digger", "psql app -c 'SELECT 1' -c 'SELECT 2'", False),
    ("run-digger", "psql app", False),
    ("red-teamer", "psql app -c 'SELECT 1'", False),
] + [
    # shell syntax the matcher does not read: process substitution and `<>`
    ("run-digger", "weft status <(touch /tmp/pwn)", False),
    ("run-digger", "weft status >(touch /tmp/pwn)", False),
    ("run-digger", "weft status <> /tmp/newfile", False),
    ("run-digger", "weft status <<< x", False),
    # brace expansion
    ("run-digger", "rg x {--pre=sh,} a.sh", False),
    ("node-smith", "weft test-node {--yes,}", False),
    ("red-teamer", "grep -r x .{.,x}", False),
    # ANSI-C and locale quoting, and special parameters
    ("red-teamer", "grep root $'/etc/passwd'", False),
    ("node-smith", "ffmpeg -i README.md -y .scratch/node-smith/$'..'/$'..'/x.mp4", False),
    ("node-smith", "cd $'/tmp'", False),
    ("node-smith", "ffmpeg -i $'file\\x3a/etc/passwd' .scratch/node-smith/x.mp4", False),
    ("red-teamer", "grep root $\"/etc/passwd\"", False),
    ("red-teamer", "grep x \"$HOME\"", False),
    ("red-teamer", "grep x \"\\$HOME\"", False),
] + [("red-teamer", f"grep x src ${p}", False) for p in ("1", "$", "0", "@", "?", "*", "#", "!", "-", "_")] + [
    ("red-teamer", "grep -rn 'route$' src", True),
    ("red-teamer", "grep -rn x$ src", True),
    ("red-teamer", "grep -rn \\$HOME src", True),
    # `#` inside a word: shlex reads a comment where bash reads a word
    ("run-digger", "weft status x#; rm -rf y", False),
    ("run-digger", "weft status # x", False),
    ("red-teamer", "grep -rn '#x' src", True),
    ("red-teamer", "grep -rn \"a#b {c}\" src", True),
    # a file glued to a cluster of short options
    ("red-teamer", "grep -rf/etc/passwd x .", False),
    ("red-teamer", "grep -of/etc/passwd src/main.weft", False),
    ("red-teamer", "rg -uf/etc/passwd x src", False),
    ("red-teamer", "grep -rn pattern src", True),
    ("red-teamer", "rg -uu pattern", True),
    # following links out of the project
    ("red-teamer", "grep -R key src", False),
    ("red-teamer", "grep -nR key src", False),
    ("red-teamer", "grep --dereference-recursive key src", False),
    ("red-teamer", "grep --deref key src", False),
    ("red-teamer", "grep -eR src", True),
    ("red-teamer", "rg -L key src", False),
    ("red-teamer", "rg -uL key src", False),
    ("red-teamer", "rg --follow key src", False),
    # what zsh acts on: glob qualifiers, =(...), =cmd; and a dot glob reaching ..
    ("red-teamer", "grep -r x *(e:'touch P3':)", False),
    ("run-digger", "weft status *(e:'touch P1':)", False),
    ("run-digger", "weft status =(touch P2)", False),
    ("red-teamer", "grep x =ls", False),
    ("red-teamer", "grep x src =ls", False),
    ("red-teamer", "grep -r x .*", False),
    ("red-teamer", "grep -r x src/.*", False),
    ("red-teamer", "grep -r x '(a)' --include=a=b src", True),
    # a glob reaching out through a link inside the project, and zsh's `**`
    ("red-teamer", "grep -r root lin*/passwd", False),
    ("red-teamer", "grep root < linkou*/passwd", False),
    ("red-teamer", "grep -r root linkou*", False),
    ("red-teamer", "rg root linko?t/passwd", False),
    ("run-digger", "ffprobe -f mp4 -i linkou*/passwd", False),
    ("red-teamer", "grep -r x **/passwd", False),
    ("red-teamer", "grep -r x src/*.txt", True),
    ("red-teamer", "grep -r x src/*.none", True),
    # what the shell reads differently from this check: an unquoted `[`, a `cd` earlier in the line, a `.` glob that bash matches to `..`
    ("red-teamer", "grep x [[:alpha:]]tc/hostname", False),
    ("red-teamer", "grep x [^x]tc/hostname", False),
    ("node-smith", "cd ./sub && grep x es?/hostname", False),
    ("node-smith", "cd ./sub && grep x esc/hostname", False),
    ("node-smith", "cd ./src; grep x main.weft", False),
    ("node-smith", "cd ./sub & grep x esc/hostname", False),
    ("node-smith", "cd ./sub || grep x esc/hostname", False),
    ("node-smith", "cd -", False),
    ("node-smith", "cd", False),
    ("node-smith", "pushd src", False),
    ("node-smith", "popd", False),
    ("node-smith", "cd ./sr*", False),
    ("node-smith", "cd ./src/main.weft", False),
    ("node-smith", "cd ./.?", False),
    ("run-digger", "ffprobe -f mp4 -i .?/file", False),
    ("red-teamer", "grep x < .?/x", False),
    ("red-teamer", "grep x src/.h*", False),
    ("red-teamer", "grep -rn '[a-z]+' src", True),
    # a `cd` written without `./` (which would follow CDPATH), and an input whose format is not named right before it
    ("node-smith", "cd src && grep x main.weft", False),
    ("node-smith", "cd ./src/../src && grep x main.weft", False),
    ("run-digger", "ffprobe clip.mp4", False),
    ("run-digger", "ffprobe -i clip.mp4", False),
    ("run-digger", "ffprobe -f hls -i clip.mp4", False),
    ("designer", "ffmpeg -i clip.mp4 .scratch/designer/x.png", False),
    ("designer", "ffmpeg -f mp4 -ss 2 -i clip.mp4 .scratch/designer/x.png", False),
    ("designer", "ffmpeg -f concat -i clip.mp4 .scratch/designer/x.png", False),
    ("run-digger", "ffprobe -v error -f mp4 -i clip.mp4", True),
    ("designer", "ffmpeg -ss 2 -f mp4 -i clip.mp4 .scratch/designer/x.png", True),
    # a `cd` whose folder holds a link or `..`, where the shell and this check would disagree on where it is; and an ffmpeg output read from the folder a `cd` went to
    ("node-smith", "cd ./link && cd ./.. && grep -r SECRET ../..", False),
    ("node-smith", "cd ./link/.. && grep -r SECRET ../..", False),
    ("node-smith", "cd ./link", False),
    ("node-smith", "cd ./a/b/../b", False),
    ("node-smith", "cd ./sub && cd ./.. && grep x src", False),
    ("node-smith", "cd ./src && ffmpeg -f mp4 -i ../clip.mp4 x.png", False),
] + [
    # `{P}` is the project folder, written in full.
    # `2>&1`, written just so; any other redirection only into a folder of `.scratch/`
    ("run-digger", "weft validate 2>&1", True),
    ("run-digger", "weft events abc --json 2>&1", False),
    ("frontend-builder", "pnpm --dir front run build 2>&1 | tail -20", True),
    ("run-digger", "2>&1 grep x src/a.txt", True),
    ("run-digger", "grep x src/a.txt 2>&1x", False),
    ("run-digger", "grep x src/a.txt 2>&12", False),
    ("run-digger", "grep x src/a.txt 2>& 1", False),
    ("run-digger", "grep x src/a.txt 2 >&1", False),
    ("run-digger", "grep x src/a.txt2>&1", False),
    ("run-digger", "grep x src/a.txt '2'>&1", False),
    ("run-digger", "grep x src/a.txt 2>&1>/tmp/x", False),
    ("run-digger", "grep x src/a.txt 2>&1 >/tmp/x", False),
    ("run-digger", "grep x src/a.txt >&2", False),
    ("run-digger", "grep x src/a.txt >& /tmp/x", False),
    ("run-digger", "grep x src/a.txt 2>&-", False),
    ("run-digger", "grep x src/a.txt 2>/dev/null", False),
    ("run-digger", "grep x src/a.txt 2> .scratch/designer/x", False),
    ("run-digger", "grep x src/a.txt > .scratch/designer/x.txt", True),
    ("run-digger", "grep x src/a.txt >> .scratch/designer/x.txt 2>&1", True),
    ("run-digger", "grep x src/a.txt >.scratch/designer/new/x.txt", True),
    ("run-digger", "grep x src/a.txt > {P}/.scratch/designer/x.txt", True),
    ("run-digger", "cd ./.scratch/designer && grep x y > z", True),
    ("node-smith", "cd {P}/.scratch/designer && cat x.txt > y.txt", True),
    ("run-digger", "grep x src/a.txt > .scratch/x.txt", False),
    ("run-digger", "grep x src/a.txt > .scratch", False),
    ("run-digger", "grep x src/a.txt > src/x.txt", False),
    ("run-digger", "grep x src/a.txt > .scratch/designer/../x.txt", False),
    ("run-digger", "grep x src/a.txt > .scratch/designer/../../src/main.weft", False),
    ("run-digger", "grep x src/a.txt > ~/.scratch/a/x", False),
    ("run-digger", "grep x src/a.txt > .scratch/designer/*", False),
    ("run-digger", "grep x src/a.txt >| .scratch/designer/x.txt", False),
    ("run-digger", "grep x src/a.txt >", False),
    ("run-digger", "grep x src/a.txt > > .scratch/designer/x.txt", False),
    ("run-digger", "> .scratch/designer/x.txt", False),
    # a link in `.scratch/` leading out, one that leads to no file yet included
    ("run-digger", "grep x src/a.txt > .scratch/designer/outlink/x.txt", False),
    ("run-digger", "grep x src/a.txt > .scratch/designer/dangling", False),
    # operators run together, which hid a redirection from the check
    ("run-digger", "weft status &> /tmp/x", False),
    ("run-digger", "weft status &>> /tmp/x", False),
    ("run-digger", "weft status &&> /tmp/x", False),
    ("run-digger", "weft status ;> /tmp/x", False),
    ("run-digger", "weft status |> /tmp/x", False),
    ("run-digger", "weft status ;; weft status", False),
    # an operator in quotes is text, never a separator
    ("node-smith", "weft test-node X '&&' weft validate --tier live", False),
    ("red-teamer", "grep -n '&&' src/a.txt", True),
    ("red-teamer", "grep -n 'a|b' src/a.txt", True),
    ("red-teamer", "grep -n ';' src/a.txt", True),
    ("red-teamer", "grep -n '>' src/a.txt", True),
    ("red-teamer", "grep -n a|b src/a.txt", False),
    ("red-teamer", "grep -n a|sort src/a.txt", False),
    # filters: they read the pipe and nothing else
    ("run-digger", "weft describe-nodes --list | grep -i postgres | sort | uniq -c | head -5", True),
    ("run-digger", "weft validate 2>&1 | tail -n 20", True),
    ("run-digger", "weft validate |& tail -n 20", True),
    ("run-digger", "weft events abc | tail -20", False),
    ("deployer", "weft status --on prod --json | wc -l", False),
    ("run-digger", "weft validate | sort -t, -nrk2,2 -u", True),
    ("run-digger", "weft validate | sort -t '|' -k 2n", True),
    ("run-digger", "weft validate | head -c 200", True),
    ("run-digger", "weft validate | cat", True),
    ("run-digger", "weft validate | tail -20 src/a.txt", False),
    ("run-digger", "weft validate | cat src/a.txt", False),
    ("run-digger", "weft validate | sort src/a.txt", False),
    ("run-digger", "weft validate | sort -o src/a.txt", False),
    ("run-digger", "weft validate | sort -osrc/a.txt", False),
    ("run-digger", "weft validate | sort -uo src/a.txt", False),
    ("run-digger", "weft validate | sort --output=src/a.txt", False),
    ("run-digger", "weft validate | sort --ou src/a.txt", False),
    ("run-digger", "weft validate | sort --compress-program=sh", False),
    ("run-digger", "weft validate | sort --files0-from=src/a.txt", False),
    ("run-digger", "weft validate | sort -T /tmp", False),
    ("run-digger", "weft validate | uniq src/a.txt src/b.txt", False),
    ("run-digger", "weft validate | uniq - src/b.txt", False),
    ("run-digger", "weft validate | wc --files0-from=src/a.txt", False),
    ("run-digger", "weft validate | tail -f", False),
    ("run-digger", "weft validate | xargs cat", False),
    ("run-digger", "weft validate | tee src/a.txt", False),
    ("run-digger", "sort src/a.txt", False),
    ("run-digger", "uniq src/a.txt src/b.txt", False),
    ("run-digger", "cat src/a.txt | sort | uniq -d", True),
    # a pipe out of weft, then `&&`: the filter's result would stand for weft's
    ("group-builder", "weft validate | tail -1 && weft run", False),
    ("group-builder", "weft validate 2>&1 | tail -1 && weft run", False),
    ("group-builder", "weft validate | tail -1 || weft run", False),
    ("group-builder", "weft validate | grep x | tail -1 && weft run", False),
    ("group-builder", "timeout 60 weft validate | tail -1 && weft run", False),
    ("node-smith", "cd ./src && weft validate | tail -1 && weft run", False),
    ("group-builder", "weft validate && weft parse | tail -1", True),
    ("group-builder", "weft validate | tail -1; weft parse", True),
    ("group-builder", "cat src/a.txt | head -1 && weft validate", True),
    # reading a file: inside the project, never a secret, never without an end
    ("red-teamer", "cat src/a.txt", True),
    ("red-teamer", "cat -n src/main.weft src/a.txt", True),
    ("red-teamer", "cat {P}/src/a.txt", True),
    ("red-teamer", "cat src/*.txt", True),
    ("red-teamer", "ls", True),
    ("red-teamer", "ls -la src", True),
    ("red-teamer", "ls src/*.weft", True),
    ("red-teamer", "head -40 src/main.weft", True),
    ("red-teamer", "head -n 40 src/main.weft | tail -n 20", True),
    ("red-teamer", "tail -n +5 src/main.weft", True),
    ("red-teamer", "tail --lines=5 src/main.weft", True),
    ("red-teamer", "wc -l src/main.weft src/a.txt", True),
    ("red-teamer", "wc -l < src/main.weft", True),
    ("red-teamer", "cat", False),
    ("red-teamer", "tail -5", False),
    ("red-teamer", "cat -", False),
    ("red-teamer", "cat /etc/passwd", False),
    ("red-teamer", "cat ../x", False),
    ("red-teamer", "cat ~/.ssh/id_rsa", False),
    ("red-teamer", "cat out/passwd", False),
    ("red-teamer", "cat passwdlink", False),
    ("red-teamer", "cat linkou*/passwd", False),
    ("red-teamer", "head -n 5 /etc/passwd", False),
    ("red-teamer", "head -n5 src/a.txt /etc/passwd", False),
    ("red-teamer", "wc -l /etc/passwd", False),
    ("red-teamer", "wc --files0-from=src/a.txt", False),
    ("red-teamer", "ls /etc", False),
    ("red-teamer", "ls ..", False),
    ("red-teamer", "ls out", False),
    ("red-teamer", "ls -RL src", False),
    ("red-teamer", "cat .env", False),
    ("red-teamer", "cat front/.env.local", False),
    ("red-teamer", "cat envlink", False),
    ("red-teamer", "cat secrets.env", False),
    ("red-teamer", "cat *.env", False),
    ("red-teamer", "cat src/../.ENV", False),
    ("red-teamer", "head -5 access-apps.json", False),
    ("red-teamer", "cat < .env", False),
    ("red-teamer", "grep x < .env", False),
    ("red-teamer", "tail -f src/a.txt", False),
    ("red-teamer", "tail -F src/a.txt", False),
    ("red-teamer", "tail -5f src/a.txt", False),
    ("red-teamer", "tail -qf src/a.txt", False),
    ("red-teamer", "tail --follow src/a.txt", False),
    ("red-teamer", "tail --fol=name src/a.txt", False),
    ("red-teamer", "tail --pid=1 src/a.txt", False),
    ("red-teamer", "tail dash/*", True),
    ("node-smith", "cd ./dash && tail *", False),
    ("red-teamer", "less src/a.txt", False),
    # `cd` by its full path
    ("node-smith", "cd {P}/src && grep x main.weft", True),
    ("node-smith", "cd {P} && grep x src/main.weft", True),
    ("node-smith", "cd {P}/ && grep x src/main.weft", True),
    ("node-smith", "cd '{P}/src' && cat main.weft", True),
    ("node-smith", "cd {P}x && ls", False),
    ("node-smith", "cd {P}/none && ls", False),
    ("node-smith", "cd {P}/../ && ls", False),
    ("node-smith", "cd {P}/src/../src && ls", False),
    ("node-smith", "cd {P}/out && ls", False),
    ("node-smith", "cd {P}/link && ls", False),
    ("node-smith", "cd / && ls", False),
    ("node-smith", "cd {P}/sub && cat esc/hostname", False),
    ("node-smith", "cd ./src > .scratch/designer/x && ls", False),
    # where a part runs once a `cd` may or may not have happened
    ("node-smith", "cd ./src && cat main.weft; cat main.weft", True),
    ("node-smith", "cd ./sub && ls; cat esc/hostname", False),
    ("node-smith", "weft validate && cd ./src && ls; cat ../clip.mp4", False),
    ("node-smith", "cd ./src && ls & cat ../clip.mp4", False),
    ("node-smith", "cd ./src && ls\ncat ../clip.mp4", False),
    ("node-smith", "grep x src/a.txt | cd ./src && ls", False),
    ("node-smith", "cd {P}/src && ls\ncd {P}/sub && ls", True),
    # several lines: each judged on its own, as after a `;`
    ("run-digger", "grep x src/a.txt\ngrep y src/a.txt", True),
    ("run-digger", "\ngrep x src/a.txt;\n\ngrep y src/a.txt\n", True),
    ("run-digger", "weft status\nweft ps", True),
    ("run-digger", "grep x src/a.txt\nrm -rf src", False),
    ("run-digger", "grep x src/a.txt\n=ls", False),
    ("run-digger", "grep x src/a.txt &&\nweft validate", False),
    ("run-digger", "grep x src/a.txt |\ntail -1", False),
    ("run-digger", "grep x \\\nsrc/a.txt", False),
    ("run-digger", "grep 'x\nrm -rf y' src/a.txt", False),
    ("run-digger", "grep \"x\nrm\" src/a.txt", False),
    ("run-digger", "grep x src/a.txt\r\ngrep y src/a.txt", False),
    ("run-digger", "cat << EOF\nx\nEOF", False),
    ("run-digger", "grep x src/a.txt &", False),
    ("run-digger", "\n", False),
    ("run-digger", "", False),
    ("node-smith", "cd ./src\nls", False),
    ("group-builder", "weft validate | tail -1\nweft parse", True),
    # the site's own scripts, and the server on a port
    ("frontend-builder", "pnpm --dir front build --mode production", True),
    ("frontend-builder", "pnpm --dir front check", True),
    ("frontend-builder", "pnpm --dir front test --run", True),
    ("designer", "pnpm --dir design-lab exec svelte-check --threshold error", True),
    ("designer", "pnpm --dir design-lab exec tsc --noEmit", True),
    ("frontend-builder", "pnpm --dir front dev --port 5174 --strictPort", False),
    ("frontend-builder", "pnpm --dir front run dev --port 5174 --strictPort", True),
    ("frontend-builder", "pnpm --dir front publish", False),
    ("frontend-builder", "pnpm --dir front exec sh -c id", False),
    ("group-builder", "pnpm --dir front build", False),
    ("frontend-builder", "lsof -i :5174", False),
    ("frontend-builder", "lsof -i:5174", False),
    ("designer", "lsof -ti :5174", False),
    ("designer", "lsof -ti:5174", False),
    ("designer", "lsof", False),
    ("designer", "lsof -i", False),
    ("designer", "lsof -i :http", False),
    ("designer", "lsof -i :1-65535", False),
    ("designer", "lsof -i @10.0.0.1:80", False),
    ("designer", "lsof -i :5174 -r", False),
    ("designer", "lsof -p 1", False),
    ("designer", "lsof -ti :5174 | xargs kill", False),
    ("node-smith", "lsof -i :5174", False),
    ("designer", "ps aux", False),
    ("designer", "kill \u0664\u0662", False),
    # what stays refused
    ("designer", "pkill -f vite", False),
    ("run-digger", "git status", False),
    ("run-digger", "curl https://example.com", False),
    ("run-digger", "cat $HOME/x", False),
    ("run-digger", "cat `ls`", False),
    ("run-digger", "cat {src/a.txt,/etc/passwd}", False),
    ("group-builder", "weft activate", False),
    ("group-builder", "weft validate; weft resync", False),
    ("group-builder", "weft validate\nweft deactivate", False),
    ("node-smith", "weft test-node X | tail -5; weft test-node X --tier live", False),
    ("run-digger", "weft validate | weft events abc --on prod", False),
    ("node-smith", "grep x<src/a.txt", True),
    ("node-smith", "grep x 0<src/a.txt", False),
    ("node-smith", "grep x link<1-9>.scratch/designer/x", False),
    # a `cd` after `||`, which a command that works skips
    ("node-smith", "weft status || cd ./.scratch/a/b && weft status > ../y", False),
    ("node-smith", "weft status || cd ./sub && cat ../outside/x", False),
    ("node-smith", "cat src/a.txt && weft validate || cd ./src && ls", False),
    # `link/..` is the folder above what the link leads to
    ("node-smith", "cat farlink/../sib", False),
    ("node-smith", "cat < farlink/../sib", False),
    ("node-smith", "grep x farlink/../sib", False),
    ("node-smith", "grep x farlink/../s*", False),
    ("node-smith", "ls farlink/..", False),
    ("node-smith", "cat src/a.txt > .scratch/a/farlink/../pwn", False),
    ("designer", "ffmpeg -f mp4 -i clip.mp4 .scratch/designer/farlink/../pwn.mp4", False),
    ("node-smith", "cat link/../../../src/a.txt", True),
    # zsh writes over a file with `>!`, `>>!` and `>|`
    ("node-smith", "cd ./.scratch/a && weft validate >! /abs/x", False),
    ("node-smith", "cd ./.scratch/a && weft validate >>! /abs/x", False),
    ("node-smith", "cat src/a.txt >!.scratch/a/x", False),
    ("node-smith", "cat src/a.txt >| .scratch/a/x", False),
    ("node-smith", "cat src/a.txt 2>! .scratch/a/x", False),
    # a process id is a short number
    ("designer", "kill 1", False),
    ("designer", "kill 999999999999999999999999999999", False),
    # the project folder, for a specialist that only reads
    ("run-digger", "cd {P} && cat src/a.txt", True),
    ("run-digger", "cd {P} && weft status", False),
    ("deployer", "cd {P}/src && weft status --on prod", False),
    ("red-teamer", "cd / && ls", False),
    # a folder to put output in, under `.scratch/` only
    ("run-digger", "mkdir -p .scratch/run-digger", True),
    ("run-digger", "mkdir -p .scratch/new/deep {P}/.scratch/other && cat src/a.txt > .scratch/new/deep/x", True),
    ("run-digger", "mkdir .scratch/x", False),
    ("run-digger", "mkdir -p .scratch", False),
    ("run-digger", "mkdir -p src/x", False),
    ("run-digger", "mkdir -p .scratch/x src/x", False),
    ("run-digger", "mkdir -p .scratch/../src/x", False),
    ("run-digger", "mkdir -p .scratch/a/farlink/x", False),
    ("run-digger", "mkdir -p -m 777 .scratch/x", False),
    ("run-digger", "mkdir -p /tmp/x", False),
    # each makes `new` on its way
    ("run-digger", "mkdir -p new/../.scratch/x", False),
    ("run-digger", "mkdir -p .scratch/new/../y", False),
    ("run-digger", "mkdir -p {P}/new/../.scratch/x", False),
    # the example of an env file holds only names
    ("run-digger", "cat .env.example", True),
    ("run-digger", "cat front/.env.local.sample", True),
    ("run-digger", "head -5 .env.template", True),
    ("run-digger", "cat .env.example.bak", False),
    ("run-digger", "cat fake/.env.example", False),
    # `--` and colors
    ("run-digger", "cat -- src/a.txt", True),
    ("run-digger", "cat -- /etc/passwd", False),
    ("run-digger", "weft validate | sort -- src/a.txt", False),
    ("run-digger", "ls --color=never src", True),
    ("run-digger", "ls --color=x src", False),
    # patterns each shell reads its own way, or that look through too much
    ("run-digger", "ls .env*", False),
    ("run-digger", "ls src/**", False),
    ("run-digger", "ls */*/*/*/x*", False),
    ("run-digger", "rg --files -g '*.weft' src", True),
]


class SpecialistCommands(unittest.TestCase):
    def test_cases(self):
        with tempfile.TemporaryDirectory() as temp, tempfile.TemporaryDirectory() as outside:
            project = os.path.realpath(temp)
            for folder in ("src", ".scratch/node-smith", ".scratch/designer"):
                os.makedirs(os.path.join(project, folder))
            for name in ("src/main.weft", "clip.mp4"):
                open(os.path.join(project, name), "w").close()
            os.symlink("/etc", os.path.join(project, "out"))
            os.symlink("/etc", os.path.join(project, "linkout"))
            os.symlink("/etc", os.path.join(project, "etc"))
            os.makedirs(os.path.join(project, "sub"))
            os.symlink("/etc", os.path.join(project, "sub", "esc"))
            os.makedirs(os.path.join(project, "a", "b", "c"))
            os.symlink("a/b/c", os.path.join(project, "link"))
            os.makedirs(os.path.join(project, "front"))
            os.makedirs(os.path.join(project, "dash"))
            for name in ("src/a.txt", ".env", "front/.env.local", "secrets.env", "access-apps.json", "dash/-f"):
                open(os.path.join(project, name), "w").close()
            os.makedirs(os.path.join(outside, "far/in"))
            open(os.path.join(outside, "far/sib"), "w").close()
            os.makedirs(os.path.join(project, ".scratch/a/b"))
            for link in ("farlink", ".scratch/a/farlink", ".scratch/designer/farlink"):
                os.symlink(os.path.join(outside, "far/in"), os.path.join(project, link))
            os.makedirs(os.path.join(project, "fake"))
            os.symlink("../.env", os.path.join(project, "fake/.env.example"))
            os.symlink(".env", os.path.join(project, "envlink"))
            os.symlink("/etc/passwd", os.path.join(project, "passwdlink"))
            os.symlink("/tmp", os.path.join(project, ".scratch/designer/outlink"))
            os.symlink("/tmp/weft-no-such-file", os.path.join(project, ".scratch/designer/dangling"))
            for agent, command, allowed in CASES:
                with self.subTest(agent=agent, command=command):
                    entry = LISTS[agent]
                    # No list here has `cd`: its rules are read with one that does.
                    if re.search(r"\bcd\b", command):
                        entry = {**entry, "commands": [*entry["commands"], "cd"]}
                    reason = hook.refusal(command.replace("{P}", project), entry, project, project)
                    self.assertEqual(reason is None, allowed, reason or "allowed")

    def test_what_codex_keeps_in_the_sandbox(self):
        """A command that needs the network is refused beside anything that would keep its line in the sandbox."""
        with tempfile.TemporaryDirectory() as temp:
            project = os.path.realpath(temp)
            open(os.path.join(project, "a.txt"), "w").close()
            for agent, command, allowed in (
                ("run-digger", "weft status && weft ps", True),
                ("run-digger", "weft status; cat a.txt", False),
                ("run-digger", "timeout 60 weft status", False),
                ("run-digger", "timeout 60 weft validate", True),
                ("frontend-builder", "pnpm --dir front run db:push", True),
                ("frontend-builder", "pnpm --dir front run db:push 2>&1 | tail", False),
                ("frontend-builder", "pnpm --dir front run lint 2>&1 | tail", True),
                ("run-digger", "weft runs > .scratch/run-digger/runs.txt", False),
                ("frontend-builder", "pnpm --dir front install 2>&1", False),
                ("frontend-builder", "pnpm --dir front run dev > .scratch/f/dev.log", False),
                ("frontend-builder", "pnpm --dir front run check | tail -5", True),
                ("frontend-builder", "pnpm --dir front install && pnpm --dir front run build", True),
            ):
                with self.subTest(command=command):
                    reason = hook.refusal(command, LISTS[agent], project, project)
                    self.assertEqual(reason is None, allowed, reason or "allowed")

    def test_no_list_has_cd(self):
        for agent, entry in LISTS.items():
            with self.subTest(agent=agent):
                self.assertNotIn("cd", [hook.prefix_of(item).split()[0] for item in entry["commands"]])

    def test_a_refusal_says_what_to_type_instead(self):
        with tempfile.TemporaryDirectory() as temp:
            project = os.path.realpath(temp)
            open(os.path.join(project, ".env"), "w").close()
            for agent, command, instead in (
                ("frontend-builder", "kill 4242", "`python3 .codex/scripts/stop_server.py --port <port>`"),
                ("group-builder", "weft validate | tail -1 && weft run", "`weft validate ... && <next command>` with no pipe"),
                ("run-digger", "ls src/**", "holds `**`"),
                ("run-digger", "ls .env*", "`ls -a`"),
                ("run-digger", "weft validate 2> x", "errors already come back"),
                ("run-digger", "jq . x", "its own flags"),
                ("run-digger", "echo x", "file tool"),
                ("run-digger", "awk 1 x", "`grep`"),
                ("run-digger", "tee x", "> .scratch/<name>/<file>`"),
                ("run-digger", "pwd", "you are in `"),
                ("run-digger", "mkdir x", "`mkdir -p .scratch/<name>`"),
                ("frontend-builder", "pnpm --dir front lint", "`pnpm --dir front run lint`"),
                ("run-digger", "timeout 60 weft status", "run `weft status ...` without it"),
                ("run-digger", "tail -f src/a.txt", "`tail -n 50 <file>`"),
                ("run-digger", "grep x src/a.txt > x", "> .scratch/<name>/<file>`"),
                ("run-digger", "cat .env", "`grep -c '^NAME=' .env`"),
                ("run-digger", "sort src/a.txt", "`cat src/a.txt | sort`"),
                ("run-digger", "find . -name x", "`rg --files <folder>`"),
                ("run-digger", "weft events abc 2>&1", "run it alone"),
                ("frontend-builder", "pnpm --dir front dev", "`pnpm --dir front run dev`"),
                ("node-smith", "cd ./src && ls", "`workdir`"),
                ("run-digger", "weft activate | tail -1", "`weft activate` is not on your list"),
                # the fix of the line's own mistake would be refused for the network
                ("run-digger", "weft status 2> err.txt", "run it alone"),
                ("run-digger", "weft status > out.txt", "run it alone"),
                ("run-digger", "weft status &> out.txt", "run it alone"),
                ("run-digger", "timeout 60 weft status > out.txt", "run it alone"),
                ("run-digger", "weft status | tee f", "run it alone"),
                ("run-digger", "weft events abc --json | jq .", "run it alone"),
                ("run-digger", "weft status | awk 1", "run it alone"),
                ("run-digger", "weft status | tail -f", "run it alone"),
                ("run-digger", "weft validate && weft status | jq .", "run it alone"),
                ("run-digger", "jq . x; weft status", "its own flags"),
                ("run-digger", "weft activate > x", "`weft activate"),
                ("run-digger", "weft status; git log", "`git log` is not on your list"),
                ("run-digger", "weft validate | jq .", "its own flags"),
                ("frontend-builder", "pnpm --dir front install && pnpm lint", "`pnpm --dir front run lint`"),
                ("frontend-builder", "pnpm lint", "`pnpm --dir front run lint`"),
                ("frontend-builder", "pnpm lint --fix src", "`pnpm --dir front run lint`"),
                ("frontend-builder", "pnpm --dir other lint", "`pnpm --dir front run lint`"),
                ("designer", "pnpm lint --fix src", "`pnpm --dir design-lab run lint`"),
            ):
                with self.subTest(command=command):
                    self.assertIn(instead, hook.refusal(command, LISTS[agent], project, project) or "allowed")

    def test_a_check_that_breaks_refuses(self):
        """Through `main`, as the host calls it: a crash would let the call through."""
        def broken(*_):
            raise RuntimeError("broken")

        with tempfile.TemporaryDirectory() as temp:
            project = os.path.realpath(temp)
            open(os.path.join(project, "weft.toml"), "w").close()
            for command, check in (
                ('cat "\ud800" ; weft resync', hook.refusal),
                ('cat "a\0b"', hook.refusal),
                ("kill " + "9" * 5000, hook.refusal),
                ("weft status", broken),
            ):
                request = {"agent_id": "1", "agent_type": "frontend-builder", "cwd": project, "tool_input": {"command": command}}
                with self.subTest(command=command[:30]), mock_attributes(hook, refusal=check):
                    self.assertEqual(answer(request, project)["permissionDecision"], "deny")
            request = {"agent_id": "1", "agent_type": "run-digger", "cwd": project, "tool_input": {"command": "weft status"}}
            with mock_attributes(hook, LISTS=os.path.join(project, "none.json")):
                self.assertEqual(answer(request, project)["permissionDecision"], "deny")
            for lists in (
                [], None, {"run-digger": None}, {"run-digger": ["weft status"]}, {"run-digger": {"commands": None}},
                {"run-digger": {"commands": [5]}}, {"run-digger": {"commands": [{"check": "ls"}]}}, {"run-digger": {"commands": [""]}},
            ):
                broken_lists = os.path.join(project, "lists.json")
                with open(broken_lists, "w") as handle:
                    json.dump(lists, handle)
                with self.subTest(lists=lists), mock_attributes(hook, LISTS=broken_lists):
                    self.assertEqual(answer(request, project)["permissionDecision"], "deny")
            for tool_input in (["weft status"], None, {}, {"command": 5}):
                with self.subTest(tool_input=tool_input):
                    self.assertEqual(answer(dict(request, tool_input=tool_input), project)["permissionDecision"], "deny")

    def test_a_check_ends_quickly(self):
        """Past the hook's own time limit the call would go through."""
        with tempfile.TemporaryDirectory() as temp:
            project = os.path.realpath(temp)
            for folder in ("src", "many"):
                os.makedirs(os.path.join(project, folder))
            for i in range(60):
                os.symlink(".", os.path.join(project, "many", f"link{i}"))
            open(os.path.join(project, "a" * 200), "w").close()
            entry = dict(LISTS["node-smith"], commands=LISTS["node-smith"]["commands"] + ["cd"])
            for command, instead in (
                ("\n".join([f"cd {project}/src && ls"] * 15), None),
                ("ls " + "*a" * 60 + "*b", None),
                ("ls many/*/*/*", "took too long"),
                ("grep x " + "a " * 10_000, "characters"),
                ("\n".join(["ls"] * 51), "make several calls"),
            ):
                with self.subTest(command=command[:60]):
                    start = time.monotonic()
                    reason = hook.refusal(command, entry, project, project)
                    self.assertLess(time.monotonic() - start, 2)
                    if instead is None:
                        self.assertIsNone(reason)
                    else:
                        self.assertIn(instead, reason or "allowed")


@contextlib.contextmanager
def mock_attributes(target, **values):
    """`target` with these attributes, put back after."""
    before = {name: getattr(target, name) for name in values}
    for name, value in values.items():
        setattr(target, name, value)
    try:
        yield
    finally:
        for name, value in before.items():
            setattr(target, name, value)


def answer(request, project):
    """What the hook answers the host for this request."""
    output = io.StringIO()
    stdin, sys.stdin = sys.stdin, io.StringIO(json.dumps(request))
    try:
        with contextlib.redirect_stdout(output):
            assert hook.main() == 0
    finally:
        sys.stdin = stdin
    return json.loads(output.getvalue())["hookSpecificOutput"]


if __name__ == "__main__":
    unittest.main()
