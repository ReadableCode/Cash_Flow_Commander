"""Drive one portal tab of the user's real Chrome, and only that tab.

Every portal command drives Chrome over AppleScript, and `/cfc-update` runs
several of them at once. Hand-written AppleScript went wrong there in two ways
on 2026-12-30: a tab found by index, or by "first tab whose URL contains",
turned out to be another portal's tab once windows moved, and helper scripts
with the same names in a shared scratch folder ran each other's code. Scripts
meant for one portal ran in another portal's signed-in page.

This is the one way the commands drive Chrome. A tab is named by its window id
and tab id, which Chrome never reuses or reorders, and every script runs behind
a guard: unless the page's hostname is the portal's, it does nothing and this
exits 3. The script is passed to osascript as an argument, never pasted into
AppleScript source, so it needs no quoting and no helper file.

Usage:

    uv run python src/chrome_tab.py list [--host chase.com]
    uv run python src/chrome_tab.py close --host chase.com
    uv run python src/chrome_tab.py open --profile <dir> --url https://secure.chase.com/ [--host chase.com]
    uv run python src/chrome_tab.py find --host chase.com
    uv run python src/chrome_tab.py tile --windows <W> <W> ... [--columns 4]
    uv run python src/chrome_tab.py js --window <W> --tab <T> --host chase.com --code 'document.title'
    uv run python src/chrome_tab.py js --window <W> --tab <T> --host chase.com --file <script.js>
    uv run python src/chrome_tab.py poll --window <W> --tab <T> --host chase.com --code 'window.__done' [--timeout 60]

`list` prints `<window id> <tab id> <url>` per tab (query strings dropped).
`close` closes every tab on a host and exits 1 unless none is left. `open`
opens a URL in a new window of the given profile and prints `<window id> <tab
id>` once exactly one tab is on the host. `find` prints the same for the one
tab already there and exits 1 when there are none or several. `tile` sets the
windows' bounds to a grid on the main screen. `js` runs a script and prints
its result (the value of its last statement). `poll` runs it every
`--interval` seconds until it returns something other than empty, null, false
or undefined, prints that, and exits 1 on timeout: `execute javascript` does
not wait for a promise, so async work records its outcome on a `window.`
property and `poll` waits for it.

A host matches itself and its subdomains: `--host voya.com` covers
`my.voya.com` and `login.voya.com`. Run with no arguments it lists every tab.
"""

# %%
# Imports #

import argparse
import json
import subprocess
import sys
import time
from urllib.parse import urlsplit

# %%
# Constants #

WRONG_HOST_PREFIX = "CFC_WRONG_HOST:"
WRONG_HOST_EXIT = 3

# Inside a Chrome tell block `tab` is Chrome's tab class, not the character.
_LIST_TABS = """
set sep to character id 9
tell application "Google Chrome"
    set out to ""
    repeat with w in windows
        repeat with t in tabs of w
            set out to out & (id of w) & sep & (id of t) & sep & (URL of t) & linefeed
        end repeat
    end repeat
    return out
end tell
"""

_RUN_JS = """
on run argv
    tell application "Google Chrome"
        tell window id ((item 1 of argv) as integer)
            tell tab id ((item 2 of argv) as integer)
                return execute javascript (item 3 of argv)
            end tell
        end tell
    end tell
end run
"""

_CLOSE_TAB = """
on run argv
    tell application "Google Chrome"
        close (tab id ((item 2 of argv) as integer) of window id ((item 1 of argv) as integer))
    end tell
end run
"""

_SET_BOUNDS = """
on run argv
    tell application "Google Chrome"
        set bounds of window id ((item 1 of argv) as integer) to ¬
            {(item 2 of argv) as integer, (item 3 of argv) as integer, ¬
             (item 4 of argv) as integer, (item 5 of argv) as integer}
    end tell
end run
"""

_SCREEN_BOUNDS = 'tell application "Finder" to get bounds of window of desktop'

# The macOS menu bar.
_MENU_BAR_PX = 25

_EMPTY_RESULTS = {"", "missing value", "null", "false", "undefined"}


# %%
# Pure helpers #


def host_matches(hostname: str, host: str) -> bool:
    """True when hostname is host or one of its subdomains."""
    hostname = hostname.lower().rstrip(".")
    host = host.lower().rstrip(".")
    return hostname == host or hostname.endswith("." + host)


def default_host(url: str) -> str:
    """The host a URL's portal is matched on: its hostname without a leading www."""
    hostname = urlsplit(url).hostname or ""
    return hostname[4:] if hostname.startswith("www.") else hostname


def guarded_script(code: str, host: str) -> str:
    """Wrap code so it runs only on a page whose hostname matches host.

    The result of `execute javascript` is the completion value of the script's
    last statement, and a block's completion value is its last statement's, so
    the code may be a bare expression or several statements. Off the host the
    script evaluates to a marker naming the hostname it found instead.
    """
    host_js = json.dumps(host.lower())
    check = f"(location.hostname === {host_js} || location.hostname.endsWith('.' + {host_js}))"
    return (
        f"if (!{check}) {{ {json.dumps(WRONG_HOST_PREFIX)} + location.hostname; }}\n"
        f"else {{\n{code}\n}}"
    )


def parse_tab_list(raw: str) -> list[tuple[int, int, str]]:
    """Parse the tab-separated output of _LIST_TABS into (window id, tab id, url)."""
    tabs = []
    for line in raw.splitlines():
        parts = line.split("\t", 2)
        if len(parts) == 3 and parts[0].strip().isdigit() and parts[1].strip().isdigit():
            tabs.append((int(parts[0]), int(parts[1]), parts[2].strip()))
    return tabs


def tabs_on_host(tabs: list[tuple[int, int, str]], host: str) -> list[tuple[int, int, str]]:
    """The tabs whose URL's hostname matches host."""
    return [t for t in tabs if host_matches(urlsplit(t[2]).hostname or "", host)]


def grid_bounds(count: int, columns: int, screen: tuple[int, int, int, int]) -> list[tuple[int, int, int, int]]:
    """Bounds for count windows in a grid of the given columns below the menu bar."""
    left, top, right, bottom = screen
    top = max(top, _MENU_BAR_PX)
    rows = max(1, -(-count // columns))
    cell_w = (right - left) // columns
    cell_h = (bottom - top) // rows
    out = []
    for i in range(count):
        col, row = i % columns, i // columns
        x, y = left + col * cell_w, top + row * cell_h
        out.append((x, y, x + cell_w, y + cell_h))
    return out


def is_empty_result(result: str) -> bool:
    """True for the results `poll` keeps waiting through."""
    return result.strip() in _EMPTY_RESULTS


# %%
# Chrome #


def _osascript(source: str, *args: str) -> str:
    """Run AppleScript source with argv and return its stdout; raise on failure."""
    proc = subprocess.run(
        ["osascript", "-e", source, *args], capture_output=True, text=True, check=False
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or f"osascript exited {proc.returncode}")
    return proc.stdout.rstrip("\n")


def list_tabs() -> list[tuple[int, int, str]]:
    """Every tab of every Chrome window, as (window id, tab id, url)."""
    return parse_tab_list(_osascript(_LIST_TABS))


def run_js(window_id: int, tab_id: int, host: str, code: str) -> str:
    """Run code in exactly that tab behind the host guard; return its result."""
    return _osascript(_RUN_JS, str(window_id), str(tab_id), guarded_script(code, host))


def _strip_query(url: str) -> str:
    """Drop the query string: portal URLs can carry tokens."""
    return url.split("?", 1)[0]


# %%
# Commands #


def _cmd_list(args: argparse.Namespace) -> int:
    tabs = list_tabs()
    if args.host:
        tabs = tabs_on_host(tabs, args.host)
    for window_id, tab_id, url in tabs:
        print(f"{window_id} {tab_id} {_strip_query(url)}")
    return 0


def _cmd_find(args: argparse.Namespace) -> int:
    tabs = tabs_on_host(list_tabs(), args.host)
    if len(tabs) == 1:
        print(f"{tabs[0][0]} {tabs[0][1]}")
        return 0
    print(f"{len(tabs)} tab(s) on {args.host}, expected exactly 1:", file=sys.stderr)
    for window_id, tab_id, url in tabs:
        print(f"  {window_id} {tab_id} {_strip_query(url)}", file=sys.stderr)
    return 1


def _cmd_close(args: argparse.Namespace) -> int:
    for window_id, tab_id, url in reversed(tabs_on_host(list_tabs(), args.host)):
        _osascript(_CLOSE_TAB, str(window_id), str(tab_id))
        print(f"closed {window_id} {tab_id} {_strip_query(url)}")
    left = tabs_on_host(list_tabs(), args.host)
    if left:
        print(f"{len(left)} tab(s) still on {args.host}", file=sys.stderr)
        return 1
    return 0


def _cmd_open(args: argparse.Namespace) -> int:
    host = args.host or default_host(args.url)
    before = {(w, t) for w, t, _ in tabs_on_host(list_tabs(), host)}
    if before:
        print(f"{len(before)} tab(s) already on {host}; run `close --host {host}` first", file=sys.stderr)
        return 1
    subprocess.run(
        ["open", "-na", "Google Chrome", "--args", f"--profile-directory={args.profile}", "--new-window", args.url],
        check=True,
    )
    deadline = time.monotonic() + args.timeout
    tabs: list[tuple[int, int, str]] = []
    while time.monotonic() < deadline:
        tabs = tabs_on_host(list_tabs(), host)
        if tabs:
            break
        time.sleep(1)
    if len(tabs) != 1:
        print(f"{len(tabs)} tab(s) on {host} after opening, expected exactly 1", file=sys.stderr)
        return 1
    print(f"{tabs[0][0]} {tabs[0][1]}")
    return 0


def _cmd_tile(args: argparse.Namespace) -> int:
    left, top, right, bottom = (int(v.strip()) for v in _osascript(_SCREEN_BOUNDS).split(","))
    cells = grid_bounds(len(args.windows), args.columns, (left, top, right, bottom))
    for window_id, bounds in zip(args.windows, cells):
        _osascript(_SET_BOUNDS, str(window_id), *(str(v) for v in bounds))
        print(f"{window_id} {bounds[0]},{bounds[1]},{bounds[2]},{bounds[3]}")
    return 0


def _code_from(args: argparse.Namespace) -> str:
    if args.file:
        with open(args.file, encoding="utf-8") as fh:
            return fh.read()
    return args.code


def _report(result: str, host: str) -> int:
    if result.startswith(WRONG_HOST_PREFIX):
        found = result[len(WRONG_HOST_PREFIX):]
        print(f"refused: the tab is on {found!r}, not {host}; nothing ran", file=sys.stderr)
        return WRONG_HOST_EXIT
    print(result)
    return 0


def _cmd_js(args: argparse.Namespace) -> int:
    return _report(run_js(args.window, args.tab, args.host, _code_from(args)), args.host)


def _cmd_poll(args: argparse.Namespace) -> int:
    code = _code_from(args)
    deadline = time.monotonic() + args.timeout
    while True:
        result = run_js(args.window, args.tab, args.host, code)
        if result.startswith(WRONG_HOST_PREFIX) or not is_empty_result(result):
            return _report(result, args.host)
        if time.monotonic() >= deadline:
            print(f"no result within {args.timeout:g} s", file=sys.stderr)
            return 1
        time.sleep(args.interval)


def build_arg_parser() -> argparse.ArgumentParser:
    """Build the chrome_tab CLI argument parser."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command")

    p_list = sub.add_parser("list", help="print window id, tab id and url of every tab")
    p_list.add_argument("--host", help="only tabs on this host or its subdomains")

    p_find = sub.add_parser("find", help="print window id and tab id of the one tab on a host")
    p_find.add_argument("--host", required=True)

    p_close = sub.add_parser("close", help="close every tab on a host and verify none is left")
    p_close.add_argument("--host", required=True)

    p_open = sub.add_parser("open", help="open a URL in a new window of a profile")
    p_open.add_argument("--profile", required=True, help="Chrome profile directory, from providers.local.yaml notes")
    p_open.add_argument("--url", required=True)
    p_open.add_argument("--host", help="host to find the tab on (default: the URL's, without www.)")
    p_open.add_argument("--timeout", type=float, default=20.0)

    p_tile = sub.add_parser("tile", help="set windows' bounds to a grid on the main screen")
    p_tile.add_argument("--windows", required=True, nargs="+", type=int)
    p_tile.add_argument("--columns", type=int, default=4)

    for name, help_text in (("js", "run a script in one tab"), ("poll", "run a script until it returns a value")):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--window", required=True, type=int)
        p.add_argument("--tab", required=True, type=int)
        p.add_argument("--host", required=True, help="the script runs only on this host or its subdomains")
        source = p.add_mutually_exclusive_group(required=True)
        source.add_argument("--code")
        source.add_argument("--file", help="a .js file in your own scratch folder")
        if name == "poll":
            p.add_argument("--timeout", type=float, default=60.0)
            p.add_argument("--interval", type=float, default=2.0)
    return parser


_COMMANDS = {
    "list": _cmd_list,
    "find": _cmd_find,
    "close": _cmd_close,
    "open": _cmd_open,
    "tile": _cmd_tile,
    "js": _cmd_js,
    "poll": _cmd_poll,
}


def main(argv: list[str] | None = None) -> int:
    """Entry point; returns a process exit code."""
    args, _ = build_arg_parser().parse_known_args(argv)
    if args.command is None:
        args = build_arg_parser().parse_args(["list"])
    try:
        return _COMMANDS[args.command](args)
    except RuntimeError as error:
        print(f"chrome: {error}", file=sys.stderr)
        return 1


# %%
# Main #

if __name__ == "__main__":
    raise SystemExit(main())


# %%
