"""Capture the tax history tab of the workbook as a raw document.

The tab a person keeps (one row per filed return, then the running year's
projection) is the source. This writes it into the `tax_returns` raw_dir as
CSV, cell values unformatted: a number keeps its cents whatever the cell's
format shows, and a date is the text the cell displays. Nothing is derived
here; ingest_raw.py and parse_raw.py land it from there.

    uv run python src/tax_capture.py
        capture the tab into raw_dir

    uv run python src/tax_capture.py --dry-run
        read the tab and report what a capture would hold; write nothing

    uv run python src/tax_capture.py --out-dir DIR
        write the capture into DIR instead of raw_dir

The workbook name, the tab name and raw_dir come from the `tax_returns` entry
of providers.local.yaml. A tab that still matches the newest capture in the
folder is not written again. A tab the parser cannot read is reported and not
captured: fix the tab, then capture.
"""

# %%
# Imports #

import argparse
import csv
import datetime
import io
import os
import sys
from typing import Any

import pygsheets
import yaml
from readable_utils.google_tools import get_book_sheet

_SRC_DIR = os.path.dirname(os.path.abspath(__file__))
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import user_paths  # noqa: E402
from providers import tax_returns  # noqa: E402

# %%
# Constants #

PROVIDER = "tax_returns"

_REPO_ROOT = os.path.dirname(_SRC_DIR)
PROVIDERS_YAML_PATH = os.path.join(_REPO_ROOT, "providers.local.yaml")

# Capture names: {provider}_sheet_tab_captured{YYYYMMDD}.csv, then _02, _03 for
# later captures of the same day, as ingest_raw.classify reads them. They sort
# in capture order: ingest takes files in name order and parse replays them in
# that order, so the capture that sorts last is the one tax_returns ends on.
_CAPTURE_PREFIX = f"{PROVIDER}_sheet_tab_captured"

_ENTRY_KEYS = ("workbook", "tab", "raw_dir")


# %%
# Config #


def load_entry(path: str = PROVIDERS_YAML_PATH) -> dict[str, str]:
    """The workbook, tab and raw_dir of the tax_returns entry of providers.local.yaml."""
    user_paths.check_config_readable(path)
    loaded: Any = None
    if os.path.isfile(path):
        with open(path, "r", encoding="utf-8") as handle:
            loaded = yaml.safe_load(handle)
    user_paths.check_not_desymlinked(path, loaded)
    entry = loaded.get(PROVIDER) if isinstance(loaded, dict) else None
    if not isinstance(entry, dict):
        entry = {}
    values = {key: str(entry.get(key) or "").strip() for key in _ENTRY_KEYS}
    missing = [key for key in _ENTRY_KEYS if not values[key]]
    if missing:
        raise user_paths.SetupIncomplete(
            f"The `{PROVIDER}` entry of providers.local.yaml needs {', '.join(missing)}. "
            f"The comments in {user_paths.TEMPLATE_PROVIDERS_NAME} explain each key."
        )
    return values


# %%
# Capture #


def read_tab(workbook: str, tab: str) -> list[list[Any]]:
    """Every cell of the tab, as the cells hold them rather than as they display."""
    worksheet = get_book_sheet(workbook, tab)
    return worksheet.get_values(
        start=None,
        end=None,
        include_tailing_empty=False,
        include_tailing_empty_rows=False,
        value_render=pygsheets.ValueRenderOption.UNFORMATTED_VALUE,
        date_time_render_option=pygsheets.DateTimeRenderOption.FORMATTED_STRING,
    )


def render_csv(values: list[list[Any]]) -> bytes:
    """The tab as CSV bytes, one line per row."""
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerows(values)
    return buffer.getvalue().encode("utf-8")


def held_captures(folder: str) -> list[str]:
    """Names of the captures in folder, oldest first."""
    if not os.path.isdir(folder):
        return []
    return sorted(
        name for name in os.listdir(folder) if name.startswith(_CAPTURE_PREFIX) and name.endswith(".csv")
    )


def matching_capture(content: bytes, folder: str) -> str | None:
    """Name of the newest capture in folder with these exact bytes, or None."""
    for name in reversed(held_captures(folder)):
        with open(os.path.join(folder, name), "rb") as handle:
            if handle.read() == content:
                return name
    return None


def next_capture_path(folder: str, today: datetime.date) -> str:
    """Where today's capture goes: the dated name, then _02, _03 when that is taken."""
    stem = f"{_CAPTURE_PREFIX}{today:%Y%m%d}"
    path = os.path.join(folder, f"{stem}.csv")
    number = 1
    while os.path.exists(path):
        number += 1
        if number > 99:
            raise ValueError(f"{folder} already holds 99 captures dated {today}")
        path = os.path.join(folder, f"{stem}_{number:02d}.csv")
    return path


def describe(rows: list[dict[str, Any]]) -> str:
    """One line on what a capture holds. Years only: amounts stay out of this line."""
    years = sorted({row["tax_year"] for row in rows})
    projected = sorted({row["tax_year"] for row in rows if row["is_projection"]})
    line = f"{len(rows)} returns, tax years {years[0]} to {years[-1]}"
    if projected:
        line += f", projection: {', '.join(str(year) for year in projected)}"
    return line


# %%
# Run #


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="read the tab and report; write nothing")
    parser.add_argument("--out-dir", default=None, metavar="DIR", help="write the capture here instead of raw_dir")
    # parse_known_args: the VS Code interactive kernel passes its own --f=...
    args, _ = parser.parse_known_args(argv)

    entry = load_entry()
    folder = os.path.abspath(args.out_dir) if args.out_dir else user_paths.expand_config_path(
        entry["raw_dir"], _REPO_ROOT
    )
    content = render_csv(read_tab(entry["workbook"], entry["tab"]))
    try:
        rows = tax_returns.parse_tab_csv(content, {"provider": PROVIDER})["tax_returns"]
    except ValueError as error:
        print(f"tax_capture: the tab does not parse, nothing captured: {error}", file=sys.stderr)
        return 1
    print(f"read: {describe(rows)}")

    held = matching_capture(content, folder)
    if held is not None:
        newest = held_captures(folder)[-1]
        if held == newest:
            print(f"unchanged since {held}; nothing written")
            return 0
        # The same bytes cannot land twice: raw_documents holds one row per
        # content, and a replay ends on the capture that sorts last.
        print(
            f"tax_capture: the tab is back to what {held} holds, but {newest} was captured after it "
            "and is what tax_returns ends on. The same bytes cannot land twice. Change any cell of "
            "the tab (a note below the returns will do) and capture again.",
            file=sys.stderr,
        )
        return 1
    path = next_capture_path(folder, datetime.date.today())
    if args.dry_run:
        print(f"[dry-run] would write {len(content)} bytes to {path}")
        return 0
    os.makedirs(folder, exist_ok=True)
    # 'x': never write over a file that appeared since the name was chosen.
    with open(path, "xb") as handle:
        handle.write(content)
    print(f"captured: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(user_paths.run_entry_point(main, PROVIDERS_YAML_PATH))


# %%
