# %%
"""Income tax return history parser.

One capture of the workbook tab that holds the household's tax history
(src/tax_capture.py writes it as CSV, cell values unformatted) -> one
tax_returns row per return.

The tab's first row is the headings. The returns follow, one per row, each
starting with a four-digit tax year; the first row that does not start with
one ends them, so whatever the tab keeps below (a projection worksheet, notes)
is not read. Columns are found by heading, not by position. A heading's
trailing remark in parentheses is ignored, so "Tax Due (Total Tax)" is read as
"Tax Due". The two wage columns are the headings ending in "W-2 Wages", in the
order they appear: the first is the primary filer's, the second the spouse's.

A return is a projection when its Filed cell starts with "Due" or its Prepared
By cell starts with "Not filed": the year is not over, and the row is replaced
when the return is filed.

A blank cell is NULL, never zero. A row whose parts do not add up to its total
is an error naming the year, never a guess.
"""

# %%
# Imports #

import csv
import io
import re
from datetime import date
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

# %%
# Constants #

PARSER_VERSION = "tax-returns/1.0.0"

_CENT = Decimal("0.01")
_RATE = Decimal("0.0001")

# Parts of a return may differ from its total by this much: returns round each
# line to whole dollars.
_SUM_TOLERANCE = Decimal("1.00")

_YEAR_RE = re.compile(r"^(\d{4})(?:\.0+)?$")
_FILED_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_REMARK_RE = re.compile(r"\s*\([^)]*\)\s*$")
_WAGES_RE = re.compile(r"^.+ w-2 wages$")

_YEAR_HEADING = "tax year"
_BRACKET_HEADING = "tax bracket"

# Heading (lowercased, trailing remark removed) -> tax_returns column.
_TEXT_COLUMNS = {
    "return": "filer",
    "filing status": "filing_status",
    "prepared by": "prepared_by",
    "filed": "filed",
    "income sources": "income_sources",
    "what happened": "notes",
    "source document": "source_document",
}

_MONEY_COLUMNS = {
    "business net profit": "business_net_profit",
    "other income": "other_income",
    "gross income": "gross_income",
    "adj gross income": "agi",
    "deductions": "deductions",
    "taxable income": "taxable_income",
    "nonrefundable credits": "nonrefundable_credits",
    "income tax": "income_tax",
    "self-employment + other taxes": "other_taxes",
    "tax due": "total_tax",
    "tax withheld": "tax_withheld",
    "estimated + other payments": "other_payments",
    "refundable credits": "refundable_credits",
    "amount owed at filing": "owed_at_filing",
    "refund at filing": "refund_at_filing",
    "applied to next year": "applied_to_next_year",
    "penalties + interest": "penalties_interest",
    "irs changes after filing": "irs_changes",
    "net paid for the year": "net_paid",
    "prep fee": "prep_fee",
}

_WAGE_COLUMNS = ("wages_primary", "wages_spouse")


# %%
# Cells #


def _heading(cell: str) -> str:
    """A heading as it is matched: lowercased, without its trailing remark."""
    return _REMARK_RE.sub("", cell.strip()).lower()


def _number(cell: str, what: str) -> Decimal | None:
    """A cell as a number; None when blank.

    Reads the unformatted value a capture holds ('1234.5', '2.9e-11') and the
    formatted one a hand export holds ('$1,234.50', '(35.00)', '22%'). A
    percentage comes back as a fraction.
    """
    text = cell.strip()
    if not text:
        return None
    negative = text.startswith("(") and text.endswith(")")
    percent = text.endswith("%")
    cleaned = text.strip("()%").replace("$", "").replace(",", "").strip()
    try:
        value = Decimal(cleaned)
    except InvalidOperation:
        raise ValueError(f"{what}: {cell!r} is not a number") from None
    if not value.is_finite():
        raise ValueError(f"{what}: {cell!r} is not a number")
    if negative:
        value = -value
    return value / 100 if percent else value


def _money(cell: str, what: str) -> Decimal | None:
    """A cell as dollars and cents; None when blank."""
    value = _number(cell, what)
    if value is None:
        return None
    # Adding zero turns the -0.00 a rounded float remainder leaves into 0.00.
    return value.quantize(_CENT, rounding=ROUND_HALF_UP) + Decimal("0.00")


def _rate(cell: str, what: str) -> Decimal | None:
    """A cell as a rate between 0 and 1; None when blank."""
    value = _number(cell, what)
    if value is None:
        return None
    if not 0 <= value <= 1:
        raise ValueError(f"{what}: {cell!r} is not a rate (0.22 or 22%)")
    return value.quantize(_RATE, rounding=ROUND_HALF_UP)


def _text(cell: str) -> str | None:
    """A cell as text; None when blank."""
    return cell.strip() or None


# %%
# Layout #


def _column_positions(header: list[str]) -> dict[str, int]:
    """tax_returns column -> position in the row, read from the headings.

    Raises when a heading the table needs is missing or appears twice, or when
    the wage headings are not exactly two.
    """
    wanted = {_YEAR_HEADING: "tax_year", _BRACKET_HEADING: "tax_bracket", **_TEXT_COLUMNS, **_MONEY_COLUMNS}
    seen: dict[str, int] = {}
    wage_positions: list[int] = []
    for position, cell in enumerate(header):
        heading = _heading(cell)
        if _WAGES_RE.match(heading):
            wage_positions.append(position)
        elif heading in wanted:
            # Headings the table does not read (the rate columns the tab
            # computes) may repeat once their remarks are dropped; these may not.
            if heading in seen:
                raise ValueError(f"heading {cell.strip()!r} appears twice")
            seen[heading] = position

    missing = sorted(heading for heading in wanted if heading not in seen)
    if missing:
        raise ValueError(f"headings missing from the first row: {', '.join(missing)}")
    if len(wage_positions) != len(_WAGE_COLUMNS):
        raise ValueError(
            f"expected {len(_WAGE_COLUMNS)} headings ending in 'W-2 Wages', found {len(wage_positions)}"
        )
    positions = {column: seen[heading] for heading, column in wanted.items()}
    positions.update(zip(_WAGE_COLUMNS, wage_positions))
    return positions


def _check_sum(row: dict[str, Any], parts: tuple[str, ...], total: str, label: str) -> None:
    """Raise when every part and the total are stated and they disagree."""
    values = [row[name] for name in parts]
    if row[total] is None or any(value is None for value in values):
        return
    if abs(sum(values) - row[total]) > _SUM_TOLERANCE:
        raise ValueError(
            f"{label}: {' + '.join(parts)} = {sum(values)} but {total} = {row[total]}"
        )


def _is_projection(filed: str | None, prepared_by: str | None) -> bool:
    """True for the year still running: no return has been filed for it."""
    return (filed or "").lower().startswith("due") or (prepared_by or "").lower().startswith("not filed")


# %%
# Parser #


def parse_tab_csv(content: bytes, ctx: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Parse one capture of the tax history tab into tax_returns rows."""
    table = list(csv.reader(io.StringIO(content.decode("utf-8-sig"))))
    if not table:
        raise ValueError("the capture is empty")
    positions = _column_positions(table[0])

    def cell(cells: list[str], column: str) -> str:
        position = positions[column]
        return cells[position] if position < len(cells) else ""

    rows: list[dict[str, Any]] = []
    keys: set[tuple[int, str]] = set()
    for cells in table[1:]:
        year_match = _YEAR_RE.match(cell(cells, "tax_year").strip())
        if year_match is None:
            break
        tax_year = int(year_match.group(1))
        label = f"tax year {tax_year}"

        row: dict[str, Any] = {"provider": ctx["provider"], "tax_year": tax_year}
        for column in _TEXT_COLUMNS.values():
            row[column] = _text(cell(cells, column))
        if row["filer"] is None:
            raise ValueError(f"{label}: the Return cell is blank, so the row has no key")
        label = f"{label} ({row['filer']})"
        if (tax_year, row["filer"]) in keys:
            raise ValueError(f"{label}: the return appears twice")
        keys.add((tax_year, row["filer"]))

        filed_date = _FILED_DATE_RE.match(row["filed"] or "")
        try:
            row["filed_date"] = date(*(int(part) for part in filed_date.groups())) if filed_date else None
        except ValueError:
            raise ValueError(f"{label} filed: {row['filed']!r} does not start with a real date") from None
        row["is_projection"] = _is_projection(row["filed"], row["prepared_by"])
        for column in (*_WAGE_COLUMNS, *_MONEY_COLUMNS.values()):
            row[column] = _money(cell(cells, column), f"{label} {column}")
        row["tax_bracket"] = _rate(cell(cells, "tax_bracket"), f"{label} tax_bracket")

        _check_sum(row, ("wages_primary", "wages_spouse", "business_net_profit", "other_income"), "gross_income", label)
        _check_sum(row, ("income_tax", "other_taxes"), "total_tax", label)
        rows.append(row)

    if not rows:
        raise ValueError("no return rows: the row under the headings does not start with a tax year")
    return {"tax_returns": rows}


# %%
