"""Tax history tab: the capture, its parser, and the tax_returns upsert."""

import datetime as dt
import importlib
import os
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import select

import db
import ingest_raw
import parse_raw
import purge_raw
import raw_store
import tax_capture
import tax_store
import user_paths
from providers import get_parser, tax_returns


# %%
# Synthetic fixtures (made-up people, preparers and amounts) #

CTX: dict[str, Any] = {"provider": "tax_returns", "account_id": None}

HEADINGS = [
    "Tax Year",
    "Return",
    "Filing Status",
    "Prepared By",
    "Filed",
    "Alex W-2 Wages",
    "Sam W-2 Wages",
    "Business Net Profit",
    "Other Income",
    "Gross Income",
    "Adj Gross Income",
    "Deductions",
    "Taxable Income",
    "Tax Bracket",
    "Nonrefundable Credits (already off Income Tax)",
    "Income Tax (after credits)",
    "Self-Employment + Other Taxes",
    "Tax Due (Total Tax)",
    "Eff Tax Rate (of Gross Income)",
    "Eff Tax Rate (of AGI)",
    "Tax Withheld",
    "Estimated + Other Payments",
    "Refundable Credits",
    "Amount Owed at Filing",
    "Refund at Filing",
    "Applied to Next Year",
    "Penalties + Interest",
    "IRS Changes After Filing",
    "Net Paid for the Year",
    "Prep Fee",
    "Income Sources",
    "What Happened",
    "Source Document",
]

FILED: dict[str, Any] = {
    "Tax Year": 2001,
    "Return": "Joint",
    "Filing Status": "Married filing jointly",
    "Prepared By": "Example Tax Office",
    "Filed": "2002-03-04, on extension",
    "Alex W-2 Wages": 50000,
    "Sam W-2 Wages": 30000,
    "Business Net Profit": 20000.5,
    "Other Income": 2.9103830456733704e-11,
    "Gross Income": 100000.5,
    "Adj Gross Income": 98000.5,
    "Deductions": 24000,
    "Taxable Income": 74000.5,
    "Tax Bracket": 0.22,
    "Nonrefundable Credits (already off Income Tax)": 0,
    "Income Tax (after credits)": 9000,
    "Self-Employment + Other Taxes": 2826,
    "Tax Due (Total Tax)": 11826,
    "Eff Tax Rate (of Gross Income)": 0.118,
    "Eff Tax Rate (of AGI)": 0.121,
    "Tax Withheld": 8000,
    "Estimated + Other Payments": 0,
    "Refundable Credits": 0,
    "Amount Owed at Filing": 3826,
    "Refund at Filing": 0,
    "Applied to Next Year": 0,
    "Penalties + Interest": 12.345,
    "IRS Changes After Filing": -40,
    "Net Paid for the Year": 11798.35,
    "Prep Fee": "",
    "Income Sources": "Two W-2s and a side business",
    "What Happened": "Owed at filing",
    "Source Document": "2001/return.pdf",
}

PROJECTED: dict[str, Any] = {
    **FILED,
    "Tax Year": 2002,
    "Prepared By": "Not filed yet",
    "Filed": "Due April 15, 2003",
    "Prep Fee": "",
}


def _tab(*returns: dict[str, Any], headings: list[str] | None = None, below: list[list[Any]] | None = None) -> bytes:
    """A capture as tax_capture writes it: headings, the returns, a blank row, then whatever is below."""
    headings = headings or HEADINGS
    values = [headings, *([row.get(heading, "") for heading in headings] for row in returns), []]
    values += below if below is not None else [["2026 projection", "", "", "", "", 123.45], ["2099", "a note"]]
    return tax_capture.render_csv(values)


def _parse(*returns: dict[str, Any], **kwargs: Any) -> list[dict[str, Any]]:
    return tax_returns.parse_tab_csv(_tab(*returns, **kwargs), CTX)["tax_returns"]


# %%
# Classification and routing #


def test_capture_classifies_and_routes() -> None:
    name = "tax_returns_sheet_tab_captured20020304.csv"
    assert ingest_raw.classify(name) == ("csv_export", dt.date(2002, 3, 1))
    assert ingest_raw.classify("tax_returns_sheet_tab_captured20020304_02.csv") == ("csv_export", dt.date(2002, 3, 1))
    assert get_parser("tax_returns", "csv_export", name)[0] is tax_returns.parse_tab_csv


# %%
# Parser #


def test_filed_return() -> None:
    (row,) = _parse(FILED)
    assert row["provider"] == "tax_returns"
    assert (row["tax_year"], row["filer"]) == (2001, "Joint")
    assert row["filed"] == "2002-03-04, on extension"
    assert row["filed_date"] == dt.date(2002, 3, 4)
    assert row["is_projection"] is False
    assert (row["wages_primary"], row["wages_spouse"]) == (Decimal("50000.00"), Decimal("30000.00"))
    assert row["business_net_profit"] == Decimal("20000.50")
    assert row["tax_bracket"] == Decimal("0.2200")
    assert row["total_tax"] == Decimal("11826.00")
    assert row["irs_changes"] == Decimal("-40.00")
    assert row["notes"] == "Owed at filing"


def test_amounts_round_to_the_cent_and_a_float_remainder_is_zero() -> None:
    (row,) = _parse(FILED)
    assert row["penalties_interest"] == Decimal("12.35")
    assert str(row["other_income"]) == "0.00"


def test_a_blank_cell_is_null_not_zero() -> None:
    (row,) = _parse(FILED)
    assert row["prep_fee"] is None
    assert row["refund_at_filing"] == Decimal("0.00")


def test_projection_row_is_flagged_and_has_no_filed_date() -> None:
    rows = _parse(FILED, PROJECTED)
    assert [row["is_projection"] for row in rows] == [False, True]
    assert rows[1]["filed_date"] is None


def test_rows_below_the_first_blank_row_are_not_read() -> None:
    assert [row["tax_year"] for row in _parse(FILED, PROJECTED)] == [2001, 2002]


def test_two_returns_in_one_year_are_two_rows() -> None:
    rows = _parse({**FILED, "Return": "Alex"}, {**FILED, "Return": "Sam"})
    assert [(row["tax_year"], row["filer"]) for row in rows] == [(2001, "Alex"), (2001, "Sam")]


def test_columns_are_found_by_heading_not_position() -> None:
    (row,) = _parse(FILED, headings=list(reversed(HEADINGS)))
    assert row["total_tax"] == Decimal("11826.00")
    # Reversed, the other wage column comes first, so it is the primary one.
    assert row["wages_primary"] == Decimal("30000.00")


def test_formatted_cells_parse_too() -> None:
    formatted = {
        **FILED,
        "Tax Bracket": "22%",
        "Tax Due (Total Tax)": "$11,826.00",
        "IRS Changes After Filing": "(40.00)",
        "Amount Owed at Filing": "$3,826",
    }
    (row,) = _parse(formatted)
    assert row["tax_bracket"] == Decimal("0.2200")
    assert row["total_tax"] == Decimal("11826.00")
    assert row["irs_changes"] == Decimal("-40.00")
    assert row["owed_at_filing"] == Decimal("3826.00")


def test_missing_heading_raises() -> None:
    headings = [heading for heading in HEADINGS if heading != "Tax Withheld"]
    with pytest.raises(ValueError, match="tax withheld"):
        _parse(FILED, headings=headings)


def test_a_third_wage_column_raises() -> None:
    with pytest.raises(ValueError, match="W-2 Wages"):
        _parse(FILED, headings=[*HEADINGS, "Pat W-2 Wages"])


def test_parts_that_do_not_sum_to_the_total_raise() -> None:
    with pytest.raises(ValueError, match="tax year 2001 .*total_tax"):
        _parse({**FILED, "Tax Due (Total Tax)": 12000})
    with pytest.raises(ValueError, match="tax year 2001 .*gross_income"):
        _parse({**FILED, "Gross Income": 90000})


def test_a_return_listed_twice_raises() -> None:
    with pytest.raises(ValueError, match="appears twice"):
        _parse(FILED, FILED)


def test_a_blank_return_cell_raises() -> None:
    with pytest.raises(ValueError, match="Return cell is blank"):
        _parse({**FILED, "Return": ""})


def test_a_cell_that_is_not_a_number_raises() -> None:
    with pytest.raises(ValueError, match="not a number"):
        _parse({**FILED, "Tax Withheld": "about 8k"})


def test_a_filed_date_that_is_not_a_date_names_the_row() -> None:
    with pytest.raises(ValueError, match="tax year 2001 .*real date"):
        _parse({**FILED, "Filed": "2002-14-04"})


def test_a_tab_with_no_returns_raises() -> None:
    with pytest.raises(ValueError, match="no return rows"):
        _parse()


# %%
# Capture #


def _write(folder: Any, name: str, content: bytes) -> None:
    with open(os.path.join(str(folder), name), "wb") as handle:
        handle.write(content)


def test_same_day_captures_are_numbered_in_capture_order(tmp_path: Any) -> None:
    day = dt.date(2002, 3, 4)
    names = []
    for _ in range(3):
        path = tax_capture.next_capture_path(str(tmp_path), day)
        names.append(os.path.basename(path))
        _write(tmp_path, names[-1], b"x")
    assert names == [
        "tax_returns_sheet_tab_captured20020304.csv",
        "tax_returns_sheet_tab_captured20020304_02.csv",
        "tax_returns_sheet_tab_captured20020304_03.csv",
    ]
    # Ingest takes files in name order and parse replays them in that order.
    next_day = os.path.basename(tax_capture.next_capture_path(str(tmp_path), dt.date(2002, 3, 5)))
    assert sorted([*names, next_day]) == [*names, next_day]
    assert tax_capture.held_captures(str(tmp_path)) == names


def test_matching_capture_is_the_newest_with_those_bytes(tmp_path: Any) -> None:
    first, second = _tab(FILED), _tab(FILED, PROJECTED)
    assert tax_capture.matching_capture(first, str(tmp_path)) is None
    _write(tmp_path, "tax_returns_sheet_tab_captured20020304.csv", first)
    _write(tmp_path, "tax_returns_sheet_tab_captured20020305.csv", second)
    assert tax_capture.matching_capture(first, str(tmp_path)) == "tax_returns_sheet_tab_captured20020304.csv"
    assert tax_capture.matching_capture(second, str(tmp_path)) == "tax_returns_sheet_tab_captured20020305.csv"
    assert tax_capture.matching_capture(b"other", str(tmp_path)) is None


def test_capture_main_writes_once_then_reports_unchanged(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    values = [HEADINGS, [FILED[heading] for heading in HEADINGS]]
    monkeypatch.setattr(tax_capture, "load_entry", lambda: {"workbook": "w", "tab": "t", "raw_dir": str(tmp_path)})
    monkeypatch.setattr(tax_capture, "read_tab", lambda workbook, tab: values)

    assert tax_capture.main(["--dry-run"]) == 0
    assert os.listdir(tmp_path) == []
    assert tax_capture.main([]) == 0
    assert len(os.listdir(tmp_path)) == 1
    assert tax_capture.main([]) == 0
    assert len(os.listdir(tmp_path)) == 1
    out = capsys.readouterr().out
    assert "1 returns, tax years 2001 to 2001" in out
    assert "unchanged since" in out
    # Years only: no amount reaches the log.
    assert "11826" not in out


def test_a_tab_put_back_to_an_older_capture_is_not_called_unchanged(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Those bytes are already held, so they could never land again as the newest."""
    state = {"values": [HEADINGS, [FILED[heading] for heading in HEADINGS]]}
    monkeypatch.setattr(tax_capture, "load_entry", lambda: {"workbook": "w", "tab": "t", "raw_dir": str(tmp_path)})
    monkeypatch.setattr(tax_capture, "read_tab", lambda workbook, tab: state["values"])
    assert tax_capture.main([]) == 0
    older = state["values"]
    state["values"] = [HEADINGS, [{**FILED, "Tax Withheld": 8100}[heading] for heading in HEADINGS]]
    assert tax_capture.main([]) == 0
    assert len(os.listdir(tmp_path)) == 2
    state["values"] = older
    assert tax_capture.main([]) == 1
    assert len(os.listdir(tmp_path)) == 2
    captured = capsys.readouterr()
    assert "is back to what" in captured.err
    assert "unchanged since" not in captured.out


def test_capture_main_refuses_a_tab_that_does_not_parse(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    values = [HEADINGS, [{**FILED, "Return": ""}[heading] for heading in HEADINGS]]
    monkeypatch.setattr(tax_capture, "load_entry", lambda: {"workbook": "w", "tab": "t", "raw_dir": str(tmp_path)})
    monkeypatch.setattr(tax_capture, "read_tab", lambda workbook, tab: values)
    assert tax_capture.main([]) == 1
    assert os.listdir(tmp_path) == []


def test_entry_without_its_keys_is_setup_incomplete(tmp_path: Any) -> None:
    path = tmp_path / "providers.local.yaml"
    path.write_text("tax_returns:\n  workbook: w\n  tab: ''\n", encoding="utf-8")
    with pytest.raises(user_paths.SetupIncomplete, match="tab, raw_dir"):
        tax_capture.load_entry(str(path))
    path.write_text("tax_returns:\n  workbook: w\n  tab: t\n  raw_dir: captures\n", encoding="utf-8")
    assert tax_capture.load_entry(str(path)) == {"workbook": "w", "tab": "t", "raw_dir": "captures"}


# %%
# Store and landing #


@pytest.fixture()
def engine(tmp_path: Any) -> Any:
    """Engine on a throwaway SQLite file, with CFC_DB_SCHEMA forced off."""
    saved = {name: os.environ.get(name) for name in ("CFC_DATABASE_URL", "CFC_DB_SCHEMA")}
    os.environ["CFC_DATABASE_URL"] = f"sqlite:///{tmp_path / 'tax_returns_test.db'}"
    os.environ["CFC_DB_SCHEMA"] = ""
    try:
        importlib.reload(db)
        eng = db.get_engine()
        db.create_tables(eng)
        yield eng
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        importlib.reload(db)


def _stamped(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{**row, "raw_document_id": None, "parser_version": tax_returns.PARSER_VERSION} for row in rows]


def test_reparsing_is_idempotent_and_a_corrected_cell_overwrites(engine: Any) -> None:
    tax_store.upsert_tax_returns(engine, _stamped(_parse(FILED, PROJECTED)))
    tax_store.upsert_tax_returns(engine, _stamped(_parse(FILED, PROJECTED)))
    # The projection is replaced by the filed return, and a cell is blanked.
    filed_now = {**PROJECTED, "Prepared By": "Example Tax Office", "Filed": "2003-04-01", "Tax Withheld": ""}
    tax_store.upsert_tax_returns(engine, _stamped(_parse(FILED, filed_now)))
    with engine.connect() as conn:
        rows = conn.execute(select(db.tax_returns).order_by(db.tax_returns.c.tax_year)).mappings().all()
    assert [row["tax_year"] for row in rows] == [2001, 2002]
    assert rows[1]["is_projection"] is False
    assert rows[1]["filed_date"] == dt.date(2003, 4, 1)
    assert rows[1]["tax_withheld"] is None


def test_two_captures_of_one_day_ingested_together_end_on_the_later_one(
    engine: Any, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = tmp_path / "providers.local.yaml"
    config.write_text("tax_returns:\n  workbook: w\n  tab: t\n  raw_dir: captures\n", encoding="utf-8")
    monkeypatch.setattr(parse_raw, "PROVIDERS_YAML_PATH", str(config))
    folder = tmp_path / "captures"
    folder.mkdir()
    day = dt.date(2002, 3, 4)
    for withheld in (8000, 8100, 8200):
        path = tax_capture.next_capture_path(str(folder), day)
        with open(path, "wb") as handle:
            handle.write(_tab({**FILED, "Tax Withheld": withheld}))
    assert ingest_raw.main(["--provider", "tax_returns", str(folder)]) == 0
    assert parse_raw.main(["--provider", "tax_returns", "--no-forecast"]) == 0
    assert parse_raw.main(["--provider", "tax_returns", "--status", "all", "--no-forecast"]) == 0
    with engine.connect() as conn:
        assert conn.execute(select(db.tax_returns.c.tax_withheld)).scalar_one() == Decimal("8200.00")


def test_a_purge_refuses_a_capture_rows_were_parsed_from(engine: Any) -> None:
    result = raw_store.ingest_bytes(
        engine,
        provider="tax_returns",
        doc_type="csv_export",
        source="manual",
        content=_tab(FILED),
        original_name="tax_returns_sheet_tab_captured20020304.csv",
    )
    rows = [{**row, "raw_document_id": result["id"], "parser_version": "t"} for row in _parse(FILED)]
    tax_store.upsert_tax_returns(engine, rows)
    assert purge_raw.dependents(engine, [result["id"]]) == {"tax_returns": 1}


def test_a_capture_lands_through_parse_raw(engine: Any, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """The provider needs no account_number: its entry carries none."""
    config = tmp_path / "providers.local.yaml"
    config.write_text("tax_returns:\n  workbook: w\n  tab: t\n  raw_dir: captures\n", encoding="utf-8")
    monkeypatch.setattr(parse_raw, "PROVIDERS_YAML_PATH", str(config))
    name = "tax_returns_sheet_tab_captured20020304.csv"
    doc_type, period_hint = ingest_raw.classify(name)
    raw_store.ingest_bytes(
        engine,
        provider="tax_returns",
        doc_type=doc_type,
        source="manual",
        content=_tab(FILED, PROJECTED),
        original_name=name,
        mime="text/csv",
        period_hint=period_hint,
    )
    assert parse_raw.main(["--provider", "tax_returns", "--dry-run"]) == 0
    with engine.connect() as conn:
        assert conn.execute(select(db.tax_returns)).all() == []
    assert parse_raw.main(["--provider", "tax_returns", "--no-forecast"]) == 0
    assert parse_raw.main(["--provider", "tax_returns", "--status", "all", "--no-forecast"]) == 0
    with engine.connect() as conn:
        rows = conn.execute(select(db.tax_returns).order_by(db.tax_returns.c.tax_year)).mappings().all()
    assert [(row["tax_year"], row["is_projection"]) for row in rows] == [(2001, False), (2002, True)]
    assert all(row["raw_document_id"] is not None for row in rows)
    assert {row["parser_version"] for row in rows} == {tax_returns.PARSER_VERSION}


# %%
