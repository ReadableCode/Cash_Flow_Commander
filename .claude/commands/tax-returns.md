---
description: "Income tax history. Capture the tax history tab of the workbook verbatim, land it into tax_returns, check the taxes dashboard"
---

# /tax-returns: income tax history run

The source is not a portal. It is a tab of the user's own workbook, kept by
hand from the filed returns: one row per return, then one row for the year
still running (a projection). The deliverable is one `tax_returns` row per
return and the taxes dashboard that reads them.

Personal values (the workbook and tab names, paths) never go in this file.
They live in the `tax_returns` entry of `providers.local.yaml`.

Run this after the tab changes: a return was filed, a figure was corrected, or
the projection was updated. `/cfc-update` does not run it.

## 0. Orient

- Read `docs/LANDING.md` for repo conventions.
- Load the `tax_returns` entry from `providers.local.yaml`: `workbook`, `tab`,
  `raw_dir`, `notes`. There is no `account_number`: a return belongs to no
  account.
- **STOP if the entry is absent** or a key is blank. `template_providers.yaml`
  shows its shape.

Sink: `tax_returns`, one row per return, keyed on the tax year and who filed
(the tab's Return cell). A year a couple filed apart holds one row each.

## 1. The tab's layout

As last observed 2026-12-31.

- Row 1 is the headings. The parser finds columns by heading, not position,
  and ignores a heading's trailing remark in parentheses.
- Headings it needs: Tax Year, Return, Filing Status, Prepared By, Filed,
  Business Net Profit, Other Income, Gross Income, Adj Gross Income,
  Deductions, Taxable Income, Tax Bracket, Nonrefundable Credits, Income Tax,
  Self-Employment + Other Taxes, Tax Due, Tax Withheld, Estimated + Other
  Payments, Refundable Credits, Amount Owed at Filing, Refund at Filing,
  Applied to Next Year, Penalties + Interest, IRS Changes After Filing, Net
  Paid for the Year, Prep Fee, Income Sources, What Happened, Source Document.
- Exactly two headings end in "W-2 Wages". The first is stored as
  `wages_primary`, the second as `wages_spouse`.
- The returns start in row 2, each beginning with a four-digit tax year. The
  first row that does not start with one ends them. Whatever the tab keeps
  below that (a projection worksheet, notes) is captured but not parsed.
- A row is a projection when its Filed cell starts with "Due" or its Prepared
  By cell starts with "Not filed". When the return is filed, edit that row in
  place: the parsed row is replaced on the next run.
- A blank cell lands as NULL, never zero.
- On a row where every part and the total are filled in, the four income
  columns must add up to Gross Income, and Income Tax plus Self-Employment +
  Other Taxes to Tax Due, each within a dollar. A row that does not is an
  error naming the year. A row with a blank part is not checked. Fix the tab,
  never the parsed row.

## 2. Capture

```sh
uv run python src/tax_capture.py --dry-run
uv run python src/tax_capture.py
```

- Reads the whole tab through the workbook's service account (the same access
  the forecast publishes with) and writes it into `raw_dir` as
  `tax_returns_sheet_tab_captured<YYYYMMDD>.csv`, cell values unformatted, so
  a number keeps its cents whatever the cell's format shows.
- A tab that has not changed since the newest capture in `raw_dir` writes
  nothing. A later capture on the same day gets `_02`, `_03`, so the names
  sort in capture order. Captures are never overwritten.
- A tab put back to what an older capture holds is refused with exit 1: those
  bytes are already held, so they cannot land again as the newest. Change any
  cell (a note below the returns will do) and capture again.
- A tab the parser cannot read is reported and not captured.
- The success line names tax years only. An error names the row and the
  figures that disagree, so it can show amounts.

## 3. Land it

```sh
uv run python src/ingest_raw.py --provider tax_returns --dry-run <raw_dir>
uv run python src/ingest_raw.py --provider tax_returns <raw_dir>
uv run python src/parse_raw.py --provider tax_returns
```

Each capture classifies as `csv_export`. Every capture restates every return,
so the rows upsert. Ingest takes the captures in name order and parse replays
them in that order, so the capture that sorts last wins; always ingest the
whole `raw_dir`, never one file out of order.

A return removed from the tab stays in `tax_returns`, and so does the old row
when a Tax Year or Return cell is corrected. Nothing reports it by itself, and
a stale row for a later year becomes the dashboard's newest year. Section 5
has the query that finds them; report what it returns and let the user decide.

On a parse error fix `src/providers/tax_returns.py`, bump `PARSER_VERSION`,
and reprocess with `--status all`; never edit rows.

## 4. Dashboard

`deploy/grafana/taxes.json` (uid `cfc-taxes`): for the newest tax year, what
is owed at filing, total tax, effective rate, what is paid in so far, the
share of business profit to hold back and next year's quarterly estimate; per
tax year, income by source, tax by type, effective rate and bracket, taxed
and untaxed income, tax against what was paid in, what was owed or refunded,
penalties and preparation fees; and from the bank transactions, what was paid
to the IRS by month and by calendar year (every bank row whose description
starts with `IRS`).

```sh
uv run python deploy/grafana_sync.py verify cfc-taxes
```

## 5. Report and verify

Summarize: returns landed (count, first and last tax year), which year is the
projection, ingested/deduped counts, anomalies. Amounts stay out of the
report unless the user asks.

- [ ] re-run capture: `unchanged since ...`, nothing written
- [ ] re-run ingest: 100% dedup, zero new rows
- [ ] `parse_raw.py` reports zero errored and zero no_parser
- [ ] the newest year's total tax and amount owed in `tax_returns` match the
      tab
- [ ] no row is left from a return the tab no longer holds. This returns
      nothing: `SELECT tax_year, filer FROM cash_flow_commander.tax_returns
      WHERE raw_document_id <> (SELECT max(raw_document_id) FROM
      cash_flow_commander.tax_returns)`
- [ ] `grafana_sync.py verify cfc-taxes` passes

## Keeping this command current

When the tab's layout changes, fix this file and date the section.
User-specific facts go in the `notes` of `providers.local.yaml`. Tell the
user what changed. **Do not commit**: they review and commit.
