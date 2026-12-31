# Expected Transactions

The bills, paychecks, and transfers we KNOW are coming, and which real
transactions turned out to be them. This replaces the manual step of typing
`Amount_Paid` / `Date_Paid` into the Our_Cash sheet.

## The three tables

```
expected_series       the obligation      ('Mortgage', monthly on the 6th, -2294)
expected_occurrences  one instance of it  (the Sept 6 mortgage payment)
expected_matches      occurrence -> real transaction(s), chosen by a person
```

These are **human-authored source of truth**, like `raw_documents` and unlike
the `transactions` projection. The never-hand-edit rule does not apply here;
the never-automatically-edit rule does. Nothing automated may modify or delete
a row a person wrote.

## Rules that keep history true

- **Schedules:** monthly, yearly, biweekly, every_x_days, every_x_months,
  and `once`, which never generates — a true one-shot whose date is entered
  directly. A bill on a sloppy real-world schedule is still just monthly;
  the per-occurrence amount override and wide date windows absorb the slop.
- **Series are append-only.** Switching electric companies, a price change, a
  new card — close the old series (`active_until`) and add a new one,
  optionally linked via `replaces_series_id`. Old matches keep pointing at the
  old series forever. Overlapping series are fine. The TUI has no edit action
  on purpose.
- **Paid status is derived, never stored.** An occurrence is paid when its
  active matches resolve against live `transactions` rows AND their net moves
  the expected direction. A restated transaction (`sync_capture` prunes and
  re-inserts) makes the match stop resolving → status `broken`. A payment plus
  its reversal nets to zero → status `net_zero`. Both come back to the pairing
  queue by themselves.
- **Matching is suggest-then-confirm.** `expected_suggest` ranks candidates;
  only a person confirming in the TUI or on the board creates a match. The
  confirmed matches are the only teacher, read fresh on every call
  (`expected_store.get_match_history_df`): from a series' last twelve paid
  occurrences the ranking learns who gets paid (the payee words of the
  descriptions), on which days around the due date, for which amounts,
  which way the money moves, how many transactions pay one occurrence, and
  which other series it splits a payment with. A series that replaces
  another shares one profile with it, so it is known from its first
  occurrence; until it has a payment of its own it is also scored by its
  own row alone, taking the better reading, and inherited history lists and
  orders its candidates but never makes the pick by itself. The board ranks
  every occurrence at once (`suggest_for_board`), so two occurrences are not
  both offered one transaction (where two periods of one bill score a
  transaction alike and the day speaks for neither, the older unpaid period
  gets it), and marks a **pick** only when one
  transaction is clearly it: the occurrence is due, the row is posted, the
  description identifies the payee, some amount signal fired for a series
  whose amounts repeat (so not a price change beyond the tolerance), and
  nothing else comes close. Every suggestion carries its
  reason in words. A transaction that is already paired is offered again
  only where a second claim is possible: to the other series of a learned
  split, or to a second occurrence of the same series when what the
  first claim left is that occurrence's amount, and only until the stated
  shares add up. One payment for several occurrences of a series is the
  expected amounts of two or three open occurrences next to each other
  added up (or two or three times one amount). It is suggested to each
  of them with its share, its own expected amount, and the board pairs
  that share, not the whole transaction. Its day is judged from the
  latest of them it is near, since it is late for the older ones. It is
  a pick only when it is a sound payment of each of them and its
  description names the series or reads like three or more of its past
  payments. Paired whole
  to the first of them instead, it teaches that series a double amount;
  the next one is still offered its share and the board splits the
  whole claim. A paid occurrence is still ranked while it holds fewer
  transactions than its series usually takes, and a payoff with one leg
  paired is offered only the other leg of that one (on a broken payoff, of
  the leg whose transaction is still there). The TUI ranks one
  occurrence at a time (`suggest_for_occurrence`) from the same history and
  series table: the same scoring, with no contention and no picks. A card
  payoff's
  expected amount is a placeholder (the minimum payment, never what is
  paid), so for transfer series the ranking ignores amount entirely and
  scores what identifies a payoff: it sits on the series' bank or card
  account moving the right way, the memo names the card, the series'
  match_pattern hits, and the other leg (equal, opposite, other account)
  posts within a few days. That last signal is what tells apart Chase's
  identically worded autopays to different cards. A transaction that
  merely looks like your mortgage (a friend's mortgage at the same company)
  can never attach itself — pair it to its own series instead.
- **A pending bank row cannot be paired.** A bank export carries same-day
  activity before it posts, with no balance and a description the bank
  rewrites on posting. A match stores the description, so one made on the
  pending row would go `broken` when the row posts. Both front ends refuse
  the pair (`expected_store.refuse_pending_transaction`); the board shows the
  row dimmed with a `pending` badge. Card rows never carry a balance and are
  not affected.
- **One transaction belongs to one occurrence — unless every claim states its
  share.** One occurrence may hold many transactions (two gym charges, split
  tax payments, both legs of a card payoff). The reverse — one bill paying
  several expected items, like the mortgage payment that also covers the PMI
  line — is a *split*: each match carries a `matched_amount`, and a whole-
  transaction claim can never coexist with a split, so nothing double-counts.
  A double payment covering next month too: match it here, skip next month's
  occurrence with a note.
- **Transfers are captured, not double-counted.** A card-payoff series has
  `is_transfer` and a `transfer_account_id`; its occurrence matches both legs
  (-X from the bank, +X on the card). Only the cash leg counts toward the paid
  net; the card purchases themselves remain the real expenses.

## Daily use

```
uv run python src/cfc_tui.py        # one app: pairing + forecast, t = transactions, e = series
uv run python src/pairing_web.py    # the pairing board: two columns in the browser, drag to pair
uv run python src/expected_checks.py     # broken / past-due / net-zero / drift report
uv run python src/expected_discover.py   # recurring transactions no series accounts for
uv run python src/expected_forecast.py   # cash forecast preview; --publish writes the sheet
```

The forecast replaced the sheet's manual half: future balance = the anchor
account's newest bank-export running balance + every unpaid, unskipped
occurrence forward. The sheet's Transactions_Report is a rendered output now
— paid rows show their matched actuals, nobody types Amount_Paid again.

The forecast also rebuilds `forecast_days`, one row per future day, for the
`cfc-cash-forecast` Grafana dashboard (`deploy/grafana/cash_forecast.json`).
Within a day the order money moves is unknowable, so the projection assumes
the worst: every outflow leaves before any inflow arrives. `trough_balance`
is that worst moment — the number that flags a bounce a same-day paycheck
would otherwise hide — and `end_balance` is where the day closes.
`forecast_days` is also rebuilt once, without a forecast run, each time its
inputs change: when the pairing board or the TUI exits, and at the end of
every real `parse_raw` run (so after every landing, which moves the anchor).
The dashboard never waits on a manual run.

## Balance anchors

- **Bank accounts (checking, savings):** Chase bank exports carry a running
  balance on every row, so the newest balance-bearing transaction IS the
  current balance. This is the forecast anchor
  (`our_cash.forecast_anchor_account` in providers.local.yaml).
- **Chase credit cards:** card CSVs carry no balance column. The agreed
  future approach, when card balances matter: a small `balance_anchors`
  table holding one manually-recorded statement balance per card, then
  balance = anchor + sum of held transactions since — accurate forever
  after one entry, drift-checkable against statements.
- **External accounts** (other cards, loans): no transactions held; the
  Account_Date_Balances sheet remains their manual entry point until their
  sources are onboarded.

In the pairing screen's match view: space claims a whole transaction, x claims
a stated share of one (splits). Closing a series deletes its untouched
generated future occurrences; matched, skipped, or hand-added ones survive.

The pairing board (`pairing_web.py`) is the same pairing with lines instead
of a list: occurrences on the left, transactions on the right, one date axis,
every active match drawn across the gutter. Drag a row to a row on the other
side and confirm whole-or-share; the match is written on Enter, and the
board redraws from the database, so what is on screen is always what is
stored. Unpairing voids the line, skipping a bill (with a note) marks its
occurrence skipped, and undo is the inverse write. Every match line is one
color and there is no "late" state: companies draft when they draft, so an
unpaid bill past its date is just unpaid. It runs from the CLI on localhost
and exits when the tab closes. Same store, same rules: a suggestion is only
a dashed line until a person confirms it. Each open bill's pick is always
drawn (a bold dashed line and a `pick` badge); select the bill and press
Enter, or click the line, and the usual confirm card opens with the reason.
A bill without a clear pick shows its candidates, best guess first, when it
is hovered or selected; Enter never offers those.

Occurrences are generated to a 2-year horizon by `generate_occurrences`
(idempotent; runs after the import and whenever a series is added in the TUI).

## Modules

```
src/expected_schedule.py      schedule -> due dates (pure date math)
src/expected_store.py         all reads/writes + the derived-status query
src/expected_suggest.py       candidate ranking learned from confirmed matches (pure; never writes)
src/cfc_tui.py           Textual UI: pairing + forecast, transactions, series screens
src/expected_checks.py        quiet-failure report, exit 1 on findings
src/expected_discover.py      recurring-but-unbudgeted transaction finder
src/expected_import_sheet.py  one-time import from the sheet backups
```

Personal mappings (sheet account labels -> `transactions.account_id`, transfer
counterparties) live in the `our_cash` section of `providers.local.yaml`,
never in this repo.

## The one-time import (done 2026-08-24)

Backups of the ingested tabs live in `data/sheet_backups/2026-08-24/`
(untracked). The import created series from Income_Expense (plus closed series
for names found only in report history), imported past report rows verbatim as
occurrences, and recovered matches best-effort: exact amount within ±5 days of
the sheet's `Date_Paid`, unambiguous single hit only, preferring the sheet's
autopay account. Payments predating Chase's 24-month transaction retention
were skipped with the sheet's facts preserved in `skip_note`. Everything else
was left unpaid for the pairing screen — see `import_report.csv` in the backup
dir for the row-by-row outcome.
