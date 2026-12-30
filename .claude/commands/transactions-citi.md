---
description: Citi credit-card transaction acquisition — plan the windows still needed, download each via the user's real Chrome, file verbatim, land into raw_documents
argument-hint: [optional: "full" for deferred backfill months, or "YYYY-MM" for a single month]
---

# /transactions-citi — Citi transaction run

Pull Citi credit-card transaction exports and land them in Cash Flow
Commander's raw store. **Raw-first rule:** every export is captured VERBATIM
before any parsing. `raw_documents` is the source of truth; anything derived is
a rebuildable projection.

Run this whenever you want fresh transactions. There is deliberately no
schedule: the planner works out what is still missing from what is already
landed, so running it twice in a day is cheap and running it once a quarter
still gets everything.

## 0. Orient

**This command is read from this repo's own `.claude/commands`, so the session starts in the
Cash Flow Commander checkout: the clone, or a thread worktree of it.** Every path below is
relative to the root of the checkout the session started in. Work there, and do not hardcode a
machine-specific path here.

`transaction_downloader/land.sh` locates the repo from its own path, so it can
be invoked from anywhere; the `uv run python ...` calls cannot.

- Read `docs/LANDING.md` for the landing architecture and ingest conventions.
- Read `transaction_downloader/README.md` for how coverage is tracked here and
  why it differs from `src/coverage.py`: **by requested window, not by data
  cadence**. A month you asked Citi for and got nothing back is covered; a
  month you never asked for is not, however much data surrounds it.
- Load the `citi` entry from `providers.local.yaml` (repo root, gitignored):
  `external_ids.accounts` (last-4 → label), `download_dir`, `raw_dir`,
  `data_dir`, `archive_dir`, `backfill_start`, `notes`.
- **STOP if the entry is absent.** Do not guess paths or account numbers — copy
  the `citi` block from `template_providers.yaml` into `providers.local.yaml`,
  have the user fill it in, then re-run.

## 0.1 Plan — decide what to download

```sh
uv run python transaction_downloader/plan.py --provider citi
```

Every `FETCH` line is one download to perform. Use those windows; do not invent
your own and do not re-pull everything. **One download per planner window** —
never merge windows, because the requested window is what marks a month
covered.

Overlap is free — sha256 dedup at ingest — so a window that overlaps held data
is correct and a window that misses days is not.

Argument handling for `$ARGUMENTS`:

- empty → run the plan as-is
- `full` → add `--full`, which includes months the planner deferred (a long
  backfill is chunked newest-first across runs)
- `YYYY-MM` → ignore the plan and fetch just that month, for a targeted repair

**Set `backfill_start` explicitly when the goal is "all of it".** Without it
the planner anchors history to the oldest existing capture — reasonable after a
completed first run, but a single stray capture (e.g. one filed during a live
verification) silently suppresses the whole backfill for that account. That
happened once on Chase (2026-08-22): one stray July capture made a 24-month
backfill plan look like a 2-month refresh.

## 1. Browser session — the user's REAL Chrome, one way or another

- Portal: `https://www.citi.com/` (post-login SPA lives on `online.citi.com`).
  There is no separate download page — the export lives in the Transactions
  tile of the card dashboard (§3), and deep-linking mostly 404s, so navigate
  by clicking the SPA's own links.
- **Before opening the portal, sweep Chrome for existing tabs on the same
  domain and close all but one (or all, then open fresh).** Do this FIRST,
  not after noticing trouble (`src/chrome_tab.py close --host <portal host>`):
  duplicate same-site tabs make `find` ambiguous — plus two
  tabs sharing a session can log both out when one idles into timeout.
  Verify exactly one tab remains by counting, not by assuming the close
  landed.
- **It must be the user's real Chrome profile.** The password manager lives
  there; embedded/collaborative browser panels and fresh automation profiles
  don't autofill, which forces manual credential entry — the user will reject
  that. Two pathways that work:
  - **Claude in Chrome**, when its tools are available in the session.
  - **AppleScript on macOS**, when they are not, always through
    `src/chrome_tab.py` as `transactions-chase.md` section 1 describes:
    `close --host`, then `open --profile <personal dir> --url <url>` (the
    directory name is in the user's local notes, never here), then `js` or
    `poll` with the window id, tab id and host it printed. Never hand-written
    AppleScript, never `tell app "Google Chrome" to open location`: it lands
    in whichever window is frontmost, which can be a work profile (seen
    2026-09-24 on the Elan run, where Chrome then refused JavaScript from
    Apple Events because that profile never had the toggle set). Requires the
    one-time toggle **View → Developer → Allow JavaScript from Apple Events**
    plus macOS Automation consent on first use.
  - **Off macOS** (Windows or Linux), neither AppleScript nor any osascript
    equivalent exists. If Claude in Chrome is not in the session, stop and say
    so rather than improvising an automation profile — a fresh profile has no
    password manager, which puts the user back to typing credentials. Either
    run this from a Mac, or bring Claude in Chrome into the session first.
- The user signs in themselves — **never type, store, or echo credentials**,
  and never read them out of the password manager. Hand control over for MFA
  and wait. If Citi offers "remember this device," accept it.
- **Keep exactly ONE signed-in Citi tab.** Two tabs sharing a session can log
  both out when one idles into timeout. Close extras before starting.
- **Chrome silently blocks every download after the first** until the user
  clicks Allow on the "wants to download multiple files" prompt (near the
  address bar). The tell: the portal confirms the export but no file lands.
  The permission then persists for the profile.

## 2. Popups, interstitials, and other things in the way

Bank portals insert these unpredictably, which is why this command drives a
real browser with judgment instead of a fixed selector script. Read the page
before acting on each step.

**Dismiss, never accept.** Close, "Not now", "Remind me later", "No thanks".
Never enroll in anything, never change an account setting, never accept an
offer, never dismiss a genuine security prompt — if a modal looks like it is
about security or account settings rather than marketing, stop and ask the
user. If a modal has no visible dismissal, re-navigate to the card dashboard
rather than clicking through it.

Observed at least once (2026-08-24):

- **Post-login marketing interstitial** — login lands on a "Special Offers For
  You" page (`/US/nga/offerintr-nga`), not the dashboard. Do not click
  through it; navigate to the card dashboard instead. **Intermittent**: on
  2026-09-04 login went straight to the card dashboard and no interstitial
  appeared; on 2026-09-24 it appeared again. Read where you actually landed
  rather than assuming either way. **The way out is the SPA's own home link**
  — the interstitial page has no account link, but its header carries
  `a[href="/dashboard"]` (the Citi logo, "citi-Home"); clicking it routes to
  the card dashboard in ~9s. Do not click the interstitial's "Continue" or
  "No thanks" buttons, and do not deep-link (§3, 404s). The page's content
  varies under the same URL and title: on 2026-10-13 it was a single
  promotional-APR offer ("Activate your promo rate with one click") with
  "Activate Offer", "Remind Me Later" and "No Thanks" buttons. The home link
  was there and worked the same way; no button was touched. On 2026-10-28 it
  was a personal-loan offer ("Check My Rate & Apply", "Remind Me Later", "No
  Thanks"); the home link (`aria-label="citi-Home"`) again routed to the card
  dashboard in under 10s.
- **A card-conversion notice modal** ("We're Converting Your Card") exists in
  the page's modal stack. It is an account-lifecycle notice, not marketing —
  never click through it, and tell the user it exists: a conversion changes
  the account's last 4, which affects `providers.local.yaml` and capture
  continuity. On 2026-12-30 it was in the DOM only as a hidden template
  (its body reads "new account ending in undefined") and was never shown.
- The dashboard pre-renders MANY invisible modal templates (app upsells,
  screen-share-with-rep, cookie settings). A `[role=dialog]` existing in the
  DOM does not mean a dialog is open — check visibility. A non-zero size is
  not enough either: `div.mfa-swap-trap` (`role=dialog`, `aria-hidden=true`,
  empty) measures 1x1 px on the card dashboard (seen 2026-10-13) and is not
  a dialog. Require a size above 1 px or skip `aria-hidden` elements.

## 3. The export flow — as last observed 2026-12-30

Verified live against the real portal on that date. Citi will move this page,
so if what you see disagrees, believe the page and then update this section
(§8).

**It is an Angular SPA (cds design system), and the export flow lives in the
light DOM** — no shadow-root gymnastics needed, unlike Chase. Two navigation
facts that bite:

- **Direct URL navigation mostly 404s** (`/US/ag/pageNotFound`). Reach pages
  by clicking the SPA's own nav links so the router handles it — e.g. the
  account link `a[href*="accountdetails"]` in the signed-in header. The card
  dashboard lands at `/US/ag/dashboard/credit-card?accountId=<internal guid>`.
  The guid is an internal id; the last 4 appears only in the link text. Both
  belong in `providers.local.yaml`, neither in this file.
- **The guid is not stable across sessions.** It differed between 2026-08-24
  and 2026-09-04, and again on 2026-09-24, for the same unchanged card. Never treat a stored guid as
  the account's identity or use it to decide which card you are on — **match
  on the last 4 in the link text**, and treat the stored guid as a stale
  hint at best.
- Give the SPA ~6–10 seconds after navigation; the shell renders before the
  content, and the Transactions tile lazy-loads.

### The Transactions tile (on the card dashboard)

Everything happens in the "Transactions" section of the card dashboard — there
is no separate download page.

- **The tile header has two layouts, chosen by viewport width, and both sit
  in the DOM at once.** Every control below exists twice; the copy for the
  other layout has no size. Always filter to the visible one, and read
  `innerWidth` before assuming which layout you are in. The wide layout shows
  the controls named below directly. The **compact layout** (seen 2026-09-30
  in a 960 px wide window) hides them behind two header dropdowns:
  - **"Search & Filter"** (`div.search-and-filters div.header-dropdown`):
    click it to reveal the range controls. **On 2026-10-28 this panel was
    different from earlier runs**: no "Filter By" (`button.expand-cta`) and
    no From/To inputs. It held a Time Period dropdown, a **readonly Date
    Range input** (`#ums-sf-date-range`, placeholder `mm/dd/yyyy -
    mm/dd/yyyy`) with a "Calendar View." button beside it, a keyword search
    (`#ums-sf-search`) with its own `button[aria-label="Search"]`, and a
    "Filter" button. See *Custom range* below for how the range is set in
    this panel.
  - **"I want to..."** (`div.iWantTo-wrapper`): click it to reveal three
    `button.header-button` entries, View Last Statement, **Export** and
    Print. Export opens the same export dialog as the download icon. In this
    layout the download icon is never visible, under either aria-label.
  Do not resize the window to get the wide layout; the compact one does
  everything.
- **Time Period dropdown** (`button.cds-dd2-button`): the current open cycle
  ("Since <last statement close>"), ~6 statement cycles, "Last year", "Year
  to date". **Presets are statement-shaped, not month-shaped — always use the
  custom date range instead**, so the requested window is explicit.
- **Custom range, calendar panel (2026-10-28, compact layout)**: click
  `button[aria-label="Calendar View."]`. A `div.cds-calendar-dropdown-menu`
  opens showing Start Date / End Date (pre-filled with the last six months)
  and one month grid. Step the grid with `button.cds-calendar-nav-right` /
  `-left` until its `button.cds-dd2-button` label reads the target month
  ("October 2026"), then click the start day and the end day. Day buttons
  are selected by aria-label **prefix** ("Thursday, October 1, 2026"): the
  label gains suffixes such as ", in selected range" or ", selected as start
  date", so an exact or `$=` match misses. Read the Start Date / End Date
  values back from `.cds-calendar-start-end`, then click **Confirm**.
  A range spanning months works the same way: click the start day, step
  the grid forward, click the end day; the start stays selected across the
  month change (2026-12-30, Nov 1 to Dec 30, in a 480 px wide window). The
  grid opened on the first month of the pre-filled six months, so reaching
  the target took several `-right` steps.
  Confirm applies the range by itself; no Search click is needed. The
  `Search` button next to the panel belongs to the keyword field, and
  clicking it with an empty keyword only shows "Search field requires at
  least 2 characters." (harmless; the range stays applied).
- **Custom range, Filter By panel (as seen through 2026-10-13)**: expand
  "Filter By" (`button.expand-cta`), fill the From and To inputs (format
  `MMM D, YYYY`; drive with the native value setter, then dispatch
  `input`/`change`/`blur` with `{bubbles:true}`), click the panel's primary
  **Search** button. The Filter By panel collapses after every search;
  re-expand it before the next range.
- **Verify the applied range chip after every search.** Through 2026-10-13
  it was `button.ums-chip`, text like "Aug 5, 2024 - Aug 24, 2026". On
  2026-10-28 it was `cds-chip3.ums-search-filter-applied-chips__chip`, text
  `10/01/2026 - 10/28/2026` (MM/DD/YYYY), its inner button carrying the
  range in `name`. Either way it sits above the results next to "Clear All".
  A search clicked while the panel is half-rendered does nothing and leaves
  the previous range silently active. With a custom range applied the Time
  Period dropdown reads "Select Time Period" (just "Select" on 2026-10-28).
- **Do not count on an error rendering.** An inline `Error.` message near the
  fields was observed 2026-08-24, but on 2026-09-04 a refused range produced
  no message of any kind (see *Retention* below). Never conclude a range was
  accepted without reading the chip back — that is the only reliable signal.

### Export dialog

- Open it from the **download icon in the Transactions header**. Its element
  varies with tile state: sometimes `button.download-icon[aria-label=
  "download"]`, after a custom search a `div[aria-label="Download icon"]`.
  Select by aria-label, filter to the visible one, and note the same icon
  also exists for statement PDFs elsewhere on the page. In the compact
  layout neither icon is visible; use **Export** under "I want to..."
  instead (see *The Transactions tile*).
- **Clicking the icon toggles the dialog** — a second click closes it. Read
  the dialog state back instead of clicking again blindly. The open dialog is
  the visible `div.cds-modal-dialog`; the "Done!" confirmation reuses that
  class.
- The dialog ("Exporting transactions") shows the scope it will export — the
  current view's time period ("Since …", "Date range", a statement cycle) —
  and offers **CSV (default), TXT, QFX, QBO, OFX**. Keep CSV. Take a download
  marker (`uv run python src/downloads.py mark`, see the filename bullet
  under *The CSV*), then click `button.export-button`.
- **A "Done!" confirmation modal follows every export** and blocks the page.
  Dismiss it (OK) before doing anything else — the next icon click does
  nothing while it is up.

### Retention — the hard limit

The range search enforces a window. **It no longer says so** — verified
2026-09-04: an out-of-range From is refused **silently**. The Search button
does nothing at all, no message renders anywhere, the Filter By panel stays
open, and the previously applied range stays active. The 2026-08-24 refusal
text (*"You can only search from <floor> to <today>. For older transactions,
you can request statements for download."*) did not appear once.

**So the range chip is the ONLY signal that a search fired.** Read it back
after every search and compare it to what you asked for; treat "chip
unchanged" as refusal, not as success. Do not wait for an error message —
there is none. If you need to tell "refused" apart from "raced the
half-rendered panel", re-run the same search with a known-good From as a
control: the form working proves the date was the problem. All of the
above was observed with the Filter By panel; how the calendar panel seen
2026-10-28 handles a start day before the floor (disabled days, a refusal
on Confirm, or something else) has not been tested.

- Observed floor: **the statement-close date ~24 months back** — a
  statement-cycle boundary, not Chase's rolling daily floor. A From at
  exactly the floor is accepted. Bracketed live 2026-09-04: **2024-09-05
  accepted, 2024-08-05 refused** — and 2024-08-05 was the accepted floor on
  2026-08-24, so the floor does move a full statement cycle at a time.
  `plan.py`'s conservative rolling 24-month computation produced exactly the
  accepted floor on that date.
- Months past the floor are **statement-PDF-only** (see §4.1); the CSV export
  cannot reach them.
- Record the exact observed floor and its observation date in
  `providers.local.yaml` notes on every run — it moves with the statement
  calendar.

### Row cap

None found. A single export of the **entire ~24-month searchable window came
back complete** (hundreds of rows, oldest row exactly at the requested From).
No cap warning appears anywhere on the form. Until a cap is ever observed,
one export per planner window is fine even for wide windows — but keep the
capture-time row-count report honest so a future silent cap would surface as
a suspiciously round number.

### The CSV

Header: `Status,Date,Description,Debit,Credit,Member Name`.

- **No transaction id** — the Chase-style occurrence counter applies. Export
  order was verified stable live (two overlapping downloads, byte-identical
  overlap region).
- **Debit and Credit are separate columns** (charge in Debit, payment/refund
  in Credit), unlike Chase's signed single amount — and **Citi prints Credit
  values NEGATIVE** (verified across every live credit row, 2026-08-24). The
  parser projects `amount = abs(credit) - abs(debit)` so a payment lands as
  money IN whichever sign Citi prints. A naive `credit - debit` flipped every
  payment to money-out once already.
- **Payment credits carry several descriptions** depending on channel:
  `ONLINE PAYMENT, THANK YOU` for manual payments, `AUTOPAY ...AUTO-PMT` for
  autopay. Anything pairing payoff legs must match on amount/direction, not
  one description.
- **One Date column only.** All observed rows had Status `Cleared`.
  **Pending rows did not export** when checked 2026-09-30: the list showed
  two rows labelled Pending inside the requested range and neither was in
  the CSV, which held only `Cleared` rows. On 2026-10-13 the word Pending was on the page four times
  with the range applied and the CSV again held only `Cleared` rows, but
  whether those were transaction rows inside the range was not checked. On
  2026-10-28 the list showed three rows under "Pending Purchases" dated
  inside the requested range (the last two days of it) and the CSV again
  held only `Cleared` rows, none of them dated after the last posted day.
  On 2026-12-04 the list showed one Pending row (Amazon Marketplace, $165.68,
  Nov 27) and the CSV's seven Nov 27 rows were all `Cleared`, none for
  that amount. On 2026-12-30 the list showed two Pending rows (Dec 26 and
  Dec 28) and the CSV held only `Cleared` rows, the last dated Dec 26, with
  neither pending amount in it. Four confirmed observations now: pending rows do not
  export. They arrive once posted, inside the planner's overlap window.
- `Member Name` distinguishes cardholders/authorized users.
- The filename is the **scope label, not the account or window**:
  `Since Aug 06, 2026.CSV`, `Date range.CSV`, and collisions get
  `Date range (1).CSV`. The name repeats across accounts and runs, so it
  never says which card or window a file is for. Its shape is still Citi's
  alone, and that plus a marker is how a run claims its download:

  ```sh
  uv run python src/downloads.py mark      # just before clicking button.export-button; prints a marker
  uv run python src/downloads.py claim --provider citi --since <marker>
  ```

  `claim` waits (30 s by default, `--timeout SECONDS` to change it) for a
  file that is newer than the marker and has one of Citi's names, then prints
  its path. File that path (§4). Every provider command shares
  `download_dir` and runs may overlap: another run's download has another
  shape and a leftover `Date range.CSV` is older than the marker, so neither
  is claimed. Take a new marker for every window and claim before the next
  export: that order is what ties a path to the window just requested.
  Exit 1 means no Citi file arrived (an empty window, below, or Chrome's
  multiple-download block, §1); exit 2 means more than one did, and every
  path is printed. Never list `download_dir` yourself to pick a file.

### Empty windows export nothing — silently

A range with no activity shows *"no transactions for this time period."* The
download icon stays visible but **clicking it does nothing**: no dialog, no
file, no error. This is a normal outcome — record it with
`capture.py record-empty` (§4) so the planner stops re-asking.

## 4. File each download verbatim

For every download, immediately (`--provider` comes before the subcommand):

```sh
uv run python transaction_downloader/capture.py --provider citi file \
    --account <last4> --start <YYYY-MM-DD> --end <YYYY-MM-DD> <downloaded file>
```

Always pass `--account`: Citi download filenames are scope labels ("Date
range.CSV") and carry no last 4 to infer from.

`--start`/`--end` must be the window you actually requested from Citi, not the
dates you see inside the file. That distinction is the whole coverage model: a
month fetched and found empty is covered, a month never fetched is not.

If a window produces no file because there was no activity, record it
explicitly so the planner stops re-asking — an empty window is a normal
outcome, not a failure:

```sh
uv run python transaction_downloader/capture.py --provider citi record-empty \
    --account <last4> --start <YYYY-MM-DD> --end <YYYY-MM-DD>
```

The browser's download location is `download_dir` in `providers.local.yaml`.
`<downloaded file>` is the path `claim` printed (§3); a bare filename passed to
`capture.py file` or `land.sh` resolves against `download_dir`. Identical bytes
filed twice are a no-op.
Every download is consumed exactly once: a new one is moved into `raw_dir`, and
an identical re-download is discarded once its bytes are confirmed already
filed. So a clean run leaves none of its downloads in `download_dir`, and any
left there is real unfiled work;
`uv run python src/downloads.py leftovers --provider citi` lists it. A
discarded re-download still records the
window it was requested for, as a `refetched_window` marker, because coverage
is tracked by requested window and identical bytes can never record it
themselves. Nothing is ever overwritten.

`raw_dir` is an archive. Captures, window markers and the manifest stay there
after ingest; nothing in this command clears it. `raw_documents` holds the same
bytes and is what the planner reads first. The files are the copy a person can
open and the one `plan.py --from-disk` reads.

## 4.1 Months Citi will not serve

Months older than the retention floor (§3) cannot come from the CSV export at
all — the range search refuses them and points at **statement downloads**
instead. `plan.py` reports them as `BEYOND CITI RETENTION`. Two recovery
paths, both feeding `capture.py --provider citi import-legacy` (which infers
the request window from the dates inside and stamps it
`window_source: inferred`, so coverage resting on a guess stays visible):

- CSV exports downloaded before the window lapsed, if any exist in archives.
- Statement PDFs from the portal's Statements & Documents area — but that is
  parser work of a different order (PDF, not CSV) and is out of scope until
  someone decides those months are worth it.

## 5. Land into raw_documents

Prefer `land.sh` — it reads `raw_dir` from `providers.local.yaml`, so the paths
are never retyped, and it runs the ingest, the parse (§6) and a closing plan in
one go:

```sh
bash transaction_downloader/land.sh --provider citi
```

It also files downloads for you, replacing the §4 `capture.py` calls, one
`ACCT:START:END:FILE` spec per planner window:

```sh
bash transaction_downloader/land.sh --provider citi \
    <last4>:<YYYY-MM-DD start>:<YYYY-MM-DD end>:<downloaded file>
```

To run the ingest step alone:

```sh
uv run python src/ingest_raw.py --provider citi <raw_dir>
```

That path is this provider's `raw_dir`. Unlike the bills commands, `archive_dir`
is deliberately empty here and `data_dir` is a work directory holding no
captures — `raw_dir` is the only directory with anything to ingest.

**Never omit the directory arguments.** `ingest_raw.py` refuses `--provider`
with no paths. It used to fall back to `$CFC_RAW_INGEST_DIRS` and stamp that
provider onto every file it found there: on 2026-09-04 an argument-less
`--provider elan` filed five Rhythm documents under `elan`, and they had to be
reassigned by hand afterwards. `land.sh` passes the directories for you, which is
why it is the first option above.

Captures classify as `csv_export` with `period_hint` set to the first of the
requested window's month. sha256 dedup makes re-runs free. Report ingested vs
deduped counts.

## 6. Normalize

```sh
uv run python src/parse_raw.py --provider citi
```

`src/providers/citi.py` handles the layout and upserts into `transactions`.
Report parsed / errored / no_parser counts and rows upserted.

Facts the parser encodes, repeated here because they are the ones that bite:

- **Citi CSVs have no transaction id**, so rows carry an `occurrence` counter
  in export order within each (account, post_date, description, amount)
  group, and it is part of the natural key. **Export order was verified
  stable** (2026-08-24): two independent downloads of overlapping windows,
  minutes apart, returned the 748-row overlap byte-identical and identically
  ordered.
- **Sign convention:** Debit and Credit are separate columns, and Citi prints
  Credit values negative (§3). `amount = abs(credit) - abs(debit)`, so
  negative is money out, matching Chase and the `transactions` table contract. `txn_type` records which column the money
  came from (DEBIT/CREDIT).
- **One date column** feeds both `txn_date` and `post_date` — Citi exports
  only one, and inventing a second would be fabrication.
- **Status column:** every observed row is `Cleared`; pending rows do not
  export (confirmed 2026-09-30, 2026-10-28, 2026-12-04, 2026-12-30, section 3). Restatement handling mirrors Chase's anyway —
  each capture is authoritative for its requested window, and rows that
  vanish from a newer capture of the same window are pruned (`stale
  transactions removed` in the parse summary). If Citi never restates, the
  prune is a no-op; if it does, routine overlap runs self-correct.
- **No row cap** has been observed, so unlike Chase there is no truncation
  guard — there is no known cap to guard against. Watch for suspiciously
  round row counts anyway.
- **Nothing from the source row is discarded.** Every field goes verbatim
  into `transactions.extra`, keyed by its original header text, including
  `Status` and `Member Name` and any column Citi adds later. The typed
  columns are a convenience projection; `extra` is the record.

The account comes from the capture filename, not from `account_number` — one
Citi login can cover several cards, so `citi` is listed in
`parse_raw.DERIVES_OWN_ACCOUNT_ID`.

On failure: fix parser code, bump `PARSER_VERSION`, reprocess. Never hand-edit
parsed output. Upserts are keyed naturally, so mass-reprocessing is idempotent.

## 7. Report and verify

Report: windows planned vs downloaded, per-account row counts, anything Citi
refused to export, captures filed vs deduped, ingest ingested/deduped counts,
transactions upserted, and any popup or flow change you had to work around.

- [ ] every planned window has a capture, a `record-empty` marker, a
      `refetched_window` marker (written automatically when a re-download comes
      back byte-identical), or an explicit reason it has none of those
- [ ] the planner re-run shows the fetched months covered
- [ ] no capture came back at the export row cap (silent truncation)
- [ ] re-run `ingest_raw.py` → 100% dedup, zero new rows
- [ ] `parse_raw.py` reports zero errored and zero no_parser
- [ ] re-run `parse_raw.py --status all` → same row count in `transactions`
      (reprocessing must be idempotent)
- [ ] a spot-checked month's transaction count and net total match what the
      Citi UI shows for that account and period — **but the on-screen list is
      not authoritative.** Verified 2026-09-04: for the range Aug 1 - Sep 4
      2026 the CSV exported 11 rows and the dashboard list rendered only 10,
      silently omitting an autopay credit. Widening the range did not bring
      it back, and there was no pagination or "show more" control that day.
      On 2026-09-24 the list showed 11 of 19 exported rows WITH a "show
      more" control present, so at least part of the gap is pagination.
      On 2026-12-30 (compact layout, range Nov 1 - Dec 30) the control read
      "Load More"; one click rendered the rest and the posted list then
      matched the export exactly, 91 of 91 rows by date and amount
      (November: 44 rows, net -2,967.73). The list shows charges positive
      and credits negative, the reverse of `transactions`. Click "Load More"
      until it is gone before counting. The
      row was present in the CSV and in two independent earlier exports, so
      the **export is right and the list under-reports**. When the two disagree,
      corroborate the row against another capture of an overlapping window
      rather than "fixing" the data to match the screen.
- [ ] sign spot-check: payments/credits land POSITIVE in `transactions`
      (money in), charges negative — Citi's negative-Credit quirk flipped
      every payment once, and a card with zero positive rows is the tell
- [ ] months reported as inferred are ones you actually imported from an
      archive
- [ ] `uv run python src/downloads.py leftovers --provider citi` exits 0
      (prints nothing)

## 8. Keeping this command current

Citi will change this flow. When it does, the fix belongs here, not in a
one-off workaround you forget by next run. Before finishing, if the portal did
not match §3:

1. Update §3 to what you actually saw, and change the "as last observed" date.
2. Add any new popup to §2.
3. Put the download location in `download_dir` and other user-specific quirks
   (which cards export how far back) in the `notes` field of
   `providers.local.yaml`, never in this file.
4. Tell the user what you changed. **Do not commit** — they review and commit.

---

## Pre-commit hygiene checklist (this repo is PUBLIC)

- [ ] No account numbers or last-4 digits.
- [ ] No paths containing a username (no `/Users/<name>/...`).
- [ ] No email addresses, credentials, tokens, or session cookies.
- [ ] No balances, transaction descriptions, or merchant names.
- [ ] Personal values appear only symbolically, referenced from
      `providers.local.yaml`.
