---
description: Onboard a new bill provider — interview, scaffold its /bills-<slug> command from the template, stub its local config, and optionally run a portal discovery session
argument-hint: [company name]
---

# /bills-add-company — scaffold a new provider

You are onboarding a NEW bill provider into this repo. The output is a new per-provider command at `.claude/commands/bills-<slug>.md` plus a local config stub. Every generated command must follow the contract in `docs/LANDING.md` — read it first.

**Scope: bill and usage providers only** — invoices, bill PDFs, meter/production intervals. A bank or card whose deliverable is transaction exports is a different pipeline (coverage is tracked by requested window, not reading cadence) — use `/transactions-add-company` for those.

This repo is PUBLIC. No personal values anywhere in the generated command file: no account numbers, no meter/ESI-style identifiers, no personal paths, no emails, no credentials. Personal values live only in `providers.local.yaml` (gitignored).

Follow these steps in order.

## 0. Orient

**This command is read from this repo's own `.claude/commands`, so the session starts in the
Cash Flow Commander checkout: the clone, or a thread worktree of it.** Every path below is
relative to the root of the checkout the session started in. Work there, and do not hardcode a
machine-specific path here.

## 1. Interview

If `$ARGUMENTS` contains a company name, use it as the starting point; otherwise ask. Use AskUserQuestion where available. Collect:

1. **Company name** → derive the **slug**: lowercase snake_case (e.g. "City Gas & Power" → `city_gas_power`). Confirm the slug with the user.
2. **Service type**: electricity / gas / water / internet / cellular / other.
   Then ask: **does naming this company place the user's home?** A municipal
   utility, an HOA, a local contractor or any company that serves one city or
   neighbourhood does. For those the slug is generic (`city_utility`, `hoa`,
   `pest_control`, `garage_door_service`), the command file never names the
   company or its portal host, and the name goes into `display_name` in
   `providers.local.yaml` for the command to use at run time. A national
   company keeps its name as the slug.
3. **How bills arrive**: portal with API / portal PDF-only / email-only / paper scans. (Multiple can apply.)
4. **Known retention limits** on portal data (e.g. "only 24 months of bills online") — this drives backfill urgency. Treat what the portal or the user *believes* as unverified until probed live in the discovery session — labels lie (a Chase export labelled "All transactions" meant 24 months).
5. **Export caps** — rows or size per download, and whether hitting the cap fails loudly or truncates silently. Silent truncation is the dangerous kind; it needs a guard, not a habit.

If `.claude/commands/bills-<slug>.md` already exists, STOP and tell the user — this command onboards new providers, it does not overwrite existing ones.

## 2. Scaffold the provider command

1. Copy `templates/provider-command.md` to `.claude/commands/bills-<slug>.md`.
2. Fill every section the interview answered: provider name, slug, service type, artifact sources, retention notes, artifact naming per `docs/LANDING.md` section 4.
3. Leave every section you cannot fill (API endpoints, auth mechanics, parsing details) as a clearly marked TODO block, e.g. `<!-- TODO: fill after discovery session -->` — never invent endpoints or guess at portal behavior.
4. Add `<slug>` to `DOWNLOAD_NAME_PATTERNS` in `src/downloads.py`, with a sample name in `SAMPLES` in `tests/test_downloads.py`, and run `uv run pytest tests/test_downloads.py`. Every provider command downloads into one shared folder, and a run claims its file by name shape plus a marker; until the entry exists, `claim` and `leftovers` reject the slug and the new command cannot claim a download. Start the entry with `<slug>_.+`: a capture the command saves itself (`Blob` + `a.download`) is named `<slug>_...` per `docs/LANDING.md` section 4. A file the portal names itself needs that name's own shape added to the entry, which is only known after the first probe download (step 4.7). The shape must fit no other provider's names; the test asserts that.

## 3. Local config stub

1. If `providers.local.yaml` does not exist at the repo root, create it by copying `template_providers.yaml` (any script does the same on its first run). If it is a symlink, leave the link alone and edit the file it points at.
2. Append a stub entry for `<slug>`, following the shape in `template_providers.yaml`, with placeholder values for the user to fill in (account number, `archive_dir`, `raw_dir`, `data_dir`, `download_dir`, etc.). `raw_dir` is the archive of verbatim captures and `download_dir` is where this machine's browser drops the portal's downloads.
3. NEVER commit `providers.local.yaml` to this repo. Remind the user it is gitignored here, that it is where all personal values belong, and that the way to version it is a private repo of their own with a symlink back to this path.

## 4. Discovery session (offer, don't force)

Offer to run a live discovery session now; if the user declines, skip to step 5 — the TODO blocks mark what remains.

If accepted, with the user:

1. **Use the user's real Chrome profile.** The password manager lives there; embedded browser panels and fresh automation profiles don't autofill, which forces manual credential entry the user will reject. Two pathways that work: **Claude in Chrome** when its tools are in the session, or **AppleScript on macOS** — open the page in the user's PERSONAL profile explicitly with `open -na "Google Chrome" --args --profile-directory=<personal dir> <url>` (directory name from the user's local notes, never in a command file), then drive it only through `src/chrome_tab.py` (`close`, `open`, `js`, `poll`, as `transactions-chase.md` section 1 describes; needs the one-time **View → Developer → Allow JavaScript from Apple Events** toggle plus Automation consent). Never `tell app "Google Chrome" to open location`: it lands in whichever window is frontmost, which can be a work profile. Never hand-written AppleScript: the helper addresses a tab by window id and tab id and guards every script on the portal's hostname.
2. The user signs in themselves — never type, store, or echo credentials, and never read them out of the password manager. Hand control over for MFA and wait. Keep exactly **one** signed-in tab: two tabs sharing a session can log both out when one idles into timeout.
3. **Popups: dismiss, never accept.** Never enroll in anything, never change an account setting, never accept an offer. If a modal looks like security or account settings rather than marketing, stop and ask the user. If a modal has no visible dismissal, re-navigate to the target URL rather than clicking through it.
4. Watch DevTools / network traffic while navigating billing and usage pages. Identify:
   - invoice-list, usage, and document-download endpoints
   - auth mechanics (session cookie vs bearer token, where it's obtained)
   - pagination and date-range parameters
5. **Expect web components.** `document.querySelectorAll('select')` returning nothing does not mean there is no form — options may live in element attributes or in shadow roots, sometimes nested two deep, and sibling components on one page can differ. Drive controls the way a user does (open the dropdown, click the option; set input values with the native setter and dispatch `input`/`change` with `{bubbles:true, composed:true}`), and **verify every step by reading state back** rather than assuming the click landed.
6. **Probe claimed limits live.** Test the retention boundary with real dates — it may be a rolling daily floor rather than a month boundary, and may apply to each endpoint of a range independently. Find any export cap and check whether exceeding it fails loudly or truncates silently. Note which date a range filter actually applies to, and what an empty result produces — some portals serve no file at all, which must not read as a failed download.
7. Downloads land wherever the browser profile says, not necessarily `~/Downloads`. Record the real location in the `download_dir` key of `providers.local.yaml`. Find every probe download with `src/downloads.py`, never by predicting the filename or listing the folder: run `uv run python src/downloads.py mark` just before triggering the download, then `uv run python src/downloads.py claim --provider <slug> --since <marker>`, which waits for the file and prints its path (add `--expect N` when one click or script downloads N files). If the portal names the file itself and the name fits no pattern yet, `claim` exits 1 and names the file on stderr; add that shape to `DOWNLOAD_NAME_PATTERNS` with a sample in `tests/test_downloads.py` (step 2.4), then claim again with the same marker. File every probe download out of `download_dir` before the session ends.
8. Write the findings into the new command's API artifact catalog section, replacing the corresponding TODO blocks, and **stamp each observed section "as last observed YYYY-MM-DD"** so future runs know how stale the notes are. Describe endpoints generically — no account numbers, tokens, or other personal identifiers in the command file.

## 5. Finish

1. Run the pre-commit hygiene checklist (bottom of `templates/provider-command.md`) against the new command file: no account numbers, no meter/ESI-style identifiers, no personal paths, no emails, no credentials — personal values only via `providers.local.yaml`. Fix any violations before proceeding.
2. Check the generated command's report-and-verify section carries the download-location line from `templates/provider-command.md` (`uv run python src/downloads.py leftovers --provider <slug>` exits 0 and prints nothing), then run that check now: a discovery session writes probe downloads, and no later run looks for them.
3. Tell the user `.claude/commands/bills-<slug>.md` is ready for review and commit. Do NOT commit anything yourself — the user reviews and commits.
4. The new command needs no deploy step: Claude reads it from this repo's `.claude/commands`, in threads started in this repo. On a machine whose global git ignore lists `.claude/commands/`, its first commit needs `git add -f .claude/commands/bills-<slug>.md`; tell the user so with the review. Later edits commit normally.
