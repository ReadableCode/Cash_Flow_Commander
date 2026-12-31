"""Rank which unmatched transactions probably belong to an open occurrence.

Nothing here writes anything: it suggests, a person confirms. Two entry points:

- suggest_for_board ranks the whole pairing board in one call, so that two
  occurrences are not both offered the same transaction, and marks the picks
  that need no second look (`confident`).
- suggest_for_occurrence ranks for one occurrence on its own, the way the
  terminal app asks. The same scoring, with no contention and no `confident`.

What is learned from history
    The confirmed matches (one row per match, joined to its occurrence and
    series) are the only teacher, and they are read fresh on every call.
    From the newest PROFILE_MEMORY paid occurrences of a series it learns:

    - the payee words of the descriptions that paid it ("ACME GAS 0012345
      05/05" is kept as {acme, gas}),
    - how many days before or after the due date it gets paid,
    - the amounts it paid, the range they span and whether they repeat (a
      subscription's do, a utility's do not),
    - which way the money moved,
    - how many transactions pay one occurrence,
    - which other series it shares a payment with (one transaction split
      between two series).

    A transaction shared between two occurrences of one series (a double
    payment) is the exception: it teaches the payee's wording, once, and
    neither an amount nor a day. On the board each of those occurrences is
    offered it with a `share`: the expected amount, its part of the payment.
    The occurrences need not expect the same: a payment that is the
    expected amounts of two or three open occurrences next to each other
    added up is one payment for them, each taking its own.

    A series that replaces another (replaces_series_id) shares one profile
    with the series it replaces. Until it has a payment of its own it is
    also scored by its own row alone, taking the better of the two.

How a candidate is scored
    Only transactions near the due date are looked at: DATE_WINDOW_DAYS
    either side (more for a payoff or a yearly item), stretched to cover the
    days the series was paid on before, and up to PAYEE_WINDOW_DAYS for a
    transaction that reads like its past payments. For each of them points
    are added up; the reason column names the ones that fired.

    - Payee: up to SCORE_PAYEE for the share of words in common with the
      closest past description of the series.
    - Name: SCORE_PATTERN_HIT when the description carries the series'
      match_pattern (or, with none set, its name).
    - Amount: SCORE_EXACT_AMOUNT for the expected amount to the cent,
      SCORE_CLOSE_AMOUNT for a familiar one (within tolerance, equal to a
      past payment, inside the range the past payments span, or exactly
      two or three times the expected amount: one payment for several
      occurrences).
    - Account: SCORE_ACCOUNT_HIT on the account the series names.
    - Day: up to SCORE_DATE_MAX for landing where past payments landed, or
      near the due date when there are none.

    A card payoff's expected amount is a placeholder, so its amount is not
    scored. It scores for sitting on one of the series' two accounts, moving
    the right way, naming the card (or reading like past payoffs) and having
    its other leg posted nearby.

    A payoff memo that names another account scores nothing for reading
    like past payoffs: it pays another card. It names one by a four-digit
    word that is an account of another series or transaction, or a number
    another series' past memos keep carrying (a bank's own name for a
    card), and that this series' past memos never carried. Any other number
    in a memo is an ordinary word.

    Money moving the wrong way keeps a quarter of its score. The board lists
    a transaction only when something identifies it: the payee, the name, a
    payoff signal, or a known amount (the expected one, or one paid before)
    on the account the series names. A nearby date alone is never enough,
    and a transaction found only by its payee, outside the series' days, is
    not listed when its amount is a new one for a series whose amounts
    repeat.

How contention is resolved
    Every (occurrence, transaction) score on the board is put in one list,
    best first, and handed out in that order. An occurrence takes as many
    transactions as one occurrence of its series usually takes (two for a
    payoff: the bank leg and the card leg), less what is already paired to
    it. A transaction goes to one occurrence only, with two exceptions:
    history shows the two series split a payment, or the amount is two or
    three times what the series expects and the occurrences are of that one
    series. A payoff's second transaction must be the other leg of its
    first, and a payoff with one leg already paired is offered nothing but
    the other leg of that one (on a broken payoff, of the leg whose
    transaction is still there: the restated row is its other leg). Two
    periods of one bill score a transaction alike but for the day; an older
    period that trails the later one by less than SAME_SERIES_LEAD has its
    turn first, since a payment is for the oldest unpaid period, unless the
    transaction is inside the later period's day window and outside the
    older one's. A transaction
    held by another occurrence leaves this one's list, except a near tie on
    an occurrence that is already due, which stays below with "also fits
    <series> due <date>". A neighbouring period of the same series is such
    a tie only when the transaction landed on this occurrence's usual days
    as well.

Transactions that are already paired
    The board hands over every transaction it shows. One that a confirmed
    match already claims is offered again only where a second claim is
    possible: to an occurrence of a series that has split a payment with
    the claiming series, or to another occurrence of the claiming series
    when what that claim left is this occurrence's amount (alone or with
    its open neighbours), and only while the stated shares do not yet add
    up to the whole transaction. A whole claim by an occurrence of the
    series counts as keeping what that occurrence expects. So the second
    half of a split keeps its suggestion after the first half is paired.

What confident means
    "This is the one, no need to look at the rest." A row is confident only
    when the occurrence holds it after contention and all of this is true:
    the occurrence is due, nothing it holds is still pending, the row scored
    at least CONFIDENT_MIN_SCORE (for a series that has only inherited its
    profile: on its own row alone, so inherited history lists and orders
    but never makes the pick by itself), it posted inside the series' day window
    (it was not found by its payee alone), some amount signal fired for a
    series whose amounts repeat (so not a price change beyond the
    tolerance), a payment for several occurrences is held by that many,
    is a sound row for each of them and names the series or reads like
    several of its past payments, and the best row leads the next
    transaction still free for the
    occurrence by CONFIDENT_MIN_LEAD. A payoff's other leg goes with its
    first leg, paired in this round or before. Otherwise the reason ends
    with "not marked: <why>".
"""

# %%
# Imports #

import heapq
import re

import pandas as pd

# %%
# Constants #

# How many days either side of the due date a payment can reasonably land.
DATE_WINDOW_DAYS = 10
# Card payoffs are paid when they are paid, not on the statement day.
DATE_WINDOW_DAYS_TRANSFER = 20
# A yearly or one-off item has no neighbouring occurrence to be confused
# with, and its date is a guess made long before.
DATE_WINDOW_DAYS_YEARLY = 30
# A transaction worded like the series' past payments is looked at this far
# from the due date even when the windows above end sooner (a payment made
# by hand three weeks early). Kept short of a month: at 29 or 30 days a
# monthly series starts reaching the neighbouring month's payment.
PAYEE_WINDOW_DAYS = 25
# How far apart the two legs of one payoff can post (the card credits a day
# or three after the bank debits).
LEG_PAIR_DAYS = 5

# Score weights. Only their order and size against each other matter.
SCORE_EXACT_AMOUNT = 4.0  # the expected amount, to the cent
# A familiar amount that is not the expected one to the cent: within the
# series' tolerance, equal to a past payment, or inside the range its past
# payments span.
SCORE_CLOSE_AMOUNT = 3.0
# The description carries the series' match_pattern or name. Worth more than
# an exact amount: a name is rarely a coincidence, a round amount often is.
SCORE_PATTERN_HIT = 4.5
SCORE_ACCOUNT_HIT = 2.0  # on the account the series names
SCORE_DATE_MAX = 1.0  # scales down as the date drifts from the usual days
# The description carries the payee words of the series' past payments,
# scaled by the share of words in common. The strongest signal there is.
SCORE_PAYEE = 5.0

# Transfer (card payoff) signals. The expected amount on a payoff series is a
# placeholder (the minimum payment, never what is actually paid), so it is
# not scored at all; these stand in for it.
SCORE_CARD_ID_IN_DESCRIPTION = 4.0  # "Payment to ACME card ending in 1234"
SCORE_LEG_PAIR = 3.0  # the other leg (equal, opposite, other account) is nearby
SCORE_DIRECTION = 1.0  # money leaves the bank / lands on the card
SCORE_BANK_LEG = 0.5  # the bank leg is the one that counts as paid: list it first

# Money moving the wrong way (a purchase on the card, a refund against a
# bill) keeps this share of its score. The board never lists it.
WRONG_DIRECTION_SHARE = 0.25

# How far from the expected amount, in dollars, still counts as close when
# the series does not say.
DEFAULT_AMOUNT_TOLERANCE = 5.00
# A series with no history is listed a merely close amount only when it is
# this close, in dollars (rounding, a few cents of tax). Further off, a close
# amount still scores, but something else has to identify the transaction.
COLD_START_AMOUNT_TOLERANCE = 1.00

# What history teaches (see learn_profiles).
# A profile is built from the payments of this many of the series' newest
# paid occurrences (a year of a monthly bill). Habits change, and one wrong
# pairing should not teach forever.
PROFILE_MEMORY = 12
# Below this share of words in common two descriptions are different payees.
PAYEE_MIN_SIMILARITY = 0.5
# A payment more than this many days from where a past payment of the series
# landed (counted from the due date) no longer agrees with it. The day window
# of a series with history also reaches this far past its earliest and
# latest past payment.
USUAL_DAY_SPREAD = 7
# A day fit (see _day_fit) at or above this is worded "usual day" in the
# reason, and counts as landing on the occurrence's usual days.
USUAL_DAY_FIT = 0.3
# A series' amounts "repeat" when at least this share of its past payments
# were for an amount it paid more than once.
AMOUNTS_REPEAT_SHARE = 0.5

# The board.
# A transaction another occurrence holds stays on a due occurrence's list
# only when this occurrence scored it within this much of the holder: a near
# tie a person should see from both sides.
TOSS_UP_GAP = 1.0
# Two periods of one bill score a transaction alike but for the day. When
# the later period leads the earlier one by less than this, the day speaks
# for neither, and the earlier period goes first: a payment is for the
# oldest unpaid period. Not for a payoff: the next statement is often paid
# early, and there the small lead is the better guide.
SAME_SERIES_LEAD = 0.25
RANK_STEP = 0.000001  # just enough to put one claim behind another
# A bank can name a card by a number that is not the account's id here. A
# four-digit word in at least this share of a series' past memos on one
# account (and in more than one) is taken for such a name.
ACCOUNT_NAME_SHARE = 0.25
# Confident: the row scored at least this. An exact amount, the account and
# the day reach 7 between them, so the description has to say who was paid
# (the payee, the name or the card) ...
CONFIDENT_MIN_SCORE = 8.0
# ... and the best row beats the next transaction still free for the
# occurrence by this.
CONFIDENT_MIN_LEAD = 2.0
# One payment for several occurrences is read off the amount alone, so the
# description has to settle whose it is: it names the series, or it reads
# like at least this many of the series' past payments.
FAMILIAR_PAYEE_PAYMENTS = 3


# %%
# Entry points #


def suggest_for_board(
    df_open, df_pool, df_history, df_series=None, top_n=8, today=None
) -> dict:
    """Rank the unmatched transactions for every open occurrence at once.

    df_open: the occurrences to rank for (rows of
    expected_store.get_occurrence_status_df): the open ones, and any paid
    one, which is ranked only while fewer transactions are paired to it than
    its series usually takes (a payoff's second leg, a second charge).
    df_pool: the transactions on
    the board, paired or not (see "Transactions that are already paired" in
    the module docstring). df_history: one row per confirmed match, joined
    to its occurrence and series (expected_store.get_match_history_df:
    series_id, series_name, occurrence_id, due_date, matched_amount and the
    transaction's txn_account_id, txn_post_date, txn_description,
    txn_amount, txn_occurrence). df_series: the series table, read for id
    and replaces_series_id, and for auto_pay_account_id and
    transfer_account_id (the accounts a memo can name). today: the board's
    date; an occurrence due
    after it never gets a confident row (with no date given every occurrence
    counts as due).

    Returns {occurrence_id: frame}: that occurrence's pool rows, best first,
    at most top_n, with every pool column kept and four added: `score`
    (higher is better), `confident` (see the module docstring), `reason`
    (the signals that fired, in words) and `share` (the part of the
    transaction this occurrence takes when one payment covers several
    occurrences of its series; NaN means the whole transaction). An empty
    frame means nothing in the pool is worth showing.
    """
    result = {}
    if df_open is None or len(df_open) == 0:
        return result
    if df_pool is None:
        df_pool = pd.DataFrame()
    family_of = _series_families(df_series)
    matches = _read_history(df_history, family_of)
    profiles = _profiles_from_history(matches, family_of)
    txns = _prepare_transactions(df_pool)
    _attach_claims(txns, matches)
    legs_index = _index_by_account_and_amount(txns)
    on_the_board = {txn["key"] for txn in txns}
    known_accounts = _known_accounts(df_series, df_open, txns, matches)
    named_by = _numbers_naming_a_series(matches)
    today_day = _day_or_none(today)
    paired_to = {}  # occurrence -> the confirmed matches already on it
    for match in matches:
        paired_to.setdefault(match["occurrence_id"], []).append(match)

    occurrences = {}
    candidates_of = {}
    for _, occurrence_row in df_open.iterrows():
        occurrence = _prepare_occurrence(occurrence_row)
        occurrence_id = occurrence["occurrence_id"]
        if occurrence_id is None:
            continue
        result[occurrence_id] = _to_frame(df_pool, [])
        if occurrence["due_day"] is None:
            continue  # no due date: nothing to rank against
        profile = profiles.get(occurrence["series_id"])
        occurrence["is_due"] = today_day is None or occurrence["due_day"] <= today_day
        still_to_pair = _transactions_expected(occurrence, profile)
        still_to_pair = still_to_pair - occurrence["already_paired"]
        if occurrence["is_paid"] and still_to_pair < 1:
            continue  # paid, and it holds what its series usually takes
        occurrence["capacity"] = max(1, still_to_pair)
        # A payoff with one leg paired: only that leg's other leg can follow.
        # A broken match's transaction was restated and is gone, so on a
        # broken payoff only the legs still on the board count: the restated
        # row is then the other leg of the one that stayed.
        if _has_two_legs(occurrence):
            legs = paired_to.get(occurrence_id, [])
            if occurrence["is_broken"]:
                legs = [leg for leg in legs if leg["key"] in on_the_board]
            occurrence["own_legs"] = legs
        if profile is None:
            series_id = occurrence["series_id"]
            occurrence["family"] = family_of.get(series_id, series_id)
            occurrence["partners"] = set()
        else:
            occurrence["family"] = profile["family"]
            occurrence["partners"] = profile["partners"]
        occurrence["other_accounts"] = _other_accounts(
            occurrence, known_accounts, named_by
        )
        occurrences[occurrence_id] = occurrence

    _note_sums_with_neighbours(occurrences)
    for occurrence_id, occurrence in occurrences.items():
        profile = profiles.get(occurrence["series_id"])
        candidates = _score_candidates(occurrence, txns, legs_index, profile)
        candidates_of[occurrence_id] = [c for c in candidates if c["evidence"]]

    holders_of = _resolve_contention(occurrences, candidates_of)
    lists = {}
    in_doubt = set()  # (occurrence, transaction): a held row that is in doubt by itself
    for occurrence_id, occurrence in occurrences.items():
        mine, others = _split_list(
            occurrence, candidates_of[occurrence_id], holders_of, occurrences
        )
        lists[occurrence_id] = (mine, others)
        for candidate in mine:
            if _doubt_about_the_row(candidate) is not None:
                in_doubt.add((occurrence_id, candidate["position"]))
    for occurrence_id, occurrence in occurrences.items():
        mine, others = lists[occurrence_id]
        _mark_confident(occurrence, mine, others, in_doubt)
        listed = _in_score_order(mine + others)[:top_n]
        result[occurrence_id] = _to_frame(df_pool, listed)
    return result


def suggest_for_occurrence(
    occurrence_row,
    df_unmatched_transactions: pd.DataFrame,
    top_n: int = 8,
    history=None,
    df_series=None,
) -> pd.DataFrame:
    """Score every unmatched transaction near the due date; best first.

    occurrence_row comes from expected_store.get_occurrence_status_df, so it
    carries the series' amount, accounts and match_pattern alongside the
    occurrence's due date. history and df_series, when given, are the frame
    of confirmed matches and the series table suggest_for_board takes.

    Returns the candidate transactions with a `score` and a `reason` column,
    highest first, at most top_n rows. Every transaction inside the day
    window is returned, however low it scores; an empty result just means
    nothing is nearby.
    """
    if df_unmatched_transactions is None:
        df_unmatched_transactions = pd.DataFrame()
    occurrence = _prepare_occurrence(occurrence_row)
    profile = None
    matches = []
    family_of = _series_families(df_series)
    if history is not None:
        matches = _read_history(history, family_of)
        profiles = _profiles_from_history(matches, family_of)
        profile = profiles.get(occurrence["series_id"])
    series_id = occurrence["series_id"]
    occurrence["family"] = family_of.get(series_id, series_id)
    candidates = []
    if occurrence["due_day"] is not None:
        txns = _prepare_transactions(df_unmatched_transactions)
        occurrence["other_accounts"] = _other_accounts(
            occurrence,
            _known_accounts(df_series, None, txns, matches),
            _numbers_naming_a_series(matches),
        )
        legs_index = _index_by_account_and_amount(txns)
        candidates = _score_candidates(occurrence, txns, legs_index, profile)
    df_candidates = _to_frame(df_unmatched_transactions, candidates[:top_n])
    return df_candidates.drop(columns=["confident", "share"])


# %%
# Reading the inputs #


def _text_or_none(value):
    """A cell as text, or None when it is empty (None, NaN, NaT or blank)."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass  # a list or an array is not an empty cell
    text = str(value).strip()
    return text if text else None


def _number_or_none(value):
    """A cell as a float (from int, float, Decimal or text), or None."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number or abs(number * 100) == float("inf"):
        return None  # NaN (the one float not equal to itself), or beyond counting
    return number


def _id_or_none(value):
    """A whole-number id, or None. Ids arrive as int, float or text."""
    number = _number_or_none(value)
    return None if number is None else int(number)


def _account_or_none(value):
    """An account id as text, or None. A whole float (1234.0) reads "1234"."""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return _text_or_none(value)


def _day_or_none(value):
    """A date (date, datetime, Timestamp or text) as a day number, or None."""
    try:
        stamp = pd.to_datetime(value)
        return None if pd.isna(stamp) else stamp.toordinal()
    except (TypeError, ValueError, OverflowError):
        return None


def _flag(value) -> bool:
    """A true/false cell; missing counts as false."""
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "t", "yes", "y")
    return _text_or_none(value) is not None and bool(value)


def _column(df: pd.DataFrame, name: str) -> list:
    """A column's values, or a None for every row when the frame lacks it."""
    if name in df.columns:
        return list(df[name])
    return [None] * len(df)


def _payee_words(description) -> frozenset:
    """The words of a bank description that name the payee.

    Banks append ids and dates that change every month ("ACME GAS 0012345
    05/05", "transaction#: 12345678901"), so a word carrying a digit is
    dropped. The exception is a bare four-digit number, which is how a memo
    names a card or account ("card ending in 1234").
    """
    words = set()
    for word in re.split(r"[^a-z0-9]+", str(description).lower()):
        if word == "":
            continue
        has_digit = any(character.isdigit() for character in word)
        if has_digit and not (len(word) == 4 and word.isdigit()):
            continue
        words.add(word)
    return frozenset(words)


def _prepare_transactions(df_transactions) -> list:
    """One plain dict per transaction with what scoring reads, worked out once.

    `position` is the row's number in the frame. A row with no amount or no
    post date cannot be scored and is left out. The list is in a fixed order
    (by date, then by what the row says), so that ties further on fall the
    same way however the frame happens to be sorted.
    """
    txns = []
    if df_transactions is None or len(df_transactions) == 0:
        return txns
    columns = zip(
        _column(df_transactions, "account_id"),
        _column(df_transactions, "post_date"),
        _column(df_transactions, "description"),
        _column(df_transactions, "amount"),
        _column(df_transactions, "pending"),
        _column(df_transactions, "occurrence"),
    )
    for position, row in enumerate(columns):
        account, post_date, description, amount, is_pending, nth = row
        day = _day_or_none(post_date)
        amount = _number_or_none(amount)
        if day is None or amount is None:
            continue
        as_stored = _as_stored(description)
        description = (_text_or_none(description) or "").lower()
        account = _account_or_none(account)
        cents = round(amount * 100)
        nth = _id_or_none(nth) or 0  # which of several identical rows
        txns.append(
            {
                "position": position,
                "account": account,
                "day": day,
                "amount": amount,
                "cents": cents,
                "description": description,
                "words": _payee_words(description),
                "pending": _flag(is_pending),
                "nth": nth,
                # The same identity _read_history gives a match's transaction.
                "key": (account, day, as_stored, cents, nth),
                "claims": [],  # the confirmed matches on it: see _attach_claims
            }
        )
    txns.sort(key=_fixed_order)
    return txns


def _as_stored(description) -> str:
    """A description as the store's natural key has it: exact, case and all.

    Two rows that differ only in case are two transactions to the store, and
    a match on a row that was restated in another case no longer resolves.
    """
    if _text_or_none(description) is None:
        return ""
    return str(description)


def _fixed_order(txn: dict) -> tuple:
    """A sort key that does not depend on where the row sat in its frame."""
    account = txn["account"] or ""
    what_it_says = (txn["day"], account, txn["description"], txn["cents"], txn["nth"])
    # as stored: two rows that differ only in case are two transactions
    return what_it_says + (txn["key"][2], txn["position"])


def _index_by_account_and_amount(txns: list) -> dict:
    """{(account, cents): transactions}: a transfer's other leg in one lookup."""
    index = {}
    for txn in txns:
        index.setdefault((txn["account"], txn["cents"]), []).append(txn)
    return index


def _prepare_occurrence(occurrence_row) -> dict:
    """One open occurrence (a row of get_occurrence_status_df) as a plain dict."""
    tolerance = _number_or_none(occurrence_row.get("amount_tolerance"))
    if tolerance is None:
        tolerance = DEFAULT_AMOUNT_TOLERANCE
    is_transfer = _flag(occurrence_row.get("is_transfer"))
    window_days = DATE_WINDOW_DAYS_TRANSFER if is_transfer else DATE_WINDOW_DAYS
    if _text_or_none(occurrence_row.get("schedule_type")) in ("yearly", "once"):
        window_days = DATE_WINDOW_DAYS_YEARLY
    bank_account = _account_or_none(occurrence_row.get("auto_pay_account_id"))
    card_account = _account_or_none(occurrence_row.get("transfer_account_id"))
    series_name = _text_or_none(occurrence_row.get("series_name")) or ""
    pattern = _text_or_none(occurrence_row.get("match_pattern"))
    due_day = _day_or_none(occurrence_row.get("due_date"))
    due_text = ""
    if due_day is not None:
        due_text = pd.Timestamp.fromordinal(due_day).date().isoformat()

    # The texts that name the series in a description: its match_pattern or,
    # with none set, its name as written and run together ("acme gas",
    # "acmegas"). Each must start a word, so "gas" is not found in "pegasus".
    if pattern is not None:
        naming_texts = [pattern.lower()]
    else:
        naming_texts = [series_name.lower(), series_name.lower().replace(" ", "")]
    naming = []
    for text in naming_texts:
        if text != "":
            naming.append(re.compile(r"(?<![a-z0-9])" + re.escape(text)))

    return {
        "occurrence_id": _id_or_none(occurrence_row.get("occurrence_id")),
        "series_id": _id_or_none(occurrence_row.get("series_id")),
        "series_name": series_name,
        "due_day": due_day,
        "due_text": due_text,
        "amount": _number_or_none(occurrence_row.get("amount")) or 0.0,
        "tolerance": tolerance,
        "is_transfer": is_transfer,
        "window_days": window_days,
        "bank_account": bank_account,
        "card_account": card_account,
        "accounts": [a for a in (bank_account, card_account) if a is not None],
        "has_pattern": pattern is not None,
        "naming": naming,
        # How many transactions are paired to it already (a payoff with one
        # leg paired, a bill with a broken match).
        "already_paired": _id_or_none(occurrence_row.get("match_count")) or 0,
        "is_paid": _text_or_none(occurrence_row.get("status")) == "paid",
        "is_broken": _text_or_none(occurrence_row.get("status")) == "broken",
        "own_legs": [],  # a payoff's legs that are already paired (the board)
        # The accounts the caller's data knows that are not this series'.
        "other_accounts": set(),
        "family": None,  # the board fills these two in from the profile
        "partners": set(),
        # {cents: the run}: what pays this occurrence together with the open
        # ones next to it (the board: see _note_sums_with_neighbours)
        "sums_with_neighbours": {},
    }


# %%
# Learning from history #


def learn_profiles(df_history, df_series=None) -> dict:
    """What the confirmed matches teach about each series: {series_id: profile}.

    A profile is a plain dict built from the payments of the series' newest
    PROFILE_MEMORY paid occurrences:

    - payments: how many payments it was built from
    - wordings: {payee words of a description: how many payments carried them}
    - offsets: {days from the due date to posting: how many payments},
      with earliest_offset and latest_offset
    - amounts_paid: every amount paid, in cents; amount_low and amount_high;
      amounts_repeat: do most payments repeat an amount paid another time
    - pays_in / pays_out: has money come in / gone out
    - per_occurrence: how many transactions usually pay one occurrence
    - partners: the families it has shared one transaction with (a split),
      going by the transactions either of the two still remembers
    - family, series_ids: the line of series it covers (see _series_families)
      and which of them have payments

    A transaction shared between occurrences of the one family (a double
    payment) teaches the wording only. A series that replaces another shares
    one profile with it, so the new series is known from its first
    occurrence. A series with no match in its line has no profile.
    """
    family_of = _series_families(df_series)
    return _profiles_from_history(_read_history(df_history, family_of), family_of)


def _read_history(df_history, family_of: dict) -> list:
    """The confirmed matches as plain dicts, one per match that can teach.

    `key` identifies the match's transaction the way _prepare_transactions
    does, `share_cents` is the share of it the match states (None: the
    whole transaction) and `expected_cents` what its occurrence expects
    (None when the frame has no occurrence_amount). A row with a hole in
    it is left out.
    """
    matches = []
    if df_history is None or len(df_history) == 0:
        return matches
    columns = zip(
        _column(df_history, "series_id"),
        _column(df_history, "occurrence_id"),
        _column(df_history, "due_date"),
        _column(df_history, "txn_account_id"),
        _column(df_history, "txn_post_date"),
        _column(df_history, "txn_description"),
        _column(df_history, "txn_amount"),
        _column(df_history, "txn_occurrence"),
        _column(df_history, "matched_amount"),
        _column(df_history, "series_name"),
        _column(df_history, "occurrence_amount"),
    )
    for row in columns:
        series_id, occurrence_id, due_date, account, post_date = row[:5]
        description, amount, nth, share, series_name, expected = row[5:]
        series_id = _id_or_none(series_id)
        amount = _number_or_none(amount)
        post_day = _day_or_none(post_date)
        due_day = _day_or_none(due_date)
        if series_id is None or amount is None or post_day is None or due_day is None:
            continue  # a row with holes teaches nothing
        as_stored = _as_stored(description)
        description = (_text_or_none(description) or "").lower()
        cents = round(amount * 100)
        share = _number_or_none(share)
        expected = _number_or_none(expected)
        account = _account_or_none(account)
        matches.append(
            {
                "series_id": series_id,
                "series_name": _text_or_none(series_name) or "another series",
                "family": family_of.get(series_id, series_id),
                "occurrence_id": _id_or_none(occurrence_id),
                "due_day": due_day,
                "words": _payee_words(description),
                "amount": amount,
                "cents": cents,
                "offset": post_day - due_day,
                "account": account,
                "day": post_day,
                "key": (account, post_day, as_stored, cents, _id_or_none(nth) or 0),
                "share_cents": None if share is None else round(share * 100),
                # what the claiming occurrence expects, when the frame says
                "expected_cents": None if expected is None else round(expected * 100),
            }
        )
    return matches


def _profiles_from_history(matches: list, family_of: dict) -> dict:
    """{series_id: profile} from the matches _read_history returns."""
    matches_of = {}  # family -> its past matches
    families_of_txn = {}  # transaction -> the families it paid
    for match in matches:
        matches_of.setdefault(match["family"], []).append(match)
        families_of_txn.setdefault(match["key"], set()).add(match["family"])

    family_profiles = {}
    for family, family_matches in matches_of.items():
        family_profiles[family] = _profile_from_matches(family, family_matches)
    # Two families are split partners when a transaction that one of them
    # still remembers paid them both. An old split neither remembers is over.
    for family, profile in family_profiles.items():
        for key in profile["keys"]:
            for other in families_of_txn[key] - {family}:
                profile["partners"].add(other)
                family_profiles[other]["partners"].add(family)

    profiles = dict(family_profiles)
    for series_id, family in family_of.items():
        if family in family_profiles:
            profiles[series_id] = family_profiles[family]
    return profiles


def _attach_claims(txns: list, matches: list) -> None:
    """Note on each transaction the confirmed matches that already claim it."""
    claims_of = {}
    for match in matches:
        claims_of.setdefault(match["key"], []).append(match)
    for txn in txns:
        txn["claims"] = claims_of.get(txn["key"], [])


def _known_accounts(df_series, df_open, txns: list, matches: list) -> set:
    """Every account the caller's data names: a series', a transaction's."""
    accounts = set()
    for frame in (df_series, df_open):
        if frame is None or len(frame) == 0:
            continue
        for name in ("auto_pay_account_id", "transfer_account_id"):
            for value in _column(frame, name):
                accounts.add(_account_or_none(value))
    accounts.update(txn["account"] for txn in txns)
    accounts.update(match["account"] for match in matches)
    accounts.discard(None)
    return accounts


def _numbers_naming_a_series(matches: list) -> dict:
    """{four-digit word: the families whose past memos keep carrying it}.

    A bank can name a card by a number that is not the account's id here
    ("card ending in 4321" for the account held as 5678). A number in at
    least ACCOUNT_NAME_SHARE of a family's past memos on one account, and in
    more than one of them, is taken for such a name. A date or a reference
    shows up once and is not.
    """
    memos_on = {}  # (family, account) -> how many matches
    carrying = {}  # (family, account, word) -> how many of those carry it
    for match in matches:
        where = (match["family"], match["account"])
        memos_on[where] = memos_on.get(where, 0) + 1
        for word in match["words"]:
            if word.isdigit():
                carrying[where + (word,)] = carrying.get(where + (word,), 0) + 1
    named_by = {}
    for (family, account, word), memos in carrying.items():
        if memos > 1 and memos >= ACCOUNT_NAME_SHARE * memos_on[(family, account)]:
            named_by.setdefault(word, set()).add(family)
    return named_by


def _other_accounts(occurrence: dict, known_accounts: set, named_by: dict) -> set:
    """The numbers that, in a memo, name an account that is not this series'.

    Every account id the data knows and every number another series' memos
    keep carrying (see _numbers_naming_a_series), less the series' own two
    accounts.
    """
    others = set(known_accounts)
    for word, families in named_by.items():
        if families - {occurrence["family"]}:
            others.add(word)
    return others - set(occurrence["accounts"])


def _series_families(df_series) -> dict:
    """{series_id: family} for every series that replaces another.

    The family is the id of the first series in the line: if 12 replaces 7
    and 30 replaces 12, all three are family 7. A series that replaces
    nothing is its own family and is not in the answer.
    """
    if df_series is None or len(df_series) == 0:
        return {}
    replaces = {}  # series id -> the id of the series it replaces
    ids = _column(df_series, "id")
    replaced_ids = _column(df_series, "replaces_series_id")
    for series_id, replaced_id in zip(ids, replaced_ids):
        series_id = _id_or_none(series_id)
        replaced_id = _id_or_none(replaced_id)
        if series_id is not None and replaced_id is not None:
            replaces[series_id] = replaced_id

    family_of = {}
    for series_id in replaces:
        family = series_id
        walked = set()  # a loop of replacements stops the walk
        while family in replaces and family not in walked:
            walked.add(family)
            family = replaces[family]
        family_of[series_id] = family
    return family_of


def _profile_from_matches(family: int, matches: list) -> dict:
    """Fold one family's past matches into a profile (see learn_profiles)."""
    # Newest occurrences first; only the newest PROFILE_MEMORY of them teach.
    newest_first = sorted(
        matches, key=lambda match: (-match["due_day"], match["occurrence_id"] or 0)
    )
    remembered = []
    occurrence_ids = []
    for match in newest_first:
        if match["occurrence_id"] not in occurrence_ids:
            if len(occurrence_ids) >= PROFILE_MEMORY:
                break
            occurrence_ids.append(match["occurrence_id"])
        remembered.append(match)

    # One lesson per transaction. A transaction paired to several occurrences
    # of this one family (a double payment) is not an ordinary payment: it
    # teaches the wording, and neither its amount nor its days. Counted over
    # everything the family was paired with: a double payment stays one after
    # the older of its occurrences is no longer remembered.
    claims_on = {}  # transaction -> how many of the family's matches are on it
    for match in matches:
        claims_on[match["key"]] = claims_on.get(match["key"], 0) + 1
    payments = []
    transactions_of = {}  # occurrence_id -> how many transactions paid it
    for match in remembered:
        occurrence_id = match["occurrence_id"]
        transactions_of[occurrence_id] = transactions_of.get(occurrence_id, 0) + 1
        if match["key"] not in [payment["key"] for payment in payments]:
            payments.append(match)
    ordinary = [payment for payment in payments if claims_on[payment["key"]] == 1]
    if len(ordinary) == 0:
        ordinary = payments  # nothing else to go by

    wordings = {}
    for payment in payments:
        wordings[payment["words"]] = wordings.get(payment["words"], 0) + 1
    offsets = {}
    times_paid = {}  # cents -> how many payments were for exactly that
    for payment in ordinary:
        offsets[payment["offset"]] = offsets.get(payment["offset"], 0) + 1
        times_paid[payment["cents"]] = times_paid.get(payment["cents"], 0) + 1
    amounts = [payment["amount"] for payment in ordinary]
    repeats = [payment for payment in ordinary if times_paid[payment["cents"]] > 1]
    counts = sorted(transactions_of.values())
    return {
        "family": family,
        "series_ids": {match["series_id"] for match in matches},
        "keys": {match["key"] for match in remembered},
        "payments": len(payments),
        "wordings": wordings,
        "offsets": offsets,
        "day_lessons": len(ordinary),
        "earliest_offset": min(offsets),
        "latest_offset": max(offsets),
        "amounts_paid": set(times_paid),
        "amount_low": min(amounts),
        "amount_high": max(amounts),
        "amounts_repeat": len(repeats) >= AMOUNTS_REPEAT_SHARE * len(ordinary),
        "pays_in": any(amount > 0 for amount in amounts),
        "pays_out": any(amount < 0 for amount in amounts),
        "per_occurrence": counts[(len(counts) - 1) // 2],  # the median
        "partners": set(),  # filled in by learn_profiles
    }


def _day_fit(offset: int, profile: dict) -> float:
    """How well a day offset agrees with where past payments landed, 0 to 1.

    Offsets count days from the due date to posting. Every past payment
    votes: a full vote for the very same offset, less for each day apart,
    nothing beyond USUAL_DAY_SPREAD. The answer is the average vote, so a
    series paid on two habits (autopay on the due date, or by hand two weeks
    early) rates both, and the gap between them not at all.
    """
    votes = 0.0
    for past_offset, payments in profile["offsets"].items():
        days_apart = abs(offset - past_offset)
        if days_apart <= USUAL_DAY_SPREAD:
            votes = votes + payments * (1 - days_apart / (USUAL_DAY_SPREAD + 1))
    return votes / profile["day_lessons"]


def _payee_similarity(txn: dict, profile: dict) -> tuple:
    """How like the series' past payments a description reads.

    Returns (the share of words in common with the closest past wording, how
    many past payments were worded like it). The share is words in both over
    words in either, so "ACME GAS" against "ACME GAS AUTOPAY" is 2 of 3.
    """
    best_similarity = 0.0
    alike = 0
    for past_words, payments in profile["wordings"].items():
        every_word = len(txn["words"] | past_words)
        if every_word == 0:
            continue
        similarity = len(txn["words"] & past_words) / every_word
        if similarity >= PAYEE_MIN_SIMILARITY:
            alike = alike + payments
        best_similarity = max(best_similarity, similarity)
    return best_similarity, alike


# %%
# Scoring one occurrence's candidates #


def _score_candidates(occurrence: dict, txns: list, legs_index: dict, profile) -> list:
    """Score the transactions near the occurrence's due date; best first.

    Near means inside the series' day window, stretched to cover where its
    past payments landed, or within PAYEE_WINDOW_DAYS when the description
    reads like its past payments. One payment for several occurrences is
    near each of them when it is near a later one of them (see
    _later_due_days_paid_with).
    """
    due_day = occurrence["due_day"]
    earliest_day = due_day - occurrence["window_days"]
    latest_day = due_day + occurrence["window_days"]
    if profile is not None:
        early = profile["earliest_offset"] - USUAL_DAY_SPREAD
        late = profile["latest_offset"] + USUAL_DAY_SPREAD
        earliest_day = min(earliest_day, due_day + early)
        latest_day = max(latest_day, due_day + late)
    # The profile is another series' (the one this series replaces) until
    # this series has a payment of its own.
    is_inherited = False
    if profile is not None:
        is_inherited = occurrence["series_id"] not in profile["series_ids"]

    candidates = []
    for txn in txns:
        if txn["claims"] and not _open_to(occurrence, txn):
            continue
        if occurrence["own_legs"] and not _is_other_leg(txn, occurrence["own_legs"]):
            continue
        outside = txn["day"] < earliest_day or txn["day"] > latest_day
        for later_day in _later_due_days_paid_with(occurrence, txn, profile):
            # one payment for several occurrences: near any later one will do
            later = later_day - due_day
            if earliest_day + later <= txn["day"] <= latest_day + later:
                outside = False
        if outside:
            if profile is None or abs(txn["day"] - due_day) > PAYEE_WINDOW_DAYS:
                continue
            if _payee_similarity(txn, profile)[0] < PAYEE_MIN_SIMILARITY:
                continue
        candidate = _score_pair(occurrence, txn, legs_index, profile)
        if is_inherited:
            # The new series may have a new payee or a new price: score it by
            # its own row as well and keep the better reading. Whether it is
            # confident is judged on its own row alone.
            own = _score_pair(occurrence, txn, legs_index, None)
            inherited = (candidate["evidence"], candidate["score"])
            if (own["evidence"], own["score"]) >= inherited:
                candidate = own
            candidate["own_score"] = own["score"]
        candidate["outside_usual_days"] = outside
        if outside and candidate["new_amount"]:
            # Found by its payee alone, weeks off, for an amount the series
            # never paid: the same payee charging for something else.
            candidate["evidence"] = False
        candidates.append(candidate)
    # Ties keep the fixed order of _prepare_transactions: the sort is stable.
    candidates.sort(key=lambda candidate: (-candidate["score"], candidate["days_off"]))
    return candidates


def _score_pair(occurrence: dict, txn: dict, legs_index: dict, profile) -> dict:
    """Score one transaction against one occurrence.

    Returns a candidate: the transaction's `position`, its `score`, the
    `reasons` in words, and `evidence` (does anything identify it as a
    payment of this series, so that the board should list it).
    """
    offset = txn["day"] - occurrence["due_day"]
    days_off = abs(offset)
    day_fit = _fit_of_the_day(occurrence, offset, profile)
    judged_offset = offset  # from the due day the payment's day is judged by
    for later_day in _later_due_days_paid_with(occurrence, txn, profile):
        later_fit = _fit_of_the_day(occurrence, txn["day"] - later_day, profile)
        if later_fit > day_fit:
            day_fit = later_fit
            judged_offset = txn["day"] - later_day

    if occurrence["is_transfer"]:
        candidate = _score_transfer(occurrence, txn, legs_index, profile, day_fit)
    else:
        candidate = _score_bill(occurrence, txn, profile, day_fit)

    if profile is None:
        candidate["on_usual_days"] = abs(judged_offset) <= USUAL_DAY_SPREAD
    else:
        candidate["on_usual_days"] = day_fit >= USUAL_DAY_FIT
    days = "1 day" if days_off == 1 else f"{days_off} days"
    if judged_offset != offset:
        candidate["reasons"].append(f"{days} after due, paid with a later occurrence")
    elif profile is not None and day_fit >= USUAL_DAY_FIT:
        candidate["reasons"].append("usual day")
    elif offset == 0:
        candidate["reasons"].append("on the due date")
    else:
        candidate["reasons"].append(f"{days} {'after' if offset > 0 else 'before'} due")
    candidate["position"] = txn["position"]
    candidate["pending"] = txn["pending"]
    candidate["days_off"] = days_off
    candidate["covers"], candidate["backed"] = _occurrences_covered(occurrence, txn)
    candidate["claims"] = txn["claims"]
    candidate["own_claim"] = _has_own_claim(occurrence, txn)
    candidate["familiar"] = _is_familiar(occurrence, txn, profile)
    candidate["score"] = round(candidate["score"], 3)
    return candidate


def _fit_of_the_day(occurrence: dict, offset: int, profile) -> float:
    """How well a day offset from a due day suits the series, 0 to 1."""
    if profile is None:
        return max(0.0, 1 - abs(offset) / (occurrence["window_days"] + 1))
    return _day_fit(offset, profile)


def _is_familiar(occurrence: dict, txn: dict, profile) -> bool:
    """Does the description settle that the transaction is this series'?

    It names the series (its pattern or its name), or it reads like at
    least FAMILIAR_PAYEE_PAYMENTS of the series' past payments. One past
    payment worded alike is not that: it may itself have been a mistake.
    """
    if _names_the_series(occurrence, txn):
        return True
    if profile is None:
        return False
    similarity, alike = _payee_similarity(txn, profile)
    return similarity >= PAYEE_MIN_SIMILARITY and alike >= FAMILIAR_PAYEE_PAYMENTS


def _later_due_days_paid_with(occurrence: dict, txn: dict, profile) -> list:
    """The later due days a payment's day may be judged from, besides its own.

    One payment for several occurrences comes when the last of them is
    paid, so it is late for the older ones however punctual it is. When
    the amount pays this occurrence together with later open ones (see
    _note_sums_with_neighbours), those are their due days. Never an earlier
    one: nobody pays a month ahead to catch up. Only for a transaction
    the description settles as this series' (see _is_familiar): an
    amount alone does not reach back over months.
    """
    if occurrence["is_transfer"] or not _is_familiar(occurrence, txn, profile):
        return []
    left = _left_of_the_payment(occurrence, txn)
    together = occurrence["sums_with_neighbours"].get(left)
    if together is None:
        return []
    return sorted(together["later_due_days"])


def _new_candidate() -> dict:
    """A candidate with nothing scored yet."""
    return {
        "score": 0.0,
        "reasons": [],
        "evidence": False,
        "partner": None,  # a payoff's other leg: that transaction's position
        "new_amount": False,  # see _score_bill
    }


def _names_the_series(occurrence: dict, txn: dict) -> bool:
    """Does the description carry the series' match_pattern (or its name)?"""
    for naming in occurrence["naming"]:
        if naming.search(txn["description"]) is not None:
            return True
    return False


def _score_transfer(
    occurrence: dict, txn: dict, legs_index: dict, profile, day_fit: float
) -> dict:
    """Score a candidate for a card payoff, ignoring the placeholder amount.

    What identifies a payoff instead: it moves between the series' two
    accounts in the right direction (out of the bank, onto the card), the
    bank-side memo usually names the card ("...card ending in 1234") or reads
    like past payoffs, the series' own match_pattern, and the other leg
    (same amount, opposite sign, other account) posting within a few days. A
    transaction that is neither on the bank account nor on the card scores
    nothing.
    """
    bank_account = occurrence["bank_account"]
    card_account = occurrence["card_account"]
    candidate = _new_candidate()

    on_bank = bank_account is not None and txn["account"] == bank_account
    on_card = card_account is not None and txn["account"] == card_account
    if not on_bank and not on_card:
        return candidate

    score = SCORE_ACCOUNT_HIT + (SCORE_BANK_LEG if on_bank else 0.0)
    if (on_bank and txn["amount"] < 0) or (on_card and txn["amount"] > 0):
        score = score + SCORE_DIRECTION
    else:
        # a card purchase or a bank credit: not a payoff
        candidate["score"] = score * WRONG_DIRECTION_SHARE
        candidate["reasons"].append("money moves the wrong way")
        return candidate

    # Who it pays: the memo names the card, or reads like past payoffs. The
    # card number is itself a payee word, so only the larger of the two counts.
    card_points = 0.0
    payee_points = 0.0
    if profile is not None and not _names_another_account(occurrence, txn, profile):
        payee_points = _score_payee(candidate, txn, profile)
    if card_account is not None and card_account in txn["description"]:
        card_points = SCORE_CARD_ID_IN_DESCRIPTION
        candidate["reasons"].append("names the card")
    score = score + max(card_points, payee_points)

    if occurrence["has_pattern"] and _names_the_series(occurrence, txn):
        score = score + SCORE_PATTERN_HIT
        candidate["reasons"].append("matches the series pattern")

    other_account = card_account if on_bank else bank_account
    other_leg = _find_counterpart(legs_index, other_account, txn, occurrence)
    if other_leg is not None:
        score = score + SCORE_LEG_PAIR
        candidate["partner"] = other_leg["position"]
        candidate["reasons"].append("other leg posted nearby")

    candidate["evidence"] = len(candidate["reasons"]) > 0
    candidate["score"] = score + SCORE_DATE_MAX * day_fit
    return candidate


def _names_another_account(occurrence: dict, txn: dict, profile: dict) -> bool:
    """Does the memo name an account that is not one of this series'?

    A bare four-digit word is how a memo names a card or an account. One that
    names another account (see _other_accounts), and is not a number this
    series' past memos carried, says the payment went somewhere else,
    however alike the rest reads ("Payment to Acme card ending in 9012"
    against a series for card 5678). Any other number is an ordinary word:
    a date, a year, a reference.
    """
    carried = set()  # the numbers its own past memos had
    for words in profile["wordings"]:
        carried.update(word for word in words if word.isdigit())
    for word in txn["words"]:
        if not (len(word) == 4 and word.isdigit()) or word in carried:
            continue
        if word in occurrence["other_accounts"]:
            return True
    return False


def _has_two_legs(occurrence: dict) -> bool:
    """A payoff between two held accounts: paid by a bank leg and a card leg."""
    if not occurrence["is_transfer"]:
        return False
    return bool(occurrence["bank_account"] and occurrence["card_account"])


def _is_other_leg(txn: dict, legs: list) -> bool:
    """Is the transaction the equal, opposite leg of one that is already paired?"""
    for leg in legs:
        if txn["account"] == leg["account"] or txn["cents"] != -leg["cents"]:
            continue
        if abs(txn["day"] - leg["day"]) <= LEG_PAIR_DAYS:
            return True
    return False


def _find_counterpart(legs_index: dict, account_id, txn: dict, occurrence: dict):
    """The equal, opposite leg on the other account within LEG_PAIR_DAYS, or None.

    A leg that is already paired counts only when it is paired to this very
    occurrence (the card leg is in, the bank leg is still to pair).
    """
    nearest = None
    nearest_days = LEG_PAIR_DAYS + 1
    if account_id is None:
        return nearest
    for other in legs_index.get((account_id, -txn["cents"]), []):
        paired_elsewhere = False
        for claim in other["claims"]:
            if claim["occurrence_id"] != occurrence["occurrence_id"]:
                paired_elsewhere = True
        if paired_elsewhere:
            continue
        days_apart = abs(other["day"] - txn["day"])
        if days_apart < nearest_days:
            nearest = other
            nearest_days = days_apart
    return nearest


def _score_payee(candidate: dict, txn: dict, profile: dict) -> float:
    """Points for carrying the payee words of the series' past payments."""
    similarity, alike = _payee_similarity(txn, profile)
    if similarity < PAYEE_MIN_SIMILARITY:
        return 0.0
    wording = "same payee as" if similarity == 1 else "payee like"
    payments = "1 past payment" if alike == 1 else f"{alike} past payments"
    candidate["reasons"].append(f"{wording} {payments}")
    return SCORE_PAYEE * similarity


def _score_bill(occurrence: dict, txn: dict, profile, day_fit: float) -> dict:
    """Score a candidate for a bill or a paycheck: payee, name, amount, account.

    It is evidence (worth listing) when the description identifies it, by
    payee or by name, or when the amount is a known one on the account the
    series names (or on any account, when the series names none).

    `new_amount` marks an amount that agrees with nothing known about a
    series whose amounts repeat (or that has no history): the same payee
    charging for something else, or a price change beyond the tolerance.
    Listed, never confident.
    """
    candidate = _new_candidate()
    score = 0.0

    if profile is not None:
        score = score + _score_payee(candidate, txn, profile)
    if _names_the_series(occurrence, txn):
        score = score + SCORE_PATTERN_HIT
        if occurrence["has_pattern"]:
            candidate["reasons"].append("matches the series pattern")
        else:
            candidate["reasons"].append("names the series")
    is_identified = len(candidate["reasons"]) > 0

    amount_points, amount_is_known = _score_amount(candidate, occurrence, txn, profile)
    score = score + amount_points
    amounts_repeat = profile is None or profile["amounts_repeat"]
    candidate["new_amount"] = amount_points == 0 and amounts_repeat

    on_named_account = txn["account"] in occurrence["accounts"]
    if on_named_account:
        score = score + SCORE_ACCOUNT_HIT
    names_no_account = len(occurrence["accounts"]) == 0
    if is_identified or (amount_is_known and (on_named_account or names_no_account)):
        candidate["evidence"] = True
    candidate["score"] = score + SCORE_DATE_MAX * day_fit

    if _moves_the_wrong_way(occurrence, txn, profile):
        candidate["score"] = candidate["score"] * WRONG_DIRECTION_SHARE
        candidate["evidence"] = False
        candidate["reasons"] = ["money moves the wrong way"]
    return candidate


def _score_amount(candidate: dict, occurrence: dict, txn: dict, profile) -> tuple:
    """Points for the amount, and whether the amount is a known one.

    Known means it can identify a payment by itself: the expected amount to
    the cent, or an amount the series paid before to the cent. A merely
    close amount is known only while there is no history to know the payee
    by, and then only within COLD_START_AMOUNT_TOLERANCE. Inside the range
    of past payments is never enough.
    """
    expected = occurrence["amount"]
    tolerance = occurrence["tolerance"]
    if expected != 0 and txn["cents"] == round(expected * 100):
        candidate["reasons"].append("exact amount")
        return SCORE_EXACT_AMOUNT, True
    if profile is not None and txn["cents"] in profile["amounts_paid"]:
        candidate["reasons"].append("an amount paid before")
        return SCORE_CLOSE_AMOUNT, True
    shared = _shared_payment_in_words(occurrence, txn)
    if shared is not None:
        candidate["reasons"].append(shared)
        return SCORE_CLOSE_AMOUNT, False
    dollars_off = abs(txn["amount"] - expected)
    if expected != 0 and dollars_off <= tolerance:
        candidate["reasons"].append("close to the expected amount")
        is_known = profile is None and dollars_off <= COLD_START_AMOUNT_TOLERANCE
        return SCORE_CLOSE_AMOUNT, is_known
    if profile is None:
        return 0.0, False
    low = profile["amount_low"] - tolerance
    high = profile["amount_high"] + tolerance
    if low <= txn["amount"] <= high:
        candidate["reasons"].append("usual amount")
        return SCORE_CLOSE_AMOUNT, False
    return 0.0, False


def _moves_the_wrong_way(occurrence: dict, txn: dict, profile) -> bool:
    """A refund against a bill, a debit against a paycheck."""
    comes_in = txn["amount"] > 0
    if profile is not None:
        if profile["pays_in"] if comes_in else profile["pays_out"]:
            return False  # the series was paid this way before
    expected = occurrence["amount"]
    if expected == 0:
        return profile is not None  # no stated direction: history decides
    return comes_in != (expected > 0)


def _transactions_expected(occurrence: dict, profile) -> int:
    """How many transactions pay one occurrence of this series."""
    if _has_two_legs(occurrence):
        return 2  # the bank leg and the card leg
    if profile is not None:
        return profile["per_occurrence"]
    return 1


def _occurrences_covered(occurrence: dict, txn: dict) -> tuple:
    """How many occurrences of the series what is left of the amount pays.

    Returns (count, backed). The count is 1, 2 or 3: two or three when what
    is left is the expected amounts of that many open occurrences of the
    series added up, this one and the ones next to it by due date (two
    invoices settled with one payment, alike or not), or exactly that many
    times this one's expected amount. `backed` says the sharing rests on
    more than this occurrence's own amount: its neighbours are on the board,
    or another occurrence of the series already claims part of the
    transaction.

    What is left is the amount less what its confirmed claims took (see
    _left_of_the_payment). A payoff's expected amount is a placeholder, so a
    payoff is always (1, False).
    """
    expected_cents = round(occurrence["amount"] * 100)
    if occurrence["is_transfer"] or expected_cents == 0:
        return 1, False
    has_own_claim = _has_own_claim(occurrence, txn)
    left = _left_of_the_payment(occurrence, txn)
    if left == expected_cents:
        return 1, has_own_claim
    together = occurrence["sums_with_neighbours"].get(left)
    if together is not None:
        return together["count"], True
    for times in (2, 3):
        if left == times * expected_cents:
            return times, has_own_claim
    return 1, False


def _has_own_claim(occurrence: dict, txn: dict) -> bool:
    """Does another occurrence of this one's series already claim the transaction?"""
    for claim in txn["claims"]:
        if claim["family"] == occurrence["family"]:
            return True
    return False


def _left_of_the_payment(occurrence: dict, txn: dict) -> int:
    """Cents of the transaction its confirmed claims leave for this occurrence.

    A stated share is taken off. A whole claim by an occurrence of this
    one's series keeps what that occurrence expects and leaves the rest:
    the state a double payment is in once it was paired whole to its first
    occurrence. When that occurrence expects the whole payment, nothing is
    left. (With no expected amount in the history, it is taken to expect
    what this one does.) A whole claim by another series takes nothing off
    here: whether the two share a payment is _may_take's question.
    """
    left = txn["cents"]
    for claim in txn["claims"]:
        if claim["share_cents"] is not None:
            left = left - claim["share_cents"]
        elif claim["family"] == occurrence["family"]:
            kept = claim["expected_cents"]
            if kept is None:
                kept = round(occurrence["amount"] * 100)
            left = left - kept
    return left


def _shared_payment_in_words(occurrence: dict, txn: dict):
    """How the amount is one payment for several occurrences, in words; else None."""
    covers, backed = _occurrences_covered(occurrence, txn)
    if covers == 1 and not backed:
        return None
    expected_cents = round(occurrence["amount"] * 100)
    for times, wording in ((2, "twice"), (3, "three times")):
        if txn["cents"] == times * expected_cents:
            return f"{wording} the expected amount"
    count = {1: "this occurrence", 2: "two occurrences", 3: "three occurrences"}[covers]
    if _has_own_claim(occurrence, txn):
        return f"what is left of it pays {count}"
    return f"the amount of {count} together"


def _open_to(occurrence: dict, txn: dict) -> bool:
    """May this occurrence still be offered a transaction that is already paired?

    Not when the stated shares add up to the whole transaction and not when
    the occurrence itself is one of the claims. Beside a claim of another
    series only when the two share payments (see _may_take). Beside a claim
    of its own series only when what that left is this occurrence's amount,
    alone or with its neighbours (see _occurrences_covered); a payoff's leg
    is never shared between two periods.
    """
    claims = txn["claims"]
    shares = [claim["share_cents"] for claim in claims]
    if None not in shares and sum(shares) == txn["cents"]:
        return False  # nothing of it is left
    for claim in claims:
        if claim["occurrence_id"] == occurrence["occurrence_id"]:
            return False
    covers, backed = _occurrences_covered(occurrence, txn)
    if _has_own_claim(occurrence, txn) and not backed:
        return False
    others = [c["family"] for c in claims if c["family"] != occurrence["family"]]
    return _may_take(occurrence, covers, others)


# %%
# The board #


def _resolve_contention(occurrences: dict, candidates_of: dict) -> dict:
    """Hand each transaction to the occurrence that scores it highest.

    Every (occurrence, candidate) pair on the board is taken best first. A
    pair is passed over when the occurrence already holds as many
    transactions as its series usually takes, when the transaction is held
    by an occurrence this one does not split payments with (another series
    it never shared one with, or an occurrence of its own series whose
    payment it is: the amount pays that one alone), or when a payoff
    already holds one leg and this is not the other. A pair waits its turn
    behind an older period of the same bill that barely trails it (see
    _older_period_to_wait_for).

    Returns {transaction position: [(occurrence_id, the score it took it
    at, how many occurrences it took it to pay)]} and sets each
    occurrence's `held` (the positions it holds).
    """
    wanted_by = {}  # (family, transaction) -> the candidates of a bill's periods
    queue = []  # (order, a running number for ties, candidate), best first
    for occurrence_id, candidates in candidates_of.items():
        occurrence = occurrences[occurrence_id]
        for candidate in candidates:
            candidate["occurrence_id"] = occurrence_id
            candidate["rank"] = candidate["score"]
            candidate["waiting"] = True  # it has not had its turn yet
            order = (-candidate["rank"], candidate["days_off"], occurrence_id)
            queue.append((order, len(queue), candidate))
            if not occurrence["is_transfer"]:
                key = (occurrence["family"], candidate["position"])
                wanted_by.setdefault(key, []).append(candidate)
    heapq.heapify(queue)
    queued = len(queue)

    holders_of = {}
    for occurrence in occurrences.values():
        occurrence["held"] = []
    while queue:
        order, _, candidate = heapq.heappop(queue)
        occurrence_id = order[2]
        position = candidate["position"]
        occurrence = occurrences[occurrence_id]
        held = occurrence["held"]
        candidate["waiting"] = False
        if len(held) >= occurrence["capacity"]:
            continue
        if occurrence["is_transfer"] and held and candidate["partner"] != held[0]:
            continue
        older = _older_period_to_wait_for(occurrence, candidate, occurrences, wanted_by)
        if older is not None:
            candidate["waiting"] = True
            candidate["rank"] = older["rank"] - RANK_STEP
            order = (-candidate["rank"], candidate["days_off"], occurrence_id)
            heapq.heappush(queue, (order, queued, candidate))
            queued = queued + 1
            continue
        holders = holders_of.get(position, [])
        # Its own series' claims were weighed when it was scored (_open_to):
        # what they left is what `covers` counts.
        own = occurrence["family"]
        families = [c["family"] for c in candidate["claims"] if c["family"] != own]
        is_its_own = False  # an occurrence of its series has it as its own payment
        for holder_id, _, holder_covers in holders:
            families.append(occurrences[holder_id]["family"])
            if occurrences[holder_id]["family"] == own and holder_covers < 2:
                is_its_own = True
        if is_its_own or not _may_take(occurrence, candidate["covers"], families):
            continue
        held.append(position)
        holder = (occurrence_id, candidate["score"], candidate["covers"])
        holders_of[position] = holders + [holder]
    return holders_of


def _older_period_to_wait_for(
    occurrence: dict, candidate: dict, occurrences: dict, wanted_by: dict
):
    """The older period of the same bill whose turn at the transaction is first.

    Two periods of one series score a transaction alike but for the day. An
    older period that still has room, has not had its turn at the
    transaction and trails this one by less than SAME_SERIES_LEAD goes
    first: the day speaks for neither, and a payment is for the oldest unpaid
    period. Not when the day does speak, the transaction being inside this
    period's day window and outside the older one's. Payoffs are left alone.

    Returns that period's candidate, or None. With several such periods any
    one will do: the pair is asked again when its turn comes round.
    """
    if occurrence["is_transfer"]:
        return None
    this_one = (occurrence["due_day"], occurrence["occurrence_id"])
    key = (occurrence["family"], candidate["position"])
    for other in wanted_by.get(key, []):
        older = occurrences[other["occurrence_id"]]
        if not other["waiting"] or len(older["held"]) >= older["capacity"]:
            continue
        if (older["due_day"], older["occurrence_id"]) >= this_one:
            continue
        if candidate["score"] - other["score"] >= SAME_SERIES_LEAD:
            continue
        if other["outside_usual_days"] and not candidate["outside_usual_days"]:
            continue
        return other
    return None


def _may_take(occurrence: dict, covers: int, families: list) -> bool:
    """May this occurrence hold a transaction alongside the ones that have it?

    families are the series (by family) of the occurrences that hold the
    transaction in this round and of the other series that already claim
    it. Another series is fine only when history has a transaction that
    paid both (a split). Its own series is fine only while the amount covers
    one more occurrence (see _occurrences_covered).
    """
    of_its_own_series = 0
    for family in families:
        if family == occurrence["family"]:
            of_its_own_series = of_its_own_series + 1
        elif family not in occurrence["partners"]:
            return False
    return of_its_own_series < covers


def _note_sums_with_neighbours(occurrences: dict) -> None:
    """Note on each open bill the amounts that pay it together with its neighbours.

    The open occurrences of one series (family) are taken in due order.
    Every run of two or three of them adds, to each occurrence in it,
    {their expected amounts added up, in cents: {"count": how many they
    are, "later_due_days": the due days of the ones after it}}. A payoff,
    a paid occurrence and one that expects nothing are in no run, and
    money in is never added to money out.
    """
    by_family = {}
    for occurrence in occurrences.values():
        cents = round(occurrence["amount"] * 100)
        if occurrence["is_transfer"] or occurrence["is_paid"] or cents == 0:
            continue
        by_family.setdefault(occurrence["family"], []).append(occurrence)
    for periods in by_family.values():
        periods.sort(key=lambda period: (period["due_day"], period["occurrence_id"]))
        cents = [round(period["amount"] * 100) for period in periods]
        for length in (2, 3):
            for start in range(len(periods) - length + 1):
                run = cents[start : start + length]
                if min(run) < 0 < max(run):
                    continue
                members = periods[start : start + length]
                for period in members:
                    noted = period["sums_with_neighbours"].setdefault(
                        sum(run), {"count": length, "later_due_days": set()}
                    )
                    if noted["count"] != length:
                        continue  # the same amount is also a shorter run: that one stands
                    for other in members:
                        if other["due_day"] > period["due_day"]:
                            noted["later_due_days"].add(other["due_day"])


def _split_list(
    occurrence: dict, candidates: list, holders_of: dict, occurrences: dict
) -> tuple:
    """An occurrence's candidates as (the ones it holds, the others worth showing).

    The others are the transactions nobody holds, plus, on an occurrence that
    is already due, the toss-ups: held elsewhere, but scored here within
    TOSS_UP_GAP of the holder. One held by another period of this same
    series is a toss-up only when it also landed on this occurrence's usual
    days. Every row gets its `share` (see _share_of_the_payment).
    """
    mine = []
    others = []
    for candidate in candidates:
        position = candidate["position"]
        holders = holders_of.get(position, [])
        # the other occurrences of this series that hold it as a shared payment
        sharing_it = []
        for holder_id, _, holder_covers in holders:
            if holder_id == occurrence["occurrence_id"]:
                continue
            if occurrences[holder_id]["family"] != occurrence["family"]:
                continue
            if holder_covers > 1:
                sharing_it.append(holder_id)
        candidate["share"] = _share_of_the_payment(occurrence, candidate, sharing_it)
        if position in occurrence["held"]:
            for claim in candidate["claims"]:
                candidate["reasons"].append(f"shared with {claim['series_name']}")
            for holder_id, _, _ in holders:
                if holder_id == occurrence["occurrence_id"]:
                    continue
                holder = occurrences[holder_id]
                shared_with = f"shared with {holder['series_name']}"
                if holder["family"] == occurrence["family"]:
                    shared_with = f"{shared_with} due {holder['due_text']}"
                candidate["reasons"].append(shared_with)
            candidate["shared_with"] = sharing_it
            mine.append(candidate)
            continue
        candidate["held_elsewhere"] = len(holders) > 0
        if holders:
            holder_score, holder_id = max((score, id_) for id_, score, _ in holders)
            if not occurrence["is_due"]:
                continue
            if candidate["score"] < holder_score - TOSS_UP_GAP:
                continue  # clearly the other occurrence's
            holder = occurrences[holder_id]
            if holder["family"] == occurrence["family"]:
                # Another period of this series has it. The two score it
                # alike but for the day, so it would always look like a tie:
                # it is one only if it landed on this occurrence's days too.
                if not candidate["on_usual_days"]:
                    continue
            also_fits = f"also fits {holder['series_name']} due {holder['due_text']}"
            candidate["reasons"].append(also_fits)
        others.append(candidate)
    return mine, others


def _share_of_the_payment(occurrence: dict, candidate: dict, sharing_it: list):
    """The part of a transaction this occurrence takes; None is all of it.

    One payment for two or three occurrences of the series is their
    expected amounts added up (see _occurrences_covered), so each of them
    takes its own expected amount. Stated when the payment is such a sum
    and the others are there to take the rest: the neighbours are open on
    the board, another occurrence of the series holds it too (sharing_it),
    or one already claims part of it. A double amount with nobody to take
    the rest is this occurrence's to pair whole.
    """
    if candidate["backed"] or (candidate["covers"] > 1 and len(sharing_it) > 0):
        return occurrence["amount"]
    return None


def _mark_confident(occurrence: dict, mine: list, others: list, in_doubt: set) -> None:
    """Set `confident` on the rows the occurrence holds; say why not when not.

    in_doubt holds the (occurrence, transaction) rows of the whole board that
    are in doubt by themselves: a payment shared between occurrences of one
    series is the pick of none of them unless it is a sound row for each.
    """
    doubt = _doubt_about_the_pick(occurrence, mine, others)
    for candidate in mine:  # best first: no row is marked below one that is not
        # A payoff's other leg goes with its first leg: it is the same payment.
        # The first leg is the row above, or the one paired before this round.
        has_first_leg = candidate is not mine[0] or len(occurrence["own_legs"]) > 0
        is_other_leg = occurrence["is_transfer"] and has_first_leg
        if doubt is None and not is_other_leg:
            doubt = _doubt_about_the_row(candidate)
        if doubt is None:
            for other_id in candidate["shared_with"]:
                if (other_id, candidate["position"]) in in_doubt:
                    doubt = "not a clear payment of the occurrence it is shared with"
        candidate["confident"] = doubt is None
        if doubt is not None:
            candidate["reasons"].append(f"not marked: {doubt}")


def _doubt_about_the_pick(occurrence: dict, mine: list, others: list):
    """Why nothing this occurrence holds can be confident, in words; else None."""
    if not occurrence["is_due"]:
        return "not due yet"
    for candidate in mine:
        if candidate["pending"]:
            return "still pending"
    for other in others:
        if other["held_elsewhere"]:
            continue  # shown as a toss-up; it is not free to take
        if other["own_claim"]:
            continue  # what another period of this series left of its payment
        if mine[0]["score"] - other["score"] < CONFIDENT_MIN_LEAD:
            return "another transaction fits nearly as well"
    return None


def _doubt_about_the_row(candidate: dict):
    """Why this held row is not confident by itself, in words; else None."""
    # A series that so far only inherited a profile is judged on its own row.
    if candidate.get("own_score", candidate["score"]) < CONFIDENT_MIN_SCORE:
        return "not a strong match"
    if candidate["outside_usual_days"]:
        return "far from the days this series is paid"
    if candidate["new_amount"]:
        return "an amount this series has not paid before"
    if candidate["covers"] > 1 + len(candidate["shared_with"]):
        return "the amount is for more occurrences than it is paired with"
    if candidate["share"] is not None and not candidate["familiar"]:
        return "several occurrences in one payment, from a payee it is hardly known by"
    return None


def _in_score_order(candidates: list) -> list:
    """The list as given, with no score higher than the one above it.

    Held rows come first whatever they scored, so a row below them can carry
    a higher score. It is lowered to the score above it: sorting the list by
    score must not undo the board's order.
    """
    ceiling = None
    for candidate in candidates:
        if ceiling is not None and candidate["score"] > ceiling:
            candidate["score"] = ceiling
        ceiling = candidate["score"]
    return candidates


def _to_frame(df_transactions: pd.DataFrame, candidates: list) -> pd.DataFrame:
    """The candidates' rows, in order, with score, confident, reason and share added."""
    positions = [candidate["position"] for candidate in candidates]
    scores = [float(candidate["score"]) for candidate in candidates]
    confident = [bool(candidate.get("confident", False)) for candidate in candidates]
    reasons = [", ".join(candidate["reasons"]) for candidate in candidates]
    shares = [candidate.get("share") for candidate in candidates]
    df_candidates = df_transactions.iloc[positions].copy().reset_index(drop=True)
    df_candidates["score"] = pd.Series(scores, dtype=float)
    df_candidates["confident"] = pd.Series(confident, dtype=bool)
    df_candidates["reason"] = pd.Series(reasons, dtype=object)
    df_candidates["share"] = pd.Series(shares, dtype=float)
    return df_candidates


# %%
