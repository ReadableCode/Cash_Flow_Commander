"""Tests for suggest_for_board and what it learns, on invented data only."""

# %%
# Imports #

import datetime as dt
import decimal
import random

import pandas as pd
import pytest

import expected_suggest

# %%
# Helpers #

TODAY = dt.date(2026, 6, 20)
POOL_COLUMNS = [
    "account_id",
    "post_date",
    "description",
    "amount",
    "occurrence",
    "pending",
]


def open_rows(*rows):
    """Open occurrences; each row is a dict of overrides on a plain monthly bill."""
    frame = []
    for number, overrides in enumerate(rows, start=1):
        row = {
            "occurrence_id": 100 + number,
            "series_id": number,
            "series_name": f"Series {number}",
            "due_date": dt.date(2026, 6, 5),
            "amount": -50.00,
            "amount_tolerance": None,
            "schedule_type": "monthly",
            "auto_pay_account_id": "1234",
            "is_transfer": False,
            "transfer_account_id": None,
            "match_pattern": None,
        }
        row.update(overrides)
        frame.append(row)
    return pd.DataFrame(frame)


def pool(rows):
    """Unmatched transactions from (account, post date, description, amount) tuples."""
    frame = [
        (account, day, text, amount, 0, False) for account, day, text, amount in rows
    ]
    return pd.DataFrame(frame, columns=POOL_COLUMNS)


def history(rows):
    """Confirmed matches from tuples.

    Each is (series, occurrence, due, account, posted, description, amount).
    """
    columns = [
        "series_id",
        "occurrence_id",
        "due_date",
        "txn_account_id",
        "txn_post_date",
        "txn_description",
        "txn_amount",
        "txn_occurrence",
    ]
    return pd.DataFrame([row + (0,) for row in rows], columns=columns)


def monthly_history(
    series_id, description, amounts, account="1234", offset=0, first_month=1
):
    """One past payment a month: due on the 5th, posted `offset` days off."""
    rows = []
    for number, amount in enumerate(amounts):
        due = dt.date(2025, first_month + number, 5)
        posted = due + dt.timedelta(days=offset)
        text = f"{description} {posted:%m/%d}"
        rows.append(
            (series_id, 1000 * series_id + number, due, account, posted, text, amount)
        )
    return rows


def board(df_open, df_pool, df_history=None, df_series=None, top_n=5, today=TODAY):
    return expected_suggest.suggest_for_board(
        df_open, df_pool, df_history, df_series, top_n, today
    )


# %%
# What history teaches #


def test_the_learned_payee_ranks_first_and_is_confident():
    past = history(
        monthly_history(
            1, "ACME GAS 0012345", [-55.13, -58.42, -57.00, -59.90, -56.31, -60.00]
        )
    )
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ANY SHOP", -57.00),
            ("1234", dt.date(2026, 6, 6), "ACME GAS 0099887 06/06", -57.77),
        ]
    )
    result = board(open_rows({"amount": -57.00}), df_pool, past)[101]
    assert list(result["description"])[0] == "ACME GAS 0099887 06/06"
    assert bool(result.iloc[0]["confident"])
    assert "same payee as 6 past payments" in result.iloc[0]["reason"]
    # all pool columns are kept, and the four new ones added
    added = {"score", "confident", "reason", "share"}
    assert set(POOL_COLUMNS) | added == set(result.columns)


def test_only_the_newest_payments_teach():
    old = monthly_history(1, "OLD PAYEE", [-50.00] * 3, first_month=1)
    rows = [
        (
            1,
            5000 + n,
            dt.date(2024, 1 + n, 5),
            "1234",
            dt.date(2024, 1 + n, 5),
            "NEW PAYEE",
            -50.00,
        )
        for n in range(12)
    ]
    # the three OLD PAYEE payments are the oldest of fifteen paid occurrences
    old = [
        (s, o, d - dt.timedelta(days=800), a, p - dt.timedelta(days=800), t, m)
        for s, o, d, a, p, t, m in old
    ]
    profile = expected_suggest.learn_profiles(history(old + rows))[1]
    assert profile["payments"] == expected_suggest.PROFILE_MEMORY
    assert frozenset({"old", "payee"}) not in profile["wordings"]


def test_a_refund_from_the_same_payee_is_not_listed():
    past = history(
        monthly_history(1, "ACME GAS", [-55.13, -58.42, -57.00, -59.90, -56.31, -60.00])
    )
    df_pool = pool([("1234", dt.date(2026, 6, 6), "ACME GAS 06/06", 57.12)])
    assert len(board(open_rows({"amount": -57.00}), df_pool, past)[101]) == 0
    # the one-occurrence entry point still returns it, scored low and named
    alone = expected_suggest.suggest_for_occurrence(
        open_rows({"amount": -57.00}).iloc[0], df_pool, history=past
    )
    assert len(alone) == 1 and alone.iloc[0]["score"] < 3
    assert "wrong way" in alone.iloc[0]["reason"]


def test_a_new_amount_on_a_series_whose_amounts_repeat_is_listed_but_not_confident():
    past = history(monthly_history(1, "ACME APPS BILL", [-6.49] * 8))
    df_open = open_rows({"amount": -6.49})
    other_charge = board(
        df_open,
        pool([("1234", dt.date(2026, 6, 5), "ACME APPS BILL 06/05", -33.27)]),
        past,
    )[101]
    assert len(other_charge) == 1
    assert not bool(other_charge.iloc[0]["confident"])
    assert (
        "not marked: an amount this series has not paid before"
        in other_charge.iloc[0]["reason"]
    )
    usual_charge = board(
        df_open,
        pool([("1234", dt.date(2026, 6, 5), "ACME APPS BILL 06/05", -6.49)]),
        past,
    )[101]
    assert bool(usual_charge.iloc[0]["confident"])


def test_a_bill_whose_amounts_vary_is_confident_on_a_new_amount():
    past = history(
        monthly_history(
            1, "ACME POWER", [-80.10, -95.42, -120.00, -143.90, -101.31, -88.00]
        )
    )
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME POWER 06/05", -212.48)])
    result = board(open_rows({"amount": -100.00}), df_pool, past)[101]
    assert bool(result.iloc[0]["confident"])


def test_an_exact_past_amount_lists_a_payment_whose_payee_was_renamed():
    past = history(monthly_history(1, "ACME LENDING", [-321.09] * 6))
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "NEWCO SERVICING PMT", -321.09),
            ("1234", dt.date(2026, 6, 5), "ANY SHOP", -318.00),
        ]
    )
    result = board(open_rows({"amount": -300.00}), df_pool, past)[101]
    assert list(result["description"]) == ["NEWCO SERVICING PMT"]
    assert "an amount paid before" in result.iloc[0]["reason"]
    assert not bool(result.iloc[0]["confident"])  # nothing names the payee
    # the same when the past amount is also within tolerance of the stated one
    result = board(open_rows({"amount": -319.00}), df_pool, past)[101]
    assert list(result["description"]) == ["NEWCO SERVICING PMT"]
    assert "an amount paid before" in result.iloc[0]["reason"]


def test_a_payment_made_weeks_early_is_found_by_its_payee_but_not_marked():
    past = history(
        monthly_history(
            1, "ACME WATER", [-40.00, -41.00, -39.50, -42.25, -40.75, -43.10]
        )
    )
    df_pool = pool(
        [("1234", dt.date(2026, 5, 14), "ACME WATER 05/14", -41.60)]
    )  # 22 days early
    result = board(open_rows({"amount": -40.00}), df_pool, past)[101]
    assert len(result) == 1
    assert not bool(result.iloc[0]["confident"])
    assert (
        "not marked: far from the days this series is paid" in result.iloc[0]["reason"]
    )
    # without the payee, nothing that far from the due date is looked at
    assert len(board(open_rows({"amount": -40.00}), df_pool, None)[101]) == 0


def test_a_pattern_must_start_a_word():
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "PEGASUS BUFFET", -20.00),
            ("1234", dt.date(2026, 6, 6), "ACME GAS*STATION", -31.00),
        ]
    )
    result = board(open_rows({"amount": -500.00, "match_pattern": "gas"}), df_pool)[101]
    assert list(result["description"]) == ["ACME GAS*STATION"]


def test_a_series_with_no_pattern_is_found_by_its_name_run_together():
    df_pool = pool([("1234", dt.date(2026, 6, 5), "SQ *ACMEGAS 8005550100", -31.00)])
    result = board(open_rows({"amount": -500.00, "series_name": "Acme Gas"}), df_pool)[
        101
    ]
    assert len(result) == 1 and "names the series" in result.iloc[0]["reason"]


# %%
# Cold start #


def test_with_no_history_an_exact_amount_on_the_named_account_is_listed():
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 4), "SOMETHING NEW", -50.00),
            ("9999", dt.date(2026, 6, 4), "SOMETHING ELSE", -50.00),  # another account
            (
                "1234",
                dt.date(2026, 6, 4),
                "NEARLY",
                -53.00,
            ),  # close, but not within a dollar
            ("1234", dt.date(2026, 6, 4), "UNRELATED", -12.00),
        ]
    )
    result = board(open_rows({}), df_pool)[101]
    assert list(result["description"]) == ["SOMETHING NEW"]
    assert not bool(
        result.iloc[0]["confident"]
    )  # an amount and an account alone are not enough


def test_with_no_history_a_name_and_an_exact_amount_are_confident():
    df_pool = pool([("1234", dt.date(2026, 6, 4), "ACME GYM MEMBERSHIP", -50.00)])
    result = board(open_rows({"match_pattern": "ACME GYM"}), df_pool)[101]
    assert bool(result.iloc[0]["confident"])


# %%
# The board #


def test_one_transaction_goes_to_one_occurrence():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows({}, {"series_name": "Lookalike", "amount": -50.00})
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00)])
    result = board(df_open, df_pool, past)
    assert len(result[101]) == 1 and bool(result[101].iloc[0]["confident"])
    # the other occurrence scored it well below: it is not shown there at all
    assert len(result[102]) == 0


def test_a_near_tie_stays_on_the_due_occurrence_that_lost_it():
    df_open = open_rows(
        {"series_name": "First"},
        {"series_name": "Second", "due_date": dt.date(2026, 6, 6)},
    )
    df_pool = pool([("1234", dt.date(2026, 6, 5), "SOMETHING NEW", -50.00)])
    result = board(df_open, df_pool)
    assert len(result[101]) == 1 and "also fits" not in result[101].iloc[0]["reason"]
    assert len(result[102]) == 1
    assert "also fits First due 2026-06-05" in result[102].iloc[0]["reason"]
    assert not bool(result[102].iloc[0]["confident"])
    # an occurrence that is not due yet is not shown the other's transaction
    not_due = board(df_open, df_pool, today=dt.date(2026, 6, 5))
    assert len(not_due[102]) == 0


def test_two_months_of_one_series_each_take_their_own_payment():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows(
        {"due_date": dt.date(2026, 5, 5)},
        {"series_id": 1, "due_date": dt.date(2026, 6, 5)},
    )
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00),
            ("1234", dt.date(2026, 5, 5), "ACME GAS 05/05", -50.00),
        ]
    )
    result = board(df_open, df_pool, past)
    assert list(result[101]["post_date"])[0] == dt.date(2026, 5, 5)
    assert list(result[102]["post_date"])[0] == dt.date(2026, 6, 5)
    assert bool(result[101].iloc[0]["confident"]) and bool(
        result[102].iloc[0]["confident"]
    )


def test_a_payoff_holds_both_legs_and_marks_them_together():
    payoff = {
        "series_name": "Acme Card",
        "amount": -25.00,  # the placeholder minimum payment
        "is_transfer": True,
        "transfer_account_id": "5678",
        "due_date": dt.date(2026, 6, 10),
    }
    df_pool = pool(
        [
            (
                "1234",
                dt.date(2026, 6, 8),
                "Payment to Acme card ending in 5678 06/08",
                -612.40,
            ),
            ("5678", dt.date(2026, 6, 9), "PAYMENT THANK YOU", 612.40),
            (
                "5678",
                dt.date(2026, 6, 9),
                "ANY SHOP",
                -25.00,
            ),  # a purchase on the card
            (
                "1234",
                dt.date(2026, 6, 9),
                "Payment to Acme card ending in 9012 06/09",
                -80.00,
            ),
        ]
    )
    result = board(open_rows(payoff), df_pool)[101]
    assert list(result["amount"]) == [-612.40, 612.40]
    assert list(result["confident"]) == [True, True]
    assert "names the card" in result.iloc[0]["reason"]
    assert "other leg posted nearby" in result.iloc[1]["reason"]


def test_series_that_split_one_payment_share_it():
    rows = []
    for number in range(6):
        due = dt.date(2025, 1 + number, 5)
        rows.append((1, 1000 + number, due, "1234", due, "ACME HOME LOAN", -1500.00))
        rows.append((2, 2000 + number, due, "1234", due, "ACME HOME LOAN", -1500.00))
    df_open = open_rows(
        {"series_name": "Loan", "amount": -1400.00},
        {"series_name": "Escrow", "amount": -100.00},
    )
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME HOME LOAN", -1500.00)])
    result = board(df_open, df_pool, history(rows))
    assert len(result[101]) == 1 and len(result[102]) == 1
    assert "shared with Escrow" in result[101].iloc[0]["reason"]
    assert "shared with Loan" in result[102].iloc[0]["reason"]
    assert bool(result[101].iloc[0]["confident"]) and bool(
        result[102].iloc[0]["confident"]
    )


def test_scores_never_rise_down_a_list():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows({}, {"series_id": 1, "due_date": dt.date(2026, 6, 12)})
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00),
            ("1234", dt.date(2026, 6, 12), "ACME GAS 06/12", -50.00),
            ("1234", dt.date(2026, 6, 9), "ACME GAS 06/09", -50.00),
        ]
    )
    for frame in board(df_open, df_pool, past).values():
        scores = list(frame["score"])
        assert scores == sorted(scores, reverse=True)
    # a near tie the first bill won: the second scored it above the row it holds
    df_open = open_rows(
        {"series_name": "First"},
        {"series_name": "Second", "due_date": dt.date(2026, 6, 9)},
    )
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 7), "SOMETHING NEW", -50.00),
            ("1234", dt.date(2026, 6, 12), "SOMETHING ELSE", -50.00),
        ]
    )
    second = board(df_open, df_pool)[102]
    assert list(second["description"]) == ["SOMETHING ELSE", "SOMETHING NEW"]
    assert "also fits First" in second.iloc[1]["reason"]
    assert list(second["score"]) == sorted(second["score"], reverse=True)


# %%
# What confident refuses #


def confident_setup():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00)])
    return open_rows({}), df_pool, past


def test_the_setup_is_confident():
    df_open, df_pool, past = confident_setup()
    assert bool(board(df_open, df_pool, past)[101].iloc[0]["confident"])


def test_an_occurrence_that_is_not_due_yet_is_never_confident():
    df_open, df_pool, past = confident_setup()
    result = board(df_open, df_pool, past, today=dt.date(2026, 6, 4))[101]
    assert len(result) == 1 and not bool(result.iloc[0]["confident"])
    assert "not marked: not due yet" in result.iloc[0]["reason"]


def test_a_pending_row_is_never_confident():
    df_open, df_pool, past = confident_setup()
    df_pool["pending"] = True
    result = board(df_open, df_pool, past)[101]
    assert len(result) == 1 and not bool(result.iloc[0]["confident"])
    assert "not marked: still pending" in result.iloc[0]["reason"]


def test_two_transactions_that_fit_alike_are_not_confident():
    df_open, df_pool, past = confident_setup()
    df_pool = pd.concat([df_pool, df_pool], ignore_index=True)
    df_pool.loc[1, "occurrence"] = 1  # the bank's second identical row
    result = board(df_open, df_pool, past)[101]
    assert len(result) == 2 and not result["confident"].any()
    assert "another transaction fits nearly as well" in result.iloc[0]["reason"]


# %%
# A series that replaces another #


def series_table():
    return pd.DataFrame(
        {"id": [1, 2], "name": ["Old Gas", "New Gas"], "replaces_series_id": [None, 1]}
    )


def test_a_replacing_series_knows_the_payee_from_its_first_occurrence():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows({"series_id": 2, "series_name": "New Gas", "amount": -62.00})
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ANY SHOP", -61.00),
            ("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -62.00),
        ]
    )
    result = board(df_open, df_pool, past, series_table())[101]
    # the close amount is listed too, as it would be for any new series
    assert list(result["description"]) == ["ACME GAS 06/05", "ANY SHOP"]
    assert "same payee as 6 past payments" in result.iloc[0]["reason"]
    assert result.iloc[0]["score"] > result.iloc[1]["score"] + 5
    # on its own row it has an amount and an account only: listed first, not marked
    assert not bool(result.iloc[0]["confident"])
    assert "not marked: not a strong match" in result.iloc[0]["reason"]
    # without the series table it is a cold start: no payee to know it by
    alone = board(df_open, df_pool, past, None)[101]
    assert list(alone["description"]) == ["ACME GAS 06/05", "ANY SHOP"]
    assert "payee" not in alone.iloc[0]["reason"]
    assert alone.iloc[0]["score"] < alone.iloc[1]["score"] + 2


def test_a_replacing_series_with_a_new_payee_is_still_found_by_its_own_row():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows(
        {
            "series_id": 2,
            "series_name": "New Gas",
            "amount": -62.00,
            "match_pattern": "NEWCO",
        }
    )
    df_pool = pool([("1234", dt.date(2026, 6, 5), "NEWCO ENERGY 06/05", -62.40)])
    result = board(df_open, df_pool, past, series_table())[101]
    assert len(result) == 1
    assert "close to the expected amount" in result.iloc[0]["reason"]
    assert bool(
        result.iloc[0]["confident"]
    )  # name, amount, account and day, all its own


def test_the_old_price_is_not_confident_for_the_series_that_replaced_it():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows({"series_id": 2, "series_name": "New Gas", "amount": -62.00})
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00)])
    result = board(df_open, df_pool, past, series_table())[101]
    assert len(result) == 1 and not bool(result.iloc[0]["confident"])


def test_a_loop_of_replacements_does_not_hang():
    table = pd.DataFrame(
        {"id": [1, 2], "name": ["A", "B"], "replaces_series_id": [2, 1]}
    )
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 3))
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00)])
    assert len(board(open_rows({}), df_pool, past, table)[101]) == 1


# %%
# Transactions that are already paired #

LOAN_DAY = dt.date(2026, 6, 5)
LOAN_PAYMENT = ("1234", LOAN_DAY, "ACME HOME LOAN", -1500.00)


def paired(rows):
    """Confirmed matches that state a share.

    Each is (series, series name, occurrence, due, account, posted,
    description, amount, share); a share of None claims the whole transaction.
    """
    columns = [
        "series_id",
        "series_name",
        "occurrence_id",
        "due_date",
        "txn_account_id",
        "txn_post_date",
        "txn_description",
        "txn_amount",
        "matched_amount",
    ]
    frame = pd.DataFrame(rows, columns=columns)
    frame["txn_occurrence"] = 0
    return frame


def loan_and_escrow_history():
    """Six months in which one payment was split between series 1 and series 2."""
    rows = []
    for number in range(6):
        due = dt.date(2025, 1 + number, 5)
        payment = ("1234", due, "ACME HOME LOAN", -1500.00)
        rows.append((1, "Loan", 1000 + number, due) + payment + (-1400.00,))
        rows.append((2, "Escrow", 2000 + number, due) + payment + (-100.00,))
    return rows


def escrow_row():
    return {"series_id": 2, "series_name": "Escrow", "amount": -100.00}


def test_the_second_half_of_a_split_is_still_suggested_once_the_first_is_paired():
    rows = loan_and_escrow_history()
    # this month's loan is paired already and claims the whole payment
    rows.append((1, "Loan", 7000, LOAN_DAY) + LOAN_PAYMENT + (None,))
    result = board(open_rows(escrow_row()), pool([LOAN_PAYMENT]), paired(rows))[101]
    assert list(result["amount"]) == [-1500.00]
    assert bool(result.iloc[0]["confident"]) is True
    assert "shared with Loan" in result.iloc[0]["reason"]


def test_a_split_with_nothing_left_is_not_suggested_again():
    rows = loan_and_escrow_history()
    rows.append((1, "Loan", 7000, LOAN_DAY) + LOAN_PAYMENT + (-1400.00,))
    rows.append((2, "Escrow", 7001, LOAN_DAY) + LOAN_PAYMENT + (-100.00,))
    next_month = dict(escrow_row(), due_date=dt.date(2026, 6, 12))
    result = board(open_rows(next_month), pool([LOAN_PAYMENT]), paired(rows))[101]
    assert len(result) == 0
    # the loan alone took the payment and states all of it as its share
    rows = loan_and_escrow_history()
    rows.append((1, "Loan", 7000, LOAN_DAY) + LOAN_PAYMENT + (-1500.00,))
    result = board(open_rows(escrow_row()), pool([LOAN_PAYMENT]), paired(rows))[101]
    assert len(result) == 0


def test_a_paired_transaction_is_not_offered_to_a_series_that_never_shared_it():
    rows = []
    for number in range(6):
        gas_due = dt.date(2025, 1 + number, 5)
        water_due = dt.date(2025, 1 + number, 20)
        # the same payee bills both series, each with a transaction of its own
        gas_payment = ("1234", gas_due, "ACME UTILITIES", -50.00)
        water_payment = ("1234", water_due, "ACME UTILITIES", -50.00)
        rows.append((1, "Gas", 1000 + number, gas_due) + gas_payment + (None,))
        rows.append((2, "Water", 2000 + number, water_due) + water_payment + (None,))
    payment = ("1234", LOAN_DAY, "ACME UTILITIES", -50.00)
    rows.append((1, "Gas", 7000, LOAN_DAY) + payment + (None,))
    water = {"series_id": 2, "series_name": "Water", "amount": -50.00}
    result = board(open_rows(water), pool([payment]), paired(rows))[101]
    assert len(result) == 0


def test_one_payment_of_twice_the_amount_goes_to_two_occurrences_of_the_series():
    df_open = open_rows(
        {"series_name": "Invoice", "match_pattern": "ACME", "amount": 900.00},
        {
            "series_id": 1,
            "series_name": "Invoice",
            "match_pattern": "ACME",
            "amount": 900.00,
            "due_date": dt.date(2026, 6, 19),
        },
    )
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 1800.00)])
    result = board(df_open, df_pool)
    assert list(result[101]["amount"]) == [1800.00]
    assert list(result[102]["amount"]) == [1800.00]
    assert "twice the expected amount" in result[101].iloc[0]["reason"]
    assert "shared with Invoice due 2026-06-19" in result[101].iloc[0]["reason"]
    assert "shared with Invoice due 2026-06-05" in result[102].iloc[0]["reason"]
    assert bool(result[101].iloc[0]["confident"]) is True
    assert bool(result[102].iloc[0]["confident"]) is True


def test_a_double_amount_with_one_occurrence_to_pay_is_listed_but_not_confident():
    invoice = {"series_name": "Invoice", "match_pattern": "ACME", "amount": 900.00}
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME PAYMENT", 1800.00)])
    result = board(open_rows(invoice), df_pool)[101]
    assert list(result["amount"]) == [1800.00]
    assert bool(result.iloc[0]["confident"]) is False
    assert "for more occurrences than it is paired with" in result.iloc[0]["reason"]


def test_a_double_payment_is_offered_until_both_occurrences_have_their_share():
    payment = ("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 1800.00)
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + payment + (900.00,)
    second = (1, "Invoice", 7001, dt.date(2026, 6, 19)) + payment + (900.00,)
    invoice = {
        "series_id": 1,
        "series_name": "Invoice",
        "match_pattern": "ACME",
        "amount": 900.00,
        "due_date": dt.date(2026, 6, 19),
    }
    one_paired = board(open_rows(invoice), pool([payment]), paired([first]))[101]
    assert list(one_paired["amount"]) == [1800.00]
    assert "shared with Invoice" in one_paired.iloc[0]["reason"]
    third = dict(invoice, due_date=dt.date(2026, 6, 26))
    both_paired = board(open_rows(third), pool([payment]), paired([first, second]))
    assert len(both_paired[101]) == 0


def test_a_single_amount_is_not_shared_between_two_occurrences_of_the_series():
    df_open = open_rows(
        {"series_name": "Invoice", "match_pattern": "ACME", "amount": 900.00},
        {
            "series_id": 1,
            "series_name": "Invoice",
            "match_pattern": "ACME",
            "amount": 900.00,
            "due_date": dt.date(2026, 6, 19),
        },
    )
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME PAYMENT", 900.00)])
    result = board(df_open, df_pool)
    assert list(result[101]["amount"]) == [900.00]
    assert len(result[102]) == 0  # clearly the first occurrence's: not a toss-up


def test_a_payoff_with_its_card_leg_paired_is_offered_only_the_bank_leg():
    payoff = {
        "series_name": "Acme Card",
        "amount": -25.00,
        "is_transfer": True,
        "transfer_account_id": "9012",
        "due_date": dt.date(2026, 6, 10),
        "match_count": 1,
    }
    card_leg = ("9012", dt.date(2026, 6, 10), "PAYMENT THANK YOU", 612.40)
    bank_leg = ("1234", dt.date(2026, 6, 9), "ACME CARD AUTOPAY", -612.40)
    other_payment = ("1234", dt.date(2026, 6, 11), "ACME CARD AUTOPAY", -80.00)
    own_claim = (1, "Acme Card", 101, dt.date(2026, 6, 10)) + card_leg + (None,)
    df_pool = pool([card_leg, bank_leg, other_payment])
    result = board(open_rows(payoff), df_pool, paired([own_claim]))[101]
    assert list(result["amount"])[0] == -612.40
    assert "other leg posted nearby" in result.iloc[0]["reason"]
    assert 612.40 not in list(result["amount"])  # its own paired leg is not offered

    # the same card leg paired to a different occurrence proves nothing here
    elsewhere = (1, "Acme Card", 999, dt.date(2026, 5, 10)) + card_leg + (None,)
    result = board(open_rows(payoff), df_pool, paired([elsewhere]))[101]
    assert len(result) == 0  # with no leg of its own, nothing identifies a payment


# %%
# Inputs that must not crash #


def test_empty_and_missing_frames():
    df_open, df_pool, past = confident_setup()
    assert board(None, df_pool, past) == {}
    assert board(df_open.iloc[0:0], df_pool, past) == {}
    for empty_pool in (None, pd.DataFrame(), df_pool.iloc[0:0]):
        result = board(df_open, empty_pool, past)
        assert list(result) == [101] and len(result[101]) == 0
        assert {"score", "confident", "reason"} <= set(result[101].columns)
    for empty_history in (None, pd.DataFrame(), past.iloc[0:0]):
        assert len(board(df_open, df_pool, empty_history)[101]) == 1
    for series in (None, pd.DataFrame(), pd.DataFrame({"name": ["x"]})):
        assert len(board(df_open, df_pool, past, series)[101]) == 1
    assert len(board(df_open.iloc[0:0], None, None)) == 0
    assert len(expected_suggest.suggest_for_occurrence(df_open.iloc[0], None)) == 0
    assert (
        len(expected_suggest.suggest_for_occurrence(df_open.iloc[0], df_pool.iloc[0:0]))
        == 0
    )


@pytest.mark.parametrize("missing", [None, float("nan"), pd.NA, pd.NaT])
def test_missing_values_in_optional_fields(missing):
    df_open, df_pool, past = confident_setup()
    for field in (
        "auto_pay_account_id",
        "transfer_account_id",
        "match_pattern",
        "amount_tolerance",
    ):
        row = open_rows({field: missing})
        assert len(board(row, df_pool, past)[101]) == 1
    for field in ("series_id", "amount", "schedule_type", "series_name", "is_transfer"):
        row = open_rows({field: missing})
        assert 101 in board(row, df_pool, past)
    assert len(board(open_rows({"due_date": missing}), df_pool, past)[101]) == 0
    assert board(open_rows({"occurrence_id": missing}), df_pool, past) == {}


@pytest.mark.parametrize("missing", [None, float("nan"), pd.NA, pd.NaT])
def test_rows_with_holes_are_skipped(missing):
    df_open, df_pool, past = confident_setup()
    for field in ("post_date", "amount"):
        holed = pd.concat([df_pool, df_pool], ignore_index=True).astype(object)
        holed.loc[1, field] = missing
        result = board(df_open, holed, past)[101]
        assert len(result) == 1 and bool(result.iloc[0]["confident"])
    for field in ("account_id", "description", "pending", "occurrence"):
        holed = df_pool.astype(object)
        holed.loc[0, field] = missing
        assert 101 in board(df_open, holed, past)
    for field in (
        "series_id",
        "occurrence_id",
        "due_date",
        "txn_post_date",
        "txn_amount",
        "txn_description",
    ):
        holed = past.astype(object)
        holed.loc[0, field] = missing
        assert len(board(df_open, df_pool, holed)[101]) == 1


def test_decimal_amounts_and_mixed_date_types():
    past = history(monthly_history(1, "ACME GAS", [decimal.Decimal("-50.00")] * 6))
    past["txn_post_date"] = [pd.Timestamp(day) for day in past["txn_post_date"]]
    past["due_date"] = [day.isoformat() for day in past["due_date"]]
    df_open = open_rows(
        {
            "amount": decimal.Decimal("-50.00"),
            "amount_tolerance": decimal.Decimal("2.50"),
        }
    )
    for due in (
        dt.date(2026, 6, 5),
        dt.datetime(2026, 6, 5, 8, 30),
        pd.Timestamp("2026-06-05"),
        "2026-06-05",
        pd.Timestamp("2026-06-05 08:30", tz="UTC"),
    ):
        for posted in (
            dt.date(2026, 6, 5),
            pd.Timestamp("2026-06-05"),
            "2026-06-05",
            dt.datetime(2026, 6, 5, 23, 59),
        ):
            for today in (TODAY, pd.Timestamp(TODAY), TODAY.isoformat(), None):
                df_open["due_date"] = [due]
                df_pool = pool(
                    [("1234", posted, "ACME GAS 06/05", decimal.Decimal("-50.00"))]
                )
                result = board(df_open, df_pool, past, today=today)[101]
                assert len(result) == 1 and bool(result.iloc[0]["confident"])


def test_account_ids_that_arrive_as_numbers():
    df_open, df_pool, past = confident_setup()
    df_open["auto_pay_account_id"] = [1234.0]
    df_pool["account_id"] = [1234]
    past["txn_account_id"] = 1234
    assert bool(board(df_open, df_pool, past)[101].iloc[0]["confident"])


def test_top_n_and_inputs_left_alone():
    df_open, df_pool, past = confident_setup()
    df_pool = pd.concat([df_pool] * 4, ignore_index=True)
    df_pool["occurrence"] = range(4)
    before = (df_open.copy(), df_pool.copy(), past.copy())
    assert len(board(df_open, df_pool, past, top_n=0)[101]) == 0
    assert len(board(df_open, df_pool, past, top_n=1)[101]) == 1
    assert len(board(df_open, df_pool, past, top_n=3)[101]) == 3
    pd.testing.assert_frame_equal(df_open, before[0])
    pd.testing.assert_frame_equal(df_pool, before[1])
    pd.testing.assert_frame_equal(past, before[2])


def test_a_pool_with_its_own_index_returns_the_right_rows():
    df_open, df_pool, past = confident_setup()
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 4), "ANY SHOP", -9.00),
            ("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00),
        ]
    )
    df_pool.index = [70, 70]  # a repeated label must not matter
    result = board(df_open, df_pool, past)[101]
    assert list(result["description"]) == ["ACME GAS 06/05"]


def test_row_order_does_not_change_the_answer():
    past = history(
        monthly_history(1, "ACME GAS", [-50.00, -51.00, -50.00, -52.00, -50.00, -50.00])
        + monthly_history(
            2, "ACME WATER", [-40.00, -41.00, -39.50, -42.25, -40.75, -43.10], offset=3
        )
    )
    df_open = open_rows(
        {},
        {"series_name": "Water", "amount": -40.00},
        {"series_name": "New", "amount": -19.99},
        {"series_name": "Lookalike"},  # no history: it fits the gas payment too
    )
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00),
            ("1234", dt.date(2026, 6, 8), "ACME WATER 06/08", -44.10),
            ("1234", dt.date(2026, 6, 6), "SOMETHING NEW", -19.99),
            ("1234", dt.date(2026, 6, 6), "SOMETHING NEW", -19.99),
            ("1234", dt.date(2026, 6, 7), "ANY SHOP", -50.00),
        ]
    )
    df_pool.loc[3, "occurrence"] = 1  # the bank's second identical row

    def answer(frames):
        columns = ["description", "occurrence", "score", "confident", "reason"]
        return {
            occurrence_id: [tuple(row) for row in frame[columns].values]
            for occurrence_id, frame in frames.items()
        }

    expected = answer(board(df_open, df_pool, past))
    assert [len(rows) for rows in expected.values()] == [2, 1, 2, 1]
    given = (df_open, df_pool, past)
    orders = [[frame.iloc[::-1].reset_index(drop=True) for frame in given]]
    shuffler = random.Random(7)
    for _ in range(10):
        seed = shuffler.randrange(1000)
        orders.append(
            [
                frame.sample(frac=1, random_state=seed).reset_index(drop=True)
                for frame in given
            ]
        )
    for reordered in orders:
        assert answer(board(*reordered)) == expected


# %%
# Contention, paid occurrences and card payoffs #

PAYOFF_5678_DUE = dt.date(2026, 6, 10)
PAYS_CARD_5678 = "Payment to Acme card ending in 5678"
BANK_LEG_5678 = ("1234", dt.date(2026, 6, 8), PAYS_CARD_5678, -612.40)
CARD_LEG_5678 = ("5678", dt.date(2026, 6, 9), "PAYMENT THANK YOU", 612.40)


def card_5678_payoff(**overrides):
    """The payoff of card 5678 from bank account 1234, as occurrence 101."""
    row = {
        "series_name": "Acme Card",
        "amount": -25.00,  # the placeholder minimum payment
        "is_transfer": True,
        "transfer_account_id": "5678",
        "due_date": PAYOFF_5678_DUE,
    }
    row.update(overrides)
    return open_rows(row)


def paired_to_the_payoff(*legs):
    """History rows that pair the given transactions to occurrence 101."""
    return [(1, 101, PAYOFF_5678_DUE) + leg for leg in legs]


def six_past_payoffs(bank_memo):
    """History rows: six months of card 5678 paid off, both legs paired."""
    rows = []
    for number in range(6):
        due = dt.date(2025, 1 + number, 10)
        credited = due + dt.timedelta(days=1)
        paid = 300.00 + number
        rows.append((1, 2000 + number, due, "1234", due, bank_memo, -paid))
        rows.append((1, 2000 + number, due, "5678", credited, CARD_LEG_5678[2], paid))
    return rows


def test_the_better_scoring_occurrence_wins_whatever_the_frame_order():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows({}, {"series_name": "Lookalike", "amount": -50.00})
    df_open = df_open.iloc[::-1].reset_index(drop=True)  # the lookalike comes first
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00)])
    result = board(df_open, df_pool, past)
    assert len(result[101]) == 1 and bool(result[101].iloc[0]["confident"])
    assert len(result[102]) == 0


def test_a_paid_bill_that_holds_what_its_series_takes_is_not_ranked():
    paid_with = ("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00)
    past = monthly_history(1, "ACME GAS", [-50.00] * 6)
    past.append((1, 101, dt.date(2026, 6, 5)) + paid_with)
    df_open = open_rows(
        {"status": "paid", "match_count": 1},
        {"series_id": 1, "due_date": dt.date(2026, 6, 12)},
    )
    # the next payment posts nearer the paid bill's due date than its own
    next_payment = ("1234", dt.date(2026, 6, 7), "ACME GAS 06/07", -50.00)
    result = board(df_open, pool([paid_with, next_payment]), history(past))
    assert len(result[101]) == 0
    assert list(result[102]["post_date"]) == [dt.date(2026, 6, 7)]
    assert bool(result[102].iloc[0]["confident"])


def test_a_paid_payoff_with_both_legs_paired_is_not_ranked():
    # The same amount is paid to the card again that week. Each new row is the
    # equal, opposite leg of a paired one, and still the payoff wants neither.
    again = ("1234", dt.date(2026, 6, 11), PAYS_CARD_5678, -612.40)
    credited_again = ("5678", dt.date(2026, 6, 12), "PAYMENT THANK YOU", 612.40)
    df_pool = pool([BANK_LEG_5678, CARD_LEG_5678, again, credited_again])
    df_open = card_5678_payoff(status="paid", match_count=2)
    both_legs = history(paired_to_the_payoff(BANK_LEG_5678, CARD_LEG_5678))
    assert len(board(df_open, df_pool, both_legs)[101]) == 0


def test_a_paid_payoff_with_its_bank_leg_paired_is_offered_only_the_card_leg():
    another = ("1234", dt.date(2026, 6, 12), PAYS_CARD_5678, -80.00)
    another_credited = ("5678", dt.date(2026, 6, 13), "PAYMENT THANK YOU", 80.00)
    df_pool = pool([BANK_LEG_5678, CARD_LEG_5678, another, another_credited])
    df_open = card_5678_payoff(status="paid", match_count=1)
    bank_leg = history(paired_to_the_payoff(BANK_LEG_5678))
    # a second payment to the same card names the card, and is not this payoff's
    assert list(board(df_open, df_pool, bank_leg)[101]["amount"]) == [612.40]


def test_a_credit_two_weeks_after_the_paired_bank_leg_is_not_offered():
    credited_late = ("5678", dt.date(2026, 6, 22), "PAYMENT THANK YOU", 612.40)
    df_pool = pool([BANK_LEG_5678, credited_late])
    df_open = card_5678_payoff(status="paid", match_count=1)
    # past payoffs taught the card's wording: the credit would be listed for it
    past = six_past_payoffs("ACME CARD AUTOPAY") + paired_to_the_payoff(BANK_LEG_5678)
    result = board(df_open, df_pool, history(past), today=dt.date(2026, 6, 30))[101]
    assert len(result) == 0


def test_the_card_leg_keeps_the_pick_once_the_bank_leg_is_paired():
    df_pool = pool([BANK_LEG_5678, CARD_LEG_5678])
    df_open = card_5678_payoff(status="paid", match_count=1)
    bank_leg = history(paired_to_the_payoff(BANK_LEG_5678))
    result = board(df_open, df_pool, bank_leg)[101]
    assert list(result["amount"]) == [612.40]
    # alone it is no strong match: it is marked as the other leg of the paired one
    assert result.iloc[0]["score"] < expected_suggest.CONFIDENT_MIN_SCORE
    assert bool(result.iloc[0]["confident"])


def test_the_bank_leg_is_the_pick_once_the_card_leg_is_paired():
    # a memo that does not name the card: alone, no strong match either
    bank_leg = ("1234", dt.date(2026, 6, 8), "ACME CARD AUTOPAY", -612.40)
    df_pool = pool([bank_leg, CARD_LEG_5678])
    # a card leg alone pays nothing, so the store calls the occurrence net_zero
    df_open = card_5678_payoff(status="net_zero", match_count=1)
    card_leg = history(paired_to_the_payoff(CARD_LEG_5678))
    result = board(df_open, df_pool, card_leg)[101]
    assert list(result["amount"]) == [-612.40]
    assert result.iloc[0]["score"] < expected_suggest.CONFIDENT_MIN_SCORE
    assert bool(result.iloc[0]["confident"])


def test_a_payment_that_names_another_card_is_never_this_cards_pick():
    past = history(six_past_payoffs(PAYS_CARD_5678))
    day = dt.date(2026, 6, 9)
    payment = ("1234", day, "Payment to Acme card ending in 9012", -80.00)
    # 9012 is an account the board knows: another series pays that card off
    other_card = pd.DataFrame(
        [{"id": 2, "replaces_series_id": None, "transfer_account_id": "9012"}]
    )
    result = board(card_5678_payoff(), pool([payment]), past, other_card)[101]
    assert len(result) == 0
    # and so is one a transaction on the board sits on
    purchase = ("9012", day, "ANY SHOP", -12.00)
    result = board(card_5678_payoff(), pool([payment, purchase]), past)[101]
    assert len(result) == 0
    # worded the same but for the card number, it is this card's payoff
    payment = ("1234", day, PAYS_CARD_5678, -80.00)
    result = board(card_5678_payoff(), pool([payment]), past)[101]
    assert len(result) == 1 and bool(result.iloc[0]["confident"])


def test_a_payoff_does_not_take_a_second_payment_that_is_not_its_other_leg():
    second = ("1234", dt.date(2026, 6, 9), PAYS_CARD_5678, -80.00)
    df_pool = pool([BANK_LEG_5678, second, CARD_LEG_5678])
    result = board(card_5678_payoff(), df_pool)[101]
    # the second payment names the card and outscores the card leg: still not held
    assert list(result["amount"]) == [-612.40, 612.40, -80.00]
    assert list(result["confident"]) == [True, True, False]


def test_a_leg_posted_two_weeks_later_is_not_the_other_leg():
    credited_late = ("5678", dt.date(2026, 6, 22), "PAYMENT THANK YOU", 612.40)
    df_pool = pool([BANK_LEG_5678, credited_late])
    result = board(card_5678_payoff(), df_pool, today=dt.date(2026, 6, 30))[101]
    # the bank leg is listed for naming the card; nothing identifies the credit
    assert list(result["amount"]) == [-612.40]
    assert "other leg" not in result.iloc[0]["reason"]


def test_a_payoff_with_a_pending_leg_is_not_marked():
    df_pool = pool([BANK_LEG_5678, CARD_LEG_5678])
    df_pool.loc[1, "pending"] = True  # the card has not posted the payment yet
    result = board(card_5678_payoff(), df_pool)[101]
    assert list(result["amount"]) == [-612.40, 612.40]
    assert list(result["confident"]) == [False, False]
    assert "not marked: still pending" in result.iloc[0]["reason"]


def test_a_payoff_worded_like_past_payoffs_is_found_without_the_card_in_its_memo():
    past = history(six_past_payoffs("ACME CARD AUTOPAY"))
    df_pool = pool([("1234", dt.date(2026, 6, 10), "ACME CARD AUTOPAY", -410.00)])
    result = board(card_5678_payoff(), df_pool, past)[101]
    assert len(result) == 1 and bool(result.iloc[0]["confident"])
    assert "same payee as 6 past payments" in result.iloc[0]["reason"]
    # with nothing learned, nothing says the payment is for this card
    assert len(board(card_5678_payoff(), df_pool)[101]) == 0


def test_naming_the_card_adds_nothing_to_a_memo_worded_like_past_payoffs():
    def learned_payment(memo):
        past = history(six_past_payoffs(memo))
        df_pool = pool([("1234", dt.date(2026, 6, 10), memo, -410.00)])
        return board(card_5678_payoff(), df_pool, past)[101].iloc[0]

    plain = learned_payment("ACME CARD AUTOPAY")
    named = learned_payment(PAYS_CARD_5678)
    for row in (plain, named):
        assert "same payee as 6 past payments" in row["reason"]
    assert "names the card" in named["reason"]
    # the card number is one of the payee words: the two do not add up
    assert named["score"] == plain["score"]


# %%
# More of what history teaches, and the windows #


def past_water_bills(offset=0):
    """Six water bills, no two for one amount, each posted `offset` days off."""
    amounts = [-40.00, -41.00, -39.50, -42.25, -40.75, -43.10]
    return monthly_history(1, "ACME WATER", amounts, offset=offset)


def test_a_double_payment_teaches_the_wording_once_and_no_amount():
    rows = past_water_bills()
    # one transaction paid the July and the August bill together
    both = ("1234", dt.date(2025, 8, 5), "ACME WATER 08/05", -83.35)
    rows.append((1, 1006, dt.date(2025, 7, 5)) + both)
    rows.append((1, 1007, dt.date(2025, 8, 5)) + both)
    # later single payments: one of that size, one between it and the usual ones
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ACME WATER 06/05", -83.35),
            ("1234", dt.date(2026, 6, 6), "ACME WATER 06/06", -60.00),
        ]
    )
    result = board(open_rows({"amount": -40.00}), df_pool, history(rows))[101]
    assert len(result) == 2
    for reason in result["reason"]:
        assert "same payee as 7 past payments" in reason
        assert "amount" not in reason


def test_a_split_neither_series_remembers_no_longer_shares_a_payment():
    # one payment was split between the loan and the escrow, long ago
    old_day = dt.date(2023, 1, 5)
    old_payment = ("1234", old_day, "ACME HOME LOAN", -1500.00)
    old_split = [
        (1, "Loan", 500, old_day) + old_payment + (-1400.00,),
        (2, "Escrow", 600, old_day) + old_payment + (-100.00,),
    ]
    # for a year since, each has been paid by a transaction of its own
    since = []
    for number in range(12):
        due = dt.date(2025, 1 + number, 5)
        loan_payment = ("1234", due, "ACME HOME LOAN", -1400.00)
        escrow_payment = ("1234", due, "ACME HOME LOAN", -100.00)
        since.append((1, "Loan", 1000 + number, due) + loan_payment + (None,))
        since.append((2, "Escrow", 2000 + number, due) + escrow_payment + (None,))
    this_month = (1, "Loan", 7000, LOAN_DAY) + LOAN_PAYMENT + (None,)
    df_open = open_rows(escrow_row())
    df_pool = pool([LOAN_PAYMENT])
    # while the loan still remembers the split, the two are partners
    escrow_since = [row for row in since if row[1] == "Escrow"]
    rows = old_split + escrow_since + [this_month]
    result = board(df_open, df_pool, paired(rows))[101]
    assert len(result) == 1 and "shared with Loan" in result.iloc[0]["reason"]
    # once both have forgotten it, the paired payment is the loan's alone
    rows = old_split + since + [this_month]
    assert len(board(df_open, df_pool, paired(rows))[101]) == 0


def test_a_claim_is_on_the_description_exactly_as_stored():
    rows = monthly_history(1, "ACME GAS", [-50.00] * 6)
    day = dt.date(2026, 6, 5)
    # the bill due that day is paired to the row the bank wrote in mixed case
    rows.append((1, 7000, day, "1234", day, "Acme Gas 06/05", -50.00))
    df_pool = pool(
        [
            ("1234", day, "Acme Gas 06/05", -50.00),
            ("1234", day, "ACME GAS 06/05", -50.00),  # to the store, another row
        ]
    )
    next_bill = open_rows({"due_date": dt.date(2026, 6, 12)})
    result = board(next_bill, df_pool, history(rows))[101]
    assert list(result["description"]) == ["ACME GAS 06/05"]


def test_a_neighbouring_period_is_a_toss_up_only_on_this_periods_usual_days():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    gas = {"series_id": 1, "series_name": "Gas"}
    df_open = open_rows(gas, dict(gas, due_date=dt.date(2026, 6, 12)))
    # paid on the first due date: a week early for the second, not its day
    on_the_first = pool([("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00)])
    result = board(df_open, on_the_first, past)
    assert len(result[101]) == 1 and len(result[102]) == 0
    # paid between the two: near enough to the usual day of both
    between = pool([("1234", dt.date(2026, 6, 8), "ACME GAS 06/08", -50.00)])
    result = board(df_open, between, past)
    assert len(result[101]) == 1 and len(result[102]) == 1
    assert "also fits Gas due 2026-06-05" in result[102].iloc[0]["reason"]


def test_a_far_row_from_the_same_payee_for_a_new_amount_is_not_listed():
    past = history(monthly_history(1, "ACME APPS BILL", [-6.49] * 8))
    df_open = open_rows({"amount": -6.49})
    far = dt.date(2026, 5, 14)  # 22 days early: found by its payee alone
    usual_charge = pool([("1234", far, "ACME APPS BILL 05/14", -6.49)])
    assert len(board(df_open, usual_charge, past)[101]) == 1
    another_charge = pool([("1234", far, "ACME APPS BILL 05/14", -33.27)])
    assert len(board(df_open, another_charge, past)[101]) == 0


def test_a_bill_usually_paid_by_two_charges_holds_both():
    rows = []
    for number in range(6):
        due = dt.date(2025, 1 + number, 5)
        next_day = due + dt.timedelta(days=1)
        rows.append((1, 1000 + number, due, "1234", due, "ACME GYM", -20.00))
        rows.append((1, 1000 + number, due, "1234", next_day, "ACME GYM", -30.00))
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ACME GYM", -20.00),
            ("1234", dt.date(2026, 6, 6), "ACME GYM", -30.00),
        ]
    )
    result = board(open_rows({}), df_pool, history(rows))[101]
    assert list(result["amount"]) == [-20.00, -30.00]
    assert list(result["confident"]) == [True, True]


def test_last_months_payment_is_out_of_reach():
    due = dt.date(2026, 6, 5)
    furthest = due - dt.timedelta(days=expected_suggest.PAYEE_WINDOW_DAYS)
    df_pool = pool(
        [
            ("1234", dt.date(2026, 5, 5), "ACME WATER 05/05", -41.00),
            ("1234", furthest, f"ACME WATER {furthest:%m/%d}", -41.60),
        ]
    )
    past = history(past_water_bills())
    result = board(open_rows({"amount": -40.00}), df_pool, past)[101]
    assert list(result["post_date"]) == [furthest]


def test_a_far_row_with_another_payee_is_not_looked_at():
    past = history(past_water_bills())
    df_open = open_rows({"amount": -40.00})
    # near the due date the exact amount on the named account is enough
    near = pool([("1234", dt.date(2026, 6, 1), "ANY SHOP", -40.00)])
    assert len(board(df_open, near, past)[101]) == 1
    # three weeks early only a row that reads like past payments is reached
    far = pool([("1234", dt.date(2026, 5, 14), "ANY SHOP", -40.00)])
    assert len(board(df_open, far, past)[101]) == 0


def test_a_series_always_paid_early_is_confident_on_its_usual_day():
    past = history(past_water_bills(offset=-15))
    df_open = open_rows({"amount": -40.00})
    # a new high: only the payee, the account and the day speak for it
    early = pool([("1234", dt.date(2026, 5, 21), "ACME WATER 05/21", -58.20)])
    result = board(df_open, early, past)[101]
    assert bool(result.iloc[0]["confident"])
    assert "usual day" in result.iloc[0]["reason"]
    # on the due date, where this series was never paid, the day adds nothing
    on_due = pool([("1234", dt.date(2026, 6, 5), "ACME WATER 06/05", -58.20)])
    result = board(df_open, on_due, past)[101]
    assert "not marked: not a strong match" in result.iloc[0]["reason"]


def test_direction_is_learned_when_the_series_states_no_amount():
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 5), "ACME WATER 06/05", -41.60),
            ("1234", dt.date(2026, 6, 6), "ACME WATER 06/06", 41.60),  # a refund
        ]
    )
    past = history(past_water_bills())
    result = board(open_rows({"amount": 0.00}), df_pool, past)[101]
    assert list(result["amount"]) == [-41.60]


def test_a_replacing_series_is_judged_normally_after_its_first_payment():
    rows = monthly_history(1, "ACME GAS", [-50.00] * 6)
    df_open = open_rows({"series_id": 2, "series_name": "New Gas", "amount": -62.00})
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -62.00)])
    result = board(df_open, df_pool, history(rows), series_table())[101]
    assert "not marked: not a strong match" in result.iloc[0]["reason"]
    # with one payment of its own the profile it shares counts in full
    paid = dt.date(2026, 5, 5)
    rows.append((2, 2000, paid, "1234", paid, "ACME GAS 05/05", -62.00))
    result = board(df_open, df_pool, history(rows), series_table())[101]
    assert bool(result.iloc[0]["confident"])


def test_a_bill_due_today_can_be_confident():
    df_open, df_pool, past = confident_setup()
    result = board(df_open, df_pool, past, today=dt.date(2026, 6, 5))[101]
    assert bool(result.iloc[0]["confident"])


def test_three_times_the_amount_goes_to_three_occurrences():
    invoice = {
        "series_id": 1,
        "series_name": "Invoice",
        "match_pattern": "ACME",
        "amount": 900.00,
    }
    df_open = open_rows(
        invoice,
        dict(invoice, due_date=dt.date(2026, 6, 12)),
        dict(invoice, due_date=dt.date(2026, 6, 19)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 2700.00)])
    result = board(df_open, df_pool)
    for occurrence_id in (101, 102, 103):
        assert list(result[occurrence_id]["amount"]) == [2700.00]
        row = result[occurrence_id].iloc[0]
        assert "three times the expected amount" in row["reason"]
        assert bool(row["confident"]) is True


def test_the_series_own_tolerance_says_what_is_close():
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME GYM MEMBERSHIP", -62.00)])
    gym = {"match_pattern": "ACME GYM"}
    wide = board(open_rows(dict(gym, amount_tolerance=20.00)), df_pool)[101]
    assert "close to the expected amount" in wide.iloc[0]["reason"]
    # twelve dollars off is not close when the series does not say
    default = board(open_rows(gym), df_pool)[101]
    assert len(default) == 1 and "amount" not in default.iloc[0]["reason"]


def test_a_yearly_or_one_off_item_is_looked_for_further_from_its_due_date():
    # 20 days early: twice as far as a monthly bill is looked for
    df_pool = pool([("1234", dt.date(2026, 5, 16), "ACME TAX OFFICE", -50.00)])
    tax = {"match_pattern": "ACME TAX"}
    for schedule in ("yearly", "once"):
        df_open = open_rows(dict(tax, schedule_type=schedule))
        assert len(board(df_open, df_pool)[101]) == 1
    assert len(board(open_rows(tax), df_pool)[101]) == 0


def test_an_amount_inside_the_range_of_past_payments_is_a_usual_amount():
    past = history(past_water_bills())
    df_open = open_rows({"amount": -20.00})  # the stated amount is long out of date
    inside = pool([("1234", dt.date(2026, 6, 5), "ACME WATER 06/05", -41.60)])
    assert "usual amount" in board(df_open, inside, past)[101].iloc[0]["reason"]
    outside = pool([("1234", dt.date(2026, 6, 5), "ACME WATER 06/05", -58.20)])
    assert "amount" not in board(df_open, outside, past)[101].iloc[0]["reason"]


def test_a_four_digit_number_in_a_description_is_part_of_the_payee():
    # two loans with one lender: the account number tells their payments apart
    past = history(monthly_history(1, "ACME LOAN 5678", [-321.09] * 6))
    day = dt.date(2026, 6, 5)
    df_pool = pool(
        [
            ("1234", day, "ACME LOAN 9012 06/05", -321.09),
            ("1234", day, "ACME LOAN 5678 06/05", -321.09),
        ]
    )
    result = board(open_rows({"amount": -321.09}), df_pool, past)[101]
    assert list(result["description"])[0] == "ACME LOAN 5678 06/05"
    assert bool(result.iloc[0]["confident"])
    assert "payee like 6 past payments" in result.iloc[1]["reason"]


def test_a_past_amount_lists_a_payment_for_a_series_that_names_no_account():
    past = history(monthly_history(1, "ACME LENDING", [-321.09] * 6))
    df_pool = pool([("1234", dt.date(2026, 6, 5), "NEWCO SERVICING PMT", -321.09)])
    no_account = open_rows({"amount": -300.00, "auto_pay_account_id": None})
    result = board(no_account, df_pool, past)[101]
    assert len(result) == 1 and "an amount paid before" in result.iloc[0]["reason"]
    # a series that names another account is not shown it
    another_account = open_rows({"amount": -300.00, "auto_pay_account_id": "5678"})
    assert len(board(another_account, df_pool, past)[101]) == 0


# %%
# Periods of one series, restated payoffs and numbers in memos #

JUNE_10 = dt.date(2026, 6, 10)
JULY_10 = dt.date(2026, 7, 10)
JULY_12 = dt.date(2026, 7, 12)  # a board date on which both periods are due


def water_due_the_tenth(offsets):
    """History rows: series 1 due on the 10th, each payment that many days off."""
    rows = []
    for number, offset in enumerate(offsets):
        due = dt.date(2025, 1 + number, 10)
        posted = due + dt.timedelta(days=offset)
        payment = ("1234", posted, f"ACME WATER {posted:%m/%d}", -50.00)
        rows.append((1, 1000 + number, due) + payment)
    return rows


def june_and_july():
    """Two unpaid periods of series 1: occurrence 101 due June 10, 102 July 10."""
    water = {"series_id": 1, "series_name": "Water bill"}
    return open_rows(dict(water, due_date=JUNE_10), dict(water, due_date=JULY_10))


def test_a_payment_the_day_speaks_for_neither_goes_to_the_oldest_unpaid_period():
    # always paid on the due date; this one came 17 days late, 13 days early
    past = history(water_due_the_tenth([0] * 8))
    late = pool([("1234", dt.date(2026, 6, 27), "ACME WATER 06/27", -50.00)])
    result = board(june_and_july(), late, past, today=JULY_12)
    assert len(result[101]) == 1 and len(result[102]) == 0
    assert "17 days after due" in result[101].iloc[0]["reason"]
    # paid on scattered days: July scores it a hair higher, and June still has it
    past = history(water_due_the_tenth([-24, -24, -24, -20, -10, -5, -1, -1]))
    after_june = pool([("1234", dt.date(2026, 6, 12), "ACME WATER 06/12", -50.00)])
    result = board(june_and_july(), after_june, past, today=JULY_12)
    assert len(result[101]) == 1 and bool(result[101].iloc[0]["confident"])
    assert len(result[102]) == 0


def test_a_payment_on_the_later_periods_usual_day_stays_with_it():
    # always paid a week early: July's payment is not the stale June's
    past = history(water_due_the_tenth([-7] * 8))
    early = pool([("1234", dt.date(2026, 7, 3), "ACME WATER 07/03", -50.00)])
    result = board(june_and_july(), early, past, today=JULY_12)
    assert len(result[101]) == 0
    assert len(result[102]) == 1 and bool(result[102].iloc[0]["confident"])


def test_a_payoff_paid_early_stays_with_the_statement_it_scores_best_on():
    # past payoffs read "online payment"; one of six came 17 days early
    rows = []
    for number, offset in enumerate([0, 0, -17, 0, 0, 0]):
        due = dt.date(2025, 1 + number, 10)
        posted = due + dt.timedelta(days=offset)
        payment = ("1234", posted, "ACME CARD ONLINE PAYMENT", -300.00)
        rows.append((1, 2000 + number, due) + payment)
    payoff = {
        "series_id": 1,
        "series_name": "Acme Card",
        "amount": -25.00,
        "is_transfer": True,
        "transfer_account_id": "5678",
    }
    df_open = open_rows(dict(payoff, due_date=JUNE_10), dict(payoff, due_date=JULY_10))
    # June's autopay, and July's statement paid by hand 17 days early. June
    # reads the second as the likelier payoff, July a little more so.
    autopay = ("1234", JUNE_10, PAYS_CARD_5678, -75.00)
    by_hand = ("1234", dt.date(2026, 6, 23), "ACME CARD ONLINE PAYMENT", -1400.00)
    result = board(df_open, pool([autopay, by_hand]), history(rows), today=JULY_12)
    assert list(result[101]["amount"])[0] == -75.00
    assert list(result[102]["amount"])[0] == -1400.00


def test_a_broken_payoff_is_offered_the_restated_leg_of_the_one_still_paired():
    stale_card_leg = ("5678", CARD_LEG_5678[1], "PENDING PAYMENT", 612.40)
    past = history(paired_to_the_payoff(BANK_LEG_5678, stale_card_leg))
    df_pool = pool(
        [
            BANK_LEG_5678,
            CARD_LEG_5678,  # the card row as the bank restated it
            ("1234", dt.date(2026, 6, 12), PAYS_CARD_5678, -80.00),
            ("5678", dt.date(2026, 6, 13), "PAYMENT RECEIVED", 80.00),
        ]
    )
    df_open = card_5678_payoff(status="broken", match_count=2)
    result = board(df_open, df_pool, past)[101]
    assert list(result["amount"]) == [612.40]
    assert bool(result.iloc[0]["confident"])
    assert "other leg posted nearby" in result.iloc[0]["reason"]


def test_a_broken_payoff_with_no_leg_left_is_offered_the_restated_row():
    # its one match was on the bank row before the bank restated it
    stale_bank_leg = ("1234", BANK_LEG_5678[1], "PENDING PAYMENT TO CARD", -612.40)
    past = history(paired_to_the_payoff(stale_bank_leg))
    df_open = card_5678_payoff(status="broken", match_count=1)
    result = board(df_open, pool([BANK_LEG_5678, CARD_LEG_5678]), past)[101]
    assert list(result["amount"])[0] == -612.40


def test_one_occurrence_on_its_own_knows_the_other_accounts_too():
    past = history(six_past_payoffs(PAYS_CARD_5678))
    day = dt.date(2026, 6, 9)
    df_pool = pool(
        [
            ("1234", day, "Payment to Acme card ending in 9012", -80.00),
            ("9012", day, "ANY SHOP", -12.00),  # 9012 is an account
            ("1234", day, PAYS_CARD_5678, -90.00),
        ]
    )
    payoff = card_5678_payoff().iloc[0]
    result = expected_suggest.suggest_for_occurrence(payoff, df_pool, history=past)
    assert list(result["amount"])[0] == -90.00
    other_card = result[result["amount"] == -80.00].iloc[0]
    assert "payee" not in other_card["reason"]


def test_a_double_payment_stays_one_after_its_first_occurrence_is_forgotten():
    # one 1800.00 payment for two occurrences, then eleven ordinary ones: the
    # newest twelve occurrences hold only the second half of the double
    double = ("1234", dt.date(2025, 2, 5), "ACME RENT 02/05", -1800.00)
    rows = [
        (1, 900, dt.date(2025, 1, 5)) + double,
        (1, 901, dt.date(2025, 2, 5)) + double,
    ]
    for number in range(11):
        due = dt.date(2025 + (2 + number) // 12, 1 + (2 + number) % 12, 5)
        rows.append(
            (1, 902 + number, due, "1234", due, f"ACME RENT {due:%m/%d}", -900.00)
        )
    profile = expected_suggest.learn_profiles(history(rows))[1]
    assert profile["amounts_paid"] == {-90000}
    in_between = pool([("1234", dt.date(2026, 6, 5), "ACME RENT 06/05", -1500.00)])
    result = board(open_rows({"amount": -900.00}), in_between, history(rows))[101]
    assert not bool(result.iloc[0]["confident"])
    assert "an amount this series has not paid before" in result.iloc[0]["reason"]


def test_a_date_or_a_year_in_a_payoff_memo_is_not_another_account():
    # the bank ends the memo with the date as four digits, new every month
    rows = []
    for number in range(6):
        due = dt.date(2025, 1 + number, 10)
        memo = f"ACME CARD EPAY {due:%m%d}"
        rows.append((1, 2000 + number, due, "1234", due, memo, -300.00 - number))
    bank_leg = ("1234", dt.date(2026, 6, 9), "ACME CARD EPAY 0609", -412.40)
    card_leg = ("5678", dt.date(2026, 6, 10), "PAYMENT THANK YOU", 412.40)
    result = board(card_5678_payoff(), pool([bank_leg, card_leg]), history(rows))[101]
    assert list(result["confident"]) == [True, True]
    assert "payee like 6 past payments" in result.iloc[0]["reason"]


def test_rows_that_differ_only_in_case_fall_the_same_way_in_any_order():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    gas = {"series_id": 1, "series_name": "Gas"}
    df_open = open_rows(gas, dict(gas, due_date=dt.date(2026, 6, 6)))
    rows = [
        ("1234", dt.date(2026, 6, 5), "ACME GAS 06/05", -50.00),
        ("1234", dt.date(2026, 6, 5), "Acme Gas 06/05", -50.00),
    ]
    first = board(df_open, pool(rows), past)
    second = board(df_open, pool(rows[::-1]), past)
    for occurrence_id in (101, 102):
        assert list(first[occurrence_id]["description"]) == list(
            second[occurrence_id]["description"]
        )


def test_three_unpaid_periods_and_one_payment_the_oldest_has_it():
    # a biweekly fee paid on scattered days: each period alone would pick it
    rows = []
    for number, offset in enumerate([7, -10, 6, -6, -5, 10, -1, -12]):
        due = dt.date(2025, 1, 6) + dt.timedelta(days=14 * number)
        posted = due + dt.timedelta(days=offset)
        payment = ("1234", posted, f"ACME GYM {posted:%m/%d}", -50.00)
        rows.append((1, 1000 + number, due) + payment)
    gym = {"series_id": 1, "series_name": "Gym"}
    dues = [dt.date(2026, 6, 1), dt.date(2026, 6, 15), dt.date(2026, 6, 29)]
    df_open = open_rows(*[dict(gym, due_date=due) for due in dues])
    df_pool = pool([("1234", dt.date(2026, 6, 18), "ACME GYM 06/18", -50.00)])
    result = board(df_open, df_pool, history(rows), today=dt.date(2026, 7, 1))
    assert [len(result[number]) for number in (101, 102, 103)] == [1, 0, 0]


def test_a_payment_inside_the_later_periods_days_stays_with_it():
    # always paid on the due date. Seven days early for July is inside July's
    # days and far outside those of the June that was never paid.
    past = history(water_due_the_tenth([0] * 8))
    early = pool([("1234", dt.date(2026, 7, 3), "ACME WATER 07/03", -50.00)])
    result = board(june_and_july(), early, past, today=JULY_12)
    assert len(result[101]) == 0
    assert len(result[102]) == 1 and bool(result[102].iloc[0]["confident"])


def test_the_older_period_goes_first_only_on_a_small_lead():
    past = history(water_due_the_tenth([0] * 8))
    water = {"series_id": 1, "series_name": "Water bill"}
    first, second = dt.date(2026, 6, 1), dt.date(2026, 6, 16)
    df_open = open_rows(dict(water, due_date=first), dict(water, due_date=second))
    today = dt.date(2026, 6, 20)
    # 8 days after the first, 7 before the second, which leads by an eighth
    between = pool([("1234", dt.date(2026, 6, 9), "ACME WATER 06/09", -50.00)])
    result = board(df_open, between, past, today=today)
    assert len(result[101]) == 1 and len(result[102]) == 0
    # 10 days after, 5 before: the day speaks for the second
    nearer = pool([("1234", dt.date(2026, 6, 11), "ACME WATER 06/11", -50.00)])
    result = board(df_open, nearer, past, today=today)
    assert len(result[101]) == 0 and len(result[102]) == 1


def test_an_older_period_that_is_full_does_not_hold_up_the_later_one():
    # water and sewer are billed alike, both always paid on the due date
    rows = water_due_the_tenth([0] * 8)
    for number in range(8):
        due = dt.date(2025, 1 + number, 25)
        payment = ("1234", due, f"ACME WATER {due:%m/%d}", -50.00)
        rows.append((2, 2000 + number, due) + payment)
    water = {"series_id": 1, "series_name": "Water bill"}
    sewer = {"series_id": 2, "series_name": "Sewer", "due_date": dt.date(2026, 5, 31)}
    first, second = dt.date(2026, 6, 1), dt.date(2026, 6, 16)
    df_open = open_rows(
        dict(water, due_date=first), dict(water, due_date=second), sewer
    )
    df_pool = pool(
        [
            ("1234", first, "ACME WATER 06/01", -50.00),  # the first period's own
            # the second period leads the first by an eighth, and sewer too
            ("1234", dt.date(2026, 6, 9), "ACME WATER 06/09", -50.00),
        ]
    )
    result = board(df_open, df_pool, history(rows), today=dt.date(2026, 6, 20))
    assert list(result[101]["post_date"]) == [first]
    assert list(result[102]["post_date"])[0] == dt.date(2026, 6, 9)
    assert "also fits Water bill" in result[103].iloc[0]["reason"]


def test_the_older_period_goes_first_across_a_series_that_replaced_another():
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    df_open = open_rows(
        {"series_id": 1, "series_name": "Old Gas"},
        {"series_id": 2, "series_name": "New Gas", "due_date": dt.date(2026, 7, 5)},
    )
    # 17 days after the old series' last period, 13 before the new one's first
    late = pool([("1234", dt.date(2026, 6, 22), "ACME GAS 06/22", -50.00)])
    result = board(df_open, late, past, series_table(), today=dt.date(2026, 7, 6))
    assert len(result[101]) == 1 and len(result[102]) == 0


def two_cards_history(first_card_memo):
    """Six months of card 5678 (series 1) and card 9012 (series 2) paid off."""
    rows = []
    for number in range(6):
        due = dt.date(2025, 7 + number, 10)
        credited = due + dt.timedelta(days=1)
        paid = 300.00 + number
        rows.append((1, 1000 + number, due, "1234", due, first_card_memo, -paid))
        rows.append(
            (1, 1000 + number, due, "5678", credited, "PAYMENT THANK YOU", paid)
        )
        due = dt.date(2025, 7 + number, 20)
        credited = due + dt.timedelta(days=1)
        memo = "Payment to Acme card ending in 9012"
        rows.append((2, 2000 + number, due, "1234", due, memo, -paid))
        rows.append(
            (2, 2000 + number, due, "9012", credited, "PAYMENT THANK YOU", paid)
        )
    return rows


def card_9012_payoff():
    return open_rows(
        {
            "series_id": 2,
            "series_name": "Acme Card 2",
            "amount": -25.00,
            "is_transfer": True,
            "transfer_account_id": "9012",
            "due_date": dt.date(2026, 6, 20),
        }
    )


def test_a_number_the_bank_keeps_using_for_a_card_names_that_card():
    # the bank calls card 5678 "ending in 4321": no account here has that id
    memo = "Payment to Acme card ending in 4321"
    past = history(two_cards_history(memo))
    extra = pool(
        [
            ("1234", dt.date(2026, 6, 18), memo, -150.00),
            ("5678", dt.date(2026, 6, 19), "PAYMENT THANK YOU", 150.00),
        ]
    )
    # an extra payment to card 5678 is not the payoff of card 9012
    result = board(card_9012_payoff(), extra, past, today=dt.date(2026, 6, 21))
    assert len(result[101]) == 0


def test_a_number_in_a_few_of_another_series_memos_is_not_a_name():
    # card 9012's autopay memo ends in the date: 0609 on two Junes of twelve
    rows = [row for row in six_past_payoffs("ACME CARD EPAY") if row[3] == "1234"]
    for number in range(12):
        due = dt.date(2024 + number // 6, 6 + number % 6, 9)
        memo = f"OTHER CARD AUTOPAY {due:%m%d}"
        rows.append((2, 3000 + number, due, "1234", due, memo, -200.00))
    # and series 3 has four memos, one of them with that number
    for number in range(4):
        due = dt.date(2025, 6 + number, 9)
        memo = f"THIRD CARD AUTOPAY {due:%m%d}"
        rows.append((3, 4000 + number, due, "1234", due, memo, -100.00))
    df_pool = pool([("1234", dt.date(2026, 6, 9), "ACME CARD EPAY 0609", -412.40)])
    result = board(card_5678_payoff(), df_pool, history(rows))[101]
    assert "payee like 6 past payments" in result.iloc[0]["reason"]


def test_a_number_the_series_own_old_memos_kept_using_is_its_own():
    # the bank named card 5678 "ending in 4321" until a year ago
    rows = []
    for number in range(18):
        due = dt.date(2024 + number // 12, 1 + number % 12, 10)
        memo = "ACME CARD EPAY 4321" if number < 6 else "ACME CARD EPAY"
        rows.append((1, 2000 + number, due, "1234", due, memo, -300.00))
    df_pool = pool([("1234", dt.date(2026, 6, 9), "ACME CARD EPAY 4321", -412.40)])
    result = board(card_5678_payoff(), df_pool, history(rows))[101]
    assert "payee like 12 past payments" in result.iloc[0]["reason"]


def test_another_card_is_known_from_history_or_from_an_open_occurrence():
    past_5678 = six_past_payoffs(PAYS_CARD_5678)
    day = dt.date(2026, 6, 9)
    payment = pool([("1234", day, "Payment to Acme card ending in 9012", -80.00)])
    # with nothing that knows card 9012 the memo reads like this card's payoff
    assert len(board(card_5678_payoff(), payment, history(past_5678))[101]) == 1
    # a confirmed match on a transaction of that account
    purchase = (
        7,
        7000,
        dt.date(2025, 3, 1),
        "9012",
        dt.date(2025, 3, 1),
        "ANY SHOP",
        -9.0,
    )
    past = history(past_5678 + [purchase])
    assert len(board(card_5678_payoff(), payment, past)[101]) == 0
    # an open occurrence of the series that pays that card off
    other = {
        "series_name": "Acme Card 2",
        "amount": -25.00,
        "is_transfer": True,
        "transfer_account_id": "9012",
        "due_date": dt.date(2026, 6, 25),
    }
    df_open = pd.concat([card_5678_payoff(), open_rows(other)], ignore_index=True)
    df_open["occurrence_id"] = [101, 102]
    df_open["series_id"] = [1, 2]
    assert len(board(df_open, payment, history(past_5678))[101]) == 0


def test_a_number_the_series_own_memos_carried_is_not_another_account():
    # every memo names the savings account the payoff is funded from
    memo = "Payment to Acme card from savings 9012"
    rows = [row for row in six_past_payoffs(memo) if row[3] == "1234"]
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 9), memo, -412.40),
            ("9012", dt.date(2026, 6, 9), "TRANSFER OUT", -412.40),  # 9012 is known
        ]
    )
    result = board(card_5678_payoff(), df_pool, history(rows))[101]
    assert "same payee as 6 past payments" in result.iloc[0]["reason"]


def test_the_series_own_bank_account_in_a_memo_is_not_another_account():
    rows = [row for row in six_past_payoffs("ACME CARD EPAY") if row[3] == "1234"]
    # the memo starts naming the account it draws on, which the board knows
    df_pool = pool([("1234", dt.date(2026, 6, 9), "ACME CARD EPAY 1234", -412.40)])
    result = board(card_5678_payoff(), df_pool, history(rows))[101]
    assert "payee like 6 past payments" in result.iloc[0]["reason"]


def test_an_account_id_that_is_a_word_is_never_read_out_of_a_memo():
    rows = []
    for number in range(6):
        due = dt.date(2025, 1 + number, 10)
        rows.append((1, 2000 + number, due, "main", due, "ACME CARD EPAY", -300.0))
    payoff = card_5678_payoff(auto_pay_account_id="main")
    df_pool = pool(
        [
            ("main", dt.date(2026, 6, 10), "ACME CARD EPAY", -412.40),
            ("acme", dt.date(2026, 6, 10), "ANY SHOP", -5.00),  # an account id
        ]
    )
    result = board(payoff, df_pool, history(rows))[101]
    assert len(result) == 1 and "past payments" in result.iloc[0]["reason"]


# %%
# The share of one payment for several occurrences #


def two_invoices_and_one_payment(amount):
    """Two open invoices of 900.00 two weeks apart, and one payment between them."""
    invoice = {
        "series_id": 1,
        "series_name": "Invoice",
        "match_pattern": "ACME",
        "amount": 900.00,
    }
    df_open = open_rows(invoice, dict(invoice, due_date=dt.date(2026, 6, 19)))
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME PAYMENT", amount)])
    return df_open, df_pool


def test_a_double_payment_states_each_occurrences_share():
    result = board(*two_invoices_and_one_payment(1800.00))
    for occurrence_id in (101, 102):
        assert list(result[occurrence_id]["amount"]) == [1800.00]
        assert list(result[occurrence_id]["share"]) == [900.00]
        assert bool(result[occurrence_id].iloc[0]["confident"]) is True


def test_a_payment_for_three_occurrences_states_a_third_for_each():
    invoice = {
        "series_id": 1,
        "series_name": "Invoice",
        "match_pattern": "ACME",
        "amount": 900.00,
    }
    df_open = open_rows(
        invoice,
        dict(invoice, due_date=dt.date(2026, 6, 12)),
        dict(invoice, due_date=dt.date(2026, 6, 19)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 2700.00)])
    result = board(df_open, df_pool)
    for occurrence_id in (101, 102, 103):
        assert list(result[occurrence_id]["share"]) == [900.00]


def test_a_double_amount_with_nobody_to_take_the_rest_states_no_share():
    invoice = {"series_name": "Invoice", "match_pattern": "ACME", "amount": 900.00}
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME PAYMENT", 1800.00)])
    result = board(open_rows(invoice), df_pool)[101]
    assert list(result["amount"]) == [1800.00]
    assert result["share"].isna().all()


def test_the_second_half_of_a_double_payment_still_states_its_share():
    payment = ("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 1800.00)
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + payment + (900.00,)
    invoice = {
        "series_id": 1,
        "series_name": "Invoice",
        "match_pattern": "ACME",
        "amount": 900.00,
        "due_date": dt.date(2026, 6, 19),
    }
    result = board(open_rows(invoice), pool([payment]), paired([first]))[101]
    assert list(result["amount"]) == [1800.00]
    assert list(result["share"]) == [900.00]


def test_a_payment_of_the_expected_amount_states_no_share():
    result = board(*two_invoices_and_one_payment(900.00))
    assert list(result[101]["amount"]) == [900.00]
    assert result[101]["share"].isna().all()


def test_a_payment_split_between_two_series_states_no_share():
    # what each series takes of a learned split is not a multiple of anything:
    # the board's split card asks for it
    rows = []
    for number in range(6):
        due = dt.date(2025, 1 + number, 5)
        rows.append((1, 1000 + number, due, "1234", due, "ACME HOME LOAN", -1500.00))
        rows.append((2, 2000 + number, due, "1234", due, "ACME HOME LOAN", -1500.00))
    df_open = open_rows(
        {"series_name": "Loan", "amount": -1400.00},
        {"series_name": "Escrow", "amount": -100.00},
    )
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME HOME LOAN", -1500.00)])
    result = board(df_open, df_pool, history(rows))
    assert "shared with Escrow" in result[101].iloc[0]["reason"]
    assert result[101]["share"].isna().all()
    assert result[102]["share"].isna().all()


def test_a_listed_row_the_occurrence_does_not_hold_states_no_share():
    df_open, _ = two_invoices_and_one_payment(1800.00)
    df_pool = pool(
        [
            ("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 1800.00),
            ("1234", dt.date(2026, 6, 13), "ACME FEE", 40.00),
        ]
    )
    result = board(df_open, df_pool)
    for occurrence_id in (101, 102):
        frame = result[occurrence_id]
        assert list(frame["amount"]) == [1800.00, 40.00]
        assert frame.iloc[0]["share"] == 900.00
        assert pd.isna(frame.iloc[1]["share"])


def test_one_occurrence_alone_is_given_no_share_column():
    df_open, df_pool = two_invoices_and_one_payment(1800.00)
    frame = expected_suggest.suggest_for_occurrence(df_open.iloc[0], df_pool)
    assert "share" not in frame.columns and "confident" not in frame.columns


# %%
# Several occurrences that expect different amounts, and what claims leave #


INVOICE = {
    "series_id": 1,
    "series_name": "Invoice",
    "match_pattern": "ACME",
    "amount": 900.00,
}
ACME_PAYMENT_1800 = ("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 1800.00)


def test_a_double_payment_of_a_bill_states_a_negative_share_to_the_cent():
    # money out: the share carries the bill's sign and its cents
    bill = {"series_id": 1, "series_name": "Acme Gas", "amount": -45.67}
    df_open = open_rows(bill, dict(bill, due_date=dt.date(2026, 6, 19)))
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME GAS 06/12", -91.34)])
    result = board(df_open, df_pool)
    for occurrence_id in (101, 102):
        assert list(result[occurrence_id]["amount"]) == [-91.34]
        assert list(result[occurrence_id]["share"]) == [-45.67]


def test_a_share_is_stated_whether_or_not_the_row_is_the_pick():
    # the card pairs what the suggestion states, pick or not: not due yet,
    # still pending, and a payment for three with two of them on the board
    df_open, df_pool = two_invoices_and_one_payment(1800.00)
    not_due = board(df_open, df_pool, today=dt.date(2026, 6, 1))
    pending = board(df_open, df_pool.assign(pending=True))
    _, df_triple = two_invoices_and_one_payment(2700.00)
    two_of_three = board(df_open, df_triple)
    for result in (not_due, pending, two_of_three):
        for occurrence_id in (101, 102):
            assert bool(result[occurrence_id].iloc[0]["confident"]) is False
            assert list(result[occurrence_id]["share"]) == [900.00]


def test_two_invoices_of_different_amounts_paid_at_once_each_take_their_own():
    df_open = open_rows(
        INVOICE, dict(INVOICE, amount=1000.00, due_date=dt.date(2026, 6, 19))
    )
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 1900.00)])
    result = board(df_open, df_pool)
    assert list(result[101]["share"]) == [900.00]
    assert list(result[102]["share"]) == [1000.00]
    for occurrence_id in (101, 102):
        row = result[occurrence_id].iloc[0]
        assert bool(row["confident"]) is True
        assert "the amount of two occurrences together" in row["reason"]


def test_three_invoices_of_different_amounts_paid_at_once_each_take_their_own():
    df_open = open_rows(
        INVOICE,
        dict(INVOICE, amount=1000.00, due_date=dt.date(2026, 6, 12)),
        dict(INVOICE, amount=1200.00, due_date=dt.date(2026, 6, 19)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 14), "ACME PAYMENT", 3100.00)])
    result = board(df_open, df_pool)
    shares = [list(result[occurrence_id]["share"]) for occurrence_id in (101, 102, 103)]
    assert shares == [[900.00], [1000.00], [1200.00]]
    for occurrence_id in (101, 102, 103):
        row = result[occurrence_id].iloc[0]
        assert bool(row["confident"]) is True
        assert "the amount of three occurrences together" in row["reason"]


def test_amounts_that_are_not_next_to_each_other_are_not_one_payment():
    # 900.00 + 1100.00, with the 1000.00 invoice between them still open
    df_open = open_rows(
        INVOICE,
        dict(INVOICE, amount=1000.00, due_date=dt.date(2026, 6, 12)),
        dict(INVOICE, amount=1100.00, due_date=dt.date(2026, 6, 19)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 14), "ACME PAYMENT", 2000.00)])
    result = board(df_open, df_pool)
    for occurrence_id in (101, 102, 103):
        assert not result[occurrence_id]["confident"].any()
        assert result[occurrence_id]["share"].isna().all()


def test_money_in_and_money_out_are_never_one_payment():
    df_open = open_rows(
        INVOICE, dict(INVOICE, amount=-300.00, due_date=dt.date(2026, 6, 19))
    )
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 600.00)])
    result = board(df_open, df_pool)
    for occurrence_id in (101, 102):
        assert result[occurrence_id]["share"].isna().all()


def test_a_double_amount_from_a_payee_seen_once_is_not_a_pick():
    # one past payment worded like it is not enough to read two months into
    # one amount
    past = history(monthly_history(1, "ACME CASH", [-50.00]))
    bill = {"series_id": 1, "series_name": "Upkeep"}
    df_open = open_rows(
        dict(bill, due_date=dt.date(2026, 5, 5)),
        dict(bill, due_date=dt.date(2026, 6, 5)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 6), "ACME CASH", -100.00)])
    result = board(df_open, df_pool, past, today=dt.date(2026, 6, 20))
    # May is weeks back: an amount alone does not reach it
    assert len(result[101]) == 0
    june = result[102].iloc[0]
    assert bool(june["confident"]) is False
    assert june["share"] == -50.00  # still its part, should it be paired by hand

    # with three past payments worded like it, the same amount is both months'
    past = history(monthly_history(1, "ACME CASH", [-50.00] * 3))
    result = board(df_open, df_pool, past, today=dt.date(2026, 6, 20))
    for occurrence_id in (101, 102):
        row = result[occurrence_id].iloc[0]
        assert bool(row["confident"]) is True and row["share"] == -50.00


def test_a_shared_payment_from_a_payee_seen_once_is_listed_but_not_marked():
    # both months reach it by their own days, so each states its share
    past = history(monthly_history(1, "ACME CASH", [-50.00]))
    bill = {"series_id": 1, "series_name": "Upkeep"}
    df_open = open_rows(
        dict(bill, due_date=dt.date(2026, 6, 1)),
        dict(bill, due_date=dt.date(2026, 6, 9)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 5), "ACME CASH", -100.00)])
    result = board(df_open, df_pool, past, today=dt.date(2026, 6, 20))
    for occurrence_id in (101, 102):
        row = result[occurrence_id].iloc[0]
        assert row["share"] == -50.00
        assert bool(row["confident"]) is False
        assert "from a payee it is hardly known by" in row["reason"]


def test_a_paid_occurrence_is_not_owed_its_amount_again():
    # June is paid; July's 1000.00 and June's 900.00 are not one payment
    df_open = open_rows(
        dict(INVOICE, status="paid"),
        dict(INVOICE, amount=1000.00, due_date=dt.date(2026, 6, 19)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 1900.00)])
    result = board(df_open, df_pool)
    assert not result[102]["confident"].any()
    assert result[102]["share"].isna().all()


def test_a_catch_up_payment_reaches_the_older_month_and_not_the_one_not_due():
    # May and June unpaid, July not due yet; both are paid on June 8, which
    # is far outside May's days
    bill = {"series_id": 1, "series_name": "Acme Rent", "match_pattern": "ACME RENT"}
    df_open = open_rows(
        dict(bill, due_date=dt.date(2026, 5, 1)),
        dict(bill, due_date=dt.date(2026, 6, 1)),
        dict(bill, due_date=dt.date(2026, 7, 1)),
    )
    df_pool = pool([("1234", dt.date(2026, 6, 8), "ACME RENT 2 MONTHS", -100.00)])
    result = board(df_open, df_pool, today=dt.date(2026, 6, 15))
    for occurrence_id, other in ((101, "2026-06-01"), (102, "2026-05-01")):
        row = result[occurrence_id].iloc[0]
        assert bool(row["confident"]) is True
        assert row["share"] == -50.00
        assert f"shared with Acme Rent due {other}" in row["reason"]
    assert "paid with a later occurrence" in result[101].iloc[0]["reason"]
    assert len(result[103]) == 0


def test_a_payment_is_never_early_for_a_later_month_because_of_an_older_one():
    # the double amount lands on May's days, weeks before June is due: June
    # is not a clear payment, so May is not marked either
    past = history(monthly_history(1, "ACME GAS", [-50.00] * 6))
    bill = {"series_id": 1, "series_name": "Acme Gas"}
    df_open = open_rows(
        dict(bill, due_date=dt.date(2026, 5, 5)),
        dict(bill, due_date=dt.date(2026, 6, 5)),
    )
    df_pool = pool([("1234", dt.date(2026, 5, 14), "ACME GAS", -100.00)])
    result = board(df_open, df_pool, past, today=dt.date(2026, 6, 20))
    may, june = result[101].iloc[0], result[102].iloc[0]
    assert "far from the days this series is paid" in june["reason"]
    assert bool(june["confident"]) is False
    assert bool(may["confident"]) is False
    assert "not a clear payment of the occurrence it is shared with" in may["reason"]
    # each still states its share: the card pairs a part, not the whole
    assert may["share"] == -50.00 and june["share"] == -50.00


def test_a_double_payment_only_one_occurrence_reaches_states_its_share_as_a_guess():
    # the other invoice is open, but not due for months: nobody pays that early
    df_open = open_rows(INVOICE, dict(INVOICE, due_date=dt.date(2026, 10, 5)))
    df_pool = pool([("1234", dt.date(2026, 6, 6), "ACME PAYMENT", 1800.00)])
    result = board(df_open, df_pool)
    assert list(result[101]["share"]) == [900.00]
    assert bool(result[101].iloc[0]["confident"]) is False
    assert (
        "for more occurrences than it is paired with" in result[101].iloc[0]["reason"]
    )
    assert len(result[102]) == 0


def test_an_invoice_that_holds_the_whole_double_payment_leaves_the_other_its_share():
    # the first invoice was paired with the whole payment (no share stated);
    # the second is still offered its half
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + ACME_PAYMENT_1800 + (None,)
    second = dict(INVOICE, due_date=dt.date(2026, 6, 19))
    df_pool = pool([ACME_PAYMENT_1800])
    result = board(open_rows(second), df_pool, paired([first]))[101]
    assert list(result["amount"]) == [1800.00]
    assert list(result["share"]) == [900.00]
    assert bool(result.iloc[0]["confident"]) is True


def test_a_whole_claim_keeps_what_its_own_occurrence_expects():
    # the payment is paired whole to an invoice of 800.00: 1000.00 is left
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + ACME_PAYMENT_1800 + (None,)
    claimed = paired([first]).assign(occurrence_amount=800.00)
    df_pool = pool([ACME_PAYMENT_1800])
    for amount, offered in ((1000.00, [1000.00]), (900.00, [])):
        second = dict(INVOICE, amount=amount, due_date=dt.date(2026, 6, 19))
        result = board(open_rows(second), df_pool, claimed)[101]
        assert list(result["share"]) == offered


def test_a_payment_paired_whole_to_the_occurrence_it_pays_is_offered_to_no_other():
    # 1800.00 for an invoice of 1800.00: an invoice of 900.00 is not owed half
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + ACME_PAYMENT_1800 + (None,)
    claimed = paired([first]).assign(occurrence_amount=1800.00)
    second = dict(INVOICE, due_date=dt.date(2026, 6, 19))
    result = board(open_rows(second), pool([ACME_PAYMENT_1800]), claimed)[101]
    assert len(result) == 0


def test_a_whole_claim_on_a_payment_for_three_leaves_the_other_two_their_shares():
    payment = ("1234", dt.date(2026, 6, 12), "ACME PAYMENT", 2700.00)
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + payment + (None,)
    claimed = paired([first]).assign(occurrence_amount=900.00)
    df_open = open_rows(
        dict(INVOICE, due_date=dt.date(2026, 6, 12)),
        dict(INVOICE, due_date=dt.date(2026, 6, 19)),
    )
    result = board(df_open, pool([payment]), claimed)
    for occurrence_id in (101, 102):
        assert list(result[occurrence_id]["share"]) == [900.00]
        assert bool(result[occurrence_id].iloc[0]["confident"]) is True


def test_a_share_is_not_offered_past_what_the_other_claims_left():
    # the first invoice states 1500.00 of the 1800.00: 300.00 is left
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + ACME_PAYMENT_1800 + (1500.00,)
    second = dict(INVOICE, due_date=dt.date(2026, 6, 19))
    result = board(open_rows(second), pool([ACME_PAYMENT_1800]), paired([first]))[101]
    assert len(result) == 0


def test_a_third_invoice_that_only_lists_a_double_payment_states_its_share():
    # two invoices hold the payment; the third lists it as a toss-up
    df_open = open_rows(
        INVOICE,
        dict(INVOICE, due_date=dt.date(2026, 6, 12)),
        dict(INVOICE, due_date=dt.date(2026, 6, 19)),
    )
    result = board(df_open, pool([ACME_PAYMENT_1800]))
    assert list(result[101]["share"]) == [900.00]
    assert list(result[102]["share"]) == [900.00]
    assert "also fits Invoice due 2026-06-12" in result[103].iloc[0]["reason"]
    assert bool(result[103].iloc[0]["confident"]) is False
    assert list(result[103]["share"]) == [900.00]


def test_a_payment_of_one_invoices_exact_amount_is_whole_for_that_invoice():
    # one series, an invoice of 900.00 and one of 1800.00, one payment of 1800.00
    df_open = open_rows(
        INVOICE, dict(INVOICE, amount=1800.00, due_date=dt.date(2026, 6, 19))
    )
    result = board(df_open, pool([ACME_PAYMENT_1800]))
    assert "exact amount" in result[102].iloc[0]["reason"]
    assert bool(result[102].iloc[0]["confident"]) is True
    assert result[102]["share"].isna().all()
    # the 900.00 invoice is not told to take half of the other one's payment
    assert not result[101]["confident"].any()
    assert result[101]["share"].isna().all()


def test_what_a_whole_claim_left_does_not_cost_an_occurrence_its_own_payment():
    # the first invoice holds a double payment whole; the second has its own
    first = (1, "Invoice", 7000, dt.date(2026, 6, 5)) + ACME_PAYMENT_1800 + (None,)
    second = dict(INVOICE, due_date=dt.date(2026, 6, 19))
    df_pool = pool(
        [ACME_PAYMENT_1800, ("1234", dt.date(2026, 6, 19), "ACME PAYMENT", 900.00)]
    )
    result = board(open_rows(second), df_pool, paired([first]))[101]
    assert list(result["amount"]) == [900.00, 1800.00]
    assert bool(result.iloc[0]["confident"]) is True
    assert pd.isna(result.iloc[0]["share"])
    assert bool(result.iloc[1]["confident"]) is False


# %%
