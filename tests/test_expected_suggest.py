# %%
# Imports #

import datetime as dt

import pandas as pd

import expected_suggest

# %%
# Helpers #


def occurrence(**overrides):
    row = {
        "occurrence_id": 1,
        "series_name": "Acme Card",
        "due_date": dt.date(2026, 3, 19),
        "amount": -23.00,  # the placeholder minimum payment, never what is paid
        "amount_tolerance": None,
        "auto_pay_account_id": "1234",
        "is_transfer": True,
        "transfer_account_id": "9012",
        "match_pattern": None,
    }
    row.update(overrides)
    return pd.Series(row)


def transactions(rows):
    return pd.DataFrame(
        rows, columns=["account_id", "post_date", "description", "amount", "occurrence"]
    )


def scores(df_suggested):
    return {str(r["description"]): r["score"] for _, r in df_suggested.iterrows()}


def heating_bill(**overrides):
    """A monthly bill of series 1, expected at -57.00 on account 1234.

    Its name is not its payee's, so only history can know the payee.
    """
    row = {
        "series_id": 1,
        "series_name": "Heating",
        "amount": -57.00,
        "is_transfer": False,
        "transfer_account_id": None,
    }
    row.update(overrides)
    return occurrence(**row)


def heating_history():
    """Six confirmed payments of series 1, one a month, each on its due date."""
    rows = []
    amounts = [-55.10, -58.40, -57.00, -59.90, -56.30, -60.00]
    for number, amount in enumerate(amounts):
        due = dt.date(2025, 1 + number, 19)
        rows.append(
            {
                "series_id": 1,
                "occurrence_id": 100 + number,
                "due_date": due,
                "txn_account_id": "1234",
                "txn_post_date": due,
                "txn_description": f"ACME GAS 0012345 {due:%m/%d}",
                "txn_amount": amount,
                "txn_occurrence": 0,
            }
        )
    return pd.DataFrame(rows)


# The exact amount at another payee, and the gas company 77 cents off.
HEATING_POOL = [
    ("1234", dt.date(2026, 3, 19), "ANY SHOP", -57.00, 0),
    ("1234", dt.date(2026, 3, 20), "ACME GAS 0099887 03/20", -57.77, 0),
]


# %%
# Transfers #


def test_payoff_ignores_the_placeholder_amount_and_names_the_card():
    df = transactions(
        [
            (
                "1234",
                dt.date(2026, 3, 21),
                "Payment to Acme card ending in 9012 03/21",
                -1512.40,
                0,
            ),
            (
                "1234",
                dt.date(2026, 3, 20),
                "Payment to Acme card ending in 5678 03/20",
                -681.00,
                0,
            ),
            ("1234", dt.date(2026, 3, 19), "ANY GROCERY", -23.00, 0),
            ("9012", dt.date(2026, 3, 22), "Payment Thank You - Web", 1512.40, 0),
        ]
    )
    result = scores(expected_suggest.suggest_for_occurrence(occurrence(), df))
    # the bank leg naming this card, with its counterpart nearby, wins outright
    assert max(result, key=result.get) == "Payment to Acme card ending in 9012 03/21"
    assert (
        result["Payment to Acme card ending in 9012 03/21"]
        > result["Payment to Acme card ending in 5678 03/20"] + 3
    )
    # an exact-amount match on the placeholder is worth nothing for a payoff
    assert (
        result["Payment to Acme card ending in 9012 03/21"] > result["ANY GROCERY"] + 5
    )
    # the card-side leg scores too (account + direction + counterpart), just below the bank leg
    assert result["Payment Thank You - Web"] > result["ANY GROCERY"]
    assert (
        result["Payment to Acme card ending in 9012 03/21"]
        > result["Payment Thank You - Web"]
    )


def test_payoff_direction_matters_and_other_accounts_score_nothing():
    df = transactions(
        [
            (
                "9012",
                dt.date(2026, 3, 20),
                "ANY SHOP",
                -88.10,
                0,
            ),  # a purchase on the card
            (
                "1234",
                dt.date(2026, 3, 20),
                "ACME CORP PAYROLL",
                3100.00,
                0,
            ),  # money into the bank
            (
                "3456",
                dt.date(2026, 3, 20),
                "ONLINE PAYMENT, THANK YOU",
                900.00,
                0,
            ),  # another card
        ]
    )
    result = scores(expected_suggest.suggest_for_occurrence(occurrence(), df))
    assert result["ANY SHOP"] < 1.5
    assert result["ACME CORP PAYROLL"] < 1.5
    assert result["ONLINE PAYMENT, THANK YOU"] < 1.0


def test_payoff_window_is_wider_than_a_bills():
    df = transactions(
        [
            (
                "1234",
                dt.date(2026, 4, 5),
                "Payment to Acme card ending in 9012",
                -400.00,
                0,
            )
        ]
    )
    assert (
        len(expected_suggest.suggest_for_occurrence(occurrence(), df)) == 1
    )  # 17 days off
    assert (
        len(
            expected_suggest.suggest_for_occurrence(
                occurrence(is_transfer=False, transfer_account_id=None), df
            )
        )
        == 0
    )


# %%
# Bills #


def test_a_plain_bill_still_scores_on_amount():
    df = transactions(
        [
            ("1234", dt.date(2026, 3, 20), "ACME ENERGY", -180.00, 0),
            ("1234", dt.date(2026, 3, 20), "ACME ENERGY", -900.00, 0),
        ]
    )
    bill = occurrence(
        series_name="Electric",
        amount=-180.00,
        is_transfer=False,
        transfer_account_id=None,
        match_pattern="ACME",
    )
    df_suggested = expected_suggest.suggest_for_occurrence(bill, df)
    assert float(df_suggested.iloc[0]["amount"]) == -180.00
    assert df_suggested.iloc[0]["score"] > df_suggested.iloc[1]["score"]


# %%
# History #


def test_history_ranks_the_learned_payee_first_for_one_occurrence():
    df = transactions(HEATING_POOL)
    alone = expected_suggest.suggest_for_occurrence(heating_bill(), df)
    assert list(alone["description"]) == ["ANY SHOP", "ACME GAS 0099887 03/20"]
    assert "payee" not in alone.iloc[1]["reason"]

    learned = expected_suggest.suggest_for_occurrence(
        heating_bill(), df, history=heating_history()
    )
    assert list(learned["description"]) == ["ACME GAS 0099887 03/20", "ANY SHOP"]
    assert "same payee as 6 past payments" in learned.iloc[0]["reason"]


def test_a_replacing_series_inherits_the_history_for_one_occurrence():
    df = transactions(HEATING_POOL)
    new_bill = heating_bill(series_id=2, series_name="New Heating")
    # the history is series 1's: without the series table it teaches series 2 nothing
    alone = expected_suggest.suggest_for_occurrence(
        new_bill, df, history=heating_history()
    )
    assert list(alone["description"]) == ["ANY SHOP", "ACME GAS 0099887 03/20"]

    series = pd.DataFrame({"id": [1, 2], "replaces_series_id": [None, 1]})
    inherited = expected_suggest.suggest_for_occurrence(
        new_bill, df, history=heating_history(), df_series=series
    )
    assert list(inherited["description"]) == ["ACME GAS 0099887 03/20", "ANY SHOP"]
    assert "same payee as 6 past payments" in inherited.iloc[0]["reason"]


# %%
