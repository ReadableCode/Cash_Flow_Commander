# %%
# Imports #

import datetime as dt
import importlib
import json
import os
import sys
import threading
import urllib.request
from typing import Any

import pytest
from sqlalchemy import insert, select

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if os.path.join(_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(_ROOT, "src"))

import db  # noqa: E402
import expected_store  # noqa: E402
import pairing_web  # noqa: E402

# %%
# Fixtures #

TODAY = dt.date(2026, 9, 14)
START = dt.date(2026, 8, 1)
END = dt.date(2026, 9, 30)


def _restore_env(name: str, value: str | None) -> None:
    if value is None:
        os.environ.pop(name, None)
    else:
        os.environ[name] = value


@pytest.fixture()
def engine(tmp_path: Any) -> Any:
    """Engine on a throwaway SQLite file, with CFC_DB_SCHEMA forced off."""
    saved_url = os.environ.get("CFC_DATABASE_URL")
    saved_schema = os.environ.get("CFC_DB_SCHEMA")
    os.environ["CFC_DATABASE_URL"] = f"sqlite:///{tmp_path / 'pairing_web_test.db'}"
    os.environ["CFC_DB_SCHEMA"] = ""
    try:
        importlib.reload(db)
        eng = db.get_engine()
        db.create_tables(eng)
        yield eng
    finally:
        _restore_env("CFC_DATABASE_URL", saved_url)
        _restore_env("CFC_DB_SCHEMA", saved_schema)
        importlib.reload(db)


def add_transaction(
    engine,
    account_id,
    post_date,
    description,
    amount,
    occurrence=0,
    account_kind="bank",
    balance=1000.00,
):
    """One stored transaction. The default is a posted bank row, which always
    carries a balance; balance=None on a bank row is a pending one."""
    with engine.begin() as conn:
        conn.execute(
            insert(db.transactions).values(
                account_id=account_id,
                account_kind=account_kind,
                txn_date=post_date,
                post_date=post_date,
                description=description,
                amount=amount,
                balance=balance,
                occurrence=occurrence,
                parser_version="test-1",
            )
        )


def seed(engine):
    """A mortgage and a PMI line due Sep 6, one payment on Sep 5 that covers both,
    a gym due Sep 15 with nothing yet, and an August mortgage paid in August."""
    mortgage = expected_store.add_series(
        engine,
        {
            "name": "Mortgage",
            "category": "Debt",
            "schedule_type": "monthly",
            "day_of_month": 6,
            "amount": -2000.00,
            "auto_pay_account_id": "1234",
            "match_pattern": "MTG",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    pmi = expected_store.add_series(
        engine,
        {
            "name": "PMI",
            "category": "Debt",
            "schedule_type": "monthly",
            "day_of_month": 6,
            "amount": -150.00,
            "auto_pay_account_id": "1234",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    expected_store.add_series(
        engine,
        {
            "name": "Gym",
            "category": "Leisure",
            "schedule_type": "monthly",
            "day_of_month": 15,
            "amount": -40.00,
            "auto_pay_account_id": "5678",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    expected_store.generate_occurrences(
        engine, start=dt.date(2026, 8, 1), horizon_days=90
    )
    add_transaction(engine, "1234", dt.date(2026, 8, 5), "CHASE MTG PAYMENT", -2150.00)
    add_transaction(engine, "1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00)
    add_transaction(engine, "5678", dt.date(2026, 7, 15), "PLANET FITNESS", -40.00)
    return mortgage, pmi


PENDING_MEMO = "ORIG CO NAME:ACME GYM CO ENTRY DESCR:PAYMENT SEC:PPD ORIG ID:0000000000"


def occurrence_id(engine, series_name, due_date):
    df = expected_store.get_occurrence_status_df(engine, due_date, due_date)
    return int(df[df["series_name"] == series_name].iloc[0]["occurrence_id"])


def txn_payload(account_id, post_date, description, amount, occurrence=0):
    return {
        "account_id": account_id,
        "post_date": post_date.isoformat(),
        "description": description,
        "amount": amount,
        "occurrence": occurrence,
    }


# %%
# State #


def test_state_lists_window_and_suggestions(engine):
    seed(engine)
    state = pairing_web.build_state(engine, START, END, {"1234": "Checking"})

    assert [o["series"] for o in state["occurrences"]] == [
        "Mortgage",
        "PMI",
        "Gym",
        "Mortgage",
        "PMI",
        "Gym",
    ]
    # Aug 6 is the oldest open bill, so the board reaches to Jul 7 and the Jul 15
    # gym charge comes along with it
    assert [t["post_date"] for t in state["transactions"]] == [
        "2026-07-15",
        "2026-08-05",
        "2026-09-05",
    ]
    assert state["transactions"][0]["account"] == "5678"
    assert state["transactions"][1]["account"] == "Checking"
    assert state["matches"] == []

    september_mortgage = next(
        o
        for o in state["occurrences"]
        if o["due_date"] == "2026-09-06" and o["series"] == "Mortgage"
    )
    assert september_mortgage["status"] == "unpaid"
    # the Sep 5 payment is the top suggestion for the Sep 6 mortgage; the Aug one is too far
    assert [s["txn_key"] for s in september_mortgage["suggestions"]] == [
        state["transactions"][2]["key"]
    ]
    assert json.dumps(
        state, default=pairing_web._json_default
    )  # nothing unserializable


def mortgage_payment(month):
    return {
        "account_id": "1234",
        "post_date": dt.date(2026, month, 5),
        "description": "CHASE MTG PAYMENT",
        "amount": -2150.00,
        "occurrence": 0,
    }


def suggestions_of(state, series, due_date):
    row = next(
        o
        for o in state["occurrences"]
        if o["series"] == series and o["due_date"] == due_date
    )
    return row["suggestions"]


def test_a_suggestion_says_why_and_history_makes_it_the_pick(engine):
    seed(engine)
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    first = suggestions_of(state, "Mortgage", "2026-09-06")[0]
    # a name on the right account, but an amount nobody expected: listed, not the pick
    assert first["pick"] is False
    assert "matches the series pattern" in first["reason"]

    august_mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 8, 6))
    expected_store.add_match(
        engine, august_mortgage, mortgage_payment(8), source="manual"
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    first = suggestions_of(state, "Mortgage", "2026-09-06")[0]
    assert first["pick"] is True
    assert "same payee as 1 past payment" in first["reason"]
    assert "an amount paid before" in first["reason"]

    # the same board a week before the bill is due: suggested, never the pick
    state = pairing_web.build_state(engine, START, END, {}, today=dt.date(2026, 8, 30))
    first = suggestions_of(state, "Mortgage", "2026-09-06")[0]
    assert first["pick"] is False
    assert "not due yet" in first["reason"]


def test_the_second_bill_of_a_split_keeps_its_suggestion(engine):
    """Pairing the mortgage must not take the payment away from the PMI."""
    seed(engine)
    august_mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 8, 6))
    august_pmi = occurrence_id(engine, "PMI", dt.date(2026, 8, 6))
    expected_store.add_match(
        engine,
        august_mortgage,
        mortgage_payment(8),
        source="manual",
        matched_amount=-2000.00,
    )
    expected_store.add_match(
        engine, august_pmi, mortgage_payment(8), source="manual", matched_amount=-150.00
    )
    september_key = pairing_web.txn_key_text(
        "1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00, 0
    )

    # both September bills are open: each is pointed at the one payment
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    for series in ("Mortgage", "PMI"):
        first = suggestions_of(state, series, "2026-09-06")[0]
        assert first["txn_key"] == september_key and first["pick"] is True

    # the mortgage takes the whole payment; the PMI is still pointed at it
    september_mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    expected_store.add_match(
        engine, september_mortgage, mortgage_payment(9), source="manual"
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    first = suggestions_of(state, "PMI", "2026-09-06")[0]
    assert first["txn_key"] == september_key and first["pick"] is True
    assert "shared with Mortgage" in first["reason"]
    # the August payment is shared out in full: nobody is offered it again
    august_key = pairing_web.txn_key_text(
        "1234", dt.date(2026, 8, 5), "CHASE MTG PAYMENT", -2150.00, 0
    )
    offered = [s["txn_key"] for o in state["occurrences"] for s in o["suggestions"]]
    assert august_key not in offered


def test_a_voided_match_gives_the_bill_its_suggestion_back(engine):
    seed(engine)
    september = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    september_key = pairing_web.txn_key_text(**mortgage_payment(9))
    match_id = expected_store.add_match(
        engine, september, mortgage_payment(9), source="manual"
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    offered = [s["txn_key"] for o in state["occurrences"] for s in o["suggestions"]]
    assert september_key not in offered  # paired: nobody is offered it

    expected_store.void_match(engine, match_id)
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    suggestions = suggestions_of(state, "Mortgage", "2026-09-06")
    assert [s["txn_key"] for s in suggestions] == [september_key]


def test_a_paid_bill_and_a_skipped_bill_are_suggested_nothing(engine):
    """A bill that holds its payment, and one that will not happen: each has a
    charge nearby that it would be offered if it were still open."""
    seed(engine)
    add_transaction(engine, "1234", dt.date(2026, 9, 7), "MTG LATE FEE", -35.00)
    add_transaction(engine, "5678", dt.date(2026, 9, 14), "ACME GYM PAYMENT", -40.00)
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    assert len(suggestions_of(state, "Mortgage", "2026-09-06")) == 2
    assert len(suggestions_of(state, "Gym", "2026-09-15")) == 1

    september_mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    september_gym = occurrence_id(engine, "Gym", dt.date(2026, 9, 15))
    expected_store.add_match(
        engine, september_mortgage, mortgage_payment(9), source="manual"
    )
    expected_store.skip_occurrence(engine, september_gym, "cancelled")
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    assert suggestions_of(state, "Mortgage", "2026-09-06") == []
    assert suggestions_of(state, "Gym", "2026-09-15") == []


def test_a_paid_payoff_short_of_a_leg_is_still_suggested_it(engine):
    expected_store.add_series(
        engine,
        {
            "name": "Acme Card",
            "category": "Credit Card",
            "schedule_type": "monthly",
            "day_of_month": 10,
            "amount": -25.00,  # the placeholder minimum payment
            "auto_pay_account_id": "1234",
            "is_transfer": True,
            "transfer_account_id": "9012",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    expected_store.generate_occurrences(
        engine, start=dt.date(2026, 9, 1), horizon_days=20
    )
    bank_leg = ("1234", dt.date(2026, 9, 8), "Payment to Acme card 9012", -612.40)
    card_leg = ("9012", dt.date(2026, 9, 9), "PAYMENT THANK YOU", 612.40)
    add_transaction(engine, *bank_leg)
    add_transaction(engine, *card_leg, account_kind="credit", balance=None)
    payoff = occurrence_id(engine, "Acme Card", dt.date(2026, 9, 10))
    pairing_web.apply_match(
        engine, {"occurrence_id": payoff, "txn": txn_payload(*bank_leg)}
    )

    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    row = next(o for o in state["occurrences"] if o["id"] == payoff)
    # the bank leg alone says the payoff happened; the card leg is still to pair
    assert row["status"] == "paid"
    assert [s["txn_key"] for s in row["suggestions"]] == [
        pairing_web.txn_key_text(*card_leg, 0)
    ]
    assert row["suggestions"][0]["pick"] is True


def test_a_bill_lists_no_more_suggestions_than_the_cap(engine):
    seed(engine)
    for nth in range(pairing_web.SUGGESTIONS_PER_OCCURRENCE + 2):
        add_transaction(
            engine, "5678", dt.date(2026, 9, 14), "ACME GYM PAYMENT", -40.00, nth
        )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    suggestions = suggestions_of(state, "Gym", "2026-09-15")
    assert len(suggestions) == pairing_web.SUGGESTIONS_PER_OCCURRENCE


def test_a_series_that_replaces_another_is_picked_from_the_old_history(engine):
    gas = {
        "category": "Bills",
        "schedule_type": "monthly",
        "day_of_month": 6,
        "auto_pay_account_id": "1234",
    }
    old_gas = expected_store.add_series(
        engine,
        dict(
            gas,
            name="Old Gas",
            amount=-50.00,
            active_from=dt.date(2026, 1, 1),
            active_until=dt.date(2026, 8, 31),
        ),
    )
    expected_store.add_series(
        engine,
        dict(
            gas,
            name="New Gas",
            amount=-62.00,
            match_pattern="ACME",
            active_from=dt.date(2026, 9, 1),
            replaces_series_id=old_gas,
        ),
    )
    expected_store.generate_occurrences(
        engine, start=dt.date(2026, 6, 1), horizon_days=110
    )
    for month in (6, 7, 8):
        paid_on = dt.date(2026, month, 6)
        payment = ("1234", paid_on, f"ACME GAS {paid_on:%m/%d}", -50.00)
        add_transaction(engine, *payment)
        pairing_web.apply_match(
            engine,
            {
                "occurrence_id": occurrence_id(engine, "Old Gas", paid_on),
                "txn": txn_payload(*payment),
            },
        )
    # two charges the new series' own row cannot tell apart: same name, same
    # amount, same day. Only the old series' payments say which is the gas.
    gas_charge = ("1234", dt.date(2026, 9, 6), "ACME GAS 09/06", -62.00)
    add_transaction(engine, *gas_charge)
    add_transaction(engine, "1234", dt.date(2026, 9, 6), "ACME WATER 09/06", -62.00)

    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    first, second = suggestions_of(state, "New Gas", "2026-09-06")
    assert first["txn_key"] == pairing_web.txn_key_text(*gas_charge, 0)
    assert first["pick"] is True and second["pick"] is False
    assert "same payee as 3 past payments" in first["reason"]


def test_open_occurrences_before_the_window_are_carried_in(engine):
    """An unpaid bill never scrolls off the board; a paid or skipped one does."""
    seed(engine)
    august_mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 8, 6))
    august_pmi = occurrence_id(engine, "PMI", dt.date(2026, 8, 6))
    august_gym = occurrence_id(engine, "Gym", dt.date(2026, 8, 15))
    expected_store.add_match(
        engine,
        august_mortgage,
        {
            "account_id": "1234",
            "post_date": dt.date(2026, 8, 5),
            "description": "CHASE MTG PAYMENT",
            "amount": -2150.00,
            "occurrence": 0,
        },
        source="manual",
    )
    expected_store.skip_occurrence(engine, august_gym, "cancelled")

    state = pairing_web.build_state(engine, dt.date(2026, 9, 1), END, {})
    by_id = {o["id"]: o for o in state["occurrences"]}
    assert august_pmi in by_id and by_id[august_pmi]["before_window"] is True
    assert by_id[august_pmi]["status"] == "unpaid"
    # the board reaches back a month before the oldest open bill (Aug 6 -> Jul 7)
    assert state["window"]["effective_start"] == "2026-07-07"
    assert state["window"]["start"] == "2026-09-01"
    # transactions come along from there; settled bills from back then do not
    assert august_mortgage not in by_id  # paid before the window
    assert august_gym not in by_id  # skipped before the window
    assert [t["post_date"] for t in state["transactions"]] == [
        "2026-07-15",
        "2026-08-05",
        "2026-09-05",
    ]
    september = [o for o in state["occurrences"] if not o["before_window"]]
    assert all(o["due_date"] >= "2026-09-01" for o in september)
    # the PMI's own payment is now a suggestion for it (it is claimed whole by
    # the mortgage, so it is not "unmatched", but it is on the board to pair)
    assert any(t["post_date"] == "2026-08-05" for t in state["transactions"])


def test_kept_occurrences_stay_on_the_board_after_they_settle(engine):
    """The page keeps what it touched: a carried-in bill that just got paid
    stays visible so a second charge can be added to it."""
    seed(engine)
    august_pmi = occurrence_id(engine, "PMI", dt.date(2026, 8, 6))
    expected_store.add_match(
        engine,
        august_pmi,
        {
            "account_id": "1234",
            "post_date": dt.date(2026, 8, 5),
            "description": "CHASE MTG PAYMENT",
            "amount": -2150.00,
            "occurrence": 0,
        },
        source="manual",
    )
    without = pairing_web.build_state(engine, dt.date(2026, 9, 1), END, {})
    assert august_pmi not in {o["id"] for o in without["occurrences"]}
    kept = pairing_web.build_state(
        engine, dt.date(2026, 9, 1), END, {}, keep_ids={august_pmi}
    )
    row = next(o for o in kept["occurrences"] if o["id"] == august_pmi)
    assert row["status"] == "paid" and row["before_window"] is True


def test_pad_applies_to_the_oldest_open_bill_even_inside_the_window(engine):
    """With nothing open before the window, the board still reaches a month
    before the oldest open bill (Sep 6 -> Aug 7), but no further."""
    seed(engine)
    for series_name, due in [
        ("Mortgage", dt.date(2026, 8, 6)),
        ("PMI", dt.date(2026, 8, 6)),
        ("Gym", dt.date(2026, 8, 15)),
    ]:
        expected_store.skip_occurrence(
            engine, occurrence_id(engine, series_name, due), "n/a"
        )
    state = pairing_web.build_state(engine, dt.date(2026, 9, 1), END, {})
    assert state["window"]["effective_start"] == "2026-08-07"
    assert all(o["due_date"] >= "2026-09-01" for o in state["occurrences"])
    assert [t["post_date"] for t in state["transactions"]] == ["2026-09-05"]


def test_state_flags_matches_whose_other_end_is_outside_the_window(engine):
    seed(engine)
    august = occurrence_id(engine, "Mortgage", dt.date(2026, 8, 6))
    expected_store.add_match(
        engine,
        august,
        {
            "account_id": "1234",
            "post_date": dt.date(2026, 8, 5),
            "description": "CHASE MTG PAYMENT",
            "amount": -2150.00,
            "occurrence": 0,
        },
        source="manual",
    )
    # a window holding the transaction but not the August occurrence
    state = pairing_web.build_state(
        engine, dt.date(2026, 8, 5), dt.date(2026, 8, 5), {}
    )
    assert len(state["occurrences"]) == 0
    assert len(state["matches"]) == 1
    match = state["matches"][0]
    assert match["txn_visible"] is True
    assert match["occurrence_visible"] is False
    assert match["series"] == "Mortgage"
    assert match["due_date"] == "2026-08-06"
    assert state["transactions"][0]["match_ids"] == [match["id"]]


def test_state_reports_broken_matches_without_a_transaction_end(engine):
    seed(engine)
    september = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    expected_store.add_match(
        engine,
        september,
        {
            "account_id": "1234",
            "post_date": dt.date(2026, 9, 5),
            "description": "GONE",
            "amount": -1.00,
            "occurrence": 0,
        },
        source="import_sheet",
    )
    state = pairing_web.build_state(engine, START, END, {})
    broken = next(o for o in state["occurrences"] if o["id"] == september)
    assert broken["status"] == "broken"
    match = next(m for m in state["matches"] if m["occurrence_id"] == september)
    assert match["txn_visible"] is False and match["occurrence_visible"] is True


def test_state_flags_pending_bank_rows(engine):
    """Only a bank row with no balance is pending; a card row never has one."""
    seed(engine)
    add_transaction(
        engine, "5678", dt.date(2026, 9, 14), PENDING_MEMO, -40.00, balance=None
    )
    add_transaction(
        engine,
        "9012",
        dt.date(2026, 9, 15),
        "ACME GYM",
        -40.00,
        account_kind="credit",
        balance=None,
    )
    state = pairing_web.build_state(engine, START, END, {})
    pending = {t["description"]: t["pending"] for t in state["transactions"]}
    assert pending == {
        "PLANET FITNESS": False,
        "CHASE MTG PAYMENT": False,
        PENDING_MEMO: True,
        "ACME GYM": False,
    }


# %%
# Writes #


def test_apply_match_and_void_go_through_the_store(engine):
    seed(engine)
    september = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    match_id = pairing_web.apply_match(
        engine,
        {
            "occurrence_id": september,
            "txn": txn_payload(
                "1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00
            ),
            "matched_amount": None,
            "source": "confirmed_suggestion",
        },
    )
    df = expected_store.get_active_matches_df(engine)
    assert list(df["id"]) == [match_id]
    assert df.iloc[0]["source"] == "confirmed_suggestion"
    assert (
        expected_store.get_occurrence_status_df(
            engine, dt.date(2026, 9, 6), dt.date(2026, 9, 6)
        )
        .set_index("series_name")
        .loc["Mortgage", "status"]
        == "paid"
    )

    pairing_web.apply_void(
        engine, {"match_id": match_id, "note": "unpaired on the pairing board"}
    )
    assert len(expected_store.get_active_matches_df(engine)) == 0
    with engine.connect() as conn:
        row = (
            conn.execute(
                select(db.expected_matches).where(db.expected_matches.c.id == match_id)
            )
            .mappings()
            .one()
        )
    assert (
        row["voided_at"] is not None and row["note"] == "unpaired on the pairing board"
    )


def test_apply_match_rejects_unknown_source(engine):
    seed(engine)
    september = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    with pytest.raises(ValueError, match="source"):
        pairing_web.apply_match(
            engine,
            {
                "occurrence_id": september,
                "txn": txn_payload(
                    "1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00
                ),
                "source": "import_sheet",
            },
        )


def test_split_rules_are_the_stores(engine):
    """A whole claim blocks a second claim; two stated shares coexist."""
    seed(engine)
    mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    pmi = occurrence_id(engine, "PMI", dt.date(2026, 9, 6))
    txn = txn_payload("1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00)

    whole = pairing_web.apply_match(
        engine, {"occurrence_id": mortgage, "txn": txn, "matched_amount": None}
    )
    with pytest.raises(ValueError, match="already matched"):
        pairing_web.apply_match(
            engine, {"occurrence_id": pmi, "txn": txn, "matched_amount": None}
        )
    with pytest.raises(ValueError, match="claims this whole transaction"):
        pairing_web.apply_match(
            engine, {"occurrence_id": pmi, "txn": txn, "matched_amount": -150.00}
        )

    pairing_web.apply_void(engine, {"match_id": whole})
    pairing_web.apply_match(
        engine, {"occurrence_id": mortgage, "txn": txn, "matched_amount": -2000.00}
    )
    pairing_web.apply_match(
        engine, {"occurrence_id": pmi, "txn": txn, "matched_amount": -150.00}
    )
    state = pairing_web.build_state(engine, START, END, {})
    statuses = {(o["series"], o["due_date"]): o["status"] for o in state["occurrences"]}
    assert statuses[("Mortgage", "2026-09-06")] == "paid"
    assert statuses[("PMI", "2026-09-06")] == "paid"
    september_payment = next(
        t for t in state["transactions"] if t["post_date"] == "2026-09-05"
    )
    assert len(september_payment["match_ids"]) == 2


def test_apply_skip_needs_a_note_and_unskip_reverses_it(engine):
    seed(engine)
    gym = occurrence_id(engine, "Gym", dt.date(2026, 9, 15))
    with pytest.raises(ValueError, match="note"):
        pairing_web.apply_skip(engine, {"occurrence_id": gym, "note": "  "})

    pairing_web.apply_skip(
        engine, {"occurrence_id": gym, "note": "cancelled in august"}
    )
    state = pairing_web.build_state(engine, START, END, {})
    skipped = next(o for o in state["occurrences"] if o["id"] == gym)
    assert skipped["status"] == "skipped"
    assert skipped["skip_note"] == "cancelled in august"

    pairing_web.apply_unskip(engine, {"occurrence_id": gym})
    state = pairing_web.build_state(engine, START, END, {})
    assert next(o for o in state["occurrences"] if o["id"] == gym)["status"] == "unpaid"


def test_apply_share_turns_a_whole_claim_into_two_shares(engine):
    seed(engine)
    mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    pmi = occurrence_id(engine, "PMI", dt.date(2026, 9, 6))
    txn = txn_payload("1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00)
    whole = pairing_web.apply_match(
        engine, {"occurrence_id": mortgage, "txn": txn, "matched_amount": None}
    )

    result = pairing_web.apply_share(
        engine,
        {
            "match_id": whole,
            "keep_amount": -2000.00,
            "occurrence_id": pmi,
            "matched_amount": -150.00,
        },
    )
    active = expected_store.get_active_matches_df(engine).set_index("id")
    assert whole not in active.index
    assert float(active.loc[result["kept_id"], "matched_amount"]) == -2000.00
    assert int(active.loc[result["kept_id"], "occurrence_id"]) == mortgage
    assert float(active.loc[result["match_id"], "matched_amount"]) == -150.00
    assert int(active.loc[result["match_id"], "occurrence_id"]) == pmi
    statuses = {
        (o["series"], o["due_date"]): o["status"]
        for o in pairing_web.build_state(engine, START, END, {})["occurrences"]
    }
    assert statuses[("Mortgage", "2026-09-06")] == "paid"
    assert statuses[("PMI", "2026-09-06")] == "paid"

    # a share cannot be re-split this way; and a voided claim is refused
    with pytest.raises(ValueError, match="already a share"):
        pairing_web.apply_share(
            engine,
            {
                "match_id": result["kept_id"],
                "keep_amount": -1,
                "occurrence_id": pmi,
                "matched_amount": -1,
            },
        )
    with pytest.raises(ValueError, match="not an active match"):
        pairing_web.apply_share(
            engine,
            {
                "match_id": whole,
                "keep_amount": -1,
                "occurrence_id": pmi,
                "matched_amount": -1,
            },
        )


# %%
# Server #


@pytest.fixture()
def server(engine):
    """A real PairingServer on a free localhost port, stopped after the test."""
    srv = pairing_web.PairingServer(("127.0.0.1", 0), engine, {"1234": "Checking"})
    thread = threading.Thread(
        target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    try:
        yield srv
    finally:
        srv.shutdown()
        srv.server_close()


def call(srv, path, body=None):
    url = f"http://127.0.0.1:{srv.server_address[1]}{path}"
    if body is None:
        request = urllib.request.Request(url)
    else:
        request = urllib.request.Request(
            url,
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
    try:
        with urllib.request.urlopen(request) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def test_server_serves_page_state_and_writes(engine, server):
    seed(engine)
    window = {"start": START.isoformat(), "end": END.isoformat()}

    with urllib.request.urlopen(
        f"http://127.0.0.1:{server.server_address[1]}/"
    ) as response:
        page = response.read().decode()
    assert "pairing.map" in page and "/api/state" in page

    status, state = call(
        server, f"/api/state?start={window['start']}&end={window['end']}"
    )
    assert status == 200 and len(state["occurrences"]) == 6

    september = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    status, reply = call(
        server,
        "/api/match",
        {
            "occurrence_id": september,
            "txn": txn_payload(
                "1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00
            ),
            "matched_amount": None,
            "source": "manual",
            "window": window,
        },
    )
    assert status == 200 and reply["ok"] is True
    # the answer IS the database re-read: the line is there and the occurrence is paid
    paid = next(o for o in reply["state"]["occurrences"] if o["id"] == september)
    assert paid["status"] == "paid" and paid["match_ids"] == [reply["match_id"]]
    assert len(expected_store.get_active_matches_df(engine)) == 1

    # the page sends the ids it touched; the server keeps them on the board
    status, kept = call(
        server, f"/api/state?start=2026-09-07&end={window['end']}&keep={september}"
    )
    assert status == 200 and any(o["id"] == september for o in kept["occurrences"])
    status, reply = call(
        server, "/api/void", {"match_id": reply["match_id"], "window": window}
    )
    assert status == 200
    assert (
        next(o for o in reply["state"]["occurrences"] if o["id"] == september)["status"]
        == "unpaid"
    )
    assert len(expected_store.get_active_matches_df(engine)) == 0


def test_server_skips_and_unskips(engine, server):
    seed(engine)
    window = {"start": START.isoformat(), "end": END.isoformat()}
    gym = occurrence_id(engine, "Gym", dt.date(2026, 9, 15))
    status, reply = call(
        server, "/api/skip", {"occurrence_id": gym, "note": "waived", "window": window}
    )
    assert status == 200
    assert (
        next(o for o in reply["state"]["occurrences"] if o["id"] == gym)["status"]
        == "skipped"
    )
    status, reply = call(
        server, "/api/skip", {"occurrence_id": gym, "note": "", "window": window}
    )
    assert status == 400 and "note" in reply["error"]
    status, reply = call(
        server, "/api/unskip", {"occurrence_id": gym, "window": window}
    )
    assert status == 200
    assert (
        next(o for o in reply["state"]["occurrences"] if o["id"] == gym)["status"]
        == "unpaid"
    )


def test_server_answers_store_errors_as_400(engine, server):
    seed(engine)
    window = {"start": START.isoformat(), "end": END.isoformat()}
    mortgage = occurrence_id(engine, "Mortgage", dt.date(2026, 9, 6))
    pmi = occurrence_id(engine, "PMI", dt.date(2026, 9, 6))
    txn = txn_payload("1234", dt.date(2026, 9, 5), "CHASE MTG PAYMENT", -2150.00)
    call(
        server, "/api/match", {"occurrence_id": mortgage, "txn": txn, "window": window}
    )
    status, reply = call(
        server, "/api/match", {"occurrence_id": pmi, "txn": txn, "window": window}
    )
    assert status == 400 and "already matched" in reply["error"]
    status, reply = call(server, "/api/state?start=2026-09-30&end=2026-08-01")
    assert status == 400 and "before start" in reply["error"]


def test_server_refuses_a_pair_on_a_pending_bank_row(engine, server):
    """A bank row with no balance has not posted; the pair is a 400 and nothing is written."""
    seed(engine)
    window = {"start": START.isoformat(), "end": END.isoformat()}
    gym = occurrence_id(engine, "Gym", dt.date(2026, 9, 15))
    add_transaction(
        engine, "5678", dt.date(2026, 9, 14), PENDING_MEMO, -40.00, balance=None
    )
    status, reply = call(
        server,
        "/api/match",
        {
            "occurrence_id": gym,
            "txn": txn_payload("5678", dt.date(2026, 9, 14), PENDING_MEMO, -40.00),
            "window": window,
        },
    )
    assert status == 400
    assert reply["error"] == expected_store.PENDING_MESSAGE
    assert reply["error"] == (
        "this row is still pending; Chase restates its description when it posts. "
        "Pair it after the next capture."
    )
    with engine.connect() as conn:
        assert conn.execute(select(db.expected_matches)).all() == []


def test_server_pairs_a_posted_bank_row_and_a_card_row_without_a_balance(
    engine, server
):
    """The pending test is bank-only: card exports never carry a balance."""
    seed(engine)
    window = {"start": START.isoformat(), "end": END.isoformat()}
    gym = occurrence_id(engine, "Gym", dt.date(2026, 9, 15))
    add_transaction(
        engine, "5678", dt.date(2026, 9, 14), "ACME GYM PAYMENT", -40.00, balance=250.00
    )
    add_transaction(
        engine,
        "9012",
        dt.date(2026, 9, 15),
        "ACME GYM",
        -40.00,
        account_kind="credit",
        balance=None,
    )
    status, reply = call(
        server,
        "/api/match",
        {
            "occurrence_id": gym,
            "txn": txn_payload(
                "5678", dt.date(2026, 9, 14), "ACME GYM PAYMENT", -40.00
            ),
            "window": window,
        },
    )
    assert status == 200 and reply["ok"] is True
    status, reply = call(
        server,
        "/api/match",
        {
            "occurrence_id": gym,
            "txn": txn_payload("9012", dt.date(2026, 9, 15), "ACME GYM", -40.00),
            "window": window,
        },
    )
    assert status == 200 and reply["ok"] is True
    assert len(expected_store.get_active_matches_df(engine)) == 2


def test_server_exits_when_the_page_says_bye(engine):
    srv = pairing_web.PairingServer(("127.0.0.1", 0), engine, {})
    thread = threading.Thread(
        target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    watchdog = threading.Thread(
        target=pairing_web._watchdog, args=(srv, 60.0, 0.2), daemon=True
    )
    watchdog.start()
    call(srv, "/api/heartbeat", {})
    call(srv, "/api/bye", {})
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert srv.exit_reason == "the page closed"
    srv.server_close()


def test_main_rebuilds_the_forecast_once_after_the_board_closes(engine, monkeypatch):
    events: list[str] = []
    monkeypatch.setattr(pairing_web, "load_account_labels", lambda: {})
    monkeypatch.setattr(
        pairing_web,
        "serve",
        lambda *args, **kwargs: events.append("serve") or "the page closed",
    )
    monkeypatch.setattr(
        pairing_web.expected_forecast,
        "rebuild_after",
        lambda eng, event, config=None: events.append(f"rebuild:{event}") or 0,
    )
    assert pairing_web.main(["--no-browser"]) == 0
    assert events == ["serve", "rebuild:the pairing board closed"]


def seed_two_invoices(engine):
    """Two invoices of 900.00 due Sep 1 and Sep 12, settled by one payment on Sep 8."""
    invoices = expected_store.add_series(
        engine,
        {
            "name": "Invoices",
            "category": "Income",
            "schedule_type": "once",
            "amount": 900.00,
            "auto_pay_account_id": "1234",
            "match_pattern": "ACME",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    expected_store.add_occurrence(engine, invoices, dt.date(2026, 9, 1), 900.00)
    expected_store.add_occurrence(engine, invoices, dt.date(2026, 9, 12), 900.00)
    add_transaction(engine, "1234", dt.date(2026, 9, 8), "ACME PAYMENT", 1800.00)
    add_transaction(engine, "1234", dt.date(2026, 9, 9), "ANY SHOP", -12.00)


def test_one_payment_for_two_invoices_is_suggested_and_paired_as_shares(engine):
    seed_two_invoices(engine)
    payment = txn_payload("1234", dt.date(2026, 9, 8), "ACME PAYMENT", 1800.00)
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    for due in ("2026-09-01", "2026-09-12"):
        first = suggestions_of(state, "Invoices", due)[0]
        assert first["pick"] is True and first["share"] == 900.00
        assert "twice the expected amount" in first["reason"]

    # the card pairs the share it was given: the other invoice keeps its pick
    early = occurrence_id(engine, "Invoices", dt.date(2026, 9, 1))
    pairing_web.apply_match(
        engine,
        {
            "occurrence_id": early,
            "txn": payment,
            "matched_amount": first["share"],
            "source": "confirmed_suggestion",
        },
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    assert suggestions_of(state, "Invoices", "2026-09-01") == []
    second = suggestions_of(state, "Invoices", "2026-09-12")[0]
    assert second["pick"] is True and second["share"] == 900.00

    late = occurrence_id(engine, "Invoices", dt.date(2026, 9, 12))
    pairing_web.apply_match(
        engine,
        {
            "occurrence_id": late,
            "txn": payment,
            "matched_amount": second["share"],
            "source": "confirmed_suggestion",
        },
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    rows = {o["due_date"]: o for o in state["occurrences"] if o["series"] == "Invoices"}
    for due in ("2026-09-01", "2026-09-12"):
        assert rows[due]["status"] == "paid" and rows[due]["net_amount"] == 900.00
        assert rows[due]["suggestions"] == []


def test_an_ordinary_suggestion_states_no_share(engine):
    seed(engine)
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    suggestions = [s for o in state["occurrences"] for s in o["suggestions"]]
    assert suggestions and all(s["share"] is None for s in suggestions)


def test_a_share_reaches_the_page_signed_and_to_the_cent(engine):
    gas = expected_store.add_series(
        engine,
        {
            "name": "Acme Gas",
            "category": "Bills",
            "schedule_type": "once",
            "amount": -45.67,
            "auto_pay_account_id": "1234",
            "match_pattern": "ACME GAS",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    expected_store.add_occurrence(engine, gas, dt.date(2026, 9, 1), -45.67)
    expected_store.add_occurrence(engine, gas, dt.date(2026, 9, 12), -45.67)
    add_transaction(engine, "1234", dt.date(2026, 9, 8), "ACME GAS PAYMENT", -91.34)
    add_transaction(engine, "1234", dt.date(2026, 9, 9), "ACME GAS FEE", -3.00)
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    for due in ("2026-09-01", "2026-09-12"):
        offered = suggestions_of(state, "Acme Gas", due)
        assert offered[0]["pick"] is True and offered[0]["share"] == -45.67
        assert [s["share"] for s in offered[1:]] == [None]  # the fee: no share
    # NaN is not JSON: the page could not read a state that carried one
    json.dumps(state, default=pairing_web._json_default, allow_nan=False)


def seed_three_invoices(engine):
    """Three invoices of 900.00 four days apart, settled by one payment of 2700.00."""
    invoices = expected_store.add_series(
        engine,
        {
            "name": "Invoices",
            "category": "Income",
            "schedule_type": "once",
            "amount": 900.00,
            "auto_pay_account_id": "1234",
            "match_pattern": "ACME",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    for day in (1, 5, 9):
        expected_store.add_occurrence(engine, invoices, dt.date(2026, 9, day), 900.00)
    add_transaction(engine, "1234", dt.date(2026, 9, 8), "ACME PAYMENT", 2700.00)


def test_a_payment_paired_whole_to_the_first_of_three_invoices_is_split_three_ways(
    engine,
):
    """Each invoice ends with its own amount, whatever the first was paired with."""
    seed_three_invoices(engine)
    payment = txn_payload("1234", dt.date(2026, 9, 8), "ACME PAYMENT", 2700.00)
    first, second, third = [
        occurrence_id(engine, "Invoices", dt.date(2026, 9, day)) for day in (1, 5, 9)
    ]
    whole_id = pairing_web.apply_match(
        engine,
        {"occurrence_id": first, "txn": payment, "source": "confirmed_suggestion"},
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    for due in ("2026-09-05", "2026-09-09"):
        offered = suggestions_of(state, "Invoices", due)[0]
        assert offered["pick"] is True and offered["share"] == 900.00

    # a share cannot sit beside a whole claim: the page splits the whole claim,
    # and the first invoice keeps what it expects, not the rest of the payment
    with pytest.raises(ValueError, match="claims this whole transaction"):
        pairing_web.apply_match(
            engine,
            {
                "occurrence_id": second,
                "txn": payment,
                "matched_amount": 900.00,
                "source": "confirmed_suggestion",
            },
        )
    pairing_web.apply_share(
        engine,
        {
            "match_id": whole_id,
            "keep_amount": 900.00,
            "occurrence_id": second,
            "matched_amount": 900.00,
            "source": "confirmed_suggestion",
        },
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    assert suggestions_of(state, "Invoices", "2026-09-05") == []
    last = suggestions_of(state, "Invoices", "2026-09-09")[0]
    assert last["pick"] is True and last["share"] == 900.00
    pairing_web.apply_match(
        engine,
        {
            "occurrence_id": third,
            "txn": payment,
            "matched_amount": last["share"],
            "source": "confirmed_suggestion",
        },
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    rows = {o["due_date"]: o for o in state["occurrences"] if o["series"] == "Invoices"}
    for due in ("2026-09-01", "2026-09-05", "2026-09-09"):
        assert rows[due]["status"] == "paid" and rows[due]["net_amount"] == 900.00
        assert rows[due]["suggestions"] == []


def test_a_whole_claim_by_the_invoice_the_payment_is_for_is_offered_to_no_other(
    engine,
):
    """The history tells the board what the claiming occurrence expects."""
    invoices = expected_store.add_series(
        engine,
        {
            "name": "Invoices",
            "category": "Income",
            "schedule_type": "once",
            "amount": 900.00,
            "auto_pay_account_id": "1234",
            "match_pattern": "ACME",
            "active_from": dt.date(2026, 1, 1),
        },
    )
    expected_store.add_occurrence(engine, invoices, dt.date(2026, 9, 1), 1800.00)
    expected_store.add_occurrence(engine, invoices, dt.date(2026, 9, 12), 900.00)
    add_transaction(engine, "1234", dt.date(2026, 9, 8), "ACME PAYMENT", 1800.00)
    payment = txn_payload("1234", dt.date(2026, 9, 8), "ACME PAYMENT", 1800.00)
    big = occurrence_id(engine, "Invoices", dt.date(2026, 9, 1))
    pairing_web.apply_match(
        engine, {"occurrence_id": big, "txn": payment, "source": "manual"}
    )
    state = pairing_web.build_state(engine, START, END, {}, today=TODAY)
    assert suggestions_of(state, "Invoices", "2026-09-12") == []


# %%
