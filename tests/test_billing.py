"""Purchasing behaviour: reference-image builds authored by the provider are
out of scope; these tests cover the prepaid-credit API end to end."""

from __future__ import annotations

import json
import threading

import pytest

from conftest import apply_plan, make_env, manifest_dict, plan, publish
from pluginhub.db import connect


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def make_account(client, name="acct"):
    response = client.post("/billing/accounts", json={"name": name})
    assert response.status_code == 201, response.text
    return response.json()


def recharge(client, account, request_id, points, expires_at, plugin=None):
    body = {
        "request_id": request_id,
        "points": points,
        "expires_at": expires_at,
    }
    if plugin is not None:
        body["plugin"] = plugin
    return client.post(f"/billing/accounts/{account['id']}/recharges", json=body)


def set_price(client, name, version, points):
    response = client.put(
        f"/plugins/{name}/versions/{version}/price", json={"points": points}
    )
    assert response.status_code == 200, response.text
    return response.json()


def quote(client, env_id, account, request_id, kind="plan", plan_id=None, revision=None):
    body = {
        "request_id": request_id,
        "account_id": account["id"],
        "kind": kind,
    }
    if plan_id is not None:
        body["plan_id"] = plan_id
    if revision is not None:
        body["revision"] = revision
    return client.post(f"/environments/{env_id}/quotes", json=body)


def confirm(client, quote_id):
    return client.post(f"/quotes/{quote_id}/confirm")


def points(client, account):
    return client.get(f"/billing/accounts/{account['id']}").json()["points"]


@pytest.fixture()
def expiry():
    return "2026-12-01T00:00:00+00:00"


def stacked_env(client, clock):
    """Environment at revision 1 with app 1 -> lib 2; app 2 and app 3 exist."""
    publish(client, "app", 1, [("lib", 1, None)])
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    publish(client, "app", 2, [("lib", 1, None)])
    publish(client, "app", 3, [("lib", 1, None)])
    env = make_env(client)
    planned = plan(client, env["id"], [("app", 1, 1)])
    assert manifest_dict(planned.json()) == {"app": 1, "lib": 2}
    applied = apply_plan(client, env["id"], planned.json()["id"])
    assert applied.status_code == 200, applied.text
    return env


# ---------------------------------------------------------------------------
# recharge and pricing primitives
# ---------------------------------------------------------------------------


def test_recharge_is_idempotent_and_rejects_changed_parameters(client, expiry):
    account = make_account(client)
    response = recharge(client, account, "r1", 100, expiry)
    assert response.status_code == 201
    assert response.headers["Idempotent-Replayed"] == "false"

    replay = recharge(client, account, "r1", 100, expiry)
    assert replay.status_code == 200
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json()["id"] == response.json()["id"]

    changed = recharge(client, account, "r1", 50, expiry)
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "request_id_conflict"

    account_view = client.get(f"/billing/accounts/{account['id']}").json()
    assert len(account_view["batches"]) == 1
    assert account_view["points"]["available"] == 100


def test_recharge_validates_positive_points(client, expiry):
    account = make_account(client)
    for body in (
        {"request_id": "x", "points": 0, "expires_at": expiry},
        {"request_id": "x", "points": -3, "expires_at": expiry},
    ):
        response = client.post(
            f"/billing/accounts/{account['id']}/recharges", json=body
        )
        assert response.status_code == 422, response.text


def test_price_is_non_negative_and_registered_only(client):
    publish(client, "app", 1)
    response = client.put("/plugins/app/versions/1/price", json={"points": -1})
    assert response.status_code == 422
    response = client.put("/plugins/ghost/versions/1/price", json={"points": 5})
    assert response.status_code == 404
    assert set_price(client, "app", 1, 7)["points"] == 7
    unpriced = client.get("/plugins/app/versions/1/price")
    assert unpriced.status_code == 200
    assert client.put("/plugins/app/versions/1/price", json={"points": 0}).json()[
        "points"
    ] == 0


# ---------------------------------------------------------------------------
# costing rules
# ---------------------------------------------------------------------------


def test_quote_charges_only_newly_introduced_pairs(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client, "pool")
    set_price(client, "app", 2, 40)
    set_price(client, "app", 3, 90)
    set_price(client, "lib", 2, 10)  # already live -> not charged

    recharge(client, account, "r1", 500, expiry)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    assert manifest_dict(pending) == {"app": 2, "lib": 2}

    response = quote(client, env["id"], account, "q1", plan_id=pending["id"])
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["cost_total"] == 40
    assert body["charges"] == [{"name": "app", "version": 2, "points": 40}]
    assert body["expires_at"] is not None
    assert points(client, account)["held"] == 40
    assert points(client, account)["available"] == 460


def test_quote_pulls_in_dependency_costs(client, clock, expiry):
    publish(client, "app", 1, [("lib", 1, None)])
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    env = make_env(client)
    account = make_account(client)
    set_price(client, "app", 1, 30)
    set_price(client, "lib", 2, 20)
    set_price(client, "lib", 1, 5)
    recharge(client, account, "r1", 100, expiry)

    pending = plan(client, env["id"], [("app", 1, 1)]).json()
    # Solver keeps lib 2 only if no root constrains it; here app 1 accepts
    # any lib >= 1 and the objective prefers the highest version.
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()
    assert quoted["cost_total"] == 50
    names = {(c["name"], c["version"]) for c in quoted["charges"]}
    assert names == {("app", 1), ("lib", 2)}


def test_removals_are_not_refunded_and_unchanged_pairs_are_free(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    # Drop lib entirely while keeping app 1: app 1 is already live, lib is a
    # removal.  Both are free; nothing is refunded and nothing is charged.
    assert set_price(client, "app", 1, 999)["points"] == 999
    pending = plan(client, env["id"], [("lib", 1, 1)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()
    # lib 2 -> lib 1 is a change of version, so lib 1's price applies; app 1
    # would be dropped (a removal) if the solver did not keep it.  The
    # objective keeps current pairs when feasible, so app 1 stays free.
    assert {c["name"] for c in quoted["charges"]} == {"lib"}
    assert points(client, account)["available"] == 100
    assert points(client, account)["held"] == quoted["cost_total"]


def test_insufficient_balance_creates_no_hold(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    set_price(client, "app", 2, 10)
    recharge(client, account, "r1", 4, expiry)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    response = quote(client, env["id"], account, "q", plan_id=pending["id"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "insufficient_points"
    assert points(client, account)["held"] == 0
    assert points(client, account)["available"] == 4
    assert client.get(f"/environments/{env['id']}/quotes").json()["quotes"] == []


# ---------------------------------------------------------------------------
# allocation order
# ---------------------------------------------------------------------------


def test_specific_credit_first_then_general_then_soonest_expiry(client, clock):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "general-late", 20, "2026-06-01T00:00:00+00:00")
    recharge(client, account, "general-early", 20, "2026-02-01T00:00:00+00:00")
    recharge(client, account, "app-specific", 10, "2026-03-01T00:00:00+00:00", plugin="app")
    recharge(client, account, "lib-specific", 50, "2026-02-02T00:00:00+00:00", plugin="lib")

    set_price(client, "app", 2, 30)
    set_price(client, "lib", 2, 5)  # already live: not charged
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()
    assert quoted["cost_total"] == 30

    batch_labels = {b["id"]: b["request_id"] for b in
                    client.get(f"/billing/accounts/{account['id']}").json()["batches"]}
    applied = {batch_labels[a["batch_id"]]: a["points"] for a in quoted["allocations"]}
    # app-specific credit first, then the soonest-expiring general batch.
    assert applied == {"app-specific": 10, "general-early": 20}


def test_general_credit_used_for_any_plugin_but_specific_does_not_cross(client, clock):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "lib-only", 100, "2026-03-01T00:00:00+00:00", plugin="lib")
    set_price(client, "app", 2, 10)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    response = quote(client, env["id"], account, "q", plan_id=pending["id"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "insufficient_points"
    assert points(client, account)["held"] == 0


# ---------------------------------------------------------------------------
# quote lifecycle: confirm, cancel, expire
# ---------------------------------------------------------------------------


def test_confirm_applies_revision_and_charges_atomically(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()
    assert quoted["cost_total"] == 40

    response = confirm(client, quoted["id"])
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["status"] == "confirmed"
    assert body["applied_revision"] == 2
    env_now = client.get(f"/environments/{env['id']}").json()
    assert env_now["revision"] == 2
    assert manifest_dict(env_now) == {"app": 2, "lib": 2}

    receipt = body["receipt"]
    assert receipt["points_charged"] == 40
    assert receipt["applied_revision"] == 2
    assert [c["points"] for c in receipt["charges"]] == [40]
    assert receipt["batches"][0]["points"] == 40
    assert body["result"]["revision"] == 2

    p = points(client, account)
    assert p == {"available": 60, "held": 0, "consumed": 40, "expired_unspent": 0}

    # Retrying the confirmation returns the same receipt without charging again.
    again = confirm(client, quoted["id"])
    assert again.status_code == 200
    assert again.json()["receipt"] == receipt
    assert points(client, account) == p
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2


def test_cancel_releases_hold_without_charging(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    cancelled = client.post(f"/quotes/{quoted['id']}/cancel").json()
    assert cancelled["status"] == "cancelled"
    assert points(client, account) == {
        "available": 100,
        "held": 0,
        "consumed": 0,
        "expired_unspent": 0,
    }
    assert confirm(client, quoted["id"]).status_code == 409


def test_expired_quote_cannot_charge_and_releases_hold(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    clock.advance(901)  # quote TTL is 15 minutes
    response = confirm(client, quoted["id"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "quote_expired"
    assert points(client, account) == {
        "available": 100,
        "held": 0,
        "consumed": 0,
        "expired_unspent": 0,
    }
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 1
    assert client.get(f"/quotes/{quoted['id']}").json()["status"] == "expired"


def test_held_points_survive_credit_expiry_but_unheld_points_do_not(client, clock, expiry):
    """A hold carved out before the batch expired stays usable; the remainder
    of that batch does not."""
    env = stacked_env(client, clock)
    account = make_account(client)
    # This credit batch expires before the 15-minute quote does.
    recharge(client, account, "short-lived", 100, "2026-01-01T00:05:00+00:00")
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()
    assert quoted["status"] == "held"

    clock.advance(600)  # credit expired, the quote is still live
    account_view = client.get(f"/billing/accounts/{account['id']}").json()
    assert account_view["points"]["held"] == 40
    assert account_view["points"]["available"] == 0
    assert account_view["points"]["expired_unspent"] == 60

    confirmed = confirm(client, quoted["id"])
    assert confirmed.status_code == 200, confirmed.text
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2
    p = points(client, account)
    assert p["consumed"] == 40
    assert p["held"] == 0
    assert p["available"] == 0

    # The expired remainder can never be spent again.
    publish(client, "app", 4)
    set_price(client, "app", 4, 1)
    pending2 = plan(client, env["id"], [("app", 4, 4)]).json()
    assert quote(client, env["id"], account, "q2", plan_id=pending2["id"]).status_code == 409


def test_cancelling_an_expired_credit_hold_does_not_revive_the_points(client, clock):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "b1", 100, "2026-01-01T00:05:00+00:00")
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    clock.advance(600)  # the batch expires; the quote is still live
    cancelled = client.post(f"/quotes/{quoted['id']}/cancel").json()
    assert cancelled["status"] == "cancelled"
    assert points(client, account)["available"] == 0


def test_quote_is_immune_to_later_price_changes(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()
    assert quoted["cost_total"] == 40

    set_price(client, "app", 2, 99)  # price changes after the quote
    confirmed = confirm(client, quoted["id"]).json()
    assert confirmed["receipt"]["points_charged"] == 40
    assert points(client, account)["consumed"] == 40


# ---------------------------------------------------------------------------
# revalidation on confirmation
# ---------------------------------------------------------------------------


def test_confirmation_requires_the_environment_to_still_be_at_quote_revision(
    client, clock, expiry
):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 500, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    # An unrelated free change moves the environment forward.
    free = plan(client, env["id"], [("app", 1, 1)]).json()
    assert apply_plan(client, env["id"], free["id"]).status_code == 200
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2

    response = confirm(client, quoted["id"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "quote_invalidated"
    assert response.json()["error"]["details"]["original_error"] == "stale_quote"
    assert points(client, account)["held"] == 0
    assert points(client, account)["consumed"] == 0


def test_withdrawal_after_quote_invalidates_it_and_releases_hold(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    assert client.post("/plugins/app/versions/2/withdraw", json={}).status_code == 200
    response = confirm(client, quoted["id"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "quote_invalidated"
    assert points(client, account)["held"] == 0
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 1


# ---------------------------------------------------------------------------
# direct apply/restore cannot bypass billing
# ---------------------------------------------------------------------------


def test_direct_apply_of_a_priced_change_is_refused(client, clock, expiry):
    env = stacked_env(client, clock)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    response = apply_plan(client, env["id"], pending["id"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "quote_required"
    assert response.json()["error"]["details"]["cost_total"] == 40
    env_now = client.get(f"/environments/{env['id']}").json()
    assert env_now["revision"] == 1
    # The plan stays pending, so it can still be quoted.
    assert client.get(f"/plans/{pending['id']}").json()["status"] == "proposed"


def test_direct_apply_of_a_free_change_still_works(client, clock):
    env = stacked_env(client, clock)
    pending = plan(client, env["id"], [("app", 3, 3)]).json()
    response = apply_plan(client, env["id"], pending["id"])
    assert response.status_code == 200, response.text
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2

    # A removal through a restore is also free.
    direct = client.post(f"/environments/{env['id']}/restore", json={"revision": 1})
    assert direct.status_code == 200
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 3


# ---------------------------------------------------------------------------
# restoring history
# ---------------------------------------------------------------------------


def test_restore_quote_charges_nothing_when_no_new_revision_is_born(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 50, expiry)
    set_price(client, "app", 1, 10)
    pending = plan(client, env["id"], [("app", 1, 1)]).json()
    assert apply_plan(client, env["id"], pending["id"]).status_code == 200
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2
    # app 1 is already live at revision 2; restoring revision 2 is a no-op.
    quoted = quote(
        client, env["id"], account, "q", kind="restore", revision=2
    ).json()
    assert quoted["cost_total"] == 0
    confirmed = confirm(client, quoted["id"]).json()
    assert confirmed["no_new_revision"] is True
    assert confirmed["applied_revision"] == 2
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2
    assert points(client, account)["consumed"] == 0


def test_paid_restore_applies_history_and_charges(client, clock, expiry):
    publish(client, "app", 1)
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    env = make_env(client)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)

    # Revision 1: app 1 only (lib is not required yet).
    first = plan(client, env["id"], [("app", 1, 1)]).json()
    assert manifest_dict(first) == {"app": 1}
    assert apply_plan(client, env["id"], first["id"]).status_code == 200
    # Revision 2 adds lib 2 through a new root list.
    second = plan(
        client, env["id"], [("app", 1, 1), ("lib", 2, 2)]
    ).json()
    assert manifest_dict(second) == {"app": 1, "lib": 2}
    assert apply_plan(client, env["id"], second["id"]).status_code == 200
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2

    set_price(client, "lib", 2, 25)
    # Removing lib is free, so a direct restore to revision 1 works.
    direct = client.post(f"/environments/{env['id']}/restore", json={"revision": 1})
    assert direct.status_code == 200
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 3

    # Going back to revision 2 re-introduces lib 2: priced, so it needs a
    # quote.  The direct restore refuses it.
    assert client.post(
        f"/environments/{env['id']}/restore", json={"revision": 2}
    ).status_code == 409
    quoted = quote(client, env["id"], account, "q", kind="restore", revision=2).json()
    assert quoted["cost_total"] == 25
    assert points(client, account)["held"] == 25
    confirmed = confirm(client, quoted["id"]).json()
    assert confirmed["status"] == "confirmed"
    assert confirmed["applied_revision"] == 4
    assert confirmed["receipt"]["points_charged"] == 25
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {
        "app": 1,
        "lib": 2,
    }
    # A replayed quote request returns the still-confirmed original.
    replay = quote(client, env["id"], account, "q", kind="restore", revision=2)
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json()["status"] == "confirmed"


def test_restore_quote_lists_cost_and_holds_points(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    # Revision 1 already holds app 1 + lib 2 (the stacked_env result).
    # Create revision 2 with app 2 via a *free* direct route is impossible
    # once priced, so build revision 2 while it is still free.
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    set_price(client, "app", 2, 0)
    assert apply_plan(client, env["id"], pending["id"]).status_code == 200
    set_price(client, "app", 2, 40)
    # Now restore revision 1 (removes app 2) -> free.  Restore back to 2 -> paid.
    direct = client.post(f"/environments/{env['id']}/restore", json={"revision": 1})
    assert direct.status_code == 200
    rev3 = client.get(f"/environments/{env['id']}").json()["revision"]
    assert rev3 == 3

    quoted = quote(client, env["id"], account, "q", kind="restore", revision=2).json()
    assert quoted["cost_total"] == 40
    assert quoted["charges"] == [{"name": "app", "version": 2, "points": 40}]
    assert points(client, account)["held"] == 40
    confirmed = confirm(client, quoted["id"]).json()
    assert confirmed["status"] == "confirmed"
    assert confirmed["applied_revision"] == 4
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {
        "app": 2,
        "lib": 2,
    }


# ---------------------------------------------------------------------------
# request idempotency for quotes
# ---------------------------------------------------------------------------


def test_quote_request_id_is_idempotent_per_account(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()

    first = quote(client, env["id"], account, "q", plan_id=pending["id"])
    assert first.status_code == 201
    replay = quote(client, env["id"], account, "q", plan_id=pending["id"])
    assert replay.status_code == 200
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json()["id"] == first.json()["id"]
    assert points(client, account)["held"] == 40

    other_kind = quote(
        client, env["id"], account, "q", kind="restore", revision=1
    )
    assert other_kind.status_code == 409
    assert other_kind.json()["error"]["code"] == "request_id_conflict"


# ---------------------------------------------------------------------------
# concurrency
# ---------------------------------------------------------------------------


def test_concurrent_quotes_never_oversubscribe_the_account(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 60)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()

    barrier = threading.Barrier(2)
    results = {}

    def worker(tag):
        barrier.wait()
        results[tag] = quote(client, env["id"], account, f"q-{tag}", plan_id=pending["id"])

    threads = [threading.Thread(target=worker, args=(t,)) for t in ("a", "b")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    successes = [r for r in results.values() if r.status_code == 201]
    failures = [r for r in results.values() if r.status_code != 201]
    assert len(successes) == 1, [r.text for r in results.values()]
    assert failures[0].json()["error"]["code"] == "insufficient_points"
    assert points(client, account)["held"] == 60


def test_concurrent_confirmation_of_one_quote_happens_once(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    barrier = threading.Barrier(2)
    results = {}

    def worker(tag):
        barrier.wait()
        results[tag] = confirm(client, quoted["id"])

    threads = [threading.Thread(target=worker, args=(t,)) for t in ("a", "b")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    receipts = [r.json()["receipt"] for r in results.values()]
    assert receipts[0] == receipts[1]
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 2
    assert points(client, account)["consumed"] == 40


def test_concurrent_cancel_and_confirm_agree(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    barrier = threading.Barrier(2)
    results = {}

    def do_confirm():
        barrier.wait()
        results["confirm"] = confirm(client, quoted["id"])

    def do_cancel():
        barrier.wait()
        results["cancel"] = client.post(f"/quotes/{quoted['id']}/cancel")

    threads = [threading.Thread(target=do_confirm), threading.Thread(target=do_cancel)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    env_now = client.get(f"/environments/{env['id']}").json()
    p = points(client, account)
    status = client.get(f"/quotes/{quoted['id']}").json()["status"]
    if status == "confirmed":
        assert results["confirm"].status_code == 200
        assert env_now["revision"] == 2
        assert p["consumed"] == 40
    else:
        assert status == "cancelled"
        assert results["confirm"].status_code == 409
        assert env_now["revision"] == 1
        assert p["consumed"] == 0
    assert p["held"] == 0


# ---------------------------------------------------------------------------
# restart / multi-process idempotency
# ---------------------------------------------------------------------------


def test_restart_preserves_holds_receipts_and_request_ids(tmp_path):
    from fastapi.testclient import TestClient

    from pluginhub.api import create_app
    from conftest import FakeClock

    clock = FakeClock()
    db = str(tmp_path / "hub.sqlite3")
    app = create_app(db, clock=clock, package_dir=str(tmp_path / "pkgs"))
    with TestClient(app) as client:
        publish(client, "app", 1)
        publish(client, "lib", 2)
        publish(client, "app", 2)
        env = make_env(client)
        account = make_account(client)
        replay = recharge(client, account, "r1", 100, "2026-02-01T00:00:00+00:00")
        assert replay.status_code == 201
        set_price(client, "app", 2, 40)
        first = plan(client, env["id"], [("app", 1, 1)]).json()
        assert apply_plan(client, env["id"], first["id"]).status_code == 200
        pending = plan(client, env["id"], [("app", 2, 2)]).json()
        assert manifest_dict(pending) == {"app": 2}
        quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    app2 = create_app(db, clock=clock, package_dir=str(tmp_path / "pkgs2"))
    with TestClient(app2) as client2:
        # The hold survived the restart.
        assert points(client2, account)["held"] == 40
        # Replaying the recharge after restart does not add a batch.
        replay = recharge(client2, account, "r1", 100, "2026-02-01T00:00:00+00:00")
        assert replay.status_code == 200
        assert replay.headers["Idempotent-Replayed"] == "true"
        assert len(client2.get(f"/billing/accounts/{account['id']}").json()["batches"]) == 1
        # Replaying the quote returns the original, still-held quote.
        replay_q = quote(client2, env["id"], account, "q", plan_id=pending["id"])
        assert replay_q.headers["Idempotent-Replayed"] == "true"
        confirmed = confirm(client2, quoted["id"]).json()
        assert confirmed["status"] == "confirmed"
        assert client2.get(f"/environments/{env['id']}").json()["revision"] == 2
        assert points(client2, account)["consumed"] == 40
        # A retried confirmation after restart returns the same receipt.
        again = confirm(client2, quoted["id"])
        assert again.status_code == 200
        assert again.json()["receipt"] == confirmed["receipt"]


def test_two_apps_over_one_db_cannot_double_charge(tmp_path):
    from fastapi.testclient import TestClient

    from pluginhub.api import create_app
    from conftest import FakeClock

    clock = FakeClock()
    db = str(tmp_path / "hub.sqlite3")
    app_a = create_app(db, clock=clock, package_dir=str(tmp_path / "pkgs"))
    app_b = create_app(db, clock=clock, package_dir=str(tmp_path / "pkgs"))
    with TestClient(app_a) as client_a, TestClient(app_b) as client_b:
        publish(client_a, "app", 1)
        publish(client_a, "lib", 2)
        publish(client_a, "app", 2)
        env = make_env(client_a)
        account = make_account(client_a)
        recharge(client_a, account, "r1", 50, "2026-02-01T00:00:00+00:00")
        set_price(client_a, "app", 2, 40)
        pending = plan(client_a, env["id"], [("app", 1, 2)]).json()
        quoted = quote(client_a, env["id"], account, "q", plan_id=pending["id"]).json()

        # One process confirms, the other then retries the same confirmation.
        assert confirm(client_a, quoted["id"]).status_code == 200
        retried = confirm(client_b, quoted["id"])
        assert retried.status_code == 200
        assert retried.json()["receipt"] == confirm(client_a, quoted["id"]).json()[
            "receipt"
        ]
        assert client_b.get(f"/environments/{env['id']}").json()["revision"] == 1
        assert points(client_b, account)["consumed"] == 40

        # Concurrent quotes across two processes still cannot oversubscribe.
        barrier = threading.Barrier(2)
        results = {}

        def worker(tag, client):
            barrier.wait()
            results[tag] = quote(
                client, env["id"], account, f"q-{tag}", plan_id=pending["id"]
            )

        threads = [
            threading.Thread(target=worker, args=("a", client_a)),
            threading.Thread(target=worker, args=("b", client_b)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # The plan was already applied, so both quotes are refused, but the
        # point is that the database stays consistent: no hold leaks.
        assert points(client_a, account)["held"] == 0


def test_failed_confirmation_leaves_no_charge_and_no_change(client, clock, expiry):
    env = stacked_env(client, clock)
    account = make_account(client)
    recharge(client, account, "r1", 100, expiry)
    set_price(client, "app", 2, 40)
    pending = plan(client, env["id"], [("app", 2, 2)]).json()
    quoted = quote(client, env["id"], account, "q", plan_id=pending["id"]).json()

    conn = connect(client.app.state.hub.db_path)
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute("DELETE FROM plugin_versions WHERE name = 'app' AND version = 2")
    finally:
        conn.close()
    response = confirm(client, quoted["id"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "quote_invalidated"
    assert client.get(f"/environments/{env['id']}").json()["revision"] == 1
    assert points(client, account) == {
        "available": 100,
        "held": 0,
        "consumed": 0,
        "expired_unspent": 0,
    }
