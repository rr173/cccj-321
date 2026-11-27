from __future__ import annotations

from conftest import apply_plan, make_env, manifest_dict, plan, publish


def test_withdrawn_version_cannot_be_newly_selected(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    response = client.post("/plugins/app/versions/2/withdraw", json={})
    assert response.status_code == 200
    assert response.json()["withdrawn"] is True

    env = make_env(client)
    body = plan(client, env["id"], [("app", 1, 2)]).json()
    assert manifest_dict(body) == {"app": 1}


def test_environment_already_using_withdrawn_version_keeps_using_it(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    env = make_env(client)

    applied = plan(client, env["id"], [("app", 1, 2), ("lib", 1, 2)]).json()
    apply_plan(client, env["id"], applied["id"])
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {
        "app": 2,
        "lib": 2,
    }

    client.post("/plugins/app/versions/2/withdraw", json={"reason": "bad"})
    client.post("/plugins/lib/versions/2/withdraw", json={})

    # Still readable.
    listed = client.get("/plugins/app").json()
    withdrawn = [v for v in listed["versions"] if v["version"] == 2][0]
    assert withdrawn["withdrawn"] is True

    live = client.get(f"/environments/{env['id']}")
    assert live.status_code == 200
    assert manifest_dict(live.json()) == {"app": 2, "lib": 2}

    # An upgrade plan that keeps the withdrawn versions still works.
    upgrade = plan(client, env["id"], [("app", 1, 2), ("lib", 1, 2)])
    assert upgrade.status_code == 201, upgrade.text
    assert manifest_dict(upgrade.json()) == {"app": 2, "lib": 2}
    result = apply_plan(client, env["id"], upgrade.json()["id"])
    assert result.status_code == 200
    assert manifest_dict(result.json()) == {"app": 2, "lib": 2}

    # A plan that tries a *different* withdrawn version cannot.
    publish(client, "lib", 3)
    client.post("/plugins/lib/versions/3/withdraw", json={})
    blocked = plan(client, env["id"], [("app", 1, 2), ("lib", 1, 3)])
    # lib 3 is withdrawn and not live, so only lib 1/2 remain selectable.
    assert blocked.status_code in (201, 409)
    if blocked.status_code == 201:
        assert manifest_dict(blocked.json())["lib"] == 2


def test_removed_withdrawn_version_cannot_be_reintroduced(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    env = make_env(client)
    applied = plan(client, env["id"], [("app", 1, 2)]).json()
    apply_plan(client, env["id"], applied["id"])
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {"app": 2}

    first_rev = client.get(f"/environments/{env['id']}").json()["revision"]

    client.post("/plugins/app/versions/2/withdraw", json={})
    # Move away from 2 by pinning to 1.
    down = plan(client, env["id"], [("app", 1, 1)])
    assert down.status_code == 201
    applied_down = apply_plan(client, env["id"], down.json()["id"])
    assert applied_down.status_code == 200
    assert manifest_dict(applied_down.json()) == {"app": 1}

    # Restoring the revision that used app 2 must fail: 2 is withdrawn and no
    # longer live in this environment.
    restore = client.post(
        f"/environments/{env['id']}/restore", json={"revision": first_rev}
    )
    assert restore.status_code == 409
    assert restore.json()["error"]["code"] == "withdrawn_version_not_allowed"
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {"app": 1}


def test_restore_old_manifest_when_still_applicable(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    env = make_env(client)
    v1 = plan(client, env["id"], [("app", 1, 1)]).json()
    apply_plan(client, env["id"], v1["id"])
    v2 = plan(client, env["id"], [("app", 2, 2)]).json()
    apply_plan(client, env["id"], v2["id"])
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {"app": 2}

    restore = client.post(
        f"/environments/{env['id']}/restore", json={"revision": 1}
    )
    assert restore.status_code == 200, restore.text
    body = restore.json()
    assert body["revision"] == 3
    assert manifest_dict(body) == {"app": 1}


def test_stale_plan_cannot_overwrite_newer_update(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    publish(client, "app", 3)
    env = make_env(client)

    stale = plan(client, env["id"], [("app", 1, 2)]).json()
    applied_a = plan(client, env["id"], [("app", 3, 3)]).json()
    assert apply_plan(client, env["id"], applied_a["id"]).status_code == 200

    result = apply_plan(client, env["id"], stale["id"])
    assert result.status_code == 409
    assert result.json()["error"]["code"] == "stale_plan"
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {"app": 3}


def test_stale_plan_bytes_before_other_plan_applies_dependency(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    env = make_env(client)
    stale = plan(client, env["id"], [("app", 1, 2)]).json()
    assert manifest_dict(stale) == {"app": 2}

    # Another admin applies a different, pinned plan first.
    pinned = plan(client, env["id"], [("app", 1, 1)]).json()
    assert apply_plan(client, env["id"], pinned["id"]).status_code == 200

    blocked = apply_plan(client, env["id"], stale["id"])
    assert blocked.status_code == 409
    assert blocked.json()["error"]["code"] == "stale_plan"


def test_withdrawal_after_plan_creation_blocks_introduction(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    env = make_env(client)
    planned = plan(client, env["id"], [("app", 1, 2)]).json()
    assert manifest_dict(planned) == {"app": 2}

    client.post("/plugins/app/versions/2/withdraw", json={})
    blocked = apply_plan(client, env["id"], planned["id"])
    assert blocked.status_code == 409
    assert blocked.json()["error"]["code"] == "withdrawn_version_not_allowed"
    current = client.get(f"/environments/{env['id']}").json()
    assert current["manifest"] == []
    assert current["revision"] == 0


def test_dependency_declarations_are_immutable(client):
    publish(client, "app", 1, [("lib", 1, 1)])
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    env = make_env(client)
    assert plan(client, env["id"], [("app", 1, 1)]).json()["manifest"] == [
        {"name": "app", "version": 1},
        {"name": "lib", "version": 1},
    ]

    # Re-publishing an existing version is rejected; the declaration is fixed.
    again = client.post(
        "/plugins",
        json={
            "name": "app",
            "version": 1,
            "dependencies": [{"name": "lib", "min_version": 2, "max_version": 2}],
        },
    )
    assert again.status_code == 409
    assert client.get("/plugins/app").json()["versions"][0]["dependencies"] == [
        {"name": "lib", "min_version": 1, "max_version": 1}
    ]


def test_same_name_each_environment_keeps_one_version(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    publish(client, "app", 3)
    env = make_env(client)
    body = plan(client, env["id"], [("app", 1, 3), ("app", 2, 3)]).json()
    names = [item["name"] for item in body["manifest"]]
    assert names.count("app") == 1
    assert manifest_dict(body) == {"app": 3}


def test_withdraw_unknown_version(client):
    response = client.post("/plugins/nope/versions/1/withdraw", json={})
    assert response.status_code == 404


def test_rejected_plan_is_marked_and_environment_untouched(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    env = make_env(client)
    planned = plan(client, env["id"], [("app", 1, 2)]).json()
    client.post("/plugins/app/versions/2/withdraw", json={})

    blocked = apply_plan(client, env["id"], planned["id"])
    assert blocked.status_code == 409
    stored = client.get(f"/plans/{planned['id']}").json()
    assert stored["status"] == "rejected"
    assert "withdrawn_version_not_allowed" in stored["rejection_reason"]
    live = client.get(f"/environments/{env['id']}").json()
    assert live["revision"] == 0 and live["manifest"] == []

    # Applying the rejected plan again is refused too.
    again = apply_plan(client, env["id"], planned["id"])
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "plan_not_pending"
