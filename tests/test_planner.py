from __future__ import annotations

from conftest import apply_plan, make_env, manifest_dict, plan, publish


def test_publish_requires_increasing_versions(client):
    publish(client, "web", 1)
    response = client.post("/plugins", json={"name": "web", "version": 1})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "version_not_increasing"

    response = client.post("/plugins", json={"name": "web", "version": 0})
    assert response.status_code == 422


def test_plan_does_not_change_environment_until_applied(client):
    publish(client, "app", 1, [("lib", 1, None)])
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    env = make_env(client)
    assert env["revision"] == 0

    response = plan(client, env["id"], [("app", 1, 1)])
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["status"] == "proposed"
    assert manifest_dict(body) == {"app": 1, "lib": 2}

    unchanged = client.get(f"/environments/{env['id']}").json()
    assert unchanged["revision"] == 0
    assert unchanged["manifest"] == []

    applied = apply_plan(client, env["id"], body["id"])
    assert applied.status_code == 200, applied.text
    assert applied.json()["revision"] == 1
    assert manifest_dict(applied.json()) == {"app": 1, "lib": 2}

    again = apply_plan(client, env["id"], body["id"])
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "plan_not_pending"


def test_dependencies_of_unselected_versions_do_not_apply(client):
    # app 1 needs lib 1 exactly; app 2 needs lib 2 exactly.  They conflict only
    # through the version actually chosen.
    publish(client, "app", 1, [("lib", 1, 1)])
    publish(client, "app", 2, [("lib", 2, 2)])
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    env = make_env(client)

    body = plan(client, env["id"], [("app", 1, 2)]).json()
    assert manifest_dict(body) in (
        {"app": 1, "lib": 1},
        {"app": 2, "lib": 2},
    )
    # Prefer newest when nothing is live yet.
    assert manifest_dict(body) == {"app": 2, "lib": 2}


def test_cycles_are_allowed(client):
    publish(client, "a", 1, [("b", 1, 1)])
    publish(client, "b", 1, [("a", 1, 1)])
    env = make_env(client)
    body = plan(client, env["id"], [("a", 1, 1)]).json()
    assert manifest_dict(body) == {"a": 1, "b": 1}


def test_unsatisfiable_plan_is_rejected_and_env_untouched(client):
    publish(client, "app", 1, [("lib", 5, 5)])
    publish(client, "lib", 1)
    env = make_env(client)
    response = plan(client, env["id"], [("app", 1, 1)])
    assert response.status_code == 409
    assert response.json()["error"]["code"] in {"unsatisfiable", "unsatisfiable_root"}
    assert client.get(f"/environments/{env['id']}").json()["manifest"] == []


def test_prefers_keeping_current_name_and_version(client):
    publish(client, "app", 1, [("lib", 1, 10)])
    publish(client, "app", 2, [("lib", 1, 10)])
    publish(client, "helper", 1, [("lib", 1, 10)])
    for version in range(1, 11):
        publish(client, "lib", version)

    env = make_env(client)
    first = plan(client, env["id"], [("app", 1, 1), ("helper", 1, 1)]).json()
    apply_plan(client, env["id"], first["id"])
    assert manifest_dict(first) == {"app": 1, "helper": 1, "lib": 10}

    # Force lib down to 3 with a root range.
    pinned = plan(client, env["id"], [("app", 1, 1), ("helper", 1, 1), ("lib", 1, 3)])
    assert pinned.status_code == 201
    apply_plan(client, env["id"], pinned.json()["id"])
    live = manifest_dict(client.get(f"/environments/{env['id']}").json())
    assert live == {"app": 1, "helper": 1, "lib": 3}

    # Now allow any lib: keeping lib 3 is preferred over upgrading to 10.
    relaxed = plan(client, env["id"], [("app", 1, 1), ("helper", 1, 1), ("lib", 1, 10)])
    body = relaxed.json()
    assert body["kept_from_current"] == 3
    assert manifest_dict(body) == {"app": 1, "helper": 1, "lib": 3}


def test_optional_current_plugins_are_retained_when_possible(client):
    publish(client, "app", 1, [("lib", 1, 10)])
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    publish(client, "extra", 1)
    env = make_env(client)

    body = plan(client, env["id"], [("app", 1, 1), ("extra", 1, 1), ("lib", 1, 1)])
    apply_plan(client, env["id"], body.json()["id"])

    # A new plan that only pins app/lib should keep extra (same name+version).
    new_body = plan(client, env["id"], [("app", 1, 1), ("lib", 1, 1)]).json()
    assert manifest_dict(new_body) == {"app": 1, "lib": 1, "extra": 1}
    assert new_body["kept_from_current"] == 3


def test_optional_retention_never_creates_broken_manifests(client):
    publish(client, "app", 1)
    publish(client, "lib", 1, [("core", 1, 1)])
    publish(client, "lib", 2)
    publish(client, "core", 1)
    env = make_env(client)

    first = plan(client, env["id"], [("app", 1, 1), ("lib", 1, 1)]).json()
    apply_plan(client, env["id"], first["id"])
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {
        "app": 1,
        "lib": 1,
        "core": 1,
    }

    # Dropping app; lib 1 stays and so must core.  Anything optional is kept,
    # but no dangling dependency may appear.
    second = plan(client, env["id"], [("lib", 1, 1)]).json()
    assert manifest_dict(second) == {"lib": 1, "core": 1, "app": 1}
    applied = apply_plan(client, env["id"], second["id"])
    assert applied.status_code == 200
    live = manifest_dict(applied.json())
    assert live["lib"] == 1 and live["core"] == 1


def test_same_root_requested_twice_intersects(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    publish(client, "app", 3)
    env = make_env(client)
    body = plan(
        client,
        env["id"],
        [("app", 1, 3), ("app", 2, 3)],
    ).json()
    assert manifest_dict(body) == {"app": 3}
