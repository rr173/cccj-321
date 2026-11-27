"""Cancel racing a poll: either order is legal, both are safe."""

from __future__ import annotations

import threading

from rollout_fixtures import (
    initiate,
    make_ready_environment,
    poll,
    register_device,
    register_group,
    report_status,
)


def test_cancel_and_poll_race_has_exactly_one_safe_winner(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    rollout = initiate(client, environment["id"], "r", 1, [device]).json()

    barrier = threading.Barrier(2)
    result = {}

    def do_poll():
        barrier.wait()
        result["poll"] = poll(client, device)

    def do_cancel():
        barrier.wait()
        result["cancel"] = client.post(f"/rollouts/{rollout['id']}/cancel")

    threads = [threading.Thread(target=do_poll), threading.Thread(target=do_cancel)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert result["cancel"].status_code == 200

    detail = client.get(f"/rollouts/{rollout['id']}/devices/{device['id']}").json()
    instruction = result["poll"]["instruction"]
    if instruction is not None:
        # Poll won: an authorisation was issued just before cancellation.  It
        # stays possibly executing and must be reconciled; the cancel did not
        # retract it.
        assert detail["status"] == "possibly_executing"
        assert detail["authorization"]["id"] == instruction["authorization_id"]
        # Re-polling redelivers it rather than granting new work.
        assert poll(client, device)["instruction"]["authorization_id"] == instruction[
            "authorization_id"
        ]
        client.post(
            f"/devices/{device['id']}/authorizations/"
            f"{instruction['authorization_id']}/result",
            json={"status": "not_executed"},
        )
        assert client.get(f"/rollouts/{rollout['id']}/devices/{device['id']}").json()[
            "status"
        ] == "not_executed"
    else:
        # Cancel won: no authorisation was ever issued, only the pending row
        # was cancelled and nothing can execute.
        assert detail["status"] == "cancelled"
        assert detail["authorization"] is None
        assert result["poll"]["reason"] == "no_target"
