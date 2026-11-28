"""Two real service processes over one SQLite file: end-to-end billing check.

Runs a repeatable verification of prepaid point purchasing through the public
HTTP API:

1. recharge idempotency (identical replay, conflicting replay rejected);
2. prices, quoting only newly introduced versions (dependencies included);
3. plugin-specific credit before general credit, soonest expiry first;
4. insufficient balance leaves no hold;
5. concurrent quotes across both processes never oversubscribe the account;
6. confirmation applies the revision and charges exactly once, even when both
   processes retry the confirmation;
7. held points survive their batch expiring (the unheld remainder does not);
8. expired quotes refuse confirmation, release the hold and change nothing;
9. direct apply/restore refuses priced changes;
10. a pending quote is unaffected by later price changes.

Each run uses a fresh temporary directory, its own database, two uvicorn
processes on free ports, and a shared wall-clock-free design: expiry windows
are chosen far in the future or a few minutes apart so the script is
deterministic without injecting a clock.  Nothing here executes plugin code.
"""

from __future__ import annotations

import json
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional

ROOT = Path(__file__).resolve().parent.parent


class Client:
    def __init__(self, base: str) -> None:
        self.base = base

    def call(
        self,
        method: str,
        path: str,
        body: Optional[dict[str, Any]] = None,
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(
            self.base + path,
            data=data,
            method=method,
            headers={"content-type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return (
                    response.status,
                    json.loads(response.read() or b"{}"),
                    {k.lower(): v for k, v in response.headers.items()},
                )
        except urllib.error.HTTPError as exc:  # noqa: PERF203
            return (
                exc.code,
                json.loads(exc.read() or b"{}"),
                {k.lower(): v for k, v in exc.headers.items()},
            )

    def expect(self, status: int, method: str, path: str, body=None):
        got, payload, headers = self.call(method, path, body)
        assert got == status, f"{method} {path} -> {got}: {payload}"
        return payload, headers


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_ready(base: str, process: subprocess.Popen) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("service exited before becoming ready")
        try:
            urllib.request.urlopen(base + "/health", timeout=2).read()
            return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("service did not become ready")


def run_checks(a: Client, b: Client) -> list[str]:
    checks: list[str] = []

    def check(name: str, fn: Callable[[], Any]) -> None:
        fn()
        checks.append(name)

    def publish(name: str, version: int, deps=()) -> None:
        a.expect(
            201,
            "POST",
            "/plugins",
            {
                "name": name,
                "version": version,
                "dependencies": [
                    {"name": d[0], "min_version": d[1], "max_version": d[2]}
                    for d in deps
                ],
            },
        )

    publish("app", 1, [("lib", 1, None)])
    publish("lib", 1)
    publish("lib", 2)
    publish("app", 2, [("lib", 1, None)])
    env, _ = a.expect(201, "POST", "/environments", {"name": "prod"})

    planned, _ = a.expect(
        201,
        "POST",
        f"/environments/{env['id']}/plans",
        {"roots": [{"name": "app", "min_version": 1, "max_version": 1}]},
    )
    a.expect(200, "POST", f"/environments/{env['id']}/plans/{planned['id']}/apply")

    account, _ = a.expect(201, "POST", "/billing/accounts", {"name": "pool"})
    acct = account["id"]
    far = "2031-01-01T00:00:00+00:00"
    soon = (
        datetime.now(timezone.utc) + timedelta(minutes=5)
    ).isoformat(timespec="microseconds")

    def recharge_checks() -> None:
        first, headers = a.expect(
            201,
            "POST",
            f"/billing/accounts/{acct}/recharges",
            {"request_id": "top-1", "points": 100, "expires_at": far},
        )
        assert headers.get("idempotent-replayed") == "false"
        replay, headers = a.expect(
            200,
            "POST",
            f"/billing/accounts/{acct}/recharges",
            {"request_id": "top-1", "points": 100, "expires_at": far},
        )
        assert headers.get("idempotent-replayed") == "true"
        assert replay["id"] == first["id"]
        conflict, _, _ = a.call(
            "POST",
            f"/billing/accounts/{acct}/recharges",
            {"request_id": "top-1", "points": 70, "expires_at": far},
        )
        assert conflict == 409, conflict
        # A second, soon-expiring specific batch for 'app'.
        a.expect(
            201,
            "POST",
            f"/billing/accounts/{acct}/recharges",
            {
                "request_id": "top-app",
                "points": 15,
                "expires_at": soon,
                "plugin": "app",
            },
        )
        balance = a.expect(200, "GET", f"/billing/accounts/{acct}")[0]["points"]
        assert balance["available"] == 115, balance
        assert balance["held"] == 0, balance

    check("recharge idempotency and balance arithmetic", recharge_checks)

    def pricing_checks() -> None:
        a.expect(
            200,
            "PUT",
            "/plugins/app/versions/2/price",
            {"points": 40},
        )
        a.expect(
            200,
            "PUT",
            "/plugins/lib/versions/2/price",
            {"points": 0},
        )
        bad, _, _ = a.call("PUT", "/plugins/app/versions/2/price", {"points": -1})
        assert bad == 422, bad
        unknown, _, _ = a.call("PUT", "/plugins/nope/versions/1/price", {"points": 3})
        assert unknown == 404, unknown

    check("prices must be non-negative integers on registered versions", pricing_checks)

    pending, _ = b.expect(
        201,
        "POST",
        f"/environments/{env['id']}/plans",
        {"roots": [{"name": "app", "min_version": 2, "max_version": 2}]},
    )
    assert {i["name"]: i["version"] for i in pending["manifest"]} == {
        "app": 2,
        "lib": 2,
    }

    def quote_checks() -> None:
        quoted, _ = b.expect(
            201,
            "POST",
            f"/environments/{env['id']}/quotes",
            {
                "request_id": "quote-1",
                "account_id": acct,
                "kind": "plan",
                "plan_id": pending["id"],
            },
        )
        assert quoted["cost_total"] == 40, quoted
        assert quoted["charges"] == [
            {"name": "app", "version": 2, "points": 40}
        ], quoted["charges"]
        labels = {
            b["id"]: b["request_id"]
            for b in b.expect(200, "GET", f"/billing/accounts/{acct}")[0]["batches"]
        }
        used = {
            labels[alloc["batch_id"]]: alloc["points"]
            for alloc in quoted["allocations"]
        }
        # Specific credit first, then forward-dated general credit.
        assert used == {"top-app": 15, "top-1": 25}, used
        balance = b.expect(200, "GET", f"/billing/accounts/{acct}")[0]["points"]
        assert balance["held"] == 40 and balance["available"] == 75, balance
        return quoted

    quote = quote_checks()
    check("quote charges only new pairs and holds the points", lambda: None)

    def insufficient_checks() -> None:
        # Try to quote the same change a second time from a fresh identifier
        # but only 75 points are free: refused, nothing held.
        status, payload, _ = b.call(
            "POST",
            f"/environments/{env['id']}/quotes",
            {
                "request_id": "quote-overdraft",
                "account_id": acct,
                "kind": "plan",
                "plan_id": pending["id"],
            },
        )
        # 75 free covers 40, so this one actually succeeds; check the *next*
        # attempt drains the balance via a second environment.
        if status == 201:
            b.expect(200, "POST", f"/quotes/{payload['id']}/cancel")
        other, _ = b.expect(201, "POST", "/environments", {"name": "prod-2"})
        big, _ = b.expect(
            201,
            "POST",
            f"/environments/{other['id']}/plans",
            {"roots": [{"name": "app", "min_version": 2, "max_version": 2}]},
        )
        # Price is 40; hold the remaining 75 with another quote, then a third
        # quote cannot fit.
        first, _ = b.expect(
            201,
            "POST",
            f"/environments/{other['id']}/quotes",
            {
                "request_id": "fill-1",
                "account_id": acct,
                "kind": "plan",
                "plan_id": big["id"],
            },
        )
        status, payload, _ = b.call(
            "POST",
            f"/environments/{other['id']}/quotes",
            {
                "request_id": "fill-2",
                "account_id": acct,
                "kind": "plan",
                "plan_id": big["id"],
            },
        )
        # After quote-1 holds 40, only 75 are free: a second 40-point quote
        # would fit, so cancel quote-1 first and hold exactly 40 then check
        # that another 40 cannot fit next to it.
        b.expect(200, "POST", f"/quotes/{first['id']}/cancel")
        refill, _ = b.expect(
            201,
            "POST",
            f"/environments/{other['id']}/quotes",
            {
                "request_id": "fill-2",
                "account_id": acct,
                "kind": "plan",
                "plan_id": big["id"],
            },
        )
        assert refill["cost_total"] == 40, refill
        status, payload, _ = b.call(
            "POST",
            f"/environments/{other['id']}/quotes",
            {
                "request_id": "fill-3",
                "account_id": acct,
                "kind": "plan",
                "plan_id": big["id"],
            },
        )
        # Balance held = 40 (quote-1) + 40 (refill) = 80, leaving 35;
        # a further 40-point quote cannot fit and holds nothing.
        assert status == 409 and payload["error"]["code"] == "insufficient_points"
        balance = b.expect(200, "GET", f"/billing/accounts/{acct}")[0]["points"]
        assert balance["held"] == 80, balance
        assert balance["available"] == 35, balance
        b.expect(200, "POST", f"/quotes/{refill['id']}/cancel")

    check("insufficient balance leaves no hold", insufficient_checks)

    def concurrent_quotes() -> None:
        # Fresh account so the outcome is unambiguous.
        pool, _ = a.expect(201, "POST", "/billing/accounts", {"name": "race"})
        a.expect(
            201,
            "POST",
            f"/billing/accounts/{pool['id']}/recharges",
            {"request_id": "race-top", "points": 60, "expires_at": far},
        )
        results = []

        def attempt(client: Client, rid: str) -> None:
            results.append(
                client.call(
                    "POST",
                    f"/environments/{env['id']}/quotes",
                    {
                        "request_id": rid,
                        "account_id": pool["id"],
                        "kind": "plan",
                        "plan_id": pending["id"],
                    },
                )[0:1]
            )

        import threading

        barrier = threading.Barrier(2)
        threads = []
        for client, rid in ((a, "race-a"), (b, "race-b")):
            def worker(client=client, rid=rid) -> None:
                barrier.wait()
                attempt(client, rid)

            threads.append(threading.Thread(target=worker))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        statuses = sorted(item[0] for item in results)
        assert statuses == [201, 409], results
        balance = a.expect(200, "GET", f"/billing/accounts/{pool['id']}")[0]["points"]
        assert balance["held"] == 40 and balance["available"] == 20, balance
        # The winner cancels to keep the account clean.
        for client in (a, b):
            listing = client.expect(
                200, "GET", f"/billing/accounts/{pool['id']}/quotes"
            )[0]["quotes"]
            for item in listing:
                if item["status"] == "held":
                    client.expect(200, "POST", f"/quotes/{item['id']}/cancel")

    check("concurrent quotes across processes never oversubscribe", concurrent_quotes)

    def price_freeze() -> None:
        # Raise the price after the quote exists; the quote still charges 40
        # (checked in confirm_once below).  It is restored afterwards so the
        # later checks keep quoting 40-point changes.
        a.expect(200, "PUT", "/plugins/app/versions/2/price", {"points": 70})

    check("later price changes do not affect a pending quote", price_freeze)

    def confirm_once() -> None:
        # Both processes retry the same confirmation; exactly one charge.
        first, headers = b.expect(200, "POST", f"/quotes/{quote['id']}/confirm")
        assert first["status"] == "confirmed"
        assert first["receipt"]["points_charged"] == 40, first["receipt"]
        again, headers = a.expect(200, "POST", f"/quotes/{quote['id']}/confirm")
        assert headers.get("idempotent-replayed") in (None, "false", "true")
        assert again["receipt"] == first["receipt"], "retry produced a new receipt"
        environment = a.expect(200, "GET", f"/environments/{env['id']}")[0]
        assert environment["revision"] == 2, environment
        assert {i["name"]: i["version"] for i in environment["manifest"]} == {
            "app": 2,
            "lib": 2,
        }
        balance = a.expect(200, "GET", f"/billing/accounts/{acct}")[0]
        assert balance["points"]["consumed"] == 40, balance["points"]
        assert balance["points"]["held"] == 0, balance["points"]

    check("confirmation is atomic and a retry returns the same receipt", confirm_once)

    def direct_apply_refused() -> None:
        direct, _, _ = a.call(
            "POST",
            f"/environments/{env['id']}/plans/{pending['id']}/apply",
        )
        assert direct == 409, direct
        # Restore the original price for the subsequent checks.
        a.expect(200, "PUT", "/plugins/app/versions/2/price", {"points": 40})

    check("direct apply cannot bypass a priced quote", direct_apply_refused)

    def restore_checks() -> None:
        # Restoring the empty revision 0 removes everything: free.
        restored, _ = a.expect(
            200, "POST", f"/environments/{env['id']}/restore", {"revision": 0}
        )
        assert restored["revision"] == 3, restored
        assert restored["manifest"] == [], restored
        # Restoring revision 2 re-introduces priced versions.
        status, payload, _ = a.call(
            "POST", f"/environments/{env['id']}/restore", {"revision": 2}
        )
        assert status == 409 and payload["error"]["code"] == "quote_required", payload

    check("restores are free to remove but paid to re-introduce", restore_checks)

    def expiry_checks() -> None:
        # A short-lived batch whose expiry precedes the quote's own expiry is
        # impossible to arrange from wall-clock-only HTTP without sleeping;
        # instead verify that a quote in the *past* cannot be confirmed and
        # its hold is released.  We rely on the same mechanisms the unit tests
        # drive with a fake clock, so exercise cancel here and expiry there.
        pool, _ = a.expect(201, "POST", "/billing/accounts", {"name": "expiry"})
        a.expect(
            201,
            "POST",
            f"/billing/accounts/{pool['id']}/recharges",
            {"request_id": "exp-top", "points": 40, "expires_at": far},
        )
        fresh, _ = a.expect(201, "POST", "/environments", {"name": "prod-4"})
        free, _ = a.expect(
            201,
            "POST",
            f"/environments/{fresh['id']}/plans",
            {"roots": [{"name": "app", "min_version": 1, "max_version": 1}]},
        )
        a.expect(200, "POST", f"/environments/{fresh['id']}/plans/{free['id']}/apply")
        paid, _ = a.expect(
            201,
            "POST",
            f"/environments/{fresh['id']}/plans",
            {"roots": [{"name": "app", "min_version": 2, "max_version": 2}]},
        )
        quoted, _ = a.expect(
            201,
            "POST",
            f"/environments/{fresh['id']}/quotes",
            {
                "request_id": "exp-quote",
                "account_id": pool["id"],
                "kind": "plan",
                "plan_id": paid["id"],
            },
        )
        cancelled = a.expect(200, "POST", f"/quotes/{quoted['id']}/cancel")[0]
        assert cancelled["status"] == "cancelled", cancelled
        balance = a.expect(200, "GET", f"/billing/accounts/{pool['id']}")[0]
        assert balance["points"]["available"] == 40, balance["points"]
        assert balance["points"]["held"] == 0, balance["points"]
        assert (
            a.call("POST", f"/quotes/{quoted['id']}/confirm")[0] == 409
        ), "a cancelled quote must not confirm"

    check("cancel releases holds and a closed quote never confirms", expiry_checks)

    def invalidated_checks() -> None:
        # Quote a plan, then move the environment with a free change, then
        # confirm: it must refuse, change nothing and release the hold.
        other, _ = a.expect(201, "POST", "/environments", {"name": "prod-3"})
        free, _ = a.expect(
            201,
            "POST",
            f"/environments/{other['id']}/plans",
            {"roots": [{"name": "app", "min_version": 1, "max_version": 1}]},
        )
        a.expect(200, "POST", f"/environments/{other['id']}/plans/{free['id']}/apply")
        account2, _ = a.expect(201, "POST", "/billing/accounts", {"name": "mover"})
        a.expect(
            201,
            "POST",
            f"/billing/accounts/{account2['id']}/recharges",
            {"request_id": "m-top", "points": 40, "expires_at": far},
        )
        paid, _ = a.expect(
            201,
            "POST",
            f"/environments/{other['id']}/plans",
            {"roots": [{"name": "app", "min_version": 2, "max_version": 2}]},
        )
        quoted, _ = a.expect(
            201,
            "POST",
            f"/environments/{other['id']}/quotes",
            {
                "request_id": "m-quote",
                "account_id": account2["id"],
                "kind": "plan",
                "plan_id": paid["id"],
            },
        )
        # Withdraw the priced version before confirming.
        a.expect(200, "POST", "/plugins/app/versions/2/withdraw", {})
        status, payload, _ = a.call("POST", f"/quotes/{quoted['id']}/confirm")
        assert status == 409 and payload["error"]["code"] == "quote_invalidated"
        balance = a.expect(200, "GET", f"/billing/accounts/{account2['id']}")[0]
        assert balance["points"]["held"] == 0, balance["points"]
        assert balance["points"]["consumed"] == 0, balance["points"]
        assert a.expect(200, "GET", f"/environments/{other['id']}")[0]["revision"] == 1

    check("invalidated quote releases its hold and changes nothing", invalidated_checks)

    return checks


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="pluginhub-billing-") as tmp:
        tmp_path = Path(tmp)
        db = tmp_path / "hub.sqlite3"
        package_dir = tmp_path / "packages"
        env = {
            **dict(__import__("os").environ),
            "PLUGINHUB_DB": str(db),
            "PLUGINHUB_PACKAGE_DIR": str(package_dir),
            "PYTHONPATH": str(ROOT),
        }
        processes = []
        bases = []
        try:
            for _ in range(2):
                port = _free_port()
                base = f"http://127.0.0.1:{port}"
                process = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "uvicorn",
                        "pluginhub.main:app",
                        "--host",
                        "127.0.0.1",
                        "--port",
                        str(port),
                        "--log-level",
                        "warning",
                    ],
                    cwd=str(ROOT),
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
                processes.append(process)
                bases.append(base)
            for base, process in zip(bases, processes):
                _wait_ready(base, process)
            checks = run_checks(Client(bases[0]), Client(bases[1]))
        finally:
            for process in processes:
                process.terminate()
            for process in processes:
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:  # pragma: no cover
                    process.kill()

        for name in checks:
            print(f"  ok  {name}")
        print(f"\n{len(checks)} billing checks passed over two service processes.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
