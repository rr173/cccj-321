"""FastAPI HTTP layer.  No plugin code is ever loaded or executed."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any, Iterator, List, Optional

from fastapi import FastAPI, Request

from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

from . import __version__
from .billing import BillingService
from .db import Clock
from .packages import PackageService, STREAM_CHUNK_SIZE, _AlreadyBound
from .ranges import VersionRange
from .rollout import RolloutService
from .store import ApiError, Hub, validate_name


class RangeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    min_version: int = Field(ge=1)
    max_version: Optional[int] = None

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        validate_name(value)
        return value

    @field_validator("max_version")
    @classmethod
    def _check_max(cls, value: Optional[int], info: Any) -> Optional[int]:
        if value is not None:
            min_version = info.data.get("min_version")
            if min_version is not None and value < min_version:
                raise ValueError("max_version must be >= min_version")
        return value

    def to_range(self) -> VersionRange:
        return VersionRange(self.name, self.min_version, self.max_version)


class PublishIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    version: int = Field(ge=1)
    dependencies: List[RangeIn] = Field(default_factory=list)

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        validate_name(value)
        return value


class EnvironmentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)


class PlanIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    roots: List[RangeIn] = Field(min_length=1)


class WithdrawIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: Optional[str] = Field(default=None, max_length=2000)


class RestoreIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    revision: int = Field(ge=0)
    expected_revision: Optional[int] = Field(default=None, ge=0)


# -- rollout / device protocol schemas ------------------------------------


class DeviceIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)


class ServiceGroupIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)
    min_online: int = Field(ge=0)


class GroupMemberIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    device_id: str = Field(min_length=1)


class RolloutIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str = Field(min_length=1, max_length=200)
    revision: int = Field(ge=0)
    device_ids: List[str] = Field(min_length=1)


class DeviceStatusIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seq: int = Field(ge=0)
    sample_time: str = Field(min_length=1)
    serviceable: bool


class DeviceResultIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: str = Field(min_length=1)
    detail: Any = None
    sample_time: Optional[str] = None


class ReclaimIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sha256: str = Field(min_length=64, max_length=64)
    reason: Optional[str] = Field(default=None, max_length=2000)


# -- billing schemas --------------------------------------------------------


class AccountIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)


class RechargeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str = Field(min_length=1, max_length=200)
    points: int = Field(gt=0)
    expires_at: str = Field(min_length=1)
    plugin: Optional[str] = None

    @field_validator("plugin")
    @classmethod
    def _check_plugin(cls, value: Optional[str]) -> Optional[str]:
        if value is not None:
            validate_name(value)
        return value


class PriceIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    points: int = Field(ge=0)


class QuoteIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str = Field(min_length=1, max_length=200)
    account_id: str = Field(min_length=1)
    kind: str = Field(pattern="^(plan|restore)$")
    plan_id: Optional[str] = None
    revision: Optional[int] = Field(default=None, ge=0)


def error_response(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"error": {"code": code, "message": message}}
    )


def create_app(
    db_path: Optional[str] = None,
    *,
    clock: Optional[Clock] = None,
    status_ttl_seconds: float = 30.0,
    package_dir: Optional[str] = None,
    max_tmp_age_seconds: Optional[float] = None,
    quote_ttl_seconds: float = 900.0,
) -> FastAPI:
    path = db_path or os.environ.get("PLUGINHUB_DB", "./pluginhub.sqlite3")
    pkg_dir = package_dir or os.environ.get(
        "PLUGINHUB_PACKAGE_DIR", "./pluginhub-packages"
    )
    tmp_age = (
        float(os.environ["PLUGINHUB_TMP_MAX_AGE_SECONDS"])
        if "PLUGINHUB_TMP_MAX_AGE_SECONDS" in os.environ
        else max_tmp_age_seconds
    )
    packages = PackageService(
        path, pkg_dir, **({} if tmp_age is None else {"max_tmp_age_seconds": tmp_age})
    )
    hub = Hub(path, package_service=packages)
    ttl = float(
        os.environ.get("PLUGINHUB_STATUS_TTL_SECONDS", status_ttl_seconds)
    )
    rollouts = RolloutService(
        path, clock=clock, status_ttl_seconds=ttl, package_service=packages
    )
    quote_ttl = float(
        os.environ.get("PLUGINHUB_QUOTE_TTL_SECONDS", quote_ttl_seconds)
    )
    billing = BillingService(
        path,
        clock=clock,
        hub=hub,
        quote_ttl_seconds=quote_ttl,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        yield

    app = FastAPI(
        title="Plugin Hub",
        version=__version__,
        description=(
            "Hosted plugin registry and environment upgrade planner. Plugins are"
            " never executed by this service."
        ),
        lifespan=lifespan,
    )
    app.state.hub = hub
    app.state.rollouts = rollouts
    app.state.billing = billing

    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: ApiError) -> JSONResponse:
        body: dict[str, Any] = {
            "error": {"code": exc.code, "message": exc.message}
        }
        if exc.details is not None:
            body["error"]["details"] = exc.details
        return JSONResponse(status_code=exc.status_code, content=body)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        details = []
        for err in exc.errors():
            loc = ".".join(str(p) for p in err.get("loc", ()))
            details.append(f"{loc}: {err.get('msg', 'invalid')}")
        return error_response(422, "invalid_request", "; ".join(details) or "invalid request")

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    # -- plugins ----------------------------------------------------------

    @app.post("/plugins", status_code=201)
    def publish_plugin(body: PublishIn) -> dict[str, Any]:
        return hub.publish(
            body.name, body.version, [d.to_range() for d in body.dependencies]
        )

    @app.get("/plugins")
    def list_plugins() -> dict[str, Any]:
        return {"plugins": hub.list_plugins()}

    @app.get("/plugins/{name}")
    def get_plugin(name: str) -> dict[str, Any]:
        return hub.get_plugin(name)

    @app.post("/plugins/{name}/versions/{version}/withdraw")
    def withdraw_version(
        name: str, version: int, body: Optional[WithdrawIn] = None
    ) -> dict[str, Any]:
        return hub.withdraw(name, version, body.reason if body else None)

    # -- plugin packages ---------------------------------------------------

    async def _drain_request(request: Request) -> None:
        async for _chunk in request.stream():
            pass

    @app.put("/plugins/{name}/versions/{version}/package")
    async def upload_package(name: str, version: int, request: Request):
        """Stream-bind a package to one registered, non-withdrawn release.

        Required headers: ``Content-Type: application/octet-stream``,
        ``X-Package-Sha256`` (64 lowercase hex chars) and ``X-Package-Size``
        (byte count).  The body is streamed in 1 MiB chunks: packages of at
        least 256 MiB are supported without buffering the whole payload.

        Bindings are immutable.  An identical retry returns the existing
        binding with ``Idempotent-Replayed: true``; a different payload for
        an already bound version is rejected with ``409
        package_binding_conflict`` and never replaces it.
        """
        digest_header = request.headers.get("x-package-sha256")
        size_header = request.headers.get("x-package-size")
        if not digest_header or size_header is None:
            await _drain_request(request)
            raise ApiError(
                422,
                "missing_package_headers",
                "X-Package-Sha256 and X-Package-Size headers are required",
            )
        digest = PackageService._validate_digest(digest_header.strip())
        try:
            declared_size = int(size_header)
        except (TypeError, ValueError):
            await _drain_request(request)
            raise ApiError(
                422, "invalid_size", "X-Package-Size must be a non-negative integer"
            )
        if declared_size < 0:
            await _drain_request(request)
            raise ApiError(
                422, "invalid_size", "X-Package-Size must be a non-negative integer"
            )
        content_length = request.headers.get("content-length")
        if content_length is not None and int(content_length) != declared_size:
            await _drain_request(request)
            raise ApiError(
                422,
                "size_mismatch",
                "Content-Length does not match the declared X-Package-Size",
                details={
                    "content_length": int(content_length),
                    "declared_size": declared_size,
                },
            )

        # Pre-checks: release must exist and not be withdrawn, and an
        # existing binding can only ever be retried identically.
        try:
            sink = packages.prepare_upload(name, version, declared_size)
        except _AlreadyBound as exc:
            await _drain_request(request)
            existing = hub.get_plugin(name)
            bound = next(
                item["package"]
                for item in existing["versions"]
                if item["version"] == version
            )
            if (
                bound is not None
                and bound["sha256"] == digest
                and bound["size_bytes"] == declared_size
            ):
                return JSONResponse(
                    status_code=200,
                    content={
                        "name": name,
                        "version": version,
                        "sha256": bound["sha256"],
                        "size_bytes": bound["size_bytes"],
                        "status": bound["status"],
                        "bound_at": bound["bound_at"],
                        "reclaimed_at": bound["reclaimed_at"],
                        "idempotent_replayed": True,
                    },
                    headers={"Idempotent-Replayed": "true"},
                )
            raise ApiError(
                409,
                "package_binding_conflict",
                f"{name} {version} is already bound to package"
                f" {exc.digest}; bindings are immutable and different content"
                " cannot replace it",
                details={
                    "bound_sha256": bound["sha256"] if bound else exc.digest,
                    "submitted_sha256": digest,
                },
            )

        actual_size = 0
        try:
            async for chunk in request.stream():
                sink.write_chunk(chunk)
                actual_size += len(chunk)
            actual_digest, streamed_size = sink.finish()
        except Exception:
            sink.abort()
            raise
        view = packages.commit_upload(
            name,
            version,
            sink,
            expected_sha256=digest,
            expected_size=declared_size,
            actual_sha256=actual_digest,
            actual_size=streamed_size,
        )
        return JSONResponse(
            status_code=201,
            content=view,
            headers={
                "Idempotent-Replayed": "true"
                if view["idempotent_replayed"]
                else "false"
            },
        )

    @app.get("/plugins/{name}/versions/{version}/package")
    def download_package(name: str, version: int):
        """Stream the original bound bytes.

        Returns ``404 package_not_bound`` for metadata-only releases and
        ``410 package_reclaimed`` once the bytes have been retired (the
        binding itself stays queryable on the version).  The file is opened
        before responding, so a reclaim committing mid-download cannot
        truncate an in-flight transfer.
        """
        handle, meta = packages.open_for_download(name, version)

        def iterate() -> Iterator[bytes]:
            try:
                while True:
                    chunk = handle.read(STREAM_CHUNK_SIZE)
                    if not chunk:
                        break
                    yield chunk
            finally:
                handle.close()

        headers = {
            "Content-Length": str(meta["size_bytes"]),
            "X-Package-Sha256": meta["sha256"],
            "X-Package-Size": str(meta["size_bytes"]),
            "Content-Disposition": (
                f'attachment; filename="{name}-{version}.pkg"'
            ),
        }
        return StreamingResponse(
            iterate(),
            media_type="application/octet-stream",
            headers=headers,
        )

    @app.get("/packages")
    def list_packages() -> dict[str, Any]:
        return packages.list_packages()

    @app.get("/packages/reclaim-candidates")
    def reclaim_candidates() -> dict[str, Any]:
        return {"packages": packages.reclaim_eligible()}

    @app.get("/packages/{sha256}")
    def get_package(sha256: str) -> dict[str, Any]:
        return packages.get_package(sha256)

    @app.post("/packages/reclaim")
    def reclaim_package(body: ReclaimIn) -> dict[str, Any]:
        """Retire one content blob's bytes.

        Eligibility is enforced inside one write transaction: every version
        bound to the digest must already be withdrawn, and no live manifest,
        pending device target or unsettled authorisation may need it.  The
        blob row and all bindings are retained; only bytes are removed.
        Reclaiming an already-reclaimed digest is an idempotent replay.
        """
        return packages.reclaim(body.sha256.strip(), reason=body.reason)

    # -- environments -----------------------------------------------------

    @app.post("/environments", status_code=201)
    def create_environment(body: EnvironmentIn) -> dict[str, Any]:
        return hub.create_environment(body.name)

    @app.get("/environments")
    def list_environments() -> dict[str, Any]:
        return {"environments": hub.list_environments()}

    @app.get("/environments/{env_id}")
    def get_environment(env_id: str) -> dict[str, Any]:
        return hub.get_environment(env_id)

    @app.get("/environments/{env_id}/history")
    def environment_history(env_id: str) -> dict[str, Any]:
        return {"revisions": hub.environment_history(env_id)}

    # -- plans ------------------------------------------------------------

    @app.post("/environments/{env_id}/plans", status_code=201)
    def create_plan(env_id: str, body: PlanIn) -> dict[str, Any]:
        return hub.create_plan(env_id, [r.to_range() for r in body.roots])

    @app.get("/environments/{env_id}/plans")
    def list_plans(env_id: str) -> dict[str, Any]:
        return {"plans": hub.list_plans(env_id)}

    @app.get("/plans/{plan_id}")
    def get_plan(plan_id: str) -> dict[str, Any]:
        return hub.get_plan(plan_id)

    @app.post("/environments/{env_id}/plans/{plan_id}/apply")
    def apply_plan(env_id: str, plan_id: str) -> dict[str, Any]:
        return hub.apply_plan(env_id, plan_id)

    @app.post("/environments/{env_id}/restore")
    def restore_revision(env_id: str, body: RestoreIn) -> dict[str, Any]:
        return hub.restore_revision(
            env_id, body.revision, expected_revision=body.expected_revision
        )

    # -- billing: accounts, credit and prices ------------------------------

    @app.post("/billing/accounts", status_code=201)
    def create_billing_account(body: AccountIn) -> dict[str, Any]:
        """Create one purchasing account; several environments may share it."""
        return billing.create_account(body.name)

    @app.get("/billing/accounts")
    def list_billing_accounts() -> dict[str, Any]:
        return {"accounts": billing.list_accounts()}

    @app.get("/billing/accounts/{account_id}")
    def get_billing_account(account_id: str) -> dict[str, Any]:
        return billing.get_account(account_id)

    @app.post("/billing/accounts/{account_id}/recharges", status_code=201)
    def recharge_account(account_id: str, body: RechargeIn) -> JSONResponse:
        """Add a positive integer number of points that expire at ``expires_at``.

        ``plugin`` restricts the credit to that plugin's versions; omitting it
        creates general-purpose credit.  ``request_id`` makes the recharge
        idempotent per account.
        """
        view, replayed = billing.recharge(
            account_id,
            body.request_id,
            body.points,
            body.expires_at,
            plugin=body.plugin,
        )
        return JSONResponse(
            status_code=200 if replayed else 201,
            content=view,
            headers={"Idempotent-Replayed": "true" if replayed else "false"},
        )

    @app.put("/plugins/{name}/versions/{version}/price")
    def set_plugin_price(name: str, version: int, body: PriceIn) -> dict[str, Any]:
        """Set a non-negative integer price for a registered version."""
        return billing.set_price(name, version, body.points)

    @app.get("/plugins/{name}/versions/{version}/price")
    def get_plugin_price(name: str, version: int) -> dict[str, Any]:
        return billing.get_price(name, version)

    @app.get("/plugin-prices")
    def list_plugin_prices() -> dict[str, Any]:
        return {"prices": billing.list_prices()}

    # -- billing: quotes ---------------------------------------------------

    @app.post("/environments/{env_id}/quotes", status_code=201)
    def create_quote(env_id: str, body: QuoteIn) -> JSONResponse:
        """Price a pending plan or a restore of an historical revision.

        Only newly introduced ``(name, version)`` pairs are charged at current
        prices; kept pairs are free and removals never refund.  The quote holds
        the points it needs (updated: returns ``409 insufficient_points`` and
        holds nothing otherwise), lists its cost and validity window, and is
        immune to later price changes.
        """
        view, replayed = billing.create_quote(
            body.account_id,
            body.request_id,
            env_id,
            body.kind,
            plan_id=body.plan_id,
            restore_revision=body.revision,
        )
        return JSONResponse(
            status_code=200 if replayed else 201,
            content=view,
            headers={"Idempotent-Replayed": "true" if replayed else "false"},
        )

    @app.get("/environments/{env_id}/quotes")
    def list_environment_quotes(env_id: str) -> dict[str, Any]:
        return {"quotes": billing.list_quotes(environment_id=env_id)}

    @app.get("/billing/accounts/{account_id}/quotes")
    def list_account_quotes(account_id: str) -> dict[str, Any]:
        return {"quotes": billing.list_quotes(account_id=account_id)}

    @app.get("/quotes/{quote_id}")
    def get_quote(quote_id: str) -> dict[str, Any]:
        return billing.get_quote(quote_id)

    @app.post("/quotes/{quote_id}/confirm")
    def confirm_quote(quote_id: str) -> JSONResponse:
        """Consume the held points and apply the quoted change atomically.

        Re-validates the quote's validity, the environment revision, and the
        original apply/restore rules without re-solving.  Returns the resulting
        environment revision and the charge receipt.  An expired quote, or one
        whose change no longer applies, changes nothing and releases its hold.
        """
        view = billing.confirm_quote(quote_id)
        status = 200 if view["status"] == "confirmed" else 409
        return JSONResponse(status_code=status, content=view)

    @app.post("/quotes/{quote_id}/cancel")
    def cancel_quote(quote_id: str) -> dict[str, Any]:
        """Release the quote's hold; no points are charged."""
        return billing.cancel_quote(quote_id)

    # -- registered devices and service groups -----------------------------

    @app.post("/devices", status_code=201)
    def register_device(body: DeviceIn) -> dict[str, Any]:
        return rollouts.register_device(body.name)

    @app.get("/devices")
    def list_devices() -> dict[str, Any]:
        return {"devices": rollouts.list_devices()}

    @app.get("/devices/{device_id}")
    def get_device(device_id: str) -> dict[str, Any]:
        return rollouts.get_device(device_id)

    @app.post("/service-groups", status_code=201)
    def register_service_group(body: ServiceGroupIn) -> dict[str, Any]:
        return rollouts.register_group(body.name, body.min_online)

    @app.get("/service-groups")
    def list_service_groups() -> dict[str, Any]:
        return {"service_groups": rollouts.list_groups()}

    @app.get("/service-groups/{group_id}")
    def get_service_group(group_id: str) -> dict[str, Any]:
        return rollouts.get_group(group_id)

    @app.post("/service-groups/{group_id}/members")
    def add_service_group_member(
        group_id: str, body: GroupMemberIn
    ) -> dict[str, Any]:
        return rollouts.add_group_member(group_id, body.device_id)

    # -- capacity-gated rollouts -------------------------------------------

    @app.post("/environments/{env_id}/rollouts", status_code=201)
    def initiate_rollout(env_id: str, body: RolloutIn) -> JSONResponse:
        view, replayed = rollouts.initiate_rollout(
            env_id, body.request_id, body.revision, body.device_ids
        )
        if replayed:
            return JSONResponse(
                status_code=200, content=view, headers={"Idempotent-Replayed": "true"}
            )
        return JSONResponse(
            status_code=201, content=view, headers={"Idempotent-Replayed": "false"}
        )

    @app.get("/environments/{env_id}/rollouts")
    def list_rollouts(env_id: str) -> dict[str, Any]:
        return {"rollouts": rollouts.list_rollouts(env_id)}

    @app.get("/rollouts/{rollout_id}")
    def get_rollout(rollout_id: str) -> dict[str, Any]:
        return rollouts.get_rollout(rollout_id)

    @app.get("/rollouts/{rollout_id}/devices/{device_id}")
    def get_rollout_device(rollout_id: str, device_id: str) -> dict[str, Any]:
        return rollouts.get_rollout_device(rollout_id, device_id)

    @app.post("/rollouts/{rollout_id}/cancel")
    def cancel_rollout(rollout_id: str) -> dict[str, Any]:
        return rollouts.cancel_rollout(rollout_id)

    # -- device protocol ---------------------------------------------------

    @app.post("/devices/{device_id}/status")
    def device_status(device_id: str, body: DeviceStatusIn) -> dict[str, Any]:
        return rollouts.report_status(
            device_id, body.seq, body.sample_time, body.serviceable
        )

    @app.post("/devices/{device_id}/poll")
    def device_poll(device_id: str) -> dict[str, Any]:
        return rollouts.poll(device_id)

    @app.post("/devices/{device_id}/authorizations/{authorization_id}/result")
    def device_result(
        device_id: str, authorization_id: str, body: DeviceResultIn
    ) -> dict[str, Any]:
        return rollouts.report_result(
            device_id,
            authorization_id,
            body.status,
            body.detail,
            sample_time=body.sample_time,
        )

    @app.get("/devices/{device_id}/rollouts")
    def device_rollouts(device_id: str) -> dict[str, Any]:
        return rollouts.device_rollouts(device_id)

    return app
