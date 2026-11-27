"""FastAPI HTTP layer.  No plugin code is ever loaded or executed."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any, List, Optional

from fastapi import FastAPI, Request

from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

from . import __version__
from .db import Clock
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


def error_response(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"error": {"code": code, "message": message}}
    )


def create_app(
    db_path: Optional[str] = None,
    *,
    clock: Optional[Clock] = None,
    status_ttl_seconds: float = 30.0,
) -> FastAPI:
    path = db_path or os.environ.get("PLUGINHUB_DB", "./pluginhub.sqlite3")
    hub = Hub(path)
    ttl = float(
        os.environ.get("PLUGINHUB_STATUS_TTL_SECONDS", status_ttl_seconds)
    )
    rollouts = RolloutService(path, clock=clock, status_ttl_seconds=ttl)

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
