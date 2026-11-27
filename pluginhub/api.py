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
from .ranges import VersionRange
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


def error_response(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"error": {"code": code, "message": message}}
    )


def create_app(db_path: Optional[str] = None) -> FastAPI:
    path = db_path or os.environ.get("PLUGINHUB_DB", "./pluginhub.sqlite3")
    hub = Hub(path)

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

    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: ApiError) -> JSONResponse:
        return error_response(exc.status_code, exc.code, exc.message)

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

    return app
