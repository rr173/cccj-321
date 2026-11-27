"""Shared API error type.

Kept in its own module so that both the environment-planning service and the
rollout service can raise it without introducing an import cycle.
"""

from __future__ import annotations

from typing import Any, Optional


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details
