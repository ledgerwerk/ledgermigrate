from __future__ import annotations

from typing import Any


class LedgerMigrateError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        code: str = "LEDGERMIGRATE_ERROR",
        details: dict[str, Any] | None = None,
        remediation: tuple[str, ...] | list[str] = (),
    ) -> None:
        super().__init__(message)
        self.code = code
        self.details = {} if details is None else details
        self.remediation = tuple(remediation)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": str(self),
            "details": self.details,
            "remediation": list(self.remediation),
        }


class DetectionError(LedgerMigrateError):
    pass


class PlanError(LedgerMigrateError):
    pass


class ApplyError(LedgerMigrateError):
    pass
