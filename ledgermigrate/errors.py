from __future__ import annotations


class LedgerMigrateError(RuntimeError):
    def __init__(self, message: str, *, code: str = "LEDGERMIGRATE_ERROR") -> None:
        super().__init__(message)
        self.code = code


class DetectionError(LedgerMigrateError):
    pass


class PlanError(LedgerMigrateError):
    pass


class ApplyError(LedgerMigrateError):
    pass
