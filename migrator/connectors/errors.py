"""Errors a CRM provider can raise; shared vocabulary for all connectors."""

from __future__ import annotations


class ConnectorError(Exception):
    pass


class TransientError(ConnectorError):
    """Retryable failure (network blip, 5xx, ...)."""


class ThrottleError(ConnectorError):
    """Rate limited; retry after ``retry_after`` seconds."""

    def __init__(self, retry_after: float):
        super().__init__(f"rate limited; retry after {retry_after:.3f}s")
        self.retry_after = retry_after


class ValidationError(ConnectorError):
    """The provider rejected the record's data; not retryable."""


class ReferentialIntegrityError(ConnectorError):
    """A referenced record does not exist in the provider."""


class DuplicateError(ConnectorError):
    """The provider rejected a create as a duplicate of an existing record."""

    def __init__(self, message: str, existing_id: str | None = None):
        super().__init__(message)
        self.existing_id = existing_id
