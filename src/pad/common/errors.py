class ProcessingError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class PermanentError(ProcessingError):
    """Retrying cannot help (bad contract, unknown schema version, business rule violated)."""


class TransientError(ProcessingError):
    """May succeed later (dependency unavailable, timeout)."""
