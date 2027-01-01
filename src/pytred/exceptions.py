class DuplicatedError(Exception):
    pass


class InvalidReturnValueError(Exception):
    pass


class TableNotFoundError(Exception):
    pass


class SchemaValidationError(ValueError):
    """Pandera rejected a prepared input, method argument or return value.

    The message identifies the failing input, argument or result and its
    model. The original validation exception is available as ``__cause__``.
    """
