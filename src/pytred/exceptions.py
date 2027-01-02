class DuplicatedError(Exception):
    pass


class InvalidReturnValueError(Exception):
    pass


class TableNotFoundError(Exception):
    pass


class SchemaValidationError(ValueError):
    """Pandera rejected a prepared input or a check in a typed table method.

    Automatic checks identify the failing input, argument or return value
    and its model. A manual check inside a typed method names the method.
    The original validation exception is available as ``__cause__``.
    """
