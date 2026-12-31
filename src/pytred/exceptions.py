class DuplicatedError(Exception):
    pass


class InvalidReturnValueError(Exception):
    pass


class TableNotFoundError(Exception):
    pass


class SchemaValidationError(ValueError):
    """A DataHub input, method argument or return value failed schema validation."""
