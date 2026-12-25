"""Service-layer exceptions, mapped to HTTP responses in app.main."""


class ServiceError(Exception):
    status_code = 500
    code = "internal_error"

    def __init__(self, message: str, details: dict | list | None = None):
        super().__init__(message)
        self.message = message
        self.details = details


class NotFound(ServiceError):
    status_code = 404
    code = "not_found"


class InvalidRequest(ServiceError):
    status_code = 422
    code = "invalid_request"


class ServiceUnavailable(ServiceError):
    status_code = 503
    code = "service_unavailable"
