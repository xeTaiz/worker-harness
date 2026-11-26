"""API error shape: ``{"detail": {"code": "UPPER_SNAKE", "message": "..."}}`` (CONTRACTS §3)."""

from __future__ import annotations

from http import HTTPStatus

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException


class ApiError(HTTPException):
    def __init__(
        self, status_code: int, code: str, message: str, *, headers: dict[str, str] | None = None
    ) -> None:
        super().__init__(status_code, {"code": code, "message": message}, headers)


def not_found(what: str = "object") -> ApiError:
    """Missing or inaccessible private object; never distinguishes the two."""
    return ApiError(404, "NOT_FOUND", f"{what} not found")


def _code_for(status_code: int) -> str:
    try:
        return HTTPStatus(status_code).name
    except ValueError:
        return "ERROR"


async def _http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    detail = exc.detail
    if not (isinstance(detail, dict) and {"code", "message"} <= detail.keys()):
        detail = {"code": _code_for(exc.status_code), "message": str(detail)}
    return JSONResponse({"detail": detail}, status_code=exc.status_code, headers=exc.headers)


class HeadscaleError(RuntimeError):
    """Headscale was unreachable, rejected a request or returned an unexpected payload.

    Callers make Headscale calls before committing anything, so the API maps it to
    502 ``HEADSCALE_UNAVAILABLE`` and no partial state remains (CONTRACTS §3).
    """


async def _headscale_error_handler(request: Request, exc: Exception) -> JSONResponse:
    detail = {"code": "HEADSCALE_UNAVAILABLE", "message": f"Headscale is unavailable: {exc}"}
    return JSONResponse({"detail": detail}, status_code=502)


def install_error_handlers(app: FastAPI) -> None:
    """Give framework-raised HTTP errors (404 route, 405, …) the contract shape; Headscale → 502."""
    app.add_exception_handler(StarletteHTTPException, _http_exception_handler)
    app.add_exception_handler(HeadscaleError, _headscale_error_handler)
