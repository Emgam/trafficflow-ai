"""Shared request dependencies: validated pagination and date ranges."""
from dataclasses import dataclass
from datetime import date

from fastapi import Query

from app.core.config import get_settings
from app.services.errors import InvalidRequest


@dataclass
class Page:
    limit: int
    offset: int


def pagination(limit: int | None = Query(None, ge=1, description="Page size (default 168, max 5000)"),
               offset: int = Query(0, ge=0, le=10_000_000)) -> Page:
    s = get_settings()
    lim = s.default_page_size if limit is None else limit
    if lim > s.max_page_size:
        raise InvalidRequest(f"limit must be <= {s.max_page_size}")
    return Page(lim, offset)


@dataclass
class Range:
    start: date | None
    end: date | None


def date_range(start: date | None = Query(None, description="First day (inclusive), YYYY-MM-DD"),
               end: date | None = Query(None, description="Last day (inclusive), YYYY-MM-DD")) -> Range:
    if start and end and start > end:
        raise InvalidRequest("start must be on or before end", {"start": str(start), "end": str(end)})
    return Range(start, end)
