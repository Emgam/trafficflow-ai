"""Response envelope shared by every endpoint: {"data": ..., "meta": {...}}."""
from datetime import datetime
from typing import Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")

DATA_NOTICE = ("Données historiques UCI 492 (I-94, oct. 2012 - sept. 2018). Les horodatages sont en heure "
               "locale de Minneapolis ; 'current' désigne la dernière observation disponible, pas l'heure réelle.")


class Meta(BaseModel):
    source: str | None = Field(None, description="Origin of the data: historical, test_backtest, "
                                                  "stream_replay, kafka, online")
    data_as_of: datetime | None = Field(None, description="Latest observation timestamp the response is based on")
    notice: str | None = None
    total: int | None = None
    limit: int | None = None
    offset: int | None = None


class Envelope(BaseModel, Generic[T]):
    data: T
    meta: Meta = Meta()


class ErrorBody(BaseModel):
    code: str
    message: str
    details: dict | list | None = None


class ErrorResponse(BaseModel):
    error: ErrorBody


class ORMModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)
