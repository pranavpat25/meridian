"""The canonical event (v1): the one shape every OEM payload is converted into.

The table in db/migrations/ mirrors this model; a test keeps the two in step.
"""

from datetime import datetime, timezone
from typing import Annotated
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

Text = Annotated[str, Field(min_length=1)]
Percent = Annotated[float, Field(ge=0, le=100)]
NonNegative = Annotated[float, Field(ge=0)]


class CanonicalEvent(BaseModel):
    """Rejects impossible values only; unlikely ones are for anomaly rules."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    event_id: UUID
    idempotency_key: Text
    oem: Text
    vehicle_id: Text
    ts: AwareDatetime  # device time
    lat: Annotated[float, Field(ge=-90, le=90)] | None = None
    lon: Annotated[float, Field(ge=-180, le=180)] | None = None
    speed_kmh: NonNegative | None = None
    heading_deg: Annotated[float, Field(ge=0, le=360)] | None = None
    odometer_km: NonNegative | None = None
    fuel_pct: Percent | None = None
    battery_pct: Percent | None = None
    engine_temp_c: float | None = None
    ignition_on: bool | None = None
    mapping_version: Annotated[int, Field(ge=1)]
    received_at: AwareDatetime  # server time

    @field_validator("ts", "received_at")
    @classmethod
    def to_utc(cls, value: datetime) -> datetime:
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def position_is_complete(self):
        if (self.lat is None) != (self.lon is None):
            raise ValueError("lat and lon must be both present or both null")
        return self
