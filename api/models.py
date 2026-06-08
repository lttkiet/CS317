from datetime import datetime, timezone
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

Identifier = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]


class Transaction(BaseModel):
    """Version 1 contract: UTC, single deployment currency, positive amounts."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    TRANSACTION_ID: Identifier
    TX_DATETIME: AwareDatetime
    CUSTOMER_ID: Identifier
    TERMINAL_ID: Identifier
    TX_AMOUNT: float = Field(strict=True, gt=0, le=1_000_000_000)
    TX_TIME_SECONDS: Identifier
    TX_TIME_DAYS: Identifier

    @model_validator(mode="after")
    def consistent_elapsed_time(self):
        if self.TX_TIME_DAYS != self.TX_TIME_SECONDS // 86400:
            raise ValueError("TX_TIME_DAYS must equal TX_TIME_SECONDS // 86400")
        return self

    @field_validator("TX_DATETIME")
    @classmethod
    def utc_timestamp(cls, value):
        # A small tolerance accommodates clock skew; future history corrupts features.
        from datetime import timedelta

        if value > datetime.now(timezone.utc) + timedelta(minutes=5):
            raise ValueError(
                "TX_DATETIME cannot be more than five minutes in the future"
            )
        return value.astimezone(timezone.utc)


class Label(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tx_fraud: Annotated[int, Field(strict=True, ge=0, le=1)]
    tx_fraud_scenario: Annotated[int, Field(strict=True, ge=0, le=3)] = 0
