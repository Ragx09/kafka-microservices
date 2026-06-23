from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, computed_field


class OrderItem(BaseModel):
    sku: str
    quantity: int = Field(ge=1)
    unit_price: float = Field(gt=0)


class OrderEvent(BaseModel):
    event_id: str
    order_id: str
    customer_id: str
    items: list[OrderItem]
    status: Literal["pending", "confirmed", "cancelled"]
    created_at: datetime
    metadata: dict[str, str] = {}

    @computed_field
    @property
    def total_amount(self) -> float:
        return sum(item.quantity * item.unit_price for item in self.items)
