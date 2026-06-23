from datetime import datetime
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field, computed_field


class OrderItem(BaseModel):
    sku: str
    quantity: int = Field(ge=1)
    unit_price: float = Field(gt=0)


class OrderRequest(BaseModel):
    order_id: str
    customer_id: str
    items: list[OrderItem]
    status: Literal["pending", "confirmed", "cancelled"] = "pending"
    metadata: dict[str, str] = {}


class OrderEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    order_id: str
    customer_id: str
    items: list[OrderItem]
    status: Literal["pending", "confirmed", "cancelled"]
    created_at: datetime = Field(default_factory=datetime.utcnow)
    metadata: dict[str, str] = {}

    @computed_field
    @property
    def total_amount(self) -> float:
        return sum(item.quantity * item.unit_price for item in self.items)
