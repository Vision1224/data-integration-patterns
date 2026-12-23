"""Entity registry: one declaration per source feed."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EntitySpec:
    name: str
    source_file: str
    natural_key: str
    target_table: str
    watermark_field: str
    columns: tuple[str, ...]

    @property
    def required_columns(self) -> tuple[str, ...]:
        return self.columns


CUSTOMERS = EntitySpec(
    name="customers",
    source_file="crm_customers.csv",
    natural_key="customer_id",
    target_table="customers",
    watermark_field="updated_at",
    columns=(
        "customer_id",
        "email",
        "full_name",
        "country",
        "segment",
        "is_deleted",
        "created_at",
        "updated_at",
    ),
)

ORDERS = EntitySpec(
    name="orders",
    source_file="web_orders.csv",
    natural_key="order_id",
    target_table="orders",
    watermark_field="updated_at",
    columns=(
        "order_id",
        "customer_id",
        "amount",
        "currency",
        "status",
        "ordered_at",
        "updated_at",
    ),
)

# Order matters: customers must land before orders so the referential check can
# resolve every order against a customer that already exists in the warehouse.
SPECS: tuple[EntitySpec, ...] = (CUSTOMERS, ORDERS)
BY_NAME = {spec.name: spec for spec in SPECS}
