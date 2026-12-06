"""Walk a tenant-scoped product search through an idempotent refund.

The two services keep separate databases. A Globex token cannot read Acme's
product or order. Replaying the refund key returns the original refund.

    python scripts/demo_tenant_commerce.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("JWT_SECRET", "test-secret-test-secret-test-secret-123")
os.environ.setdefault("OTEL_ENABLED", "false")
sys.path.insert(0, str(ROOT / "libs" / "common"))

from engagehub_common.testing import auth_headers, memory_runtime  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

ACME = auth_headers(subject="cust-acme-dana")
ALICE = auth_headers(subject="agent-acme-alice", role="agent")
GLOBEX = auth_headers(subject="cust-globex-sam", tenant="globex")


def load_factory(service: str):
    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            del sys.modules[name]
    service_dir = str(ROOT / "services" / service)
    sys.path.insert(0, service_dir)
    from app.main import create_app

    return create_app


def main() -> None:
    products = load_factory("product-service")
    with TestClient(products(runtime=memory_runtime("product-service"))) as catalog:
        found = catalog.get("/products?q=tent&sort=rating&direction=desc", headers=ACME)
        if found.status_code != 200 or not found.json():
            raise SystemExit(f"search failed: {found.status_code}")
        product = found.json()[0]
        availability = catalog.get(f"/products/{product['id']}/availability", headers=ACME).json()
        hidden = catalog.get(f"/products/{product['id']}", headers=GLOBEX)
        print(f"search: {len(found.json())} tents for acme")
        print(f"product: {product['id']} {product['name']} ${product['price']}")
        print(f"available: {availability['available']} stock={availability['stock']}")
        print(f"cross_tenant_product: {hidden.status_code}")

    orders = load_factory("order-service")
    with TestClient(orders(runtime=memory_runtime("order-service"))) as service:
        order = service.get("/orders/ORD-1001", headers=ACME)
        if order.status_code != 200:
            raise SystemExit(f"order lookup failed: {order.status_code}")
        body = order.json()
        opened = service.post(
            "/orders/ORD-1001/returns",
            json={"reason": "the tent is too small"},
            headers={**ACME, "Idempotency-Key": "demo-return-1"},
        )
        if opened.status_code != 201:
            raise SystemExit(f"return failed: {opened.status_code} {opened.text}")
        return_id = opened.json()["id"]
        approved = service.post(
            f"/returns/{return_id}/decision",
            json={"decision": "approve", "note": "unused and within the return window"},
            headers=ALICE,
        )
        refund_headers = {**ACME, "Idempotency-Key": "demo-refund-1"}
        refund = service.post(f"/returns/{return_id}/refunds", headers=refund_headers)
        duplicate = service.post(f"/returns/{return_id}/refunds", headers=refund_headers)
        foreign = service.get("/orders/ORD-1001", headers=GLOBEX)
        if approved.status_code != 200 or refund.status_code != 201 or duplicate.status_code != 200:
            raise SystemExit(f"workflow failed: {approved.status_code} {refund.status_code} {duplicate.status_code}")
        print(f"order: {body['id']} {body['status']} payment={body['payment_status']}")
        print(f"return: {return_id} {opened.json()['status']}")
        print(f"approved: {approved.json()['status']}")
        print(f"refund: {refund.json()['id']} {refund.json()['status']} amount={refund.json()['amount']}")
        print(f"duplicate: same refund {duplicate.json()['id'] == refund.json()['id']}")
        print(f"cross_tenant: {foreign.status_code}")


if __name__ == "__main__":
    main()
