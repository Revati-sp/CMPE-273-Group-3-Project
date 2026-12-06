# Tenant commerce workflows

Product search, order lookup, returns, and refunds stay inside the tenant on the caller's token. The tenant id is never taken from the URL or the body.

Code:

- `services/product-service/app/main.py` — catalog
- `services/order-service/app/main.py` — orders, returns, refunds
- `libs/common/engagehub_common/commerce.py` — event envelope
- `scripts/demo_tenant_commerce.py` — one search, return, refund, and a rejected cross-tenant read

## Tenant isolation

`get_principal` reads the bearer token before the handler loads a row. Every product, order, return, and refund query includes `tenant_id` from that token.

A customer sees only their own orders and returns. An agent or admin sees every order in their tenant and no other tenant. A service token acts for the one `customer_id` baked into the token. A missing or invalid token is 401. A customer who calls a staff route is 403. A row that belongs to another tenant, another customer, or no one is 404, so the response does not reveal that the row exists.

Hidden products (`visible` false) are omitted from customer search, categories, and recommendations. Staff of that tenant can still read them. Recommendations also require `stock > 0`.

## Product APIs

| Method | Path | Who | Purpose |
|---|---|---|---|
| GET | `/products` | any authenticated caller | Search the caller's tenant |
| GET | `/products/categories` | any authenticated caller | Category counts |
| GET | `/products/recommendations` | any authenticated caller | Highest rated in-stock visible products |
| GET | `/products/{id}` | any authenticated caller | Details, or 404 |
| GET | `/products/{id}/availability` | any authenticated caller | `available`, `stock`, `price` |
| POST | `/products` | agent, admin | Create a product in the caller's tenant |
| PATCH | `/products/{id}` | agent, admin | Update catalog fields |
| POST | `/products/{id}/inventory` | agent, admin | Set stock |

Search parameters: `q`, `category`, `min_price`, `max_price`, `in_stock`, `sort` (`rating`, `price`, `name`), `direction` (`asc`, `desc`), `limit`, `offset`. The default sort is rating descending. The body stays a list. `X-Total-Count` is the number of matches before the page. An unknown id, a wildcard that matches nothing, and a product from another tenant all come back empty or 404.

```http
GET /products?q=tent&max_price=200&sort=price&direction=asc&limit=20&offset=0
Authorization: Bearer <acme customer token>
```

```json
[
  {
    "id": "acme-tent-2p",
    "name": "Trailhead 2-Person Tent",
    "category": "camping",
    "price": 189.0,
    "stock": 14,
    "available": true,
    "rating": 4.6,
    "description": "Lightweight three-season tent.",
    "visible": true
  }
]
```

## Order APIs

| Method | Path | Who | Purpose |
|---|---|---|---|
| GET | `/orders?customer_id=` | customer sees self; staff may pass a customer in the tenant | List orders |
| GET | `/orders/{id}` | owner, tenant staff, or the service token for that customer | Status, items, payment, shipment |

A missing order is 404. The shipment object repeats status, tracking number, and estimated delivery. Those three fields are also still on the order itself.

```json
{
  "id": "ORD-1001",
  "customer_id": "cust-acme-dana",
  "status": "delivered",
  "total": 189.0,
  "payment_status": "paid",
  "tracking_number": "TRK-ACME-1001",
  "estimated_delivery": "2026-10-02",
  "items": [{"sku": "acme-tent-2p", "name": "Trailhead 2-Person Tent", "qty": 1}],
  "shipment": {
    "status": "delivered",
    "tracking_number": "TRK-ACME-1001",
    "estimated_delivery": "2026-10-02"
  }
}
```

## Return and refund states

A return starts as `requested`. The same `Idempotency-Key` returns that row with 200. A different key, while this return is still active, is 409. A rejected or cancelled return can be requested again.

Only a delivered, paid order is eligible. Anything else is 409.

| From | To | Who |
|---|---|---|
| `requested` | `approved`, `rejected` | agent or admin of the tenant |
| `requested`, `approved`, `item_received` | `cancelled` | the customer or tenant staff |
| `approved` | `item_received` | agent or admin |
| `approved`, `item_received` | `refund_pending` | creating the refund |
| `refund_pending` | `refunded` | agent or admin completes the refund |

`POST /returns/{id}/refunds` requires `Idempotency-Key`. The first call is 201 and moves the return to `refund_pending`. The same key is 200 and the same refund id. A second key is 409. `POST /refunds/{id}/complete` moves the refund to `completed` and the return to `refunded`. Completing it again returns the same row and does not publish a second event.

The create and the event publish share one database transaction. If the broker rejects the publish, the insert rolls back.

On PostgreSQL, `lock_tenant` takes a transaction advisory lock for the tenant, and the return or refund row is selected `FOR UPDATE`, so two replicas cannot approve or refund the same return at once. SQLite, used in tests, serialises each service's transactions on one connection instead. The unique keys `(order_id, idempotency_key)` and `(return_id, idempotency_key)` remain the idempotency constraint in both databases.

## Kafka events

Topic: `commerce.events`. The record key is the tenant id.

| Event | When |
|---|---|
| `product.created` | A product is inserted |
| `product.updated` | Catalog fields change |
| `product.inventory.updated` | Stock changes |
| `return.requested` | A return is inserted |
| `return.approved` | Staff approve it |
| `return.rejected` | Staff reject it |
| `return.item_received` | Staff record the item |
| `return.cancelled` | The return is cancelled |
| `refund.created` | A refund is inserted |
| `refund.completed` | Staff complete the refund |

Every event has `event_id`, `tenant_id`, `conversation_id` (null for these records), `timestamp`, `correlation_id` (from `x-correlation-id` or a generated id), and `payload.idempotency_key`. The event id is derived from the idempotency key and the event type, so a repeated command produces the same id.

Each service consumes `commerce.events` in its own group (`product-catalog`, `order-commerce`). The handler writes a `processed_events` row in the same transaction as its work. A redelivery hits the primary key and is ignored. The consumer retries a failed handler (`consumer_max_attempts`, default 4) and then publishes to `chat.dead-letter-events`. A missing idempotency key is not retried. An invalid payload is dead-lettered as a schema failure. This is at-least-once delivery with an idempotent apply. It is not an exactly-once guarantee.

## Demo

```bash
PYTHONPATH=libs/common python scripts/demo_tenant_commerce.py
```

The script searches Acme tents, reads availability, loads `ORD-1001`, opens a return, approves it, creates a refund, repeats that refund key, and shows a Globex token receiving 404 for the Acme order.
