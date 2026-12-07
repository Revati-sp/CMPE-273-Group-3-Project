"""Order service: orders, returns, and refunds, scoped to tenant and customer."""

from datetime import datetime

from engagehub_common.auth import ROLE_ADMIN, ROLE_AGENT, ROLE_SERVICE, Principal, get_principal, require_roles
from engagehub_common.commerce import ORDER_EVENTS, commerce_event
from engagehub_common.config import ServiceSettings
from engagehub_common.events import EventEnvelope, EventType, new_id, utcnow
from engagehub_common.messaging.bus import PublishError, Record
from engagehub_common.messaging.consumer import NonRetryableError
from engagehub_common.service import Runtime, create_service_app, get_runtime
from engagehub_common.topics import COMMERCE_EVENTS
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import JSON, DateTime, Float, String, UniqueConstraint, select, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

router = APIRouter()
GROUP = "order-commerce"
STAFF = require_roles(ROLE_AGENT, ROLE_ADMIN)
CLOSED_RETURNS = ("rejected", "cancelled")
REFUNDABLE = ("approved", "item_received")

DEMO_ORDERS = (
    ("ORD-1001", "acme", "cust-acme-dana", "delivered", 189.0, "paid", "TRK-ACME-1001", "2026-10-02",
     [{"sku": "acme-tent-2p", "name": "Trailhead 2-Person Tent", "qty": 1}]),
    ("ORD-1002", "acme", "cust-acme-dana", "in_transit", 149.0, "paid", "TRK-ACME-1002", "2026-11-12",
     [{"sku": "acme-boots", "name": "Summit Hiking Boots", "qty": 1}]),
    ("ORD-1003", "acme", "cust-acme-vic", "delivered", 658.0, "paid", "TRK-ACME-1003", "2026-09-20",
     [{"sku": "acme-tent-4p", "name": "Basecamp 4-Person Tent", "qty": 2}]),
    ("ORD-1101", "acme", "cust-acme-customer1", "in_transit", 89.0, "paid", "TRK-ACME-1101", "2026-12-09",
     [{"sku": "acme-bag-20", "name": "Ridgeline 20F Sleeping Bag", "qty": 1}]),
    ("ORD-1102", "acme", "cust-acme-customer1", "delivered", 149.0, "paid", "TRK-ACME-1102", "2026-11-28",
     [{"sku": "acme-boots", "name": "Summit Hiking Boots", "qty": 1}]),
    ("ORD-1201", "acme", "cust-acme-customer2", "processing", 189.0, "pending", None, "2026-12-14",
     [{"sku": "acme-tent-2p", "name": "Trailhead 2-Person Tent", "qty": 1}]),
    ("ORD-2001", "globex", "cust-globex-sam", "delivered", 249.0, "paid", "TRK-GLBX-2001", "2026-10-15",
     [{"sku": "globex-phones", "name": "Aurora Noise-Cancelling Headphones", "qty": 1}]),
    ("ORD-2002", "globex", "cust-globex-sam", "processing", 79.0, "pending", None, "2026-11-20",
     [{"sku": "globex-speaker", "name": "Pulse Bluetooth Speaker", "qty": 1}]),
    ("ORD-2003", "globex", "cust-globex-val", "delivered", 1099.0, "paid", "TRK-GLBX-2003", "2026-10-28",
     [{"sku": "globex-laptop", "name": "Vertex 14 Laptop", "qty": 1}]),
)  # fmt: skip

TRANSITIONS = {
    "requested": {"approved", "rejected", "cancelled"},
    "approved": {"item_received", "refund_pending", "cancelled"},
    "rejected": set(),
    "item_received": {"refund_pending", "cancelled"},
    "refund_pending": {"refunded"},
    "refunded": set(),
    "cancelled": set(),
}


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    customer_id: Mapped[str] = mapped_column(String(128), index=True)
    status: Mapped[str] = mapped_column(String(32))
    total: Mapped[float] = mapped_column(Float)
    payment_status: Mapped[str] = mapped_column(String(32))
    tracking_number: Mapped[str | None] = mapped_column(String(64), nullable=True)
    estimated_delivery: Mapped[str | None] = mapped_column(String(32), nullable=True)
    items: Mapped[list] = mapped_column(JSON, default=list)


class ReturnRequest(Base):
    __tablename__ = "return_requests"
    __table_args__ = (UniqueConstraint("order_id", "idempotency_key", name="uq_return_order_key"),)

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    order_id: Mapped[str] = mapped_column(String(64), index=True)
    customer_id: Mapped[str] = mapped_column(String(128))
    idempotency_key: Mapped[str] = mapped_column(String(128))
    reason: Mapped[str] = mapped_column(String(512), default="")
    status: Mapped[str] = mapped_column(String(32), default="requested")
    refund_amount: Mapped[float] = mapped_column(Float)
    decision_note: Mapped[str | None] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Refund(Base):
    __tablename__ = "refunds"
    __table_args__ = (UniqueConstraint("return_id", "idempotency_key", name="uq_refund_return_key"),)

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    return_id: Mapped[str] = mapped_column(String(64), index=True)
    order_id: Mapped[str] = mapped_column(String(64))
    customer_id: Mapped[str] = mapped_column(String(128))
    idempotency_key: Mapped[str] = mapped_column(String(128))
    amount: Mapped[float] = mapped_column(Float)
    status: Mapped[str] = mapped_column(String(32), default="pending")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    event_type: Mapped[str] = mapped_column(String(64))


class ReturnBody(BaseModel):
    reason: str = Field(default="", max_length=512)


class DecisionBody(BaseModel):
    decision: str = Field(pattern="^(approve|reject)$")
    note: str = Field(default="", max_length=512)


class CommerceConsumer:
    """Records each return or refund event once. A duplicate delivery does not apply again."""

    def __init__(self, rt: Runtime) -> None:
        self.rt = rt
        self.applied = 0

    async def handle_event(self, event: EventEnvelope, _record: Record) -> None:
        if event.event_type not in ORDER_EVENTS:
            return
        if not event.payload.get("idempotency_key"):
            raise NonRetryableError("commerce event requires an idempotency key")
        async with self.rt.db.session() as session:
            inserted = await self.rt.db.insert_ignore(
                session,
                ProcessedEvent,
                {"event_id": event.event_id, "tenant_id": event.tenant_id, "event_type": event.event_type.value},
            )
            if inserted:
                self.applied += 1


def _order(o: Order) -> dict:
    return {
        "id": o.id,
        "customer_id": o.customer_id,
        "status": o.status,
        "total": o.total,
        "payment_status": o.payment_status,
        "tracking_number": o.tracking_number,
        "estimated_delivery": o.estimated_delivery,
        "items": o.items,
        "shipment": {
            "status": o.status,
            "tracking_number": o.tracking_number,
            "estimated_delivery": o.estimated_delivery,
        },
    }


def _return(r: ReturnRequest) -> dict:
    return {
        "id": r.id,
        "order_id": r.order_id,
        "status": r.status,
        "reason": r.reason,
        "refund_amount": r.refund_amount,
        "decision_note": r.decision_note,
        "created_at": r.created_at.isoformat(),
    }


def _refund(row: Refund) -> dict:
    return {
        "id": row.id,
        "return_id": row.return_id,
        "order_id": row.order_id,
        "status": row.status,
        "amount": row.amount,
        "created_at": row.created_at.isoformat(),
    }


def _may_access(principal: Principal, customer_id: str) -> bool:
    """A service token acts for one customer. Staff see their tenant; customers see themselves."""
    if principal.role == ROLE_SERVICE:
        return principal.customer_id == customer_id
    return principal.is_staff or principal.subject == customer_id


def _move(entry: ReturnRequest, target: str) -> None:
    if target not in TRANSITIONS[entry.status]:
        raise HTTPException(409, f"cannot move a return from {entry.status} to {target}")
    entry.status = target


async def _publish(rt: Runtime, request: Request, principal: Principal, event_type: EventType, key: str, **payload):
    await rt.producer.publish(
        COMMERCE_EVENTS,
        commerce_event(
            event_type=event_type,
            tenant_id=principal.tenant_id,
            customer_id=payload.get("customer_id"),
            correlation_id=request.state.correlation_id,
            producer_service=rt.settings.service_name,
            idempotency_key=key,
            payload=payload,
        ),
    )


async def _audit(rt: Runtime, principal: Principal, action: str, resource_type: str, resource_id: str) -> None:
    try:
        await rt.publish_audit(
            principal,
            action,
            resource=resource_id,
            resource_type=resource_type,
            resource_id=resource_id,
        )
    except PublishError:
        return


async def _load_order(session, order_id: str, principal: Principal, rt: Runtime) -> Order:
    order = await session.get(Order, order_id)
    if order is not None and order.tenant_id != principal.tenant_id:
        await _audit(rt, principal, "cross_tenant.rejected", "order", order_id)
        raise HTTPException(404, "order not found")
    if order is None or order.tenant_id != principal.tenant_id or not _may_access(principal, order.customer_id):
        raise HTTPException(404, "order not found")
    return order


async def _load_return(session, return_id: str, principal: Principal) -> ReturnRequest:
    row = await session.scalar(select(ReturnRequest).where(ReturnRequest.id == return_id).with_for_update())
    if row is None or row.tenant_id != principal.tenant_id or not _may_access(principal, row.customer_id):
        raise HTTPException(404, "return not found")
    return row


@router.get("/orders")
async def list_orders(
    customer_id: str | None = None,
    principal: Principal = Depends(get_principal),
    rt: Runtime = Depends(get_runtime),
) -> list[dict]:
    target = customer_id or (None if principal.is_staff else principal.subject)
    if target is not None and not _may_access(principal, target):
        raise HTTPException(404, "customer not found")
    query = select(Order).where(Order.tenant_id == principal.tenant_id)
    if target is not None:
        query = query.where(Order.customer_id == target)
    async with rt.db.session() as session:
        return [_order(o) for o in await session.scalars(query.order_by(Order.id))]


@router.get("/orders/{order_id}")
async def get_order(
    order_id: str, principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)
) -> dict:
    async with rt.db.session() as session:
        viewed = _order(await _load_order(session, order_id, principal, rt))
    await _audit(rt, principal, "order.viewed", "order", order_id)
    return viewed


@router.post("/orders/{order_id}/returns", status_code=201)
async def create_return(
    order_id: str,
    body: ReturnBody,
    response: Response,
    request: Request,
    idempotency_key: str = Header(min_length=1, max_length=128),
    principal: Principal = Depends(get_principal),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    """A retry with the same Idempotency-Key returns the original request (200, not 201)."""
    async with rt.db.session() as session:
        await rt.db.lock_tenant(session, "returns", principal.tenant_id)
        order = await _load_order(session, order_id, principal, rt)
        if order.status != "delivered":
            raise HTTPException(409, "only delivered orders can be returned")
        if order.payment_status != "paid":
            raise HTTPException(409, "only paid orders can be returned")
        active = await session.scalar(
            select(ReturnRequest)
            .where(ReturnRequest.order_id == order.id, ReturnRequest.status.notin_(CLOSED_RETURNS))
            .with_for_update()
        )
        if active is not None:
            if active.idempotency_key == idempotency_key:
                response.status_code = 200
                return _return(active)
            raise HTTPException(409, "a return is already open for this order")
        request_id = f"RET-{new_id()[:8].upper()}"
        created = await rt.db.insert_ignore(
            session,
            ReturnRequest,
            {
                "id": request_id,
                "tenant_id": order.tenant_id,
                "order_id": order.id,
                "customer_id": order.customer_id,
                "idempotency_key": idempotency_key,
                "reason": body.reason,
                "status": "requested",
                "refund_amount": order.total,
                "decision_note": None,
                "created_at": utcnow(),
            },
        )
        row = await session.scalar(
            select(ReturnRequest).where(
                ReturnRequest.order_id == order.id, ReturnRequest.idempotency_key == idempotency_key
            )
        )
        if created:
            await _publish(
                rt, request, principal, EventType.RETURN_REQUESTED, idempotency_key,
                return_id=row.id, order_id=order.id, customer_id=order.customer_id,
                status="requested", reason=body.reason, amount=order.total,
            )  # fmt: skip
        else:
            response.status_code = 200
        return _return(row)


@router.get("/returns")
async def list_returns(principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)) -> list[dict]:
    query = select(ReturnRequest).where(ReturnRequest.tenant_id == principal.tenant_id)
    if not principal.is_staff or principal.role == ROLE_SERVICE:
        customer = principal.customer_id if principal.role == ROLE_SERVICE else principal.subject
        query = query.where(ReturnRequest.customer_id == customer)
    async with rt.db.session() as session:
        return [_return(r) for r in await session.scalars(query.order_by(ReturnRequest.created_at.desc()))]


@router.get("/returns/{return_id}")
async def get_return(
    return_id: str, principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)
) -> dict:
    async with rt.db.session() as session:
        return _return(await _load_return(session, return_id, principal))


@router.post("/returns/{return_id}/decision")
async def decide_return(
    return_id: str,
    body: DecisionBody,
    request: Request,
    principal: Principal = Depends(STAFF),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    target = "approved" if body.decision == "approve" else "rejected"
    event_type = EventType.RETURN_APPROVED if target == "approved" else EventType.RETURN_REJECTED
    async with rt.db.session() as session:
        await rt.db.lock_tenant(session, "returns", principal.tenant_id)
        row = await _load_return(session, return_id, principal)
        _move(row, target)
        row.decision_note = body.note or None
        await _publish(
            rt, request, principal, event_type, f"return:{row.id}:{target}",
            return_id=row.id, order_id=row.order_id, customer_id=row.customer_id, status=target, note=body.note,
        )  # fmt: skip
        return _return(row)


@router.post("/returns/{return_id}/receive")
async def receive_return(
    return_id: str,
    request: Request,
    principal: Principal = Depends(STAFF),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    async with rt.db.session() as session:
        await rt.db.lock_tenant(session, "returns", principal.tenant_id)
        row = await _load_return(session, return_id, principal)
        _move(row, "item_received")
        await _publish(
            rt, request, principal, EventType.RETURN_ITEM_RECEIVED, f"return:{row.id}:item_received",
            return_id=row.id, order_id=row.order_id, customer_id=row.customer_id, status="item_received",
        )  # fmt: skip
        return _return(row)


@router.post("/returns/{return_id}/cancel")
async def cancel_return(
    return_id: str,
    request: Request,
    principal: Principal = Depends(get_principal),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    async with rt.db.session() as session:
        await rt.db.lock_tenant(session, "returns", principal.tenant_id)
        row = await _load_return(session, return_id, principal)
        _move(row, "cancelled")
        await _publish(
            rt, request, principal, EventType.RETURN_CANCELLED, f"return:{row.id}:cancelled",
            return_id=row.id, order_id=row.order_id, customer_id=row.customer_id, status="cancelled",
        )  # fmt: skip
        return _return(row)


@router.post("/returns/{return_id}/refunds", status_code=201)
async def create_refund(
    return_id: str,
    response: Response,
    request: Request,
    idempotency_key: str = Header(min_length=1, max_length=128),
    principal: Principal = Depends(get_principal),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    """The same Idempotency-Key returns the original refund. A second key is rejected."""
    async with rt.db.session() as session:
        await rt.db.lock_tenant(session, "refunds", principal.tenant_id)
        entry = await _load_return(session, return_id, principal)
        existing = await session.scalar(select(Refund).where(Refund.return_id == entry.id).with_for_update())
        if existing is not None:
            if existing.idempotency_key == idempotency_key:
                response.status_code = 200
                return _refund(existing)
            raise HTTPException(409, "a refund already exists for this return")
        if entry.status not in REFUNDABLE:
            raise HTTPException(409, f"a return in status {entry.status} cannot be refunded")
        refund_id = f"RFD-{new_id()[:8].upper()}"
        created = await rt.db.insert_ignore(
            session,
            Refund,
            {
                "id": refund_id,
                "tenant_id": entry.tenant_id,
                "return_id": entry.id,
                "order_id": entry.order_id,
                "customer_id": entry.customer_id,
                "idempotency_key": idempotency_key,
                "amount": entry.refund_amount,
                "status": "pending",
                "created_at": utcnow(),
            },
        )
        row = await session.scalar(
            select(Refund).where(Refund.return_id == entry.id, Refund.idempotency_key == idempotency_key)
        )
        if not created:
            response.status_code = 200
            return _refund(row)
        _move(entry, "refund_pending")
        await _publish(
            rt, request, principal, EventType.REFUND_CREATED, idempotency_key,
            refund_id=row.id, return_id=entry.id, order_id=entry.order_id,
            customer_id=entry.customer_id, status="pending", amount=row.amount,
        )  # fmt: skip
        return _refund(row)


@router.get("/refunds")
async def list_refunds(principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)) -> list[dict]:
    query = select(Refund).where(Refund.tenant_id == principal.tenant_id)
    if not principal.is_staff or principal.role == ROLE_SERVICE:
        customer = principal.customer_id if principal.role == ROLE_SERVICE else principal.subject
        query = query.where(Refund.customer_id == customer)
    async with rt.db.session() as session:
        return [_refund(row) for row in await session.scalars(query.order_by(Refund.created_at.desc()))]


@router.get("/refunds/{refund_id}")
async def get_refund(
    refund_id: str, principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)
) -> dict:
    async with rt.db.session() as session:
        row = await session.get(Refund, refund_id)
        if row is None or row.tenant_id != principal.tenant_id or not _may_access(principal, row.customer_id):
            raise HTTPException(404, "refund not found")
        return _refund(row)


@router.post("/refunds/{refund_id}/complete")
async def complete_refund(
    refund_id: str,
    request: Request,
    principal: Principal = Depends(STAFF),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    async with rt.db.session() as session:
        await rt.db.lock_tenant(session, "refunds", principal.tenant_id)
        row = await session.scalar(select(Refund).where(Refund.id == refund_id).with_for_update())
        if row is None or row.tenant_id != principal.tenant_id:
            raise HTTPException(404, "refund not found")
        if row.status == "completed":
            return _refund(row)
        entry = await _load_return(session, row.return_id, principal)
        row.status = "completed"
        _move(entry, "refunded")
        await _publish(
            rt, request, principal, EventType.REFUND_COMPLETED, f"refund:{row.id}:completed",
            refund_id=row.id, return_id=entry.id, order_id=entry.order_id,
            customer_id=entry.customer_id, status="completed", amount=row.amount,
        )  # fmt: skip
        return _refund(row)


def create_app(runtime: Runtime | None = None) -> FastAPI:
    settings = ServiceSettings(service_name="order-service")

    async def setup(app: FastAPI, rt: Runtime) -> None:
        await rt.db.create_schema(Base)
        # create_all never adds a column to a table that already exists. decision_note arrived
        # after the first order database, and a missing column makes every return request fail.
        if rt.db.dialect == "postgresql":
            async with rt.db.engine.begin() as conn:
                await conn.execute(text(
                    "ALTER TABLE return_requests ADD COLUMN IF NOT EXISTS decision_note VARCHAR(512)"
                ))
        consumer = CommerceConsumer(rt)
        app.state.consumer = consumer
        rt.add_consumer([COMMERCE_EVENTS], GROUP, consumer.handle_event, dedupe=False)
        if settings.seed_demo_data:
            async with rt.db.session() as session:
                for oid, tenant, customer, status, total, payment, tracking, eta, items in DEMO_ORDERS:
                    await rt.db.insert_ignore(
                        session,
                        Order,
                        {
                            "id": oid, "tenant_id": tenant, "customer_id": customer, "status": status,
                            "total": total, "payment_status": payment, "tracking_number": tracking,
                            "estimated_delivery": eta, "items": items,
                        },
                    )  # fmt: skip

    app = create_service_app("EngageHub Order Service", settings, runtime=runtime, kafka=True, db=True, setup=setup)
    app.include_router(router)
    return app
