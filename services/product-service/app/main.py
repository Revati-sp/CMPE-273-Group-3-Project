"""Product service: per-tenant catalogue, search and recommendations."""

from pathlib import Path

from engagehub_common.auth import ROLE_ADMIN, ROLE_AGENT, Principal, get_principal, require_roles
from engagehub_common.commerce import PRODUCT_EVENTS, commerce_event
from engagehub_common.config import ServiceSettings
from engagehub_common.events import EventEnvelope, EventType, new_id
from engagehub_common.messaging.bus import PublishError, Record
from engagehub_common.messaging.consumer import NonRetryableError
from engagehub_common.service import Runtime, create_service_app, get_runtime
from engagehub_common.topics import COMMERCE_EVENTS
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Float, Integer, String, func, or_, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

router = APIRouter()
GROUP = "product-catalog"
CATALOG_ROLES = require_roles(ROLE_AGENT, ROLE_ADMIN)

DEMO_PRODUCTS = (
    (
        "acme-tent-2p",
        "acme",
        "Trailhead 2-Person Tent",
        "camping",
        189.0,
        14,
        4.6,
        "Lightweight three-season tent.",
        True,
    ),
    ("acme-tent-4p", "acme", "Basecamp 4-Person Tent", "camping", 329.0, 6, 4.4, "Roomy tent for family trips.", True),
    (
        "acme-bag-20",
        "acme",
        "Ridgeline 20F Sleeping Bag",
        "camping",
        129.0,
        22,
        4.7,
        "Warm down-blend sleeping bag.",
        True,
    ),
    (
        "acme-boots",
        "acme",
        "Summit Hiking Boots",
        "footwear",
        149.0,
        30,
        4.8,
        "Waterproof boots with ankle support.",
        True,
    ),
    ("acme-pack-45", "acme", "Switchback 45L Backpack", "packs", 159.0, 0, 4.5, "Ventilated overnight backpack.", True),
    ("acme-jacket", "acme", "Stormline Rain Jacket", "apparel", 99.0, 40, 4.3, "Packable waterproof jacket.", True),
    ("acme-internal-kit", "acme", "Staff Sample Kit", "internal", 10.0, 4, 1.0, "Not sold to customers.", False),
    (
        "globex-phones",
        "globex",
        "Aurora Noise-Cancelling Headphones",
        "audio",
        249.0,
        18,
        4.7,
        "40-hour battery life.",
        True,
    ),
    (
        "globex-speaker",
        "globex",
        "Pulse Bluetooth Speaker",
        "audio",
        79.0,
        55,
        4.4,
        "Waterproof portable speaker.",
        True,
    ),
    ("globex-laptop", "globex", "Vertex 14 Laptop", "computers", 1099.0, 9, 4.6, "14-inch ultralight laptop.", True),
    (
        "globex-camera",
        "globex",
        "Lumen Mirrorless Camera",
        "cameras",
        849.0,
        5,
        4.5,
        "24MP camera with 4K video.",
        True,
    ),
    ("globex-phone", "globex", "Nova X Phone", "phones", 699.0, 25, 4.2, "6.5-inch OLED smartphone.", True),
    (
        "globex-hub",
        "globex",
        "Halo Smart Home Hub",
        "smart-home",
        129.0,
        33,
        4.1,
        "Controls lights, locks and more.",
        True,
    ),
    ("globex-internal-kit", "globex", "Staff Demo Unit", "internal", 10.0, 4, 1.0, "Not sold to customers.", False),
)


class Base(DeclarativeBase):
    pass


class Product(Base):
    __tablename__ = "products"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    name: Mapped[str] = mapped_column(String(128))
    category: Mapped[str] = mapped_column(String(64))
    price: Mapped[float] = mapped_column(Float)
    stock: Mapped[int] = mapped_column(Integer)
    rating: Mapped[float] = mapped_column(Float)
    description: Mapped[str] = mapped_column(String(512))
    visible: Mapped[bool] = mapped_column(Boolean, default=True)


class ProcessedEvent(Base):
    """One row per commerce event this service has applied. A redelivery inserts nothing."""

    __tablename__ = "processed_events"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    event_type: Mapped[str] = mapped_column(String(64))


class ProductBody(BaseModel):
    id: str | None = Field(default=None, max_length=64, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
    name: str = Field(min_length=1, max_length=128)
    category: str = Field(min_length=1, max_length=64)
    price: float = Field(ge=0)
    stock: int = Field(ge=0)
    description: str = Field(default="", max_length=512)
    rating: float = Field(default=0, ge=0, le=5)
    visible: bool = True


class ProductPatch(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    category: str | None = Field(default=None, min_length=1, max_length=64)
    price: float | None = Field(default=None, ge=0)
    description: str | None = Field(default=None, max_length=512)
    rating: float | None = Field(default=None, ge=0, le=5)
    visible: bool | None = None


class InventoryBody(BaseModel):
    stock: int = Field(ge=0)


def _sees_hidden(principal: Principal) -> bool:
    return principal.role in (ROLE_AGENT, ROLE_ADMIN)


def _public(p: Product) -> dict:
    return {
        "id": p.id,
        "name": p.name,
        "category": p.category,
        "price": p.price,
        "stock": p.stock,
        "available": p.stock > 0,
        "rating": p.rating,
        "description": p.description,
        "visible": p.visible,
    }


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _scoped(principal: Principal):
    query = select(Product).where(Product.tenant_id == principal.tenant_id)
    if not _sees_hidden(principal):
        query = query.where(Product.visible.is_(True))
    return query


class CatalogConsumer:
    """Applies product events once. Delivery is at-least-once; the receipt row makes it idempotent."""

    def __init__(self, rt: Runtime) -> None:
        self.rt = rt
        self.applied = 0

    async def handle_event(self, event: EventEnvelope, _record: Record) -> None:
        if event.event_type not in PRODUCT_EVENTS:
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


def _publish(rt: Runtime, event: EventEnvelope):
    return rt.producer.publish(COMMERCE_EVENTS, event)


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


async def _load(session, product_id: str, principal: Principal, rt: Runtime) -> Product:
    product = await session.get(Product, product_id)
    if product is not None and product.tenant_id != principal.tenant_id:
        await _audit(rt, principal, "cross_tenant.rejected", "product", product_id)
        raise HTTPException(404, "product not found")
    if product is None or product.tenant_id != principal.tenant_id:
        raise HTTPException(404, "product not found")
    if not product.visible and not _sees_hidden(principal):
        raise HTTPException(404, "product not found")
    return product


@router.get("/products")
async def search_products(
    response: Response,
    q: str = Query(default="", max_length=100),
    category: str | None = None,
    max_price: float | None = Query(default=None, ge=0),
    min_price: float | None = Query(default=None, ge=0),
    in_stock: bool | None = None,
    sort: str = Query(default="rating", pattern="^(rating|price|name)$"),
    direction: str = Query(default="desc", pattern="^(asc|desc)$"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    principal: Principal = Depends(get_principal),
    rt: Runtime = Depends(get_runtime),
) -> list[dict]:
    query = _scoped(principal)
    if q:
        pattern = f"%{_escape_like(q)}%"
        query = query.where(
            or_(
                Product.name.ilike(pattern, escape="\\"),
                Product.description.ilike(pattern, escape="\\"),
                Product.category.ilike(pattern, escape="\\"),
            )
        )
    if category:
        query = query.where(Product.category == category)
    if max_price is not None:
        query = query.where(Product.price <= max_price)
    if min_price is not None:
        query = query.where(Product.price >= min_price)
    if in_stock is True:
        query = query.where(Product.stock > 0)
    elif in_stock is False:
        query = query.where(Product.stock <= 0)
    column = {"rating": Product.rating, "price": Product.price, "name": Product.name}[sort]
    ordering = column.asc() if direction == "asc" else column.desc()
    async with rt.db.session() as session:
        total = await session.scalar(select(func.count()).select_from(query.subquery()))
        rows = await session.scalars(query.order_by(ordering, Product.id).limit(limit).offset(offset))
        response.headers["X-Total-Count"] = str(total or 0)
        return [_public(p) for p in rows]


@router.get("/products/categories")
async def categories(principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)) -> list[dict]:
    filters = [Product.tenant_id == principal.tenant_id]
    if not _sees_hidden(principal):
        filters.append(Product.visible.is_(True))
    query = select(Product.category, func.count()).where(*filters).group_by(Product.category).order_by(Product.category)
    async with rt.db.session() as session:
        return [{"category": name, "count": count} for name, count in (await session.execute(query)).all()]


@router.get("/products/recommendations")
async def recommendations(
    max_price: float | None = Query(default=None, ge=0),
    limit: int = Query(default=3, le=20),
    principal: Principal = Depends(get_principal),
    rt: Runtime = Depends(get_runtime),
) -> list[dict]:
    """Top-rated visible items in stock. Hidden staff products are never recommended."""
    query = _scoped(principal).where(Product.stock > 0, Product.visible.is_(True))
    if max_price is not None:
        query = query.where(Product.price <= max_price)
    async with rt.db.session() as session:
        rows = await session.scalars(query.order_by(Product.rating.desc(), Product.id).limit(limit))
        return [_public(p) for p in rows]


@router.post("/products", status_code=201)
async def create_product(
    body: ProductBody,
    request: Request,
    principal: Principal = Depends(CATALOG_ROLES),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    product_id = body.id or f"{principal.tenant_id}-{new_id()[:8]}"
    async with rt.db.session() as session:
        if await session.get(Product, product_id) is not None:
            raise HTTPException(409, "product id already exists")
        product = Product(
            id=product_id,
            tenant_id=principal.tenant_id,
            name=body.name,
            category=body.category,
            price=body.price,
            stock=body.stock,
            rating=body.rating,
            description=body.description,
            visible=body.visible,
        )
        session.add(product)
        await session.flush()
        await _publish(
            rt,
            commerce_event(
                event_type=EventType.PRODUCT_CREATED,
                tenant_id=principal.tenant_id,
                correlation_id=request.state.correlation_id,
                producer_service=rt.settings.service_name,
                idempotency_key=f"product:{product_id}:created",
                payload={"product_id": product_id, "name": body.name, "price": body.price, "stock": body.stock},
            ),
        )
        return _public(product)


@router.get("/products/{product_id}")
async def get_product(
    product_id: str, principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)
) -> dict:
    async with rt.db.session() as session:
        product = await _load(session, product_id, principal, rt)
        viewed = _public(product)
    await _audit(rt, principal, "product.viewed", "product", product_id)
    return viewed


@router.get("/products/{product_id}/availability")
async def availability(
    product_id: str, principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)
) -> dict:
    async with rt.db.session() as session:
        product = await _load(session, product_id, principal, rt)
        return {"id": product.id, "available": product.stock > 0, "stock": product.stock, "price": product.price}


@router.patch("/products/{product_id}")
async def update_product(
    product_id: str,
    body: ProductPatch,
    request: Request,
    principal: Principal = Depends(CATALOG_ROLES),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    changes = body.model_dump(exclude_unset=True)
    if not changes:
        raise HTTPException(422, "no fields to update")
    async with rt.db.session() as session:
        product = await _load(session, product_id, principal, rt)
        for name, value in changes.items():
            setattr(product, name, value)
        await session.flush()
        fingerprint = "|".join(f"{name}={changes[name]}" for name in sorted(changes))
        await _publish(
            rt,
            commerce_event(
                event_type=EventType.PRODUCT_UPDATED,
                tenant_id=principal.tenant_id,
                correlation_id=request.state.correlation_id,
                producer_service=rt.settings.service_name,
                idempotency_key=f"product:{product_id}:updated:{fingerprint}",
                payload={"product_id": product_id, "changes": changes},
            ),
        )
        return _public(product)


@router.post("/products/{product_id}/inventory")
async def update_inventory(
    product_id: str,
    body: InventoryBody,
    request: Request,
    principal: Principal = Depends(CATALOG_ROLES),
    rt: Runtime = Depends(get_runtime),
) -> dict:
    async with rt.db.session() as session:
        product = await _load(session, product_id, principal, rt)
        previous = product.stock
        if previous == body.stock:
            return _public(product)
        product.stock = body.stock
        await session.flush()
        await _publish(
            rt,
            commerce_event(
                event_type=EventType.PRODUCT_INVENTORY_UPDATED,
                tenant_id=principal.tenant_id,
                correlation_id=request.state.correlation_id,
                producer_service=rt.settings.service_name,
                idempotency_key=f"product:{product_id}:inventory:{body.stock}",
                payload={"product_id": product_id, "stock": body.stock, "previous_stock": previous},
            ),
        )
        return _public(product)


MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"


def create_app(runtime: Runtime | None = None) -> FastAPI:
    settings = ServiceSettings(service_name="product-service")

    async def setup(app: FastAPI, rt: Runtime) -> None:
        await rt.db.migrate(MIGRATIONS, Base)  # versioned SQL on PostgreSQL; the models on SQLite
        consumer = CatalogConsumer(rt)
        app.state.consumer = consumer
        rt.add_consumer([COMMERCE_EVENTS], GROUP, consumer.handle_event, dedupe=False)
        if settings.seed_demo_data:
            async with rt.db.session() as session:
                for pid, tenant, name, category, price, stock, rating, description, visible in DEMO_PRODUCTS:
                    await rt.db.insert_ignore(
                        session,
                        Product,
                        {
                            "id": pid, "tenant_id": tenant, "name": name, "category": category, "price": price,
                            "stock": stock, "rating": rating, "description": description, "visible": visible,
                        },
                    )  # fmt: skip

    app = create_service_app("EngageHub Product Service", settings, runtime=runtime, kafka=True, db=True, setup=setup)
    app.include_router(router)
    return app
