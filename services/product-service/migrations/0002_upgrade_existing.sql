-- Bring a products table created by an older build up to the baseline, then create every index.
-- Idempotent: on a database created by 0001 the statements below change nothing.

-- products.visible was added after the first release. create_all never alters an existing table,
-- so a database from an older build had no such column and the service could not start.
-- Existing rows become visible, which is how they behaved before the column existed.
ALTER TABLE products ADD COLUMN IF NOT EXISTS visible BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE products ALTER COLUMN visible SET DEFAULT TRUE;

-- Indexes (scripts/db/render_baseline.py --indexes), including the tenant-scoped ones.
CREATE INDEX IF NOT EXISTS ix_processed_events_tenant_id ON processed_events (tenant_id);
CREATE INDEX IF NOT EXISTS ix_products_tenant_id ON products (tenant_id);
