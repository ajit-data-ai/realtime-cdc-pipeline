-- Source database schema for CDC demo

CREATE TABLE IF NOT EXISTS orders (
    order_id     SERIAL PRIMARY KEY,
    customer_id  INTEGER NOT NULL,
    product_id   INTEGER NOT NULL,
    quantity     INTEGER NOT NULL,
    unit_price   NUMERIC(10, 2) NOT NULL,
    status       VARCHAR(20) NOT NULL DEFAULT 'pending',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id  SERIAL PRIMARY KEY,
    email        VARCHAR(255) UNIQUE NOT NULL,
    full_name    VARCHAR(255) NOT NULL,
    country      VARCHAR(100),
    tier         VARCHAR(20) DEFAULT 'standard',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS products (
    product_id   SERIAL PRIMARY KEY,
    sku          VARCHAR(100) UNIQUE NOT NULL,
    name         VARCHAR(255) NOT NULL,
    category     VARCHAR(100),
    unit_cost    NUMERIC(10, 2),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Enable logical replication for these tables
ALTER TABLE orders    REPLICA IDENTITY FULL;
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE products  REPLICA IDENTITY FULL;

-- Seed data
INSERT INTO customers (email, full_name, country, tier) VALUES
  ('alice@example.com', 'Alice Chen', 'US', 'premium'),
  ('bob@example.com', 'Bob Patel', 'IN', 'standard'),
  ('carol@example.com', 'Carol Smith', 'GB', 'premium');

INSERT INTO products (sku, name, category, unit_cost) VALUES
  ('SKU-001', 'Wireless Headphones', 'Electronics', 45.00),
  ('SKU-002', 'Mechanical Keyboard', 'Electronics', 75.00),
  ('SKU-003', 'Standing Desk Mat', 'Office', 25.00);

INSERT INTO orders (customer_id, product_id, quantity, unit_price, status) VALUES
  (1, 1, 2, 89.99, 'completed'),
  (2, 2, 1, 149.99, 'processing'),
  (3, 3, 3, 39.99, 'completed');
