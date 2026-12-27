# pg_trickle Playground

A one-command Docker environment for exploring pg_trickle with pre-loaded
sample data. No installation or configuration required.

## Quick Start

```bash
docker compose up -d
```

This starts PostgreSQL 18 with pg_trickle pre-installed, creates sample tables,
and sets up stream tables that demonstrate key features.

Connect:

```bash
psql postgresql://postgres:playground@localhost:5432/playground
```

## What's Inside

The seed script (`seed.sql`) creates:

### Base Tables

| Table | Description |
|-------|-------------|
| `products` | Product catalog with categories and prices |
| `orders` | Order line items with quantities and timestamps |
| `customers` | Customer profiles with regions |

### Stream Tables

| Stream Table | Query | Demonstrates |
|--------------|-------|-------------|
| `sales_by_region` | `SUM(quantity * price)` grouped by region | Basic aggregate with DIFFERENTIAL mode |
| `top_products` | `SUM(quantity)` ranked by category | Window function (`RANK()`) |
| `customer_lifetime_value` | Revenue + order count per customer | Multi-table join + aggregates |
| `daily_revenue` | Revenue per day | Time-series aggregation |
| `active_products` | Products with orders | EXISTS subquery |

## Try It

After starting the playground, try these exercises:

### 1. Watch an INSERT propagate

```sql
-- Check current state
SELECT region, order_count, total_revenue FROM sales_by_region ORDER BY region;

-- Insert a new order
INSERT INTO orders (customer_id, product_id, quantity, order_date)
VALUES (1, 1, 10, CURRENT_DATE);

-- Refresh now to see the result even if the scheduler has not run yet.
SELECT pgtrickle.refresh_stream_table('sales_by_region');
SELECT region, order_count, total_revenue FROM sales_by_region ORDER BY region;
```

### 2. Inspect how pg_trickle works

```sql
-- Overall health
SELECT * FROM pgtrickle.health_check();

-- Status of all stream tables
SELECT name, status, refresh_mode, staleness
FROM pgtrickle.pgt_status()
ORDER BY name;

-- Recent refresh activity
SELECT start_time, stream_table, action, status, duration_ms
FROM pgtrickle.refresh_timeline(10);

-- See the delta SQL for a stream table
SELECT pgtrickle.explain_st('sales_by_region');

-- CDC pipeline health
SELECT * FROM pgtrickle.change_buffer_sizes();
```

### 3. Try an UPDATE and DELETE

```sql
-- Update a product price
UPDATE products SET price = 99.99 WHERE name = 'Widget';

SELECT pgtrickle.refresh_stream_table('customer_lifetime_value');
SELECT name, order_count, total_revenue
FROM customer_lifetime_value ORDER BY total_revenue DESC LIMIT 5;

-- Delete a customer's orders
DELETE FROM orders WHERE customer_id = 3;

-- Stream tables update to reflect the removal
SELECT pgtrickle.refresh_stream_table('sales_by_region');
SELECT region, order_count, total_revenue FROM sales_by_region ORDER BY region;
```

### 4. Create your own stream table

Each order joins to one customer and one product, so the seeded
`customer_lifetime_value` counts orders with `COUNT(*)`. Here a customer can
buy several products in one category. Counting each buyer once requires
`DISTINCT`, which uses a full refresh for this join.

```sql
SELECT pgtrickle.create_stream_table(
    name     => 'my_experiment',
    query    => $$
        SELECT p.category,
               COUNT(DISTINCT o.customer_id) AS unique_buyers,
               SUM(o.quantity) AS total_units
        FROM orders o
        JOIN products p ON p.id = o.product_id
        GROUP BY p.category
        HAVING SUM(o.quantity) > 5
    $$,
    schedule => '2s',
    refresh_mode => 'FULL'
);

SELECT category, unique_buyers, total_units FROM my_experiment;
```

## Tear Down

```bash
docker compose down -v
```

## Next Steps

- [Getting Started Guide](../docs/GETTING_STARTED.md) — full tutorial with org-chart example
- [SQL Reference](../docs/SQL_REFERENCE.md) — all functions and configuration
- [Patterns](../docs/PATTERNS.md) — best-practice patterns for production use
