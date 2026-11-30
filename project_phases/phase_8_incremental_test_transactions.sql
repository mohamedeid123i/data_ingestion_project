-- Phase 8: transactions for incremental loading and backfilling
-- Execute the sections in order from DBeaver.
-- Do not run the whole file at once: some sections are intentionally failing tests.

-- ============================================================
-- STEP 0: Check the baseline before changing anything
-- ============================================================
SELECT order_id, order_date, status, total_amount, updated_at
FROM ecommerce.orders
ORDER BY order_id;

-- Save the current maximum cursor value.
SELECT MAX(updated_at) AS current_cursor
FROM ecommerce.orders;


-- ============================================================
-- STEP 1: A valid new order with an old business date
-- Expected: incremental loading should INSERT it because updated_at is new.
-- ============================================================
BEGIN;

INSERT INTO ecommerce.orders
    (order_id, customer_id, order_date, status, total_amount, created_at, updated_at)
VALUES
    (1004, 1, '2025-01-02T09:00:00Z', 'pending', 45.00, NOW(), NOW());

INSERT INTO ecommerce.order_items
    (order_item_id, order_id, product_id, quantity, unit_price, line_amount, created_at, updated_at)
VALUES
    (5005, 1004, 104, 1, 45.00, 45.00, NOW(), NOW());

COMMIT;


-- ============================================================
-- STEP 2: Update an old order with a new updated_at
-- Expected: incremental loading should UPDATE order 1001.
-- ============================================================
BEGIN;

UPDATE ecommerce.orders
SET status = 'refunded',
    updated_at = NOW()
WHERE order_id = 1001;

COMMIT;


-- ============================================================
-- STEP 3: Update a product price
-- Expected: product 104 should be extracted as changed.
-- Note: historical order_items.unit_price remains unchanged intentionally.
-- ============================================================
BEGIN;

UPDATE ecommerce.products
SET price = 50.00,
    updated_at = NOW()
WHERE product_id = 104;

COMMIT;


-- ============================================================
-- STEP 4: Record with an old updated_at after the cursor moves
-- Run this only AFTER the first incremental pipeline run.
-- Expected: normal incremental loading should MISS this update.
-- Backfill must capture it later.
-- ============================================================
BEGIN;

UPDATE ecommerce.orders
SET status = 'cancelled',
    updated_at = '2025-01-05T09:00:00Z'
WHERE order_id = 1002;

COMMIT;


-- ============================================================
-- STEP 5: Same value, but updated_at does not move
-- Expected: a cursor based on updated_at should not treat this as a new change.
-- ============================================================
BEGIN;

UPDATE ecommerce.orders
SET status = status
WHERE order_id = 1003;

COMMIT;


-- ============================================================
-- STEP 6: Intentional duplicate Primary Key failure
-- Expected: PostgreSQL rejects the INSERT.
-- Run separately. ROLLBACK keeps the database unchanged if needed.
-- ============================================================
BEGIN;

INSERT INTO ecommerce.orders
    (order_id, customer_id, order_date, status, total_amount, created_at, updated_at)
VALUES
    (1001, 1, NOW(), 'duplicate-test', 1.00, NOW(), NOW());

ROLLBACK;


-- ============================================================
-- STEP 7: Intentional Foreign Key / NOT NULL failure
-- Expected: PostgreSQL rejects the update because customer_id is required.
-- Run separately.
-- ============================================================
BEGIN;

UPDATE ecommerce.orders
SET customer_id = NULL,
    updated_at = NOW()
WHERE order_id = 1003;

ROLLBACK;


-- ============================================================
-- STEP 8: Intentional amount mismatch
-- Expected: the data-quality amount check should fail.
-- Restore the correct value after observing the failure.
-- ============================================================
BEGIN;

UPDATE ecommerce.orders
SET total_amount = 999.00,
    updated_at = NOW()
WHERE order_id = 1004;

COMMIT;

-- Restore the correct total before continuing with other tests.
UPDATE ecommerce.orders
SET total_amount = 45.00,
    updated_at = NOW()
WHERE order_id = 1004;


-- ============================================================
-- STEP 9: Optional hard-delete test
-- Expected: updated_at incremental extraction cannot detect this delete.
-- CDC can detect it later.
-- ============================================================
BEGIN;

DELETE FROM ecommerce.order_items
WHERE order_id = 1004;

DELETE FROM ecommerce.orders
WHERE order_id = 1004;

COMMIT;
