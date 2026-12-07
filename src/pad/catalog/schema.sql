CREATE SCHEMA IF NOT EXISTS catalog;

CREATE TABLE IF NOT EXISTS catalog.products (
    sku         text    PRIMARY KEY,
    name        text    NOT NULL,
    price_cents integer NOT NULL,
    available   boolean NOT NULL DEFAULT true
);

INSERT INTO catalog.products (sku, name, price_cents, available) VALUES
    ('SKU-RED-MUG', 'Red mug', 1299, true),
    ('SKU-TEA', 'Green tea', 499, true),
    ('SKU-COFFEE', 'Coffee beans', 899, true),
    ('SKU-PLATE', 'Plate', 1599, true),
    ('SKU-DISCONTINUED', 'Old item', 100, false)
ON CONFLICT (sku) DO NOTHING;

-- bulk catalogue for load tests: SKU-00001 .. SKU-05000
INSERT INTO catalog.products (sku, name, price_cents)
SELECT 'SKU-' || lpad(i::text, 5, '0'), 'Product ' || i, 100 + (i * 37) % 9900
FROM generate_series(1, 5000) AS i
ON CONFLICT (sku) DO NOTHING;
