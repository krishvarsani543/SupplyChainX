-- =============================================================================
-- SupplyChainX — Foreign Keys, Constraints, Indexes & Views (PHASE 2 & 5)
-- Target Engine: PostgreSQL 14+
-- Run AFTER database/schema.sql (and optionally indexes/MV refresh after load).
-- =============================================================================

BEGIN;

-- =============================================================================
-- 1. COMPOSITE UNIQUE CONSTRAINTS (Required Targets for Composite FKs / Keys)
-- =============================================================================

ALTER TABLE core.dataset_category_map
    ADD CONSTRAINT uq_core_dataset_category_map
    UNIQUE (source_system_code, source_category_name);

CREATE UNIQUE INDEX IF NOT EXISTS uq_core_canonical_locations
    ON core.canonical_locations (city_name, COALESCE(state_code, ''), country_name);

ALTER TABLE core.dataset_location_map
    ADD CONSTRAINT uq_core_dataset_location_map
    UNIQUE (source_system_code, location_role, source_location_value);

ALTER TABLE core.dataco_access_log_product_map
    ADD CONSTRAINT uq_core_dataco_access_log_map
    UNIQUE (product_name_norm, category_norm, department_norm);

ALTER TABLE co.sales_order_lines
    ADD CONSTRAINT uq_co_sales_order_lines_number
    UNIQUE (sales_order_id, line_number);

ALTER TABLE vp.vendor_name_aliases
    ADD CONSTRAINT uq_vp_vendor_name_aliases
    UNIQUE (vendor_number, raw_vendor_name, source_file);

ALTER TABLE vp.purchase_orders
    ADD CONSTRAINT uq_vp_purchase_orders_po_vendor
    UNIQUE (po_number, vendor_number);

-- =============================================================================
-- 2. FOREIGN KEY CONSTRAINTS
-- =============================================================================

-- --- core ---
ALTER TABLE core.dataset_category_map
    ADD CONSTRAINT fk_core_catmap_source
    FOREIGN KEY (source_system_code) REFERENCES core.source_systems (source_system_code);

ALTER TABLE core.dataset_category_map
    ADD CONSTRAINT fk_core_catmap_canonical
    FOREIGN KEY (canonical_category_id) REFERENCES core.canonical_categories (canonical_category_id);

ALTER TABLE core.dataset_location_map
    ADD CONSTRAINT fk_core_locmap_source
    FOREIGN KEY (source_system_code) REFERENCES core.source_systems (source_system_code);

ALTER TABLE core.dataset_location_map
    ADD CONSTRAINT fk_core_locmap_canonical
    FOREIGN KEY (canonical_location_id) REFERENCES core.canonical_locations (canonical_location_id);

ALTER TABLE core.dataco_access_log_product_map
    ADD CONSTRAINT fk_core_dclogmap_product
    FOREIGN KEY (product_card_id) REFERENCES dataco.products (product_card_id);

ALTER TABLE core.dataco_access_log_product_map
    ADD CONSTRAINT fk_core_dclogmap_category
    FOREIGN KEY (category_id) REFERENCES dataco.categories (category_id);

ALTER TABLE core.dataco_access_log_product_map
    ADD CONSTRAINT fk_core_dclogmap_department
    FOREIGN KEY (department_id) REFERENCES dataco.departments (department_id);

-- --- co (Customer_Orders) ---
ALTER TABLE co.customers
    ADD CONSTRAINT fk_co_customers_warehouse
    FOREIGN KEY (warehouse_id) REFERENCES co.warehouses (warehouse_id);

ALTER TABLE co.sales_orders
    ADD CONSTRAINT fk_co_sales_orders_customer
    FOREIGN KEY (customer_id) REFERENCES co.customers (customer_id);

ALTER TABLE co.sales_orders
    ADD CONSTRAINT fk_co_sales_orders_warehouse
    FOREIGN KEY (warehouse_id) REFERENCES co.warehouses (warehouse_id);

ALTER TABLE co.sales_order_lines
    ADD CONSTRAINT fk_co_sol_order
    FOREIGN KEY (sales_order_id) REFERENCES co.sales_orders (sales_order_id);

ALTER TABLE co.sales_order_lines
    ADD CONSTRAINT fk_co_sol_product
    FOREIGN KEY (product_id) REFERENCES co.products (product_id);

ALTER TABLE co.outbound_shipments
    ADD CONSTRAINT fk_co_ship_order
    FOREIGN KEY (sales_order_id) REFERENCES co.sales_orders (sales_order_id);

ALTER TABLE co.outbound_shipments
    ADD CONSTRAINT fk_co_ship_warehouse
    FOREIGN KEY (warehouse_id) REFERENCES co.warehouses (warehouse_id);

ALTER TABLE co.outbound_shipments
    ADD CONSTRAINT fk_co_ship_carrier
    FOREIGN KEY (carrier_id) REFERENCES co.carriers (carrier_id);

ALTER TABLE co.outbound_shipment_lines
    ADD CONSTRAINT fk_co_shiplines_ship
    FOREIGN KEY (outbound_shipment_id) REFERENCES co.outbound_shipments (outbound_shipment_id);

ALTER TABLE co.outbound_shipment_lines
    ADD CONSTRAINT fk_co_shiplines_sol
    FOREIGN KEY (sales_order_line_id) REFERENCES co.sales_order_lines (sales_order_line_id);

ALTER TABLE co.outbound_shipment_lines
    ADD CONSTRAINT fk_co_shiplines_product
    FOREIGN KEY (product_id) REFERENCES co.products (product_id);

ALTER TABLE co.returns
    ADD CONSTRAINT fk_co_returns_shipline
    FOREIGN KEY (outbound_shipment_line_id) REFERENCES co.outbound_shipment_lines (outbound_shipment_line_id);

ALTER TABLE co.returns
    ADD CONSTRAINT fk_co_returns_customer
    FOREIGN KEY (customer_id) REFERENCES co.customers (customer_id);

ALTER TABLE co.returns
    ADD CONSTRAINT fk_co_returns_product
    FOREIGN KEY (product_id) REFERENCES co.products (product_id);

-- --- dataco (DataCo) ---
ALTER TABLE dataco.categories
    ADD CONSTRAINT fk_dataco_cat_dept
    FOREIGN KEY (department_id) REFERENCES dataco.departments (department_id);

ALTER TABLE dataco.products
    ADD CONSTRAINT fk_dataco_prod_cat
    FOREIGN KEY (category_id) REFERENCES dataco.categories (category_id);

ALTER TABLE dataco.orders
    ADD CONSTRAINT fk_dataco_orders_customer
    FOREIGN KEY (customer_id) REFERENCES dataco.customers (customer_id);

ALTER TABLE dataco.order_items
    ADD CONSTRAINT fk_dataco_items_order
    FOREIGN KEY (order_id) REFERENCES dataco.orders (order_id);

ALTER TABLE dataco.order_items
    ADD CONSTRAINT fk_dataco_items_product
    FOREIGN KEY (product_card_id) REFERENCES dataco.products (product_card_id);

ALTER TABLE dataco.access_logs
    ADD CONSTRAINT fk_dataco_logs_map
    FOREIGN KEY (map_id) REFERENCES core.dataco_access_log_product_map (map_id);

-- --- vp (Vendor_Performance) ---
ALTER TABLE vp.vendor_name_aliases
    ADD CONSTRAINT fk_vp_aliases_vendor
    FOREIGN KEY (vendor_number) REFERENCES vp.vendors (vendor_number);

ALTER TABLE vp.products
    ADD CONSTRAINT fk_vp_products_vendor
    FOREIGN KEY (primary_vendor_number) REFERENCES vp.vendors (vendor_number);

ALTER TABLE vp.inventory_snapshots
    ADD CONSTRAINT fk_vp_inv_store
    FOREIGN KEY (store_id) REFERENCES vp.stores (store_id);

ALTER TABLE vp.inventory_snapshots
    ADD CONSTRAINT fk_vp_inv_brand
    FOREIGN KEY (brand_id) REFERENCES vp.products (brand_id);

ALTER TABLE vp.purchase_orders
    ADD CONSTRAINT fk_vp_po_vendor
    FOREIGN KEY (vendor_number) REFERENCES vp.vendors (vendor_number);

ALTER TABLE vp.vendor_invoices
    ADD CONSTRAINT fk_vp_vi_po
    FOREIGN KEY (po_number) REFERENCES vp.purchase_orders (po_number);

ALTER TABLE vp.vendor_invoices
    ADD CONSTRAINT fk_vp_vi_vendor
    FOREIGN KEY (invoice_vendor_number) REFERENCES vp.vendors (vendor_number);

-- Strict PO-Vendor consistency enforced via composite FK:
ALTER TABLE vp.purchase_order_lines
    ADD CONSTRAINT fk_vp_pol_po_vendor
    FOREIGN KEY (po_number, vendor_number) REFERENCES vp.purchase_orders (po_number, vendor_number);

ALTER TABLE vp.purchase_order_lines
    ADD CONSTRAINT fk_vp_pol_store
    FOREIGN KEY (store_id) REFERENCES vp.stores (store_id);

ALTER TABLE vp.purchase_order_lines
    ADD CONSTRAINT fk_vp_pol_brand
    FOREIGN KEY (brand_id) REFERENCES vp.products (brand_id);

ALTER TABLE vp.sales_transactions
    ADD CONSTRAINT fk_vp_sales_store
    FOREIGN KEY (store_id) REFERENCES vp.stores (store_id);

ALTER TABLE vp.sales_transactions
    ADD CONSTRAINT fk_vp_sales_brand
    FOREIGN KEY (brand_id) REFERENCES vp.products (brand_id);

ALTER TABLE vp.sales_transactions
    ADD CONSTRAINT fk_vp_sales_vendor
    FOREIGN KEY (vendor_number) REFERENCES vp.vendors (vendor_number);

-- --- retail (Inventory) ---
ALTER TABLE retail.demand_forecast_inventory
    ADD CONSTRAINT fk_retail_inv_store
    FOREIGN KEY (store_id) REFERENCES retail.stores (store_id);

ALTER TABLE retail.demand_forecast_inventory
    ADD CONSTRAINT fk_retail_inv_product
    FOREIGN KEY (product_id) REFERENCES retail.products (product_id);

-- --- grocery (Grocery_Inventory) ---
ALTER TABLE grocery.inventory_records
    ADD CONSTRAINT fk_grocery_inv_supplier
    FOREIGN KEY (supplier_id) REFERENCES grocery.suppliers (supplier_id);

-- --- logistics (Logistic) ---
ALTER TABLE logistics.shipments
    ADD CONSTRAINT fk_logistics_ship_warehouse
    FOREIGN KEY (origin_warehouse) REFERENCES logistics.warehouses (warehouse_code);

ALTER TABLE logistics.shipments
    ADD CONSTRAINT fk_logistics_ship_carrier
    FOREIGN KEY (carrier_name) REFERENCES logistics.carriers (carrier_name);

-- --- procurement (Supplier) ---
ALTER TABLE procurement.purchase_orders
    ADD CONSTRAINT fk_procurement_po_supplier
    FOREIGN KEY (supplier_id) REFERENCES procurement.suppliers (supplier_id);

-- --- risk (Risk) ---
ALTER TABLE risk.shipment_risk_events
    ADD CONSTRAINT fk_risk_origin_port
    FOREIGN KEY (origin_port) REFERENCES risk.ports (port_name);

ALTER TABLE risk.shipment_risk_events
    ADD CONSTRAINT fk_risk_dest_port
    FOREIGN KEY (destination_port) REFERENCES risk.ports (port_name);

-- =============================================================================
-- 3. PERFORMANCE & ANALYTICAL INDEXES
-- =============================================================================

-- co
CREATE INDEX IF NOT EXISTS idx_co_customers_wh ON co.customers (warehouse_id);
CREATE INDEX IF NOT EXISTS idx_co_orders_cust_date ON co.sales_orders (customer_id, ordered_at);
CREATE INDEX IF NOT EXISTS idx_co_sol_order ON co.sales_order_lines (sales_order_id);
CREATE INDEX IF NOT EXISTS idx_co_sol_product ON co.sales_order_lines (product_id);
CREATE INDEX IF NOT EXISTS idx_co_ship_order ON co.outbound_shipments (sales_order_id);
CREATE INDEX IF NOT EXISTS idx_co_ship_carrier_ontime ON co.outbound_shipments (carrier_id, on_time);
CREATE INDEX IF NOT EXISTS idx_co_shiplines_ship ON co.outbound_shipment_lines (outbound_shipment_id);
CREATE INDEX IF NOT EXISTS idx_co_shiplines_sol ON co.outbound_shipment_lines (sales_order_line_id);
CREATE INDEX IF NOT EXISTS idx_co_returns_cust ON co.returns (customer_id);
CREATE INDEX IF NOT EXISTS idx_co_returns_prod ON co.returns (product_id);

-- dataco
CREATE INDEX IF NOT EXISTS idx_dataco_cat_dept ON dataco.categories (department_id);
CREATE INDEX IF NOT EXISTS idx_dataco_prod_cat ON dataco.products (category_id);
CREATE INDEX IF NOT EXISTS idx_dataco_orders_cust_date ON dataco.orders (customer_id, order_date);
CREATE INDEX IF NOT EXISTS idx_dataco_orders_status ON dataco.orders (order_status, delivery_status);
CREATE INDEX IF NOT EXISTS idx_dataco_items_order ON dataco.order_items (order_id);
CREATE INDEX IF NOT EXISTS idx_dataco_items_prod ON dataco.order_items (product_card_id);
CREATE INDEX IF NOT EXISTS idx_dataco_logs_map_ts ON dataco.access_logs (map_id, access_timestamp);
CREATE INDEX IF NOT EXISTS idx_dataco_logs_dq ON dataco.access_logs USING GIN (dq_flags) WHERE cardinality(dq_flags) > 0;

-- vp
CREATE INDEX IF NOT EXISTS idx_vp_products_vendor ON vp.products (primary_vendor_number);
CREATE INDEX IF NOT EXISTS idx_vp_inv_brand ON vp.inventory_snapshots (brand_id);
CREATE INDEX IF NOT EXISTS idx_vp_po_vendor ON vp.purchase_orders (vendor_number);
CREATE INDEX IF NOT EXISTS idx_vp_vi_vendor ON vp.vendor_invoices (invoice_vendor_number);
CREATE INDEX IF NOT EXISTS idx_vp_vi_mismatch ON vp.vendor_invoices (po_number) WHERE po_vendor_matches = FALSE;
CREATE INDEX IF NOT EXISTS idx_vp_pol_po_vendor ON vp.purchase_order_lines (po_number, vendor_number);
CREATE INDEX IF NOT EXISTS idx_vp_pol_vendor_brand ON vp.purchase_order_lines (vendor_number, brand_id);
CREATE INDEX IF NOT EXISTS idx_vp_pol_store_brand ON vp.purchase_order_lines (store_id, brand_id);
CREATE INDEX IF NOT EXISTS idx_vp_pol_recv_date ON vp.purchase_order_lines (receiving_date);
CREATE INDEX IF NOT EXISTS idx_vp_sales_vendor_brand ON vp.sales_transactions (vendor_number, brand_id);
CREATE INDEX IF NOT EXISTS idx_vp_sales_store_brand ON vp.sales_transactions (store_id, brand_id);

-- retail, grocery, logistics, procurement, risk
CREATE INDEX IF NOT EXISTS idx_retail_inv_store_prod ON retail.demand_forecast_inventory (store_id, product_id);
CREATE INDEX IF NOT EXISTS idx_retail_inv_dq ON retail.demand_forecast_inventory USING GIN (dq_flags) WHERE cardinality(dq_flags) > 0;
CREATE INDEX IF NOT EXISTS idx_grocery_inv_supplier ON grocery.inventory_records (supplier_id);
CREATE INDEX IF NOT EXISTS idx_grocery_inv_dq ON grocery.inventory_records USING GIN (dq_flags) WHERE cardinality(dq_flags) > 0;
CREATE INDEX IF NOT EXISTS idx_logistics_ship_carrier ON logistics.shipments (carrier_name, status);
CREATE INDEX IF NOT EXISTS idx_logistics_ship_date ON logistics.shipments (shipment_date);
CREATE INDEX IF NOT EXISTS idx_procurement_po_supplier ON procurement.purchase_orders (supplier_id, order_date);
CREATE INDEX IF NOT EXISTS idx_risk_events_route ON risk.shipment_risk_events (origin_port, destination_port, event_date);
CREATE INDEX IF NOT EXISTS idx_risk_events_disruption ON risk.shipment_risk_events (disruption_occurred, transport_mode);

-- =============================================================================
-- 4. VENDOR PERFORMANCE MATERIALIZED VIEW (PHASE 2 / PHASE 4)
-- =============================================================================

DROP MATERIALIZED VIEW IF EXISTS vp.mv_vendor_performance_summary CASCADE;

CREATE MATERIALIZED VIEW vp.mv_vendor_performance_summary AS
WITH pur_agg AS (
    SELECT
        pol.vendor_number,
        pol.brand_id,
        SUM(pol.quantity)::BIGINT          AS total_purchase_quantity,
        SUM(pol.dollars)::NUMERIC(16,2)    AS total_purchase_dollars
    FROM vp.purchase_order_lines pol
    GROUP BY pol.vendor_number, pol.brand_id
),
sal_agg AS (
    SELECT
        st.vendor_number,
        st.brand_id,
        SUM(st.sales_quantity)::BIGINT     AS total_sales_quantity,
        SUM(st.sales_price)::NUMERIC(16,2) AS total_sales_price,
        SUM(st.sales_dollars)::NUMERIC(16,2) AS total_sales_dollars,
        SUM(st.excise_tax)::NUMERIC(16,2)  AS total_excise_tax
    FROM vp.sales_transactions st
    GROUP BY st.vendor_number, st.brand_id
),
freight_agg AS (
    SELECT
        vi.invoice_vendor_number           AS vendor_number,
        SUM(vi.freight_cost)::NUMERIC(16,2) AS vendor_freight_cost
    FROM vp.vendor_invoices vi
    GROUP BY vi.invoice_vendor_number
)
SELECT
    p_agg.vendor_number,
    v.canonical_vendor_name                                            AS vendor_name,
    p_agg.brand_id,
    pr.source_brand_code,
    pr.description,
    pr.purchase_price,
    pr.retail_price                                                    AS actual_price,
    pr.volume_ml,
    p_agg.total_purchase_quantity,
    p_agg.total_purchase_dollars,
    COALESCE(s_agg.total_sales_quantity, 0)::BIGINT                    AS total_sales_quantity,
    COALESCE(s_agg.total_sales_price, 0)::NUMERIC(16,2)                AS total_sales_price,
    COALESCE(s_agg.total_sales_dollars, 0)::NUMERIC(16,2)              AS total_sales_dollars,
    COALESCE(s_agg.total_excise_tax, 0)::NUMERIC(16,2)                 AS total_excise_tax,
    COALESCE(f_agg.vendor_freight_cost, 0)::NUMERIC(16,2)              AS freight_cost,
    (COALESCE(s_agg.total_sales_dollars, 0) - p_agg.total_purchase_dollars)::NUMERIC(16,2) AS gross_profit,
    CASE
        WHEN COALESCE(s_agg.total_sales_dollars, 0) = 0 THEN 0::NUMERIC(10,4)
        ELSE ROUND(
            ((COALESCE(s_agg.total_sales_dollars, 0) - p_agg.total_purchase_dollars)
             / s_agg.total_sales_dollars) * 100.0, 4
        )
    END                                                                AS profit_margin_pct,
    CASE
        WHEN p_agg.total_purchase_quantity = 0 THEN 0::NUMERIC(10,6)
        ELSE ROUND(
            COALESCE(s_agg.total_sales_quantity, 0)::NUMERIC
            / p_agg.total_purchase_quantity::NUMERIC, 6
        )
    END                                                                AS stock_turnover,
    CASE
        WHEN p_agg.total_purchase_dollars = 0 THEN 0::NUMERIC(10,6)
        ELSE ROUND(
            COALESCE(s_agg.total_sales_dollars, 0)
            / p_agg.total_purchase_dollars, 6
        )
    END                                                                AS sales_to_purchase_ratio
FROM pur_agg p_agg
JOIN vp.vendors v       ON v.vendor_number = p_agg.vendor_number
JOIN vp.products pr     ON pr.brand_id = p_agg.brand_id
LEFT JOIN sal_agg s_agg ON s_agg.vendor_number = p_agg.vendor_number
                       AND s_agg.brand_id = p_agg.brand_id
LEFT JOIN freight_agg f_agg ON f_agg.vendor_number = p_agg.vendor_number
WITH NO DATA;

CREATE UNIQUE INDEX uq_vp_mv_summary_vendor_brand
    ON vp.mv_vendor_performance_summary (vendor_number, brand_id);

-- =============================================================================
-- 5. FIVE UNIFIED ANALYTICAL VIEWS (PHASE 5 — UNION ALL, NO FAKE JOINS)
-- =============================================================================

-- 5.1 Unified Shipments View
CREATE OR REPLACE VIEW analytics.v_unified_shipments AS
SELECT
    'Customer_Orders'::VARCHAR(32)       AS source_system,
    os.outbound_shipment_id::TEXT        AS source_record_id,
    os.shipped_at::DATE                  AS shipment_date,
    os.delivered_at::DATE                AS delivery_date,
    w.warehouse_code::TEXT               AS origin_location,
    (c.city || ', ' || c.state)::TEXT    AS destination_location,
    ca.carrier_name::TEXT                AS carrier_or_mode,
    os.status::TEXT                      AS status,
    os.freight_cost::NUMERIC(14,2)       AS freight_or_cost,
    os.weight_kg::NUMERIC(12,2)          AS weight_kg,
    '{}'::TEXT[]                         AS dq_flags
FROM co.outbound_shipments os
JOIN co.warehouses w ON w.warehouse_id = os.warehouse_id
JOIN co.carriers ca  ON ca.carrier_id = os.carrier_id
JOIN co.sales_orders so ON so.sales_order_id = os.sales_order_id
JOIN co.customers c  ON c.customer_id = so.customer_id

UNION ALL

SELECT
    'DataCo'::VARCHAR(32)                AS source_system,
    o.order_id::TEXT                     AS source_record_id,
    o.shipping_date::DATE                AS shipment_date,
    NULL::DATE                           AS delivery_date,
    NULL::TEXT                           AS origin_location,
    (o.order_city || ', ' || o.order_country)::TEXT AS destination_location,
    o.shipping_mode::TEXT                AS carrier_or_mode,
    o.delivery_status::TEXT              AS status,
    NULL::NUMERIC(14,2)                  AS freight_or_cost,
    NULL::NUMERIC(12,2)                  AS weight_kg,
    o.dq_flags
FROM dataco.orders o

UNION ALL

SELECT
    'Logistic'::VARCHAR(32)              AS source_system,
    ls.shipment_id::TEXT                 AS source_record_id,
    ls.shipment_date                     AS shipment_date,
    ls.delivery_date                     AS delivery_date,
    ls.origin_warehouse::TEXT            AS origin_location,
    ls.destination_city::TEXT            AS destination_location,
    ls.carrier_name::TEXT                AS carrier_or_mode,
    ls.status::TEXT                      AS status,
    ls.cost::NUMERIC(14,2)               AS freight_or_cost,
    ls.weight_kg::NUMERIC(12,2)          AS weight_kg,
    ls.dq_flags
FROM logistics.shipments ls

UNION ALL

SELECT
    'Risk'::VARCHAR(32)                  AS source_system,
    rs.shipment_id::TEXT                 AS source_record_id,
    rs.event_date                        AS shipment_date,
    NULL::DATE                           AS delivery_date,
    rs.origin_port::TEXT                 AS origin_location,
    rs.destination_port::TEXT            AS destination_location,
    rs.transport_mode::TEXT              AS carrier_or_mode,
    CASE WHEN rs.disruption_occurred THEN 'DISRUPTED' ELSE 'NORMAL' END AS status,
    NULL::NUMERIC(14,2)                  AS freight_or_cost,
    (rs.weight_mt * 1000.0)::NUMERIC(12,2) AS weight_kg,
    rs.dq_flags
FROM risk.shipment_risk_events rs;

-- 5.2 Unified Suppliers View
CREATE OR REPLACE VIEW analytics.v_unified_suppliers AS
SELECT
    'Vendor_Performance'::VARCHAR(32)    AS source_system,
    v.vendor_number::TEXT                AS source_record_id,
    v.canonical_vendor_name::TEXT        AS raw_or_canonical_name,
    v.canonical_vendor_name::TEXT        AS normalized_name
FROM vp.vendors v

UNION ALL

SELECT
    'Grocery_Inventory'::VARCHAR(32)     AS source_system,
    gs.supplier_id::TEXT                 AS source_record_id,
    gs.normalized_supplier_name::TEXT    AS raw_or_canonical_name,
    gs.normalized_supplier_name::TEXT    AS normalized_name
FROM grocery.suppliers gs

UNION ALL

SELECT
    'Supplier'::VARCHAR(32)              AS source_system,
    ps.supplier_id::TEXT                 AS source_record_id,
    ps.raw_supplier_name::TEXT           AS raw_or_canonical_name,
    ps.normalized_supplier_name::TEXT    AS normalized_name
FROM procurement.suppliers ps;

-- 5.3 Unified Inventory View
CREATE OR REPLACE VIEW analytics.v_unified_inventory AS
SELECT
    'Vendor_Performance'::VARCHAR(32)    AS source_system,
    (vis.snapshot_type || ':' || vis.inventory_id_raw)::TEXT AS source_record_id,
    vis.snapshot_date                    AS record_date,
    ('Store_' || vis.store_id::TEXT)::TEXT AS location_ref,
    vis.brand_id::TEXT                   AS product_ref,
    vis.on_hand_qty::INTEGER             AS stock_quantity,
    vis.unit_price::NUMERIC(12,2)        AS unit_price,
    vis.dq_flags
FROM vp.inventory_snapshots vis

UNION ALL

SELECT
    'Inventory'::VARCHAR(32)             AS source_system,
    (ri.record_date::TEXT || ':' || ri.store_id || ':' || ri.product_id)::TEXT AS source_record_id,
    ri.record_date                       AS record_date,
    ri.store_id::TEXT                    AS location_ref,
    ri.product_id::TEXT                  AS product_ref,
    ri.inventory_level::INTEGER          AS stock_quantity,
    ri.price::NUMERIC(12,2)              AS unit_price,
    ri.dq_flags
FROM retail.demand_forecast_inventory ri

UNION ALL

SELECT
    'Grocery_Inventory'::VARCHAR(32)     AS source_system,
    gi.source_inventory_record_id::TEXT  AS source_record_id,
    gi.date_received                     AS record_date,
    gi.warehouse_location::TEXT          AS location_ref,
    gi.product_name::TEXT                AS product_ref,
    gi.stock_quantity::INTEGER           AS stock_quantity,
    gi.unit_price::NUMERIC(12,2)         AS unit_price,
    gi.dq_flags
FROM grocery.inventory_records gi;

-- 5.4 Unified Orders View
CREATE OR REPLACE VIEW analytics.v_unified_orders AS
SELECT
    'Customer_Orders'::VARCHAR(32)       AS source_system,
    so.sales_order_id::TEXT              AS source_record_id,
    'SALES_ORDER'::VARCHAR(20)           AS order_type,
    so.ordered_at::DATE                  AS order_date,
    so.customer_id::TEXT                 AS counterparty_id,
    so.status::TEXT                      AS status,
    so.order_total::NUMERIC(16,2)        AS total_amount
FROM co.sales_orders so

UNION ALL

SELECT
    'DataCo'::VARCHAR(32)                AS source_system,
    o.order_id::TEXT                     AS source_record_id,
    'SALES_ORDER'::VARCHAR(20)           AS order_type,
    o.order_date::DATE                   AS order_date,
    o.customer_id::TEXT                  AS counterparty_id,
    o.order_status::TEXT                 AS status,
    COALESCE(SUM(oi.net_total), 0)::NUMERIC(16,2) AS total_amount
FROM dataco.orders o
LEFT JOIN dataco.order_items oi ON oi.order_id = o.order_id
GROUP BY o.order_id, o.order_date, o.customer_id, o.order_status

UNION ALL

SELECT
    'Vendor_Performance'::VARCHAR(32)    AS source_system,
    po.po_number::TEXT                   AS source_record_id,
    'PURCHASE_ORDER'::VARCHAR(20)        AS order_type,
    po.po_date                           AS order_date,
    po.vendor_number::TEXT               AS counterparty_id,
    'INVOICED'::TEXT                     AS status,
    COALESCE(SUM(pol.dollars), 0)::NUMERIC(16,2) AS total_amount
FROM vp.purchase_orders po
LEFT JOIN vp.purchase_order_lines pol
       ON pol.po_number = po.po_number
      AND pol.vendor_number = po.vendor_number
GROUP BY po.po_number, po.po_date, po.vendor_number

UNION ALL

SELECT
    'Supplier'::VARCHAR(32)              AS source_system,
    ppo.po_id::TEXT                      AS source_record_id,
    'PURCHASE_ORDER'::VARCHAR(20)        AS order_type,
    ppo.order_date                       AS order_date,
    ppo.supplier_id::TEXT                AS counterparty_id,
    ppo.order_status::TEXT               AS status,
    (ppo.quantity * ppo.negotiated_price)::NUMERIC(16,2) AS total_amount
FROM procurement.purchase_orders ppo;

-- 5.5 Unified Data Quality Issues View
CREATE OR REPLACE VIEW analytics.v_unified_data_quality_issues AS
SELECT 'DataCo'::VARCHAR(32) AS source_system, 'dataco.customers'::TEXT AS table_name, customer_id::TEXT AS source_record_id, dq_flags
FROM dataco.customers WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'DataCo', 'dataco.orders', order_id::TEXT, dq_flags
FROM dataco.orders WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'DataCo', 'dataco.access_logs', log_id::TEXT, dq_flags
FROM dataco.access_logs WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Vendor_Performance', 'vp.stores', store_id::TEXT, dq_flags
FROM vp.stores WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Vendor_Performance', 'vp.products', source_brand_code::TEXT, dq_flags
FROM vp.products WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Vendor_Performance', 'vp.inventory_snapshots', (snapshot_type || ':' || inventory_id_raw), dq_flags
FROM vp.inventory_snapshots WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Vendor_Performance', 'vp.vendor_invoices', po_number::TEXT, dq_flags
FROM vp.vendor_invoices WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Vendor_Performance', 'vp.purchase_order_lines', purchase_line_id::TEXT, dq_flags
FROM vp.purchase_order_lines WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Vendor_Performance', 'vp.sales_transactions', sale_id::TEXT, dq_flags
FROM vp.sales_transactions WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Inventory', 'retail.demand_forecast_inventory', (record_date::TEXT || ':' || store_id || ':' || product_id), dq_flags
FROM retail.demand_forecast_inventory WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Grocery_Inventory', 'grocery.inventory_records', source_inventory_record_id, dq_flags
FROM grocery.inventory_records WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Logistic', 'logistics.shipments', shipment_id, dq_flags
FROM logistics.shipments WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Supplier', 'procurement.purchase_orders', po_id, dq_flags
FROM procurement.purchase_orders WHERE cardinality(dq_flags) > 0
UNION ALL
SELECT 'Risk', 'risk.shipment_risk_events', shipment_id, dq_flags
FROM risk.shipment_risk_events WHERE cardinality(dq_flags) > 0;

COMMIT;
