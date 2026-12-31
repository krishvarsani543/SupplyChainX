-- =============================================================================
-- SupplyChainX — PostgreSQL Database Schema DDL (PHASE 2)
-- Target Engine: PostgreSQL 14+
-- Architecture: Bounded-context multi-schema design + conformed mapping layer
-- Note: Primary keys are defined inline with tables; foreign keys, composite
--       unique constraints, indexes, materialized views, and analytics views
--       are defined in database/relationships.sql.
-- =============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS co;
CREATE SCHEMA IF NOT EXISTS dataco;
CREATE SCHEMA IF NOT EXISTS vp;
CREATE SCHEMA IF NOT EXISTS retail;
CREATE SCHEMA IF NOT EXISTS grocery;
CREATE SCHEMA IF NOT EXISTS logistics;
CREATE SCHEMA IF NOT EXISTS procurement;
CREATE SCHEMA IF NOT EXISTS risk;
CREATE SCHEMA IF NOT EXISTS analytics;

-- =============================================================================
-- 1. SCHEMA: core (Source Registry, Entity Mapping & Semantic Reference)
-- =============================================================================

CREATE TABLE core.source_systems (
    source_system_code VARCHAR(32) PRIMARY KEY,
    dataset_folder     VARCHAR(80) NOT NULL UNIQUE,
    description        TEXT        NOT NULL,
    date_span          VARCHAR(40) NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE core.canonical_categories (
    canonical_category_id   SERIAL PRIMARY KEY,
    canonical_category_name VARCHAR(80) NOT NULL UNIQUE
);

CREATE TABLE core.dataset_category_map (
    category_map_id       SERIAL PRIMARY KEY,
    source_system_code    VARCHAR(32) NOT NULL,
    source_category_name  VARCHAR(120) NOT NULL,
    canonical_category_id INTEGER NULL,
    match_status          VARCHAR(24) NOT NULL
        CHECK (match_status IN ('MAPPED', 'UNMAPPED', 'SOURCE_NULL'))
);

CREATE TABLE core.canonical_locations (
    canonical_location_id SERIAL PRIMARY KEY,
    city_name             VARCHAR(100) NOT NULL,
    state_code            VARCHAR(32)  NULL,
    country_name          VARCHAR(80)  NOT NULL
);

CREATE TABLE core.dataset_location_map (
    location_map_id       SERIAL PRIMARY KEY,
    source_system_code    VARCHAR(32) NOT NULL,
    location_role         VARCHAR(40) NOT NULL,
    source_location_value VARCHAR(150) NOT NULL,
    canonical_location_id INTEGER NULL,
    match_status          VARCHAR(24) NOT NULL
        CHECK (match_status IN ('MAPPED', 'UNMAPPED'))
);

CREATE TABLE core.dataco_access_log_product_map (
    map_id            SERIAL PRIMARY KEY,
    product_name_norm TEXT NOT NULL,
    category_norm     TEXT NOT NULL,
    department_norm   TEXT NOT NULL,
    product_card_id   INTEGER NULL,
    category_id       INTEGER NULL,
    department_id     INTEGER NULL,
    match_status      VARCHAR(32) NOT NULL
        CHECK (match_status IN (
            'EXACT_NORMALIZED',
            'CATEGORY_PUNCT_NORMALIZED',
            'UNMATCHED_PRODUCT',
            'UNMATCHED_CATEGORY'
        ))
);

-- =============================================================================
-- 2. SCHEMA: co (Customer_Orders — 2025 Wholesale Distribution)
-- =============================================================================

CREATE TABLE co.warehouses (
    warehouse_id     INTEGER PRIMARY KEY,
    warehouse_code   VARCHAR(32)  NOT NULL UNIQUE,
    warehouse_name   VARCHAR(120) NOT NULL,
    city             VARCHAR(60)  NOT NULL,
    state            VARCHAR(16)  NOT NULL,
    region           VARCHAR(32)  NOT NULL,
    opened_on        DATE         NOT NULL,
    pallet_positions INTEGER      NOT NULL CHECK (pallet_positions > 0)
);

CREATE TABLE co.carriers (
    carrier_id     INTEGER PRIMARY KEY,
    carrier_name   VARCHAR(100) NOT NULL UNIQUE,
    mode           VARCHAR(20)  NOT NULL,
    contract_start DATE         NOT NULL
);

CREATE TABLE co.customers (
    customer_id       INTEGER PRIMARY KEY,
    customer_number   VARCHAR(20)  NOT NULL UNIQUE,
    customer_name     VARCHAR(150) NOT NULL,
    channel           VARCHAR(40)  NOT NULL,
    buyer_name        VARCHAR(100) NOT NULL,
    city              VARCHAR(60)  NOT NULL,
    state             VARCHAR(16)  NOT NULL,
    postal_code       VARCHAR(16)  NOT NULL,
    warehouse_id      INTEGER      NOT NULL,
    credit_terms      VARCHAR(20)  NOT NULL,
    account_opened_on DATE         NOT NULL,
    account_closed_on DATE         NULL,
    CHECK (account_closed_on IS NULL OR account_closed_on >= account_opened_on)
);

CREATE TABLE co.products (
    product_id           INTEGER PRIMARY KEY,
    sku                  VARCHAR(32)  NOT NULL UNIQUE,
    product_name         VARCHAR(200) NOT NULL,
    category             VARCHAR(60)  NOT NULL,
    item_type            VARCHAR(60)  NOT NULL,
    wholesale_price_2024 NUMERIC(12,2) NOT NULL CHECK (wholesale_price_2024 >= 0),
    wholesale_price_2025 NUMERIC(12,2) NOT NULL CHECK (wholesale_price_2025 >= 0),
    msrp                 NUMERIC(12,2) NOT NULL CHECK (msrp >= 0),
    case_pack            INTEGER       NOT NULL CHECK (case_pack > 0),
    unit_weight_kg       NUMERIC(10,3) NOT NULL CHECK (unit_weight_kg >= 0),
    case_cube_m3         NUMERIC(10,4) NOT NULL CHECK (case_cube_m3 >= 0),
    abc_class            CHAR(1)       NOT NULL CHECK (abc_class IN ('A','B','C')),
    launched_on          DATE          NOT NULL,
    discontinued_on      DATE          NULL,
    status               VARCHAR(20)   NOT NULL CHECK (status IN ('ACTIVE','DISCONTINUED'))
);

CREATE TABLE co.sales_orders (
    sales_order_id        INTEGER PRIMARY KEY,
    order_number          VARCHAR(32)   NOT NULL UNIQUE,
    customer_id           INTEGER       NOT NULL,
    warehouse_id          INTEGER       NOT NULL,
    customer_po           VARCHAR(32)   NOT NULL,
    ordered_at            TIMESTAMP     NOT NULL,
    requested_delivery_on DATE          NOT NULL,
    order_total           NUMERIC(14,2) NOT NULL CHECK (order_total >= 0),
    status                VARCHAR(32)   NOT NULL
);

CREATE TABLE co.sales_order_lines (
    sales_order_line_id INTEGER PRIMARY KEY,
    sales_order_id      INTEGER       NOT NULL,
    line_number         INTEGER       NOT NULL CHECK (line_number > 0),
    product_id          INTEGER       NOT NULL,
    qty_ordered         INTEGER       NOT NULL CHECK (qty_ordered > 0),
    unit_price          NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    line_total          NUMERIC(14,2) NOT NULL CHECK (line_total >= 0),
    qty_shipped         INTEGER       NOT NULL CHECK (qty_shipped >= 0),
    qty_cancelled       INTEGER       NOT NULL CHECK (qty_cancelled >= 0),
    qty_open            INTEGER       NOT NULL CHECK (qty_open >= 0),
    CHECK (qty_shipped + qty_cancelled + qty_open = qty_ordered)
);

CREATE TABLE co.outbound_shipments (
    outbound_shipment_id INTEGER PRIMARY KEY,
    sales_order_id       INTEGER       NOT NULL,
    warehouse_id         INTEGER       NOT NULL,
    carrier_id           INTEGER       NOT NULL,
    ship_mode            VARCHAR(20)   NOT NULL,
    tracking_number      VARCHAR(40)   NOT NULL UNIQUE,
    shipped_at           TIMESTAMP     NOT NULL,
    delivery_zone        INTEGER       NOT NULL,
    promised_delivery_on DATE          NOT NULL,
    delivered_at         TIMESTAMP     NULL,
    on_time              BOOLEAN       NULL,
    weight_kg            NUMERIC(12,2) NOT NULL CHECK (weight_kg >= 0),
    cartons              INTEGER       NOT NULL CHECK (cartons > 0),
    freight_cost         NUMERIC(12,2) NOT NULL CHECK (freight_cost >= 0),
    status               VARCHAR(20)   NOT NULL
);

CREATE TABLE co.outbound_shipment_lines (
    outbound_shipment_line_id INTEGER PRIMARY KEY,
    outbound_shipment_id      INTEGER NOT NULL,
    sales_order_line_id       INTEGER NOT NULL,
    product_id                INTEGER NOT NULL,
    qty_shipped               INTEGER NOT NULL CHECK (qty_shipped > 0)
);

CREATE TABLE co.returns (
    return_id                 INTEGER PRIMARY KEY,
    rma_number                VARCHAR(32)   NOT NULL UNIQUE,
    outbound_shipment_line_id INTEGER       NOT NULL UNIQUE,
    customer_id               INTEGER       NOT NULL,
    product_id                INTEGER       NOT NULL,
    returned_at               TIMESTAMP     NOT NULL,
    qty_returned              INTEGER       NOT NULL CHECK (qty_returned > 0),
    return_reason             VARCHAR(60)   NOT NULL,
    disposition               VARCHAR(40)   NOT NULL,
    credit_amount             NUMERIC(12,2) NOT NULL CHECK (credit_amount >= 0),
    restocking_fee            NUMERIC(12,2) NOT NULL CHECK (restocking_fee >= 0)
);

-- =============================================================================
-- 3. SCHEMA: dataco (DataCo — Global Retail Orders & Web Access Logs)
-- =============================================================================

CREATE TABLE dataco.departments (
    department_id   INTEGER PRIMARY KEY,
    department_name VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE dataco.categories (
    category_id   INTEGER PRIMARY KEY,
    category_name VARCHAR(100) NOT NULL,
    department_id INTEGER      NOT NULL
);

CREATE TABLE dataco.products (
    product_card_id     INTEGER PRIMARY KEY,
    category_id         INTEGER       NOT NULL,
    product_name        VARCHAR(255)  NOT NULL,
    product_price       NUMERIC(12,4) NOT NULL CHECK (product_price >= 0),
    product_image       TEXT          NOT NULL,
    product_status      SMALLINT      NOT NULL,
    product_description TEXT          NULL
);

CREATE TABLE dataco.customers (
    customer_id      INTEGER PRIMARY KEY,
    customer_fname   VARCHAR(100)     NOT NULL,
    customer_lname   VARCHAR(100)     NULL,
    customer_segment VARCHAR(40)      NOT NULL,
    customer_street  VARCHAR(255)     NOT NULL,
    customer_city    VARCHAR(100)     NOT NULL,
    customer_state   VARCHAR(50)      NOT NULL,
    customer_country VARCHAR(80)      NOT NULL,
    customer_zipcode VARCHAR(20)      NULL,
    latitude         DOUBLE PRECISION NOT NULL,
    longitude        DOUBLE PRECISION NOT NULL,
    dq_flags         TEXT[]           NOT NULL DEFAULT '{}'
);

CREATE TABLE dataco.orders (
    order_id                    INTEGER PRIMARY KEY,
    customer_id                 INTEGER     NOT NULL,
    order_date                  TIMESTAMP   NOT NULL,
    order_city                  VARCHAR(120) NOT NULL,
    order_state                 VARCHAR(120) NOT NULL,
    order_country               VARCHAR(100) NOT NULL,
    order_region                VARCHAR(80)  NOT NULL,
    order_zipcode               VARCHAR(20)  NULL,
    market                      VARCHAR(40)  NOT NULL,
    order_status                VARCHAR(40)  NOT NULL,
    payment_type                VARCHAR(30)  NOT NULL,
    shipping_mode               VARCHAR(40)  NOT NULL,
    shipping_date               TIMESTAMP    NOT NULL,
    delivery_status             VARCHAR(40)  NOT NULL,
    days_for_shipping_real      SMALLINT     NOT NULL,
    days_for_shipment_scheduled SMALLINT     NOT NULL,
    late_delivery_risk          SMALLINT     NOT NULL CHECK (late_delivery_risk IN (0,1)),
    dq_flags                    TEXT[]       NOT NULL DEFAULT '{}'
);

CREATE TABLE dataco.order_items (
    order_item_id     INTEGER PRIMARY KEY,
    order_id          INTEGER       NOT NULL,
    product_card_id   INTEGER       NOT NULL,
    quantity          INTEGER       NOT NULL CHECK (quantity > 0),
    product_price     NUMERIC(12,4) NOT NULL,
    discount_amount   NUMERIC(12,4) NOT NULL,
    discount_rate     NUMERIC(8,6)  NOT NULL,
    gross_sales       NUMERIC(14,4) NOT NULL,
    net_total         NUMERIC(14,4) NOT NULL,
    profit_ratio      NUMERIC(10,6) NOT NULL,
    benefit_per_order NUMERIC(14,4) NOT NULL
);

CREATE TABLE dataco.access_logs (
    log_id                      BIGSERIAL PRIMARY KEY,
    product_name_raw            TEXT        NOT NULL,
    category_raw                TEXT        NOT NULL,
    department_raw              TEXT        NOT NULL,
    access_timestamp            TIMESTAMP   NOT NULL,
    month_label                 VARCHAR(10) NOT NULL,
    hour_of_day                 SMALLINT    NOT NULL CHECK (hour_of_day BETWEEN 0 AND 23),
    ip_address                  INET        NOT NULL,
    url                         TEXT        NOT NULL,
    map_id                      INTEGER     NULL,
    is_exact_duplicate_in_source BOOLEAN    NOT NULL DEFAULT FALSE,
    dq_flags                    TEXT[]      NOT NULL DEFAULT '{}'
);

-- =============================================================================
-- 4. SCHEMA: vp (Vendor_Performance — 2024 Beverage Procurement & Sales)
-- =============================================================================

CREATE TABLE vp.vendors (
    vendor_number         INTEGER PRIMARY KEY,
    canonical_vendor_name VARCHAR(150) NOT NULL
);

CREATE TABLE vp.vendor_name_aliases (
    alias_id        SERIAL PRIMARY KEY,
    vendor_number   INTEGER      NOT NULL,
    raw_vendor_name VARCHAR(150) NOT NULL,
    source_file     VARCHAR(50)  NOT NULL
);

CREATE TABLE vp.stores (
    store_id INTEGER PRIMARY KEY,
    city     VARCHAR(80) NULL,
    dq_flags TEXT[]      NOT NULL DEFAULT '{}'
);

CREATE TABLE vp.products (
    brand_id              SERIAL PRIMARY KEY,
    source_brand_code     INTEGER       NOT NULL UNIQUE,
    primary_vendor_number INTEGER       NOT NULL,
    description           TEXT          NULL,
    size_label            VARCHAR(50)   NULL,
    volume_ml             NUMERIC(12,2) NULL,
    classification        SMALLINT      NOT NULL,
    retail_price          NUMERIC(12,2) NOT NULL,
    purchase_price        NUMERIC(12,2) NOT NULL,
    dq_flags              TEXT[]        NOT NULL DEFAULT '{}'
);

CREATE TABLE vp.inventory_snapshots (
    snapshot_type    VARCHAR(10)   NOT NULL CHECK (snapshot_type IN ('BEGIN', 'END')),
    store_id         INTEGER       NOT NULL,
    brand_id         INTEGER       NOT NULL,
    inventory_id_raw VARCHAR(100)  NOT NULL,
    snapshot_date    DATE          NOT NULL,
    on_hand_qty      INTEGER       NOT NULL,
    unit_price       NUMERIC(12,2) NOT NULL,
    dq_flags         TEXT[]        NOT NULL DEFAULT '{}',
    PRIMARY KEY (snapshot_type, store_id, brand_id)
);

CREATE TABLE vp.purchase_orders (
    po_number     INTEGER PRIMARY KEY,
    vendor_number INTEGER NOT NULL,
    po_date       DATE    NOT NULL
);

CREATE TABLE vp.vendor_invoices (
    po_number             INTEGER PRIMARY KEY,
    invoice_vendor_number INTEGER       NOT NULL,
    po_date               DATE          NOT NULL,
    invoice_date          DATE          NOT NULL,
    pay_date              DATE          NOT NULL,
    total_quantity        INTEGER       NOT NULL,
    total_dollars         NUMERIC(14,2) NOT NULL,
    freight_cost          NUMERIC(12,2) NOT NULL,
    approval              VARCHAR(100)  NULL,
    po_vendor_matches     BOOLEAN       NOT NULL,
    dq_flags              TEXT[]        NOT NULL DEFAULT '{}'
);

CREATE TABLE vp.purchase_order_lines (
    purchase_line_id BIGSERIAL PRIMARY KEY,
    po_number        INTEGER       NOT NULL,
    vendor_number    INTEGER       NOT NULL,
    store_id         INTEGER       NOT NULL,
    brand_id         INTEGER       NOT NULL,
    inventory_id_raw VARCHAR(100)  NOT NULL,
    receiving_date   DATE          NOT NULL,
    invoice_date     DATE          NOT NULL,
    pay_date         DATE          NOT NULL,
    purchase_price   NUMERIC(12,2) NOT NULL,
    quantity         INTEGER       NOT NULL,
    dollars          NUMERIC(14,2) NOT NULL,
    classification   SMALLINT      NOT NULL,
    size_raw         VARCHAR(50)   NULL,
    dq_flags         TEXT[]        NOT NULL DEFAULT '{}'
);

CREATE TABLE vp.sales_transactions (
    sale_id          BIGSERIAL,
    store_id         INTEGER       NOT NULL,
    brand_id         INTEGER       NOT NULL,
    vendor_number    INTEGER       NOT NULL,
    inventory_id_raw VARCHAR(100)  NOT NULL,
    sales_date       DATE          NOT NULL,
    sales_quantity   INTEGER       NOT NULL,
    sales_price      NUMERIC(12,2) NOT NULL,
    sales_dollars    NUMERIC(14,2) NOT NULL,
    volume_ml        NUMERIC(12,2) NOT NULL,
    classification   SMALLINT      NOT NULL,
    excise_tax       NUMERIC(12,2) NOT NULL,
    dq_flags         TEXT[]        NOT NULL DEFAULT '{}',
    PRIMARY KEY (sale_id, sales_date)
) PARTITION BY RANGE (sales_date);

CREATE TABLE vp.sales_transactions_2024_01 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
CREATE TABLE vp.sales_transactions_2024_02 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');
CREATE TABLE vp.sales_transactions_2024_03 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');
CREATE TABLE vp.sales_transactions_2024_04 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-04-01') TO ('2024-05-01');
CREATE TABLE vp.sales_transactions_2024_05 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-05-01') TO ('2024-06-01');
CREATE TABLE vp.sales_transactions_2024_06 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');
CREATE TABLE vp.sales_transactions_2024_07 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-07-01') TO ('2024-08-01');
CREATE TABLE vp.sales_transactions_2024_08 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-08-01') TO ('2024-09-01');
CREATE TABLE vp.sales_transactions_2024_09 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-09-01') TO ('2024-10-01');
CREATE TABLE vp.sales_transactions_2024_10 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-10-01') TO ('2024-11-01');
CREATE TABLE vp.sales_transactions_2024_11 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-11-01') TO ('2024-12-01');
CREATE TABLE vp.sales_transactions_2024_12 PARTITION OF vp.sales_transactions
    FOR VALUES FROM ('2024-12-01') TO ('2025-01-01');
CREATE TABLE vp.sales_transactions_default PARTITION OF vp.sales_transactions
    DEFAULT;

-- =============================================================================
-- 5. SCHEMA: retail (Inventory — 2022-2024 Store Demand Forecasting)
-- =============================================================================

CREATE TABLE retail.stores (
    store_id VARCHAR(16) PRIMARY KEY
);

CREATE TABLE retail.products (
    product_id VARCHAR(16) PRIMARY KEY
);

CREATE TABLE retail.demand_forecast_inventory (
    record_date        DATE          NOT NULL,
    store_id           VARCHAR(16)   NOT NULL,
    product_id         VARCHAR(16)   NOT NULL,
    region             VARCHAR(32)   NOT NULL,
    category           VARCHAR(40)   NOT NULL,
    inventory_level    INTEGER       NOT NULL,
    units_sold         INTEGER       NOT NULL,
    units_ordered      INTEGER       NOT NULL,
    demand_forecast    NUMERIC(10,2) NOT NULL,
    price              NUMERIC(10,2) NOT NULL,
    discount_pct       INTEGER       NOT NULL,
    weather_condition  VARCHAR(32)   NOT NULL,
    is_holiday_promo   BOOLEAN       NOT NULL,
    competitor_pricing NUMERIC(10,2) NOT NULL,
    seasonality        VARCHAR(20)   NOT NULL,
    dq_flags           TEXT[]        NOT NULL DEFAULT '{}',
    PRIMARY KEY (record_date, store_id, product_id)
);

-- =============================================================================
-- 6. SCHEMA: grocery (Grocery_Inventory — Perishable Stock)
-- =============================================================================

CREATE TABLE grocery.suppliers (
    supplier_id              SERIAL PRIMARY KEY,
    normalized_supplier_name VARCHAR(120) NOT NULL UNIQUE
);

CREATE TABLE grocery.inventory_records (
    source_inventory_record_id VARCHAR(32)   PRIMARY KEY,
    supplier_id                INTEGER       NOT NULL,
    raw_supplier_id            VARCHAR(32)   NOT NULL,
    raw_supplier_name          VARCHAR(120)  NOT NULL,
    product_name               VARCHAR(120)  NOT NULL,
    category_raw               VARCHAR(80)   NULL,
    warehouse_location         VARCHAR(180)  NOT NULL,
    status                     VARCHAR(32)   NOT NULL,
    date_received              DATE          NOT NULL,
    last_order_date            DATE          NOT NULL,
    expiration_date            DATE          NOT NULL,
    stock_quantity             INTEGER       NOT NULL,
    reorder_level              INTEGER       NOT NULL,
    reorder_quantity           INTEGER       NOT NULL,
    unit_price                 NUMERIC(10,2) NOT NULL,
    sales_volume               INTEGER       NOT NULL,
    inventory_turnover_rate    INTEGER       NOT NULL,
    percentage_share           NUMERIC(6,2)  NOT NULL,
    dq_flags                   TEXT[]        NOT NULL DEFAULT '{}'
);

-- =============================================================================
-- 7. SCHEMA: logistics (Logistic — 2023 Domestic Shipments)
-- =============================================================================

CREATE TABLE logistics.warehouses (
    warehouse_code VARCHAR(40) PRIMARY KEY
);

CREATE TABLE logistics.carriers (
    carrier_name VARCHAR(60) PRIMARY KEY
);

CREATE TABLE logistics.shipments (
    shipment_id      VARCHAR(20)   PRIMARY KEY,
    origin_warehouse VARCHAR(40)   NOT NULL,
    carrier_name     VARCHAR(60)   NOT NULL,
    destination_city VARCHAR(80)   NOT NULL,
    shipment_date    DATE          NOT NULL,
    delivery_date    DATE          NULL,
    weight_kg        NUMERIC(10,2) NOT NULL,
    cost             NUMERIC(10,2) NULL,
    status           VARCHAR(32)   NOT NULL,
    distance_miles   INTEGER       NOT NULL,
    transit_days     INTEGER       NOT NULL,
    dq_flags         TEXT[]        NOT NULL DEFAULT '{}'
);

-- =============================================================================
-- 8. SCHEMA: procurement (Supplier — 2022-2024 Procurement KPIs)
-- =============================================================================

CREATE TABLE procurement.suppliers (
    supplier_id              SERIAL PRIMARY KEY,
    raw_supplier_name        VARCHAR(80) NOT NULL UNIQUE,
    normalized_supplier_name VARCHAR(80) NOT NULL
);

CREATE TABLE procurement.purchase_orders (
    po_id             VARCHAR(20)   PRIMARY KEY,
    supplier_id       INTEGER       NOT NULL,
    raw_supplier_name VARCHAR(80)   NOT NULL,
    order_date        DATE          NOT NULL,
    delivery_date     DATE          NULL,
    item_category     VARCHAR(60)   NOT NULL,
    order_status      VARCHAR(32)   NOT NULL,
    quantity          INTEGER       NOT NULL,
    unit_price        NUMERIC(10,2) NOT NULL,
    negotiated_price  NUMERIC(10,2) NOT NULL,
    defective_units   INTEGER       NULL,
    compliance_flag   BOOLEAN       NOT NULL,
    dq_flags          TEXT[]        NOT NULL DEFAULT '{}'
);

-- =============================================================================
-- 9. SCHEMA: risk (Risk — 2024-2025 Global Disruption & Risk Analysis)
-- =============================================================================

CREATE TABLE risk.ports (
    port_name VARCHAR(80) PRIMARY KEY
);

CREATE TABLE risk.shipment_risk_events (
    shipment_id               VARCHAR(20)   PRIMARY KEY,
    event_date                DATE          NOT NULL,
    origin_port               VARCHAR(80)   NOT NULL,
    destination_port          VARCHAR(80)   NOT NULL,
    transport_mode            VARCHAR(24)   NOT NULL,
    product_category          VARCHAR(60)   NOT NULL,
    distance_km               NUMERIC(10,2) NOT NULL,
    weight_mt                 NUMERIC(10,2) NOT NULL,
    fuel_price_index          NUMERIC(6,2)  NOT NULL,
    geopolitical_risk_score   NUMERIC(5,2)  NOT NULL CHECK (geopolitical_risk_score BETWEEN 0 AND 10),
    weather_condition         VARCHAR(32)   NOT NULL,
    carrier_reliability_score NUMERIC(5,3)  NOT NULL CHECK (carrier_reliability_score BETWEEN 0 AND 1),
    lead_time_days            NUMERIC(6,2)  NOT NULL CHECK (lead_time_days >= 0),
    disruption_occurred       BOOLEAN       NOT NULL,
    dq_flags                  TEXT[]        NOT NULL DEFAULT '{}'
);

COMMIT;
