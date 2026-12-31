# SupplyChainX — Enterprise Entity-Relationship Diagram & Schema Architecture

> **Architecture Principle:** Bounded-context PostgreSQL multi-schema design (`core`, `co`, `dataco`, `vp`, `retail`, `grocery`, `logistics`, `procurement`, `risk`, `analytics`). Empirical cross-dataset profiling proved **zero entity overlap** across the 8 independent raw datasets (except `DataCoSupplyChainDataset.csv` ↔ `tokenized_access_logs.csv` within `DataCo`). Therefore, unrelated datasets are isolated into dedicated schemas with **no fabricated cross-dataset foreign keys**, while `core` provides verified mapping tables and `analytics` provides `UNION ALL` unified views tagged with `source_system` and `source_record_id`.

---

## 1. High-Level System Architecture Diagram

```mermaid
flowchart LR
    subgraph RAW["data/raw/ (Immutable Sources)"]
        R1["1. Customer_Orders (9 CSVs)"]
        R2["2. DataCo (2 CSVs + Dict)"]
        R3["3. Vendor_Performance (7 CSVs)"]
        R4["4. Inventory (1 CSV)"]
        R5["5. Grocery_Inventory (1 CSV)"]
        R6["6. Logistic (1 CSV)"]
        R7["7. Supplier (1 CSV)"]
        R8["8. Risk (1 CSV)"]
    end

    subgraph PG["PostgreSQL Database: supplychainx"]
        S1["Schema: co"]
        S2["Schema: dataco"]
        S3["Schema: vp + mv_vendor_performance_summary"]
        S4["Schema: retail"]
        S5["Schema: grocery"]
        S6["Schema: logistics"]
        S7["Schema: procurement"]
        S8["Schema: risk"]
        CORE["Schema: core (Verified Mapping & Reference)"]
        AN["Schema: analytics (UNION ALL Unified Views)"]
    end

    R1 --> S1
    R2 --> S2
    R3 --> S3
    R4 --> S4
    R5 --> S5
    R6 --> S6
    R7 --> S7
    R8 --> S8

    S2 --> CORE
    S1 & S2 & S3 & S4 & S5 & S6 & S7 & S8 --> AN
    S1 & S2 & S3 & S4 & S5 & S6 & S7 & S8 -. "semantic maps" .-> CORE
```

---

## 2. Complete Cross-Schema Entity-Relationship Diagram

```mermaid
erDiagram
    %% =========================================================================
    %% SCHEMA: core (Metadata, Entity Mapping & Semantic Reference)
    %% =========================================================================
    CORE_SOURCE_SYSTEMS {
        varchar source_system_code PK
        varchar dataset_folder
        text description
        varchar date_span
    }
    CORE_CANONICAL_CATEGORIES {
        serial canonical_category_id PK
        varchar canonical_category_name UK
    }
    CORE_DATASET_CATEGORY_MAP {
        serial category_map_id PK
        varchar source_system_code FK
        varchar source_category_name
        int canonical_category_id FK
        varchar match_status
    }
    CORE_CANONICAL_LOCATIONS {
        serial canonical_location_id PK
        varchar city_name
        varchar state_code
        varchar country_name
    }
    CORE_DATASET_LOCATION_MAP {
        serial location_map_id PK
        varchar source_system_code FK
        varchar location_role
        varchar source_location_value
        int canonical_location_id FK
        varchar match_status
    }
    CORE_DATACO_ACCESS_LOG_PRODUCT_MAP {
        serial map_id PK
        text product_name_norm
        text category_norm
        text department_norm
        int product_card_id FK
        int category_id FK
        int department_id FK
        varchar match_status
    }

    CORE_SOURCE_SYSTEMS ||--o{ CORE_DATASET_CATEGORY_MAP : registers
    CORE_CANONICAL_CATEGORIES ||--o{ CORE_DATASET_CATEGORY_MAP : standardizes
    CORE_SOURCE_SYSTEMS ||--o{ CORE_DATASET_LOCATION_MAP : registers
    CORE_CANONICAL_LOCATIONS ||--o{ CORE_DATASET_LOCATION_MAP : standardizes

    %% =========================================================================
    %% SCHEMA: co (Customer_Orders — 2025 Wholesale Distribution)
    %% =========================================================================
    CO_WAREHOUSES {
        int warehouse_id PK
        varchar warehouse_code UK
        varchar warehouse_name
        varchar city
        varchar state
        varchar region
        date opened_on
        int pallet_positions
    }
    CO_CARRIERS {
        int carrier_id PK
        varchar carrier_name UK
        varchar mode
        date contract_start
    }
    CO_CUSTOMERS {
        int customer_id PK
        varchar customer_number UK
        varchar customer_name
        varchar channel
        varchar buyer_name
        varchar city
        varchar state
        varchar postal_code
        int warehouse_id FK
        varchar credit_terms
        date account_opened_on
        date account_closed_on
    }
    CO_PRODUCTS {
        int product_id PK
        varchar sku UK
        varchar product_name
        varchar category
        varchar item_type
        numeric wholesale_price_2024
        numeric wholesale_price_2025
        numeric msrp
        int case_pack
        numeric unit_weight_kg
        numeric case_cube_m3
        char abc_class
        date launched_on
        date discontinued_on
        varchar status
    }
    CO_SALES_ORDERS {
        int sales_order_id PK
        varchar order_number UK
        int customer_id FK
        int warehouse_id FK
        varchar customer_po
        timestamp ordered_at
        date requested_delivery_on
        numeric order_total
        varchar status
    }
    CO_SALES_ORDER_LINES {
        int sales_order_line_id PK
        int sales_order_id FK
        int line_number
        int product_id FK
        int qty_ordered
        numeric unit_price
        numeric line_total
        int qty_shipped
        int qty_cancelled
        int qty_open
    }
    CO_OUTBOUND_SHIPMENTS {
        int outbound_shipment_id PK
        int sales_order_id FK
        int warehouse_id FK
        int carrier_id FK
        varchar ship_mode
        varchar tracking_number UK
        timestamp shipped_at
        int delivery_zone
        date promised_delivery_on
        timestamp delivered_at
        boolean on_time
        numeric weight_kg
        int cartons
        numeric freight_cost
        varchar status
    }
    CO_OUTBOUND_SHIPMENT_LINES {
        int outbound_shipment_line_id PK
        int outbound_shipment_id FK
        int sales_order_line_id FK
        int product_id FK
        int qty_shipped
    }
    CO_RETURNS {
        int return_id PK
        varchar rma_number UK
        int outbound_shipment_line_id UK,FK
        int customer_id FK
        int product_id FK
        timestamp returned_at
        int qty_returned
        varchar return_reason
        varchar disposition
        numeric credit_amount
        numeric restocking_fee
    }

    CO_WAREHOUSES ||--o{ CO_CUSTOMERS : serves
    CO_WAREHOUSES ||--o{ CO_SALES_ORDERS : fulfills
    CO_WAREHOUSES ||--o{ CO_OUTBOUND_SHIPMENTS : dispatches
    CO_CUSTOMERS ||--o{ CO_SALES_ORDERS : places
    CO_CUSTOMERS ||--o{ CO_RETURNS : initiates
    CO_PRODUCTS ||--o{ CO_SALES_ORDER_LINES : ordered_in
    CO_PRODUCTS ||--o{ CO_OUTBOUND_SHIPMENT_LINES : shipped_in
    CO_PRODUCTS ||--o{ CO_RETURNS : returned_in
    CO_SALES_ORDERS ||--|{ CO_SALES_ORDER_LINES : contains
    CO_SALES_ORDERS ||--o{ CO_OUTBOUND_SHIPMENTS : shipped_via
    CO_CARRIERS ||--o{ CO_OUTBOUND_SHIPMENTS : carries
    CO_OUTBOUND_SHIPMENTS ||--|{ CO_OUTBOUND_SHIPMENT_LINES : contains
    CO_SALES_ORDER_LINES ||--o{ CO_OUTBOUND_SHIPMENT_LINES : fulfilled_by
    CO_OUTBOUND_SHIPMENT_LINES ||--o| CO_RETURNS : results_in

    %% =========================================================================
    %% SCHEMA: dataco (DataCo — Global Retail Orders & Clickstream)
    %% =========================================================================
    DATACO_DEPARTMENTS {
        int department_id PK
        varchar department_name UK
    }
    DATACO_CATEGORIES {
        int category_id PK
        varchar category_name
        int department_id FK
    }
    DATACO_PRODUCTS {
        int product_card_id PK
        int category_id FK
        varchar product_name
        numeric product_price
        text product_image
        int product_status
        text product_description
    }
    DATACO_CUSTOMERS {
        int customer_id PK
        varchar customer_fname
        varchar customer_lname
        varchar customer_segment
        varchar customer_street
        varchar customer_city
        varchar customer_state
        varchar customer_country
        varchar customer_zipcode
        double latitude
        double longitude
        text_arr dq_flags
    }
    DATACO_ORDERS {
        int order_id PK
        int customer_id FK
        timestamp order_date
        varchar order_city
        varchar order_state
        varchar order_country
        varchar order_region
        varchar order_zipcode
        varchar market
        varchar order_status
        varchar payment_type
        varchar shipping_mode
        timestamp shipping_date
        varchar delivery_status
        int days_for_shipping_real
        int days_for_shipment_scheduled
        smallint late_delivery_risk
        text_arr dq_flags
    }
    DATACO_ORDER_ITEMS {
        int order_item_id PK
        int order_id FK
        int product_card_id FK
        int quantity
        numeric product_price
        numeric discount_amount
        numeric discount_rate
        numeric gross_sales
        numeric net_total
        numeric profit_ratio
        numeric benefit_per_order
    }
    DATACO_ACCESS_LOGS {
        bigserial log_id PK
        text product_name_raw
        text category_raw
        text department_raw
        timestamp access_timestamp
        varchar month_label
        smallint hour_of_day
        inet ip_address
        text url
        int map_id FK
        boolean is_exact_duplicate_in_source
        text_arr dq_flags
    }

    DATACO_DEPARTMENTS ||--|{ DATACO_CATEGORIES : groups
    DATACO_CATEGORIES ||--|{ DATACO_PRODUCTS : classifies
    DATACO_CUSTOMERS ||--o{ DATACO_ORDERS : places
    DATACO_ORDERS ||--|{ DATACO_ORDER_ITEMS : contains
    DATACO_PRODUCTS ||--o{ DATACO_ORDER_ITEMS : ordered_in
    DATACO_PRODUCTS ||--o{ CORE_DATACO_ACCESS_LOG_PRODUCT_MAP : maps
    DATACO_CATEGORIES ||--o{ CORE_DATACO_ACCESS_LOG_PRODUCT_MAP : maps
    DATACO_DEPARTMENTS ||--o{ CORE_DATACO_ACCESS_LOG_PRODUCT_MAP : maps
    CORE_DATACO_ACCESS_LOG_PRODUCT_MAP ||--o{ DATACO_ACCESS_LOGS : resolves

    %% =========================================================================
    %% SCHEMA: vp (Vendor_Performance — 2024 Beverage Procurement & Sales)
    %% =========================================================================
    VP_VENDORS {
        int vendor_number PK
        varchar canonical_vendor_name
    }
    VP_VENDOR_NAME_ALIASES {
        serial alias_id PK
        int vendor_number FK
        varchar raw_vendor_name
        varchar source_file
    }
    VP_STORES {
        int store_id PK
        varchar city
        text_arr dq_flags
    }
    VP_PRODUCTS {
        serial brand_id PK
        int source_brand_code UK
        int primary_vendor_number FK
        text description
        varchar size_label
        numeric volume_ml
        smallint classification
        numeric retail_price
        numeric purchase_price
        text_arr dq_flags
    }
    VP_INVENTORY_SNAPSHOTS {
        varchar snapshot_type PK
        int store_id PK,FK
        int brand_id PK,FK
        varchar inventory_id_raw
        date snapshot_date
        int on_hand_qty
        numeric unit_price
        text_arr dq_flags
    }
    VP_PURCHASE_ORDERS {
        int po_number PK
        int vendor_number FK
        date po_date
    }
    VP_VENDOR_INVOICES {
        int po_number PK,FK
        int invoice_vendor_number FK
        date po_date
        date invoice_date
        date pay_date
        int total_quantity
        numeric total_dollars
        numeric freight_cost
        varchar approval
        boolean po_vendor_matches
        text_arr dq_flags
    }
    VP_PURCHASE_ORDER_LINES {
        bigserial purchase_line_id PK
        int po_number FK
        int vendor_number FK
        int store_id FK
        int brand_id FK
        varchar inventory_id_raw
        date receiving_date
        date invoice_date
        date pay_date
        numeric purchase_price
        int quantity
        numeric dollars
        smallint classification
        varchar size_raw
        text_arr dq_flags
    }
    VP_SALES_TRANSACTIONS {
        bigserial sale_id PK
        int store_id FK
        int brand_id FK
        int vendor_number FK
        varchar inventory_id_raw
        date sales_date
        int sales_quantity
        numeric sales_price
        numeric sales_dollars
        numeric volume_ml
        smallint classification
        numeric excise_tax
        text_arr dq_flags
    }

    VP_VENDORS ||--o{ VP_VENDOR_NAME_ALIASES : aliases
    VP_VENDORS ||--o{ VP_PRODUCTS : primary_supplier
    VP_VENDORS ||--o{ VP_PURCHASE_ORDERS : awarded
    VP_VENDORS ||--o{ VP_VENDOR_INVOICES : invoiced_by
    VP_VENDORS ||--o{ VP_SALES_TRANSACTIONS : supplies
    VP_STORES ||--o{ VP_INVENTORY_SNAPSHOTS : holds
    VP_STORES ||--o{ VP_PURCHASE_ORDER_LINES : receives_at
    VP_STORES ||--o{ VP_SALES_TRANSACTIONS : sells_at
    VP_PRODUCTS ||--o{ VP_INVENTORY_SNAPSHOTS : tracked_in
    VP_PRODUCTS ||--o{ VP_PURCHASE_ORDER_LINES : purchased_in
    VP_PRODUCTS ||--o{ VP_SALES_TRANSACTIONS : sold_in
    VP_PURCHASE_ORDERS ||--|{ VP_PURCHASE_ORDER_LINES : "contains (po_number, vendor_number)"
    VP_PURCHASE_ORDERS ||--|| VP_VENDOR_INVOICES : billed_by

    %% =========================================================================
    %% SCHEMA: retail (Inventory — 2022-2024 Store Demand Forecasting)
    %% =========================================================================
    RETAIL_STORES {
        varchar store_id PK
    }
    RETAIL_PRODUCTS {
        varchar product_id PK
    }
    RETAIL_DEMAND_FORECAST_INVENTORY {
        date record_date PK
        varchar store_id PK,FK
        varchar product_id PK,FK
        varchar region
        varchar category
        int inventory_level
        int units_sold
        int units_ordered
        numeric demand_forecast
        numeric price
        int discount_pct
        varchar weather_condition
        boolean is_holiday_promo
        numeric competitor_pricing
        varchar seasonality
        text_arr dq_flags
    }

    RETAIL_STORES ||--o{ RETAIL_DEMAND_FORECAST_INVENTORY : records
    RETAIL_PRODUCTS ||--o{ RETAIL_DEMAND_FORECAST_INVENTORY : tracked_in

    %% =========================================================================
    %% SCHEMA: grocery (Grocery_Inventory — Perishable Stock)
    %% =========================================================================
    GROCERY_SUPPLIERS {
        serial supplier_id PK
        varchar normalized_supplier_name UK
    }
    GROCERY_INVENTORY_RECORDS {
        varchar source_inventory_record_id PK
        int supplier_id FK
        varchar raw_supplier_id
        varchar raw_supplier_name
        varchar product_name
        varchar category_raw
        varchar warehouse_location
        varchar status
        date date_received
        date last_order_date
        date expiration_date
        int stock_quantity
        int reorder_level
        int reorder_quantity
        numeric unit_price
        int sales_volume
        int inventory_turnover_rate
        numeric percentage_share
        text_arr dq_flags
    }

    GROCERY_SUPPLIERS ||--o{ GROCERY_INVENTORY_RECORDS : supplies

    %% =========================================================================
    %% SCHEMA: logistics (Logistic — 2023 Domestic Shipments)
    %% =========================================================================
    LOGISTICS_WAREHOUSES {
        varchar warehouse_code PK
    }
    LOGISTICS_CARRIERS {
        varchar carrier_name PK
    }
    LOGISTICS_SHIPMENTS {
        varchar shipment_id PK
        varchar origin_warehouse FK
        varchar carrier_name FK
        varchar destination_city
        date shipment_date
        date delivery_date
        numeric weight_kg
        numeric cost
        varchar status
        int distance_miles
        int transit_days
        text_arr dq_flags
    }

    LOGISTICS_WAREHOUSES ||--o{ LOGISTICS_SHIPMENTS : originates
    LOGISTICS_CARRIERS ||--o{ LOGISTICS_SHIPMENTS : carries

    %% =========================================================================
    %% SCHEMA: procurement (Supplier — 2022-2024 Procurement KPIs)
    %% =========================================================================
    PROCUREMENT_SUPPLIERS {
        serial supplier_id PK
        varchar raw_supplier_name UK
        varchar normalized_supplier_name
    }
    PROCUREMENT_PURCHASE_ORDERS {
        varchar po_id PK
        int supplier_id FK
        varchar raw_supplier_name
        date order_date
        date delivery_date
        varchar item_category
        varchar order_status
        int quantity
        numeric unit_price
        numeric negotiated_price
        int defective_units
        boolean compliance_flag
        text_arr dq_flags
    }

    PROCUREMENT_SUPPLIERS ||--o{ PROCUREMENT_PURCHASE_ORDERS : fulfills

    %% =========================================================================
    %% SCHEMA: risk (Risk — 2024-2025 Global Disruption & Risk)
    %% =========================================================================
    RISK_PORTS {
        varchar port_name PK
    }
    RISK_SHIPMENT_RISK_EVENTS {
        varchar shipment_id PK
        date event_date
        varchar origin_port FK
        varchar destination_port FK
        varchar transport_mode
        varchar product_category
        numeric distance_km
        numeric weight_mt
        numeric fuel_price_index
        numeric geopolitical_risk_score
        varchar weather_condition
        numeric carrier_reliability_score
        numeric lead_time_days
        boolean disruption_occurred
        text_arr dq_flags
    }

    RISK_PORTS ||--o{ RISK_SHIPMENT_RISK_EVENTS : origin_port
    RISK_PORTS ||--o{ RISK_SHIPMENT_RISK_EVENTS : destination_port
```

---

## 3. Schema-Specific Architectural Corrections Applied

1. **Grocery (`grocery` schema):**
   - `Supplier_ID` is 990 unique row-level strings and is **never** used as a supplier primary key. Instead, `grocery.suppliers` is normalized on `Supplier_Name` (350 distinct suppliers) with surrogate `supplier_id SERIAL PK`, while `raw_supplier_id` is preserved on `grocery.inventory_records`.
   - `Warehouse_Location` (990 unique street addresses) is **not** promoted into a fake warehouse master table; it remains an attribute on `grocery.inventory_records`.
   - `Product_ID` is stored as `source_inventory_record_id` (PK of `grocery.inventory_records`) rather than a globally verified product master key.

2. **Vendor Performance (`vp` schema):**
   - `vp.products` introduces surrogate `brand_id SERIAL PRIMARY KEY` while preserving `source_brand_code INTEGER UNIQUE NOT NULL` (original `Brand` column).
   - `vp.purchase_order_lines` uses surrogate `purchase_line_id BIGSERIAL PRIMARY KEY`, preserving all 2,372,474 purchase lines including 383,602 split-receipt / duplicate `(PONumber, InventoryId)` rows.
   - `vp.purchase_orders` enforces 100% consistent `(po_number, vendor_number)` headers from `purchases.csv` (`UNIQUE (po_number, vendor_number)`), and `vp.purchase_order_lines` enforces `FOREIGN KEY (po_number, vendor_number) REFERENCES vp.purchase_orders(po_number, vendor_number)`.
   - `vp.vendor_invoices` preserves all 5,543 rows of `vendor_invoice.csv` and flags the 1,336 `PONumber`s (621,990 purchase lines) where `vendor_invoice.VendorNumber != purchases.VendorNumber` via `po_vendor_matches = FALSE` and `dq_flags = '{PO_VENDOR_MISMATCH_WITH_PURCHASES}'`.
   - `vp.mv_vendor_performance_summary` is implemented as a PostgreSQL `MATERIALIZED VIEW` (indexed on `(vendor_number, brand_id)`) instead of a redundant static table.

3. **Procurement (`procurement` schema):**
   - `procurement.suppliers` introduces surrogate `supplier_id SERIAL PRIMARY KEY`, preserving `raw_supplier_name` (`Alpha_Inc`, etc.) alongside `normalized_supplier_name` (`Alpha Inc`, etc.).

4. **Logistics & Risk (`logistics` and `risk` schemas):**
   - Kept completely separate; `logistics.shipments.shipment_id` (`SH10000`+) and `risk.shipment_risk_events.shipment_id` (`SC-10000`+) are never joined on assumed IDs.

5. **Analytics (`analytics` schema):**
   - Unified analytical views (`v_unified_shipments`, `v_unified_suppliers`, `v_unified_inventory`, `v_unified_orders`, `v_unified_data_quality_issues`) combine unrelated sources strictly via `UNION ALL`, always exposing `source_system` and `source_record_id`.

6. **Data Quality (`dq_flags TEXT[]`):**
   - Every source record is preserved verbatim (0 silent deletions, 0 silent date rewrites, 0 dropped unmatched rows). Missing values and domain anomalies are recorded in `dq_flags TEXT[]` and surfaced via `analytics.v_unified_data_quality_issues`.
