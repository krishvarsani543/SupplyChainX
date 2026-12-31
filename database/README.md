# SupplyChainX — PostgreSQL Database Architecture & Documentation

## 1. Architecture Overview

**SupplyChainX** integrates **8 independent supply chain datasets** (22 CSV files, ~16.25 million total records) into a clean, scalable, **PostgreSQL multi-schema architecture**.

Rather than forcing unrelated datasets into artificial shared tables with fabricated foreign keys, SupplyChainX follows a **bounded-context + conformed mapping** pattern:

- **8 Source-Aligned Operational Schemas:** `co`, `dataco`, `vp`, `retail`, `grocery`, `logistics`, `procurement`, `risk` — preserving each dataset's exact grain, integrity rules, and real-world semantics.
- **1 Conformed Mapping & Metadata Schema (`core`):** Source registry, verified entity resolution (`DataCo` clickstream logs ↔ `DataCo` products), and semantic category/location cross-walks.
- **1 Unified Reporting Schema (`analytics`):** Cross-dataset `UNION ALL` analytical views exposing `source_system` and `source_record_id` without fabricating entity joins.

---

## 2. Complete Table & View Inventory

| # | Schema | Object Name | Type | Est. Row Count | Grain / Description |
| :-: | :--- | :--- | :--- | ---: | :--- |
| 1 | `core` | `source_systems` | Table | 8 | Registry of the 8 raw datasets, date spans, and source folders |
| 2 | `core` | `canonical_categories` | Table | 14 | Conformed semantic category reference taxonomy |
| 3 | `core` | `dataset_category_map` | Table | ~120 | Maps source categories per dataset to canonical categories (`UNMAPPED` preserved) |
| 4 | `core` | `canonical_locations` | Table | ~40 | Normalized city/state/country/port reference locations |
| 5 | `core` | `dataset_location_map` | Table | ~100 | Maps source cities/ports/warehouses per dataset to canonical locations |
| 6 | `core` | `dataco_access_log_product_map` | Table | ~152 | Resolves `dataco.access_logs` raw product/category/dept strings to `dataco.products` (72/76 matched, 4 preserved as `UNMATCHED`) |
| 7 | `co` | `warehouses` | Table | 1 | `Customer_Orders` distribution center (`CENTRAL`, Joliet IL) |
| 8 | `co` | `carriers` | Table | 4 | Parcel & LTL freight carriers |
| 9 | `co` | `customers` | Table | 120 | B2B retail & e-commerce customer accounts |
| 10 | `co` | `products` | Table | 600 | Home goods SKU catalog |
| 11 | `co` | `sales_orders` | Table | 6,420 | Customer sales order headers (2025) |
| 12 | `co` | `sales_order_lines` | Table | 50,352 | Order line items with ordered/shipped/cancelled/open quantities |
| 13 | `co` | `outbound_shipments` | Table | 8,018 | Outbound shipment dispatches and promised/actual delivery timestamps |
| 14 | `co` | `outbound_shipment_lines` | Table | 49,629 | Shipment line quantities linked to sales order lines |
| 15 | `co` | `returns` | Table | 1,526 | Customer RMA returns linked 1:0..1 to shipment lines |
| 16 | `dataco` | `departments` | Table | 11 | Store departments |
| 17 | `dataco` | `categories` | Table | 51 | Product categories (`category_id` 13 & 37 both named `Electronics` under different departments) |
| 18 | `dataco` | `products` | Table | 118 | Product catalog normalized from `DataCoSupplyChainDataset.csv` |
| 19 | `dataco` | `customers` | Table | 20,652 | Customer master normalized from `DataCoSupplyChainDataset.csv` |
| 20 | `dataco` | `orders` | Table | 65,752 | Order headers + delivery/shipping status & late delivery risk |
| 21 | `dataco` | `order_items` | Table | 180,519 | Order line items with pricing, discounts, sales, and profit metrics |
| 22 | `dataco` | `access_logs` | Table | 469,977 | Raw web clickstream logs (`tokenized_access_logs.csv`), all rows retained including 3,249 duplicates |
| 23 | `vp` | `vendors` | Table | 132 | Union of all `VendorNumber`s across all 7 `Vendor_Performance` CSVs |
| 24 | `vp` | `vendor_name_aliases` | Table | ~140 | Preserves raw padded/variant `VendorName` strings per `VendorNumber` |
| 25 | `vp` | `stores` | Table | 80 | Union of stores `1..79, 81` (`Store 46` city recovered from `begin_inventory`) |
| 26 | `vp` | `products` | Table | 12,261 | Beverage products with surrogate `brand_id` PK and `source_brand_code` (`Brand`) UK |
| 27 | `vp` | `inventory_snapshots` | Table | 431,018 | Unified beginning (`2024-01-01`, 206,529) & ending (`2024-12-31`, 224,489) store-brand stock |
| 28 | `vp` | `purchase_orders` | Table | 5,543 | Authoritative `(po_number, vendor_number)` PO headers derived from `purchases.csv` |
| 29 | `vp` | `vendor_invoices` | Table | 5,543 | AP invoice records from `vendor_invoice.csv`, flagging 1,336 PO-vendor mismatches |
| 30 | `vp` | `purchase_order_lines` | Table | 2,372,474 | Split receipt purchase lines preserving all duplicate `(PONumber, InventoryId)` pairs |
| 31 | `vp` | `sales_transactions` | Table | 12,825,363 | Retail POS sales transactions (monthly range-partitioned by `sales_date`) |
| 32 | `vp` | `mv_vendor_performance_summary` | Materialized View | ~10,693 | Aggregated vendor-brand procurement, sales, freight, gross profit, margin & turnover KPIs |
| 33 | `retail` | `stores` | Table | 5 | Store master (`S001`–`S005`) |
| 34 | `retail` | `products` | Table | 20 | Product master (`P0001`–`P0020`) |
| 35 | `retail` | `demand_forecast_inventory` | Table | 73,100 | Daily store-product inventory, sales, demand forecast, weather, promo & seasonality |
| 36 | `grocery` | `suppliers` | Table | 350 | Normalized suppliers derived from distinct `Supplier_Name` (NOT row-level `Supplier_ID`) |
| 37 | `grocery` | `inventory_records` | Table | 990 | Per-record grocery inventory keyed by `source_inventory_record_id` (`Product_ID`), preserving `raw_supplier_id` and `warehouse_location` |
| 38 | `logistics` | `warehouses` | Table | 10 | Origin warehouse codes (`Warehouse_ATL`, etc.) |
| 39 | `logistics` | `carriers` | Table | 7 | Parcel/freight carriers (`UPS`, `FedEx`, `DHL`, etc.) |
| 40 | `logistics` | `shipments` | Table | 2,000 | Domestic shipments (`SH10000`+) with nullable delivery/cost & DQ flags |
| 41 | `procurement` | `suppliers` | Table | 5 | Supplier master with surrogate `supplier_id` PK + `raw_supplier_name` & `normalized_supplier_name` |
| 42 | `procurement` | `purchase_orders` | Table | 777 | Procurement KPI POs (`PO-00001`+) with compliance & defect metrics |
| 43 | `risk` | `ports` | Table | 9 | Global maritime/air hub ports |
| 44 | `risk` | `shipment_risk_events` | Table | 5,000 | Global shipment risk & disruption records (`SC-10000`+) |
| 45 | `analytics` | `v_unified_shipments` | View | ~80,770 | `UNION ALL` across `co`, `dataco`, `logistics`, `risk` shipments |
| 46 | `analytics` | `v_unified_suppliers` | View | 487 | `UNION ALL` across `vp`, `grocery`, `procurement` suppliers |
| 47 | `analytics` | `v_unified_inventory` | View | 505,108 | `UNION ALL` across `vp`, `retail`, `grocery` inventory records |
| 48 | `analytics` | `v_unified_orders` | View | ~78,492 | `UNION ALL` across `co`, `dataco`, `vp`, `procurement` orders/POs |
| 49 | `analytics` | `v_unified_data_quality_issues` | View | dynamic | `UNION ALL` surfacing every flagged record and `dq_flags` across all schemas |

---

## 3. Primary Keys, Foreign Keys & Composite Keys

### 3.1 Single-Column Primary Keys & Surrogate Keys
- `core.source_systems`: `PK (source_system_code)`
- `core.canonical_categories`: `PK (canonical_category_id)`
- `core.dataset_category_map`: `PK (category_map_id)`
- `core.canonical_locations`: `PK (canonical_location_id)`
- `core.dataset_location_map`: `PK (location_map_id)`
- `core.dataco_access_log_product_map`: `PK (map_id)`
- `co.warehouses`: `PK (warehouse_id)`
- `co.carriers`: `PK (carrier_id)`
- `co.customers`: `PK (customer_id)`
- `co.products`: `PK (product_id)`
- `co.sales_orders`: `PK (sales_order_id)`
- `co.sales_order_lines`: `PK (sales_order_line_id)`
- `co.outbound_shipments`: `PK (outbound_shipment_id)`
- `co.outbound_shipment_lines`: `PK (outbound_shipment_line_id)`
- `co.returns`: `PK (return_id)`
- `dataco.departments`: `PK (department_id)`
- `dataco.categories`: `PK (category_id)`
- `dataco.products`: `PK (product_card_id)`
- `dataco.customers`: `PK (customer_id)`
- `dataco.orders`: `PK (order_id)`
- `dataco.order_items`: `PK (order_item_id)`
- `dataco.access_logs`: `PK (log_id BIGSERIAL)`
- `vp.vendors`: `PK (vendor_number)`
- `vp.vendor_name_aliases`: `PK (alias_id SERIAL)`
- `vp.stores`: `PK (store_id)`
- `vp.products`: `PK (brand_id SERIAL)` *(surrogate PK; `source_brand_code` is `UNIQUE NOT NULL`)*
- `vp.purchase_orders`: `PK (po_number)`
- `vp.vendor_invoices`: `PK (po_number)`
- `vp.purchase_order_lines`: `PK (purchase_line_id BIGSERIAL)` *(surrogate PK preserving split receipts)*
- `vp.sales_transactions`: `PK (sale_id, sales_date)` *(partitioned table requires partition key `sales_date` in PK; `sale_id` generated via `BIGSERIAL`)*
- `retail.stores`: `PK (store_id)`
- `retail.products`: `PK (product_id)`
- `grocery.suppliers`: `PK (supplier_id SERIAL)` *(normalized from `Supplier_Name`)*
- `grocery.inventory_records`: `PK (source_inventory_record_id)` *(from `Product_ID`)*
- `logistics.warehouses`: `PK (warehouse_code)`
- `logistics.carriers`: `PK (carrier_name)`
- `logistics.shipments`: `PK (shipment_id)`
- `procurement.suppliers`: `PK (supplier_id SERIAL)` *(surrogate PK)*
- `procurement.purchase_orders`: `PK (po_id)`
- `risk.ports`: `PK (port_name)`
- `risk.shipment_risk_events`: `PK (shipment_id)`

### 3.2 Composite Keys & Unique Constraints
| Table | Key Type | Columns | Purpose |
| :--- | :--- | :--- | :--- |
| `vp.inventory_snapshots` | Composite PK | `(snapshot_type, store_id, brand_id)` | Uniquely identifies each store-product stock snapshot for `BEGIN` (`2024-01-01`) and `END` (`2024-12-31`) |
| `vp.sales_transactions` | Composite PK | `(sale_id, sales_date)` | Required by PostgreSQL declarative range partitioning on `sales_date` while preserving row-level uniqueness |
| `vp.mv_vendor_performance_summary` | Unique Index | `(vendor_number, brand_id)` | Uniquely identifies vendor-brand KPI rollups & supports `REFRESH MATERIALIZED VIEW CONCURRENTLY` |
| `vp.purchase_orders` | Composite UK | `(po_number, vendor_number)` | Target for composite FK enforcing strict PO-to-vendor consistency on `vp.purchase_order_lines` |
| `vp.vendor_name_aliases` | Composite UK | `(vendor_number, raw_vendor_name, source_file)` | Prevents duplicate alias logging per source file |
| `retail.demand_forecast_inventory` | Composite PK | `(record_date, store_id, product_id)` | Empirically verified 100% unique (731 dates × 5 stores × 20 products = 73,100 rows) |
| `co.sales_order_lines` | Composite UK | `(sales_order_id, line_number)` | Guarantees line numbers do not collide within a sales order |
| `core.dataset_category_map` | Composite UK | `(source_system_code, source_category_name)` | One mapping entry per raw category per dataset |
| `core.dataset_location_map` | Composite UK | `(source_system_code, location_role, source_location_value)` | One mapping entry per raw location and role per dataset |
| `core.dataco_access_log_product_map` | Composite UK | `(product_name_norm, category_norm, department_norm)` | Deterministic lookup key for clickstream-to-catalog resolution |

### 3.3 Foreign Keys
- **`core`:**
  - `core.dataset_category_map(source_system_code)` → `core.source_systems(source_system_code)`
  - `core.dataset_category_map(canonical_category_id)` → `core.canonical_categories(canonical_category_id)` *(nullable)*
  - `core.dataset_location_map(source_system_code)` → `core.source_systems(source_system_code)`
  - `core.dataset_location_map(canonical_location_id)` → `core.canonical_locations(canonical_location_id)` *(nullable)*
  - `core.dataco_access_log_product_map(product_card_id)` → `dataco.products(product_card_id)` *(nullable)*
  - `core.dataco_access_log_product_map(category_id)` → `dataco.categories(category_id)` *(nullable)*
  - `core.dataco_access_log_product_map(department_id)` → `dataco.departments(department_id)` *(nullable)*
- **`co`:**
  - `co.customers(warehouse_id)` → `co.warehouses(warehouse_id)`
  - `co.sales_orders(customer_id)` → `co.customers(customer_id)`
  - `co.sales_orders(warehouse_id)` → `co.warehouses(warehouse_id)`
  - `co.sales_order_lines(sales_order_id)` → `co.sales_orders(sales_order_id)`
  - `co.sales_order_lines(product_id)` → `co.products(product_id)`
  - `co.outbound_shipments(sales_order_id)` → `co.sales_orders(sales_order_id)`
  - `co.outbound_shipments(warehouse_id)` → `co.warehouses(warehouse_id)`
  - `co.outbound_shipments(carrier_id)` → `co.carriers(carrier_id)`
  - `co.outbound_shipment_lines(outbound_shipment_id)` → `co.outbound_shipments(outbound_shipment_id)`
  - `co.outbound_shipment_lines(sales_order_line_id)` → `co.sales_order_lines(sales_order_line_id)`
  - `co.outbound_shipment_lines(product_id)` → `co.products(product_id)`
  - `co.returns(outbound_shipment_line_id)` → `co.outbound_shipment_lines(outbound_shipment_line_id)`
  - `co.returns(customer_id)` → `co.customers(customer_id)`
  - `co.returns(product_id)` → `co.products(product_id)`
- **`dataco`:**
  - `dataco.categories(department_id)` → `dataco.departments(department_id)`
  - `dataco.products(category_id)` → `dataco.categories(category_id)`
  - `dataco.orders(customer_id)` → `dataco.customers(customer_id)`
  - `dataco.order_items(order_id)` → `dataco.orders(order_id)`
  - `dataco.order_items(product_card_id)` → `dataco.products(product_card_id)`
  - `dataco.access_logs(map_id)` → `core.dataco_access_log_product_map(map_id)`
- **`vp`:**
  - `vp.vendor_name_aliases(vendor_number)` → `vp.vendors(vendor_number)`
  - `vp.products(primary_vendor_number)` → `vp.vendors(vendor_number)`
  - `vp.inventory_snapshots(store_id)` → `vp.stores(store_id)`
  - `vp.inventory_snapshots(brand_id)` → `vp.products(brand_id)`
  - `vp.purchase_orders(vendor_number)` → `vp.vendors(vendor_number)`
  - `vp.vendor_invoices(po_number)` → `vp.purchase_orders(po_number)`
  - `vp.vendor_invoices(invoice_vendor_number)` → `vp.vendors(vendor_number)`
  - `vp.purchase_order_lines(po_number, vendor_number)` → `vp.purchase_orders(po_number, vendor_number)` *(composite FK)*
  - `vp.purchase_order_lines(store_id)` → `vp.stores(store_id)`
  - `vp.purchase_order_lines(brand_id)` → `vp.products(brand_id)`
  - `vp.sales_transactions(store_id)` → `vp.stores(store_id)`
  - `vp.sales_transactions(brand_id)` → `vp.products(brand_id)`
  - `vp.sales_transactions(vendor_number)` → `vp.vendors(vendor_number)`
- **`retail`:**
  - `retail.demand_forecast_inventory(store_id)` → `retail.stores(store_id)`
  - `retail.demand_forecast_inventory(product_id)` → `retail.products(product_id)`
- **`grocery`:**
  - `grocery.inventory_records(supplier_id)` → `grocery.suppliers(supplier_id)`
- **`logistics`:**
  - `logistics.shipments(origin_warehouse)` → `logistics.warehouses(warehouse_code)`
  - `logistics.shipments(carrier_name)` → `logistics.carriers(carrier_name)`
- **`procurement`:**
  - `procurement.purchase_orders(supplier_id)` → `procurement.suppliers(supplier_id)`
- **`risk`:**
  - `risk.shipment_risk_events(origin_port)` → `risk.ports(port_name)`
  - `risk.shipment_risk_events(destination_port)` → `risk.ports(port_name)`

---

## 4. Source-to-Target Dataset Mappings

| Source CSV (`data/raw/...`) | Target Schema.Table(s) | Key Transformations & Lineage Rules |
| :--- | :--- | :--- |
| `Customer_Orders/warehouses.csv` | `co.warehouses` | Direct 1:1 load; date parsed (`YYYY-MM-DD`). |
| `Customer_Orders/carriers.csv` | `co.carriers` | Direct 1:1 load. |
| `Customer_Orders/customers.csv` | `co.customers` | Direct 1:1 load; `postal_code` stored as `VARCHAR(16)` to preserve leading zeros; nullable `account_closed_on`. |
| `Customer_Orders/products.csv` | `co.products` | Direct 1:1 load; nullable `discontinued_on`. |
| `Customer_Orders/sales_orders.csv` | `co.sales_orders` | Direct 1:1 load. |
| `Customer_Orders/sales_order_lines.csv` | `co.sales_order_lines` | Direct 1:1 load. |
| `Customer_Orders/outbound_shipments.csv` | `co.outbound_shipments` | Direct 1:1 load; nullable `delivered_at` & `on_time` for `IN TRANSIT` shipments. |
| `Customer_Orders/outbound_shipment_lines.csv` | `co.outbound_shipment_lines` | Direct 1:1 load. |
| `Customer_Orders/returns.csv` | `co.returns` | Direct 1:1 load. |
| `DataCo/DataCoSupplyChainDataset.csv` | `dataco.departments`, `dataco.categories`, `dataco.products`, `dataco.customers`, `dataco.orders`, `dataco.order_items` | Read as `latin-1`. Normalized via verified 100% functional dependencies. Masked `Customer Email`/`Password` (`XXXXXXXXX`) omitted or flagged; `Customer Zipcode` cast to string; `M/D/YYYY H:MM` timestamps parsed to `TIMESTAMP`. |
| `DataCo/tokenized_access_logs.csv` | `dataco.access_logs` + `core.dataco_access_log_product_map` | All 469,977 rows loaded (3,249 duplicates flagged with `is_exact_duplicate_in_source = TRUE`). Trimmed/lowercased product/category/dept names resolve 72/76 products & 31/33 categories via mapping table; 4 unmatched products preserved with `match_status = 'UNMATCHED'`. |
| `DataCo/DescriptionDataCoSupplyChain.csv` | Documentation metadata (`core` / `README`) | Used as field dictionary reference; no operational rows. |
| `Vendor_Performance/purchase_prices.csv` | `vp.products`, `vp.vendors`, `vp.vendor_name_aliases` | Generates surrogate `brand_id SERIAL PK`; preserves original `Brand` in `source_brand_code`. Parses `Volume` to `volume_ml` (`NULL` if non-numeric/missing). |
| `Vendor_Performance/begin_inventory.csv` & `end_inventory.csv` | `vp.stores`, `vp.inventory_snapshots` | Union of stores (`1..79, 81`); `Store 46` city recovered from `begin_inventory` (`dq_flags` notes `END_INVENTORY_CITY_NULL`). Combined with `snapshot_type IN ('BEGIN','END')`, resolving `Brand -> brand_id`. |
| `Vendor_Performance/purchases.csv` | `vp.purchase_orders`, `vp.purchase_order_lines`, `vp.vendors`, `vp.stores` | Extracts distinct `(PONumber, VendorNumber, PODate)` into `vp.purchase_orders` (100% unique 5,543 POs). Inserts all 2,372,474 lines into `vp.purchase_order_lines` with surrogate `purchase_line_id` and composite FK `(po_number, vendor_number)`. |
| `Vendor_Performance/vendor_invoice.csv` | `vp.vendor_invoices` | Loads all 5,543 invoices; compares `VendorNumber` against `vp.purchase_orders.vendor_number` and sets `po_vendor_matches = FALSE` + `dq_flags` for the 1,336 mismatched POs. |
| `Vendor_Performance/sales.csv` | `vp.sales_transactions` | Streamed via PostgreSQL `COPY` into monthly range partitions (`2024-01`..`2024-12`); maps `Brand -> brand_id` and preserves `InventoryId` in `inventory_id_raw`. |
| `Vendor_Performance/vendor_sales_summary.csv` | `vp.mv_vendor_performance_summary` (Materialized View) + validation benchmark | Derived dynamically in PostgreSQL from `vp` base tables; raw CSV used in `validate_data.py` to reconcile KPI calculations. |
| `Inventory/retail_store_inventory.csv` | `retail.stores`, `retail.products`, `retail.demand_forecast_inventory` | Extracts distinct 5 stores & 20 products; loads all 73,100 daily records keeping `Region` and `Category` on the fact table due to verified non-functional dependency. |
| `Grocery_Inventory/Grocery_Inventory.csv` | `grocery.suppliers`, `grocery.inventory_records` | Deduplicates 350 suppliers by `Supplier_Name` into `grocery.suppliers`. Maps `Product_ID -> source_inventory_record_id`, preserves `Supplier_ID -> raw_supplier_id`, preserves `Warehouse_Location`, strips `$`/`%` for numeric types, keeps 1 NULL `Catagory`. |
| `Logistic/logistics_shipments_dataset.csv` | `logistics.warehouses`, `logistics.carriers`, `logistics.shipments` | Extracts 10 warehouses & 7 carriers; preserves all 2,000 shipments (`SH10000`+), nullable `Delivery_Date`/`Cost`, and flags date/transit anomalies. |
| `Supplier/Procurement KPI Analysis Dataset.csv` | `procurement.suppliers`, `procurement.purchase_orders` | Creates `procurement.suppliers` with surrogate `supplier_id` + normalized name (`Alpha_Inc` → `Alpha Inc`); preserves `raw_supplier_name` & all 777 POs (`PO-00001`+). |
| `Risk/global_supply_chain_risk_2026.csv` | `risk.ports`, `risk.shipment_risk_events` | Extracts 9 unique ports (`Origin_Port ∪ Destination_Port`); loads all 5,000 risk records (`SC-10000`+). |

---

## 5. Data Quality Handling Strategy

All anomalies are **retained verbatim** and tagged in `dq_flags TEXT[] DEFAULT '{}'` (never silently fixed or dropped):

| Schema.Table | Anomaly / Missing Value | Observed Count | DQ Flag Code | Handling Rule |
| :--- | :--- | ---: | :--- | :--- |
| `dataco.customers` | Missing `Customer Lname` | 8 | `NULL_CUSTOMER_LNAME` | Stored as `NULL` |
| `dataco.customers` | Missing `Customer Zipcode` | 3 | `NULL_CUSTOMER_ZIPCODE` | Stored as `NULL` |
| `dataco.orders` | Missing `Order Zipcode` | 155,679 | `NULL_ORDER_ZIPCODE` | Stored as `NULL` |
| `dataco.access_logs` | Exact duplicate rows in CSV | 3,249 | `EXACT_SOURCE_DUPLICATE` | All rows kept; `is_exact_duplicate_in_source = TRUE` |
| `dataco.access_logs` | Unmatched product/category name | 4 products / 2 cats | `UNMATCHED_PRODUCT` / `UNMATCHED_CATEGORY` | Resolved via `core.dataco_access_log_product_map` with `NULL` FK |
| `vp.stores` | `Store 46` missing `City` in `end_inventory` | 1 store (1,284 rows) | `END_INVENTORY_CITY_NULL_RECOVERED` | City populated from `begin_inventory`; snapshot rows flagged |
| `vp.products` | Null `Description`/`Size`/`Volume`, `Price <= 0` | 1 null / 2 price<=0 | `NULL_DESCRIPTION`, `NON_POSITIVE_PRICE` | Preserved verbatim |
| `vp.vendor_invoices` | `VendorNumber` disagrees with `purchases.csv` for same `PONumber` | 1,336 POs (621,990 lines) | `PO_VENDOR_MISMATCH_WITH_PURCHASES` | `po_vendor_matches = FALSE`; both sources retained |
| `vp.purchase_order_lines` | `Dollars <= 0` or `Size IS NULL` | 153 / 3 | `NON_POSITIVE_DOLLARS`, `NULL_SIZE` | Preserved verbatim |
| `vp.sales_transactions` | `SalesPrice <= 0` or `SalesDollars <= 0` | 55 | `NON_POSITIVE_SALES_PRICE` | Preserved verbatim |
| `retail.demand_forecast_inventory` | Negative `Demand Forecast` | 673 | `NEGATIVE_DEMAND_FORECAST` | Preserved verbatim |
| `grocery.inventory_records` | Null `Catagory` (`10-378-9729`, `Cabbage`) | 1 | `NULL_CATEGORY` | Stored as `NULL` |
| `grocery.inventory_records` | `Expiration_Date < Date_Received` | 496 | `EXPIRED_BEFORE_RECEIVED` | Preserved verbatim |
| `grocery.inventory_records` | `Last_Order_Date > Expiration_Date` | 503 | `ORDERED_AFTER_EXPIRATION` | Preserved verbatim |
| `logistics.shipments` | Null `Delivery_Date` on `Delivered`/`Delayed` | 32 (27 / 5) | `NULL_DELIVERY_DATE_FOR_COMPLETED` | Stored as `NULL` |
| `logistics.shipments` | Null `Cost` | 41 | `NULL_COST` | Stored as `NULL` |
| `logistics.shipments` | `Delivery_Date < Shipment_Date` | 16 | `DELIVERY_BEFORE_SHIPMENT` | Preserved verbatim |
| `logistics.shipments` | `Transit_Days != (Delivery_Date - Shipment_Date)` | 241 | `TRANSIT_DAYS_MISMATCH` | Preserved verbatim |
| `procurement.purchase_orders` | Null `Delivery_Date` / Null `Defective_Units` | 87 / 136 | `NULL_DELIVERY_DATE`, `NULL_DEFECTIVE_UNITS` | Stored as `NULL` |
| `procurement.purchase_orders` | `Delivery_Date < Order_Date` | 1 | `DELIVERY_BEFORE_ORDER` | Preserved verbatim |

---

## 6. Planned Execution Workflow (Pending Final Approval)

1. `database/schema.sql` — Create all 10 schemas, tables, `CHECK` constraints, partitions, and `dq_flags` columns.
2. `database/relationships.sql` — Apply foreign keys, composite keys, performance B-tree/GIN/partial indexes, `vp.mv_vendor_performance_summary` materialized view, and `analytics` `UNION ALL` views.
3. `database/import_data.py` — Streamed ETL (`psycopg` + `COPY`) loading all ~16.25M records with zero data loss and full `dq_flags` tagging.
4. `database/validate_data.py` — Automated post-load verification (row reconciliation, FK/PK integrity, DQ flag counts, and `vp` materialized view reconciliation against `vendor_sales_summary.csv`).
