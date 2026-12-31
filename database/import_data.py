"""
SupplyChainX — PostgreSQL Data Import Pipeline (PHASE 3)

Loads all 22 CSV files across the 8 datasets in data/raw/ into the SupplyChainX
PostgreSQL multi-schema database using chunked COPY streaming, explicit
transactions with automatic rollback on failure, zero silent deletions, and
comprehensive dq_flags tagging.

Usage:
    python database/import_data.py --all
    python database/import_data.py --create-db --apply-schema --load --apply-relationships --refresh-mv
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd

try:
    import psycopg
    DRIVER = "psycopg3"
except ImportError:
    try:
        import psycopg2 as psycopg  # type: ignore
        DRIVER = "psycopg2"
    except ImportError:
        psycopg = None  # type: ignore
        DRIVER = "none"


PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SCHEMA_SQL = PROJECT_ROOT / "database" / "schema.sql"
REL_SQL = PROJECT_ROOT / "database" / "relationships.sql"


def get_db_config() -> Dict[str, Any]:
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "supplychainx"),
        "user": os.environ.get("PGUSER", "postgres"),
        "password": os.environ.get("PGPASSWORD", ""),
    }


def connect_db(dbname_override: Optional[str] = None, autocommit: bool = False):
    if psycopg is None:
        raise RuntimeError(
            "Neither 'psycopg' (v3) nor 'psycopg2' is installed. "
            "Install with: pip install 'psycopg[binary]'"
        )
    cfg = get_db_config()
    if dbname_override:
        cfg["dbname"] = dbname_override
    if DRIVER == "psycopg3":
        conn = psycopg.connect(
            host=cfg["host"],
            port=cfg["port"],
            dbname=cfg["dbname"],
            user=cfg["user"],
            password=cfg["password"],
            autocommit=autocommit,
        )
    else:
        conn = psycopg.connect(
            host=cfg["host"],
            port=cfg["port"],
            dbname=cfg["dbname"],
            user=cfg["user"],
            password=cfg["password"],
        )
        conn.autocommit = autocommit
    return conn


def pg_array_literal(flags: Iterable[str]) -> str:
    items = [f for f in flags if f]
    if not items:
        return "{}"
    return "{" + ",".join(items) + "}"


def copy_dataframe(
    conn,
    table_fqn: str,
    columns: List[str],
    df: pd.DataFrame,
    null_marker: str = r"\N",
) -> int:
    """Stream a DataFrame to PostgreSQL via COPY FROM STDIN (CSV)."""
    if df.empty:
        return 0
    buf = io.StringIO()
    df[columns].to_csv(
        buf,
        index=False,
        header=False,
        na_rep=null_marker,
        quoting=csv.QUOTE_MINIMAL,
    )
    buf.seek(0)
    col_list = ", ".join(columns)
    sql = f"COPY {table_fqn} ({col_list}) FROM STDIN WITH (FORMAT csv, NULL '{null_marker}')"
    if DRIVER == "psycopg3":
        with conn.cursor() as cur:
            with cur.copy(sql) as copy:
                while data := buf.read(1024 * 1024):
                    copy.write(data)
    else:
        with conn.cursor() as cur:
            cur.copy_expert(sql, buf)
    return len(df)


def create_database_if_missing() -> None:
    cfg = get_db_config()
    target_db = cfg["dbname"]
    with connect_db(dbname_override="postgres", autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target_db,))
            exists = cur.fetchone() is not None
            if not exists:
                print(f"[DB] Creating database '{target_db}'...")
                cur.execute(f'CREATE DATABASE "{target_db}" ENCODING \'UTF8\'')
            else:
                print(f"[DB] Database '{target_db}' already exists.")


def execute_sql_file(conn, sql_path: Path, label: str) -> None:
    print(f"[SQL] Executing {label} ({sql_path.name})...")
    sql_text = sql_path.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql_text)
    conn.commit()
    print(f"[SQL] {label} applied successfully.")


# =============================================================================
# DATASET LOADERS
# =============================================================================

def load_core_source_systems(conn) -> None:
    print("[LOAD] Populating core.source_systems...")
    rows = [
        ("Customer_Orders", "Customer_Orders", "B2B home goods distribution orders, shipments, carriers & returns", "2025-01-01 to 2025-12-31"),
        ("DataCo", "DataCo", "Global omnichannel retail orders, delivery risk & web access logs", "2015-01-01 to 2018-02-01"),
        ("Vendor_Performance", "Vendor_Performance", "Wine & spirits retail inventory, procurement POs, invoices & POS sales", "2024-01-01 to 2024-12-31"),
        ("Inventory", "Inventory", "Multi-store retail inventory levels, pricing, weather & demand forecasts", "2022-01-01 to 2024-01-01"),
        ("Grocery_Inventory", "Grocery_Inventory", "Perishable grocery stock, reorder levels & expiration tracking", "2024-01-01 to 2025-02-28"),
        ("Logistic", "Logistic", "Domestic US warehouse-to-city freight & parcel shipments", "2023-01-01 to 2023-12-31"),
        ("Supplier", "Supplier", "Strategic supplier procurement KPIs, negotiated pricing & defects", "2022-01-01 to 2024-01-01"),
        ("Risk", "Risk", "Global port-to-port multimodal shipment disruption & risk scoring", "2024-01-01 to 2025-12-31"),
    ]
    with conn.cursor() as cur:
        for r in rows:
            cur.execute(
                """
                INSERT INTO core.source_systems (source_system_code, dataset_folder, description, date_span)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (source_system_code) DO NOTHING
                """,
                r,
            )
    conn.commit()


def load_customer_orders(conn) -> None:
    print("[LOAD] Loading Customer_Orders -> schema 'co'...")
    base = RAW_DIR / "Customer_Orders"
    specs = [
        ("co.warehouses", "warehouses.csv", None),
        ("co.carriers", "carriers.csv", None),
        ("co.customers", "customers.csv", {"postal_code": str}),
        ("co.products", "products.csv", None),
        ("co.sales_orders", "sales_orders.csv", {"customer_po": str}),
        ("co.sales_order_lines", "sales_order_lines.csv", None),
        ("co.outbound_shipments", "outbound_shipments.csv", None),
        ("co.outbound_shipment_lines", "outbound_shipment_lines.csv", None),
        ("co.returns", "returns.csv", None),
    ]
    for table, fname, dtypes in specs:
        df = pd.read_csv(base / fname, dtype=dtypes, low_memory=False)
        n = copy_dataframe(conn, table, list(df.columns), df)
        print(f"  -> {table}: {n:,} rows")
    conn.commit()


def load_dataco(conn) -> None:
    print("[LOAD] Loading DataCo -> schema 'dataco' + core mapping...")
    base = RAW_DIR / "DataCo"
    dc = pd.read_csv(base / "DataCoSupplyChainDataset.csv", encoding="latin-1", low_memory=False)

    # 1. Departments (11)
    depts = dc[["Department Id", "Department Name"]].drop_duplicates()
    depts.columns = ["department_id", "department_name"]
    depts["department_name"] = depts["department_name"].astype(str).str.strip()
    n = copy_dataframe(conn, "dataco.departments", ["department_id", "department_name"], depts)
    print(f"  -> dataco.departments: {n:,} rows")

    # 2. Categories (51)
    cats = dc[["Category Id", "Category Name", "Department Id"]].drop_duplicates()
    cats.columns = ["category_id", "category_name", "department_id"]
    cats["category_name"] = cats["category_name"].astype(str).str.strip()
    n = copy_dataframe(conn, "dataco.categories", ["category_id", "category_name", "department_id"], cats)
    print(f"  -> dataco.categories: {n:,} rows")

    # 3. Products (118)
    prods = dc[[
        "Product Card Id", "Product Category Id", "Product Name",
        "Product Price", "Product Image", "Product Status", "Product Description"
    ]].drop_duplicates(subset=["Product Card Id"])
    prods.columns = [
        "product_card_id", "category_id", "product_name",
        "product_price", "product_image", "product_status", "product_description"
    ]
    n = copy_dataframe(conn, "dataco.products", list(prods.columns), prods)
    print(f"  -> dataco.products: {n:,} rows")

    # 4. Customers (20,652)
    custs = dc[[
        "Customer Id", "Customer Fname", "Customer Lname", "Customer Segment",
        "Customer Street", "Customer City", "Customer State", "Customer Country",
        "Customer Zipcode", "Latitude", "Longitude"
    ]].drop_duplicates(subset=["Customer Id"]).copy()
    custs.columns = [
        "customer_id", "customer_fname", "customer_lname", "customer_segment",
        "customer_street", "customer_city", "customer_state", "customer_country",
        "customer_zipcode", "latitude", "longitude"
    ]
    custs["customer_zipcode"] = custs["customer_zipcode"].apply(
        lambda x: None if pd.isna(x) else str(int(x)) if isinstance(x, float) and x.is_integer() else str(x)
    )
    cust_flags = []
    for ln, zc in zip(custs["customer_lname"], custs["customer_zipcode"]):
        f = []
        if pd.isna(ln):
            f.append("NULL_CUSTOMER_LNAME")
        if zc is None or pd.isna(zc):
            f.append("NULL_CUSTOMER_ZIPCODE")
        cust_flags.append(pg_array_literal(f))
    custs["dq_flags"] = cust_flags
    n = copy_dataframe(conn, "dataco.customers", list(custs.columns), custs)
    print(f"  -> dataco.customers: {n:,} rows")

    # 5. Orders (65,752)
    orders = dc[[
        "Order Id", "Order Customer Id", "order date (DateOrders)",
        "Order City", "Order State", "Order Country", "Order Region",
        "Order Zipcode", "Market", "Order Status", "Type", "Shipping Mode",
        "shipping date (DateOrders)", "Delivery Status",
        "Days for shipping (real)", "Days for shipment (scheduled)", "Late_delivery_risk"
    ]].drop_duplicates(subset=["Order Id"]).copy()
    orders.columns = [
        "order_id", "customer_id", "order_date",
        "order_city", "order_state", "order_country", "order_region",
        "order_zipcode", "market", "order_status", "payment_type", "shipping_mode",
        "shipping_date", "delivery_status",
        "days_for_shipping_real", "days_for_shipment_scheduled", "late_delivery_risk"
    ]
    orders["order_date"] = pd.to_datetime(orders["order_date"], format="%m/%d/%Y %H:%M")
    orders["shipping_date"] = pd.to_datetime(orders["shipping_date"], format="%m/%d/%Y %H:%M")
    orders["order_zipcode"] = orders["order_zipcode"].apply(
        lambda x: None if pd.isna(x) else str(int(x)) if isinstance(x, float) and x.is_integer() else str(x)
    )
    orders["dq_flags"] = [
        pg_array_literal(["NULL_ORDER_ZIPCODE"] if (zc is None or pd.isna(zc)) else [])
        for zc in orders["order_zipcode"]
    ]
    n = copy_dataframe(conn, "dataco.orders", list(orders.columns), orders)
    print(f"  -> dataco.orders: {n:,} rows")

    # 6. Order Items (180,519)
    items = dc[[
        "Order Item Id", "Order Id", "Order Item Cardprod Id",
        "Order Item Quantity", "Order Item Product Price",
        "Order Item Discount", "Order Item Discount Rate",
        "Sales", "Order Item Total", "Order Item Profit Ratio", "Order Profit Per Order"
    ]].copy()
    items.columns = [
        "order_item_id", "order_id", "product_card_id",
        "quantity", "product_price", "discount_amount", "discount_rate",
        "gross_sales", "net_total", "profit_ratio", "benefit_per_order"
    ]
    n = copy_dataframe(conn, "dataco.order_items", list(items.columns), items)
    print(f"  -> dataco.order_items: {n:,} rows")

    # 7. Access Logs + core.dataco_access_log_product_map (469,977)
    logs = pd.read_csv(base / "tokenized_access_logs.csv", low_memory=False)
    logs["is_exact_duplicate_in_source"] = logs.duplicated(keep="first")

    # Build lookup dictionaries from DataCo catalog
    prod_lookup = {
        str(r["product_name"]).strip().lower(): int(r["product_card_id"])
        for _, r in prods.iterrows()
    }
    dept_lookup = {
        str(r["department_name"]).strip().lower(): int(r["department_id"])
        for _, r in depts.iterrows()
    }
    cat_lookup: Dict[str, int] = {}
    cat_punct_lookup: Dict[str, int] = {}
    for _, r in cats.iterrows():
        cname = str(r["category_name"]).strip().lower()
        # Keep first category_id if name repeats (e.g. Electronics 13/37); refined by dept when available
        cat_lookup.setdefault(cname, int(r["category_id"]))
        cat_punct_lookup.setdefault(re.sub(r"[^a-z0-9]+", " ", cname).strip(), int(r["category_id"]))
    cat_dept_lookup = {
        (str(r["category_name"]).strip().lower(), int(r["department_id"])): int(r["category_id"])
        for _, r in cats.iterrows()
    }

    logs["_pnorm"] = logs["Product"].astype(str).str.strip().str.lower()
    logs["_cnorm"] = logs["Category"].astype(str).str.strip().str.lower()
    logs["_dnorm"] = logs["Department"].astype(str).str.strip().str.lower()

    distinct_combos = logs[["_pnorm", "_cnorm", "_dnorm"]].drop_duplicates().copy()
    map_rows = []
    for _, r in distinct_combos.iterrows():
        pn, cn, dn = r["_pnorm"], r["_cnorm"], r["_dnorm"]
        pid = prod_lookup.get(pn)
        did = dept_lookup.get(dn)
        cid = cat_dept_lookup.get((cn, did)) if did else cat_lookup.get(cn)
        if cid is None:
            cid = cat_lookup.get(cn)
        punct_matched = False
        if cid is None:
            cn_clean = re.sub(r"[^a-z0-9]+", " ", cn).strip()
            cid = cat_punct_lookup.get(cn_clean)
            if cid is not None:
                punct_matched = True

        if pid is None:
            status = "UNMATCHED_PRODUCT"
        elif cid is None:
            status = "UNMATCHED_CATEGORY"
        elif punct_matched:
            status = "CATEGORY_PUNCT_NORMALIZED"
        else:
            status = "EXACT_NORMALIZED"

        map_rows.append((pn, cn, dn, pid, cid, did, status))

    with conn.cursor() as cur:
        for mr in map_rows:
            cur.execute(
                """
                INSERT INTO core.dataco_access_log_product_map
                    (product_name_norm, category_norm, department_norm,
                     product_card_id, category_id, department_id, match_status)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                mr,
            )
        cur.execute(
            "SELECT map_id, product_name_norm, category_norm, department_norm, match_status FROM core.dataco_access_log_product_map"
        )
        db_maps = {(r[1], r[2], r[3]): (r[0], r[4]) for r in cur.fetchall()}

    map_ids = []
    log_flags = []
    for pn, cn, dn, is_dup in zip(logs["_pnorm"], logs["_cnorm"], logs["_dnorm"], logs["is_exact_duplicate_in_source"]):
        mid, mstat = db_maps[(pn, cn, dn)]
        map_ids.append(mid)
        f = []
        if is_dup:
            f.append("EXACT_SOURCE_DUPLICATE")
        if mstat == "UNMATCHED_PRODUCT":
            f.append("UNMATCHED_PRODUCT")
        elif mstat == "UNMATCHED_CATEGORY":
            f.append("UNMATCHED_CATEGORY")
        log_flags.append(pg_array_literal(f))

    logs_out = pd.DataFrame({
        "product_name_raw": logs["Product"],
        "category_raw": logs["Category"],
        "department_raw": logs["Department"],
        "access_timestamp": pd.to_datetime(logs["Date"], format="%m/%d/%Y %H:%M"),
        "month_label": logs["Month"],
        "hour_of_day": logs["Hour"],
        "ip_address": logs["ip"],
        "url": logs["url"],
        "map_id": map_ids,
        "is_exact_duplicate_in_source": logs["is_exact_duplicate_in_source"],
        "dq_flags": log_flags,
    })
    n = copy_dataframe(conn, "dataco.access_logs", list(logs_out.columns), logs_out)
    print(f"  -> dataco.access_logs: {n:,} rows (map entries: {len(map_rows)})")
    conn.commit()


def load_vendor_performance(conn) -> None:
    print("[LOAD] Loading Vendor_Performance -> schema 'vp'...")
    base = RAW_DIR / "Vendor_Performance"

    pp = pd.read_csv(base / "purchase_prices.csv", low_memory=False)
    bi = pd.read_csv(base / "begin_inventory.csv", low_memory=False)
    ei = pd.read_csv(base / "end_inventory.csv", low_memory=False)
    vi = pd.read_csv(base / "vendor_invoice.csv", low_memory=False)
    vss = pd.read_csv(base / "vendor_sales_summary.csv", low_memory=False)

    # Scan purchases.csv once for PO headers, vendors, aliases, stores
    print("  Scanning purchases.csv & sales.csv for vendor/store/PO header discovery...")
    alias_set = set()
    for vn, vname in zip(pp["VendorNumber"], pp["VendorName"]):
        alias_set.add((int(vn), str(vname), "purchase_prices.csv"))
    for vn, vname in zip(vi["VendorNumber"], vi["VendorName"]):
        alias_set.add((int(vn), str(vname), "vendor_invoice.csv"))
    for vn, vname in zip(vss["VendorNumber"], vss["VendorName"]):
        alias_set.add((int(vn), str(vname), "vendor_sales_summary.csv"))

    po_headers: Dict[int, Tuple[int, str]] = {}
    pur_stores = set()
    for chunk in pd.read_csv(
        base / "purchases.csv",
        chunksize=400_000,
        usecols=["Store", "VendorNumber", "VendorName", "PONumber", "PODate"],
        low_memory=False,
    ):
        pur_stores.update(chunk["Store"].unique().tolist())
        for vn, vname in chunk[["VendorNumber", "VendorName"]].drop_duplicates().itertuples(index=False):
            alias_set.add((int(vn), str(vname), "purchases.csv"))
        for po, vn, pdate in chunk[["PONumber", "VendorNumber", "PODate"]].drop_duplicates().itertuples(index=False):
            po_i = int(po)
            vn_i = int(vn)
            pd_s = str(pdate)
            if po_i not in po_headers:
                po_headers[po_i] = (vn_i, pd_s)
            elif pd_s < po_headers[po_i][1]:
                po_headers[po_i] = (vn_i, pd_s)

    sal_stores = set()
    for chunk in pd.read_csv(
        base / "sales.csv",
        chunksize=600_000,
        usecols=["Store", "VendorNo", "VendorName"],
        low_memory=False,
    ):
        sal_stores.update(chunk["Store"].unique().tolist())
        for vn, vname in chunk[["VendorNo", "VendorName"]].drop_duplicates().itertuples(index=False):
            alias_set.add((int(vn), str(vname), "sales.csv"))

    # 1. vp.vendors & vp.vendor_name_aliases
    vendor_canon: Dict[int, str] = {}
    for vn, raw_name, _src in sorted(alias_set):
        cleaned = str(raw_name).strip()
        if vn not in vendor_canon and cleaned:
            vendor_canon[vn] = cleaned
    vendors_df = pd.DataFrame(
        [(vn, cname) for vn, cname in sorted(vendor_canon.items())],
        columns=["vendor_number", "canonical_vendor_name"],
    )
    n = copy_dataframe(conn, "vp.vendors", ["vendor_number", "canonical_vendor_name"], vendors_df)
    print(f"  -> vp.vendors: {n:,} rows")

    aliases_df = pd.DataFrame(sorted(alias_set), columns=["vendor_number", "raw_vendor_name", "source_file"])
    n = copy_dataframe(conn, "vp.vendor_name_aliases", ["vendor_number", "raw_vendor_name", "source_file"], aliases_df)
    print(f"  -> vp.vendor_name_aliases: {n:,} rows")

    # 2. vp.stores (union of all 80 stores, recovering Store 46 city from begin_inventory)
    bi_city = bi[["Store", "City"]].drop_duplicates().set_index("Store")["City"].to_dict()
    ei_city = ei.dropna(subset=["City"])[["Store", "City"]].drop_duplicates().set_index("Store")["City"].to_dict()
    ei_null_city_stores = set(ei[ei["City"].isna()]["Store"].unique().tolist())
    all_stores = sorted(set(bi["Store"].unique()) | set(ei["Store"].unique()) | pur_stores | sal_stores)
    store_rows = []
    for st in all_stores:
        st_i = int(st)
        city = bi_city.get(st_i) or ei_city.get(st_i)
        flags = ["END_INVENTORY_CITY_NULL_RECOVERED"] if st_i in ei_null_city_stores else []
        store_rows.append((st_i, city, pg_array_literal(flags)))
    stores_df = pd.DataFrame(store_rows, columns=["store_id", "city", "dq_flags"])
    n = copy_dataframe(conn, "vp.stores", ["store_id", "city", "dq_flags"], stores_df)
    print(f"  -> vp.stores: {n:,} rows")

    # 3. vp.products (surrogate brand_id PK, preserving source_brand_code)
    prod_rows = []
    for r in pp.itertuples(index=False):
        flags = []
        desc = None if pd.isna(r.Description) else str(r.Description)
        if desc is None:
            flags.append("NULL_DESCRIPTION")
        sz = None if pd.isna(r.Size) else str(r.Size)
        if sz is None:
            flags.append("NULL_SIZE")
        vol_num = pd.to_numeric(r.Volume, errors="coerce")
        vol_val = None if pd.isna(vol_num) else float(vol_num)
        if vol_val is None:
            flags.append("NULL_OR_NONNUMERIC_VOLUME")
        if float(r.Price) <= 0:
            flags.append("NON_POSITIVE_PRICE")
        if float(r.PurchasePrice) <= 0:
            flags.append("NON_POSITIVE_PURCHASE_PRICE")
        prod_rows.append((
            int(r.Brand),
            int(r.VendorNumber),
            desc,
            sz,
            vol_val,
            int(r.Classification),
            float(r.Price),
            float(r.PurchasePrice),
            pg_array_literal(flags),
        ))
    vp_prods_df = pd.DataFrame(
        prod_rows,
        columns=[
            "source_brand_code", "primary_vendor_number", "description", "size_label",
            "volume_ml", "classification", "retail_price", "purchase_price", "dq_flags"
        ],
    )
    n = copy_dataframe(conn, "vp.products", list(vp_prods_df.columns), vp_prods_df)
    print(f"  -> vp.products: {n:,} rows")

    with conn.cursor() as cur:
        cur.execute("SELECT source_brand_code, brand_id FROM vp.products")
        brand_map = {int(r[0]): int(r[1]) for r in cur.fetchall()}

    # 4. vp.inventory_snapshots (BEGIN + END)
    bi_out = pd.DataFrame({
        "snapshot_type": "BEGIN",
        "store_id": bi["Store"].astype(int),
        "brand_id": bi["Brand"].map(brand_map).astype(int),
        "inventory_id_raw": bi["InventoryId"],
        "snapshot_date": bi["startDate"],
        "on_hand_qty": bi["onHand"].astype(int),
        "unit_price": bi["Price"].astype(float),
        "dq_flags": "{}",
    })
    ei_flags = [
        pg_array_literal(["END_INVENTORY_CITY_NULL_RECOVERED"] if pd.isna(c) else [])
        for c in ei["City"]
    ]
    ei_out = pd.DataFrame({
        "snapshot_type": "END",
        "store_id": ei["Store"].astype(int),
        "brand_id": ei["Brand"].map(brand_map).astype(int),
        "inventory_id_raw": ei["InventoryId"],
        "snapshot_date": ei["endDate"],
        "on_hand_qty": ei["onHand"].astype(int),
        "unit_price": ei["Price"].astype(float),
        "dq_flags": ei_flags,
    })
    n_bi = copy_dataframe(conn, "vp.inventory_snapshots", list(bi_out.columns), bi_out)
    n_ei = copy_dataframe(conn, "vp.inventory_snapshots", list(ei_out.columns), ei_out)
    print(f"  -> vp.inventory_snapshots: {n_bi + n_ei:,} rows")

    # 5. vp.purchase_orders (5,543 authoritative PO-Vendor headers from purchases.csv)
    po_df = pd.DataFrame(
        [(po, vn, pdate) for po, (vn, pdate) in sorted(po_headers.items())],
        columns=["po_number", "vendor_number", "po_date"],
    )
    n = copy_dataframe(conn, "vp.purchase_orders", ["po_number", "vendor_number", "po_date"], po_df)
    print(f"  -> vp.purchase_orders: {n:,} rows")

    # 6. vp.vendor_invoices (5,543 rows from vendor_invoice.csv with mismatch flags)
    vi_matches = [int(v) == po_headers[int(p)][0] for p, v in zip(vi["PONumber"], vi["VendorNumber"])]
    vi_flags = [
        pg_array_literal(["PO_VENDOR_MISMATCH_WITH_PURCHASES"] if not m else [])
        for m in vi_matches
    ]
    vi_out = pd.DataFrame({
        "po_number": vi["PONumber"].astype(int),
        "invoice_vendor_number": vi["VendorNumber"].astype(int),
        "po_date": vi["PODate"],
        "invoice_date": vi["InvoiceDate"],
        "pay_date": vi["PayDate"],
        "total_quantity": vi["Quantity"].astype(int),
        "total_dollars": vi["Dollars"].astype(float),
        "freight_cost": vi["Freight"].astype(float),
        "approval": vi["Approval"],
        "po_vendor_matches": vi_matches,
        "dq_flags": vi_flags,
    })
    n = copy_dataframe(conn, "vp.vendor_invoices", list(vi_out.columns), vi_out)
    print(f"  -> vp.vendor_invoices: {n:,} rows (mismatches flagged: {vi_matches.count(False):,})")

    # 7. vp.purchase_order_lines (2,372,474 rows streamed)
    total_pur = 0
    for chunk in pd.read_csv(base / "purchases.csv", chunksize=250_000, low_memory=False):
        flags_col = []
        for dol, sz in zip(chunk["Dollars"], chunk["Size"]):
            f = []
            if dol <= 0:
                f.append("NON_POSITIVE_DOLLARS")
            if pd.isna(sz):
                f.append("NULL_SIZE")
            flags_col.append(pg_array_literal(f))
        out = pd.DataFrame({
            "po_number": chunk["PONumber"].astype(int),
            "vendor_number": chunk["VendorNumber"].astype(int),
            "store_id": chunk["Store"].astype(int),
            "brand_id": chunk["Brand"].map(brand_map).astype(int),
            "inventory_id_raw": chunk["InventoryId"],
            "receiving_date": chunk["ReceivingDate"],
            "invoice_date": chunk["InvoiceDate"],
            "pay_date": chunk["PayDate"],
            "purchase_price": chunk["PurchasePrice"].astype(float),
            "quantity": chunk["Quantity"].astype(int),
            "dollars": chunk["Dollars"].astype(float),
            "classification": chunk["Classification"].astype(int),
            "size_raw": chunk["Size"],
            "dq_flags": flags_col,
        })
        total_pur += copy_dataframe(conn, "vp.purchase_order_lines", list(out.columns), out)
    print(f"  -> vp.purchase_order_lines: {total_pur:,} rows")

    # 8. vp.sales_transactions (12,825,363 rows streamed into monthly partitions)
    total_sal = 0
    for chunk in pd.read_csv(base / "sales.csv", chunksize=400_000, low_memory=False):
        flags_col = []
        for sp, sd in zip(chunk["SalesPrice"], chunk["SalesDollars"]):
            if sp <= 0 or sd <= 0:
                f = []
                if sp <= 0:
                    f.append("NON_POSITIVE_SALES_PRICE")
                if sd <= 0:
                    f.append("NON_POSITIVE_SALES_DOLLARS")
                flags_col.append(pg_array_literal(f))
            else:
                flags_col.append("{}")
        out = pd.DataFrame({
            "store_id": chunk["Store"].astype(int),
            "brand_id": chunk["Brand"].map(brand_map).astype(int),
            "vendor_number": chunk["VendorNo"].astype(int),
            "inventory_id_raw": chunk["InventoryId"],
            "sales_date": chunk["SalesDate"],
            "sales_quantity": chunk["SalesQuantity"].astype(int),
            "sales_price": chunk["SalesPrice"].astype(float),
            "sales_dollars": chunk["SalesDollars"].astype(float),
            "volume_ml": chunk["Volume"].astype(float),
            "classification": chunk["Classification"].astype(int),
            "excise_tax": chunk["ExciseTax"].astype(float),
            "dq_flags": flags_col,
        })
        total_sal += copy_dataframe(conn, "vp.sales_transactions", list(out.columns), out)
        if total_sal % 2_000_000 < 400_000:
            print(f"     ... streamed {total_sal:,} sales rows")
    print(f"  -> vp.sales_transactions: {total_sal:,} rows")
    conn.commit()


def load_retail_inventory(conn) -> None:
    print("[LOAD] Loading Inventory -> schema 'retail'...")
    df = pd.read_csv(RAW_DIR / "Inventory" / "retail_store_inventory.csv", low_memory=False)
    stores_df = pd.DataFrame({"store_id": sorted(df["Store ID"].unique())})
    prods_df = pd.DataFrame({"product_id": sorted(df["Product ID"].unique())})
    copy_dataframe(conn, "retail.stores", ["store_id"], stores_df)
    copy_dataframe(conn, "retail.products", ["product_id"], prods_df)

    dq = [
        pg_array_literal(["NEGATIVE_DEMAND_FORECAST"] if fc < 0 else [])
        for fc in df["Demand Forecast"]
    ]
    out = pd.DataFrame({
        "record_date": df["Date"],
        "store_id": df["Store ID"],
        "product_id": df["Product ID"],
        "region": df["Region"],
        "category": df["Category"],
        "inventory_level": df["Inventory Level"].astype(int),
        "units_sold": df["Units Sold"].astype(int),
        "units_ordered": df["Units Ordered"].astype(int),
        "demand_forecast": df["Demand Forecast"].astype(float),
        "price": df["Price"].astype(float),
        "discount_pct": df["Discount"].astype(int),
        "weather_condition": df["Weather Condition"],
        "is_holiday_promo": df["Holiday/Promotion"].astype(bool),
        "competitor_pricing": df["Competitor Pricing"].astype(float),
        "seasonality": df["Seasonality"],
        "dq_flags": dq,
    })
    n = copy_dataframe(conn, "retail.demand_forecast_inventory", list(out.columns), out)
    print(f"  -> retail.demand_forecast_inventory: {n:,} rows")
    conn.commit()


def load_grocery_inventory(conn) -> None:
    print("[LOAD] Loading Grocery_Inventory -> schema 'grocery'...")
    df = pd.read_csv(RAW_DIR / "Grocery_Inventory" / "Grocery_Inventory.csv", low_memory=False)
    df["_norm_supplier"] = df["Supplier_Name"].astype(str).str.strip()

    sup_names = sorted(df["_norm_supplier"].unique())
    sup_df = pd.DataFrame({"normalized_supplier_name": sup_names})
    n_sup = copy_dataframe(conn, "grocery.suppliers", ["normalized_supplier_name"], sup_df)
    print(f"  -> grocery.suppliers: {n_sup:,} rows")

    with conn.cursor() as cur:
        cur.execute("SELECT normalized_supplier_name, supplier_id FROM grocery.suppliers")
        sup_map = {r[0]: int(r[1]) for r in cur.fetchall()}

    d_rec = pd.to_datetime(df["Date_Received"], format="%m/%d/%Y")
    d_ord = pd.to_datetime(df["Last_Order_Date"], format="%m/%d/%Y")
    d_exp = pd.to_datetime(df["Expiration_Date"], format="%m/%d/%Y")

    flags_col = []
    for cat, dr, do, de in zip(df["Catagory"], d_rec, d_ord, d_exp):
        f = []
        if pd.isna(cat):
            f.append("NULL_CATEGORY")
        if de < dr:
            f.append("EXPIRED_BEFORE_RECEIVED")
        if do > de:
            f.append("ORDERED_AFTER_EXPIRATION")
        flags_col.append(pg_array_literal(f))

    out = pd.DataFrame({
        "source_inventory_record_id": df["Product_ID"],
        "supplier_id": df["_norm_supplier"].map(sup_map).astype(int),
        "raw_supplier_id": df["Supplier_ID"],
        "raw_supplier_name": df["Supplier_Name"],
        "product_name": df["Product_Name"],
        "category_raw": df["Catagory"],
        "warehouse_location": df["Warehouse_Location"],
        "status": df["Status"],
        "date_received": d_rec.dt.strftime("%Y-%m-%d"),
        "last_order_date": d_ord.dt.strftime("%Y-%m-%d"),
        "expiration_date": d_exp.dt.strftime("%Y-%m-%d"),
        "stock_quantity": df["Stock_Quantity"].astype(int),
        "reorder_level": df["Reorder_Level"].astype(int),
        "reorder_quantity": df["Reorder_Quantity"].astype(int),
        "unit_price": df["Unit_Price"].astype(str).str.replace("$", "", regex=False).astype(float),
        "sales_volume": df["Sales_Volume"].astype(int),
        "inventory_turnover_rate": df["Inventory_Turnover_Rate"].astype(int),
        "percentage_share": df["percentage"].astype(str).str.replace("%", "", regex=False).astype(float),
        "dq_flags": flags_col,
    })
    n = copy_dataframe(conn, "grocery.inventory_records", list(out.columns), out)
    print(f"  -> grocery.inventory_records: {n:,} rows")
    conn.commit()


def load_logistics(conn) -> None:
    print("[LOAD] Loading Logistic -> schema 'logistics'...")
    df = pd.read_csv(RAW_DIR / "Logistic" / "logistics_shipments_dataset.csv", low_memory=False)
    wh_df = pd.DataFrame({"warehouse_code": sorted(df["Origin_Warehouse"].unique())})
    car_df = pd.DataFrame({"carrier_name": sorted(df["Carrier"].unique())})
    copy_dataframe(conn, "logistics.warehouses", ["warehouse_code"], wh_df)
    copy_dataframe(conn, "logistics.carriers", ["carrier_name"], car_df)

    s_dt = pd.to_datetime(df["Shipment_Date"])
    d_dt = pd.to_datetime(df["Delivery_Date"])
    flags_col = []
    for sd, dd, cost, status, td in zip(s_dt, d_dt, df["Cost"], df["Status"], df["Transit_Days"]):
        f = []
        if pd.isna(dd) and status in ("Delivered", "Delayed"):
            f.append("NULL_DELIVERY_DATE_FOR_COMPLETED")
        if pd.isna(cost):
            f.append("NULL_COST")
        if not pd.isna(dd):
            if dd < sd:
                f.append("DELIVERY_BEFORE_SHIPMENT")
            if (dd - sd).days != int(td):
                f.append("TRANSIT_DAYS_MISMATCH")
        flags_col.append(pg_array_literal(f))

    out = pd.DataFrame({
        "shipment_id": df["Shipment_ID"],
        "origin_warehouse": df["Origin_Warehouse"],
        "carrier_name": df["Carrier"],
        "destination_city": df["Destination"],
        "shipment_date": df["Shipment_Date"],
        "delivery_date": df["Delivery_Date"],
        "weight_kg": df["Weight_kg"].astype(float),
        "cost": df["Cost"],
        "status": df["Status"],
        "distance_miles": df["Distance_miles"].astype(int),
        "transit_days": df["Transit_Days"].astype(int),
        "dq_flags": flags_col,
    })
    n = copy_dataframe(conn, "logistics.shipments", list(out.columns), out)
    print(f"  -> logistics.shipments: {n:,} rows")
    conn.commit()


def load_procurement(conn) -> None:
    print("[LOAD] Loading Supplier -> schema 'procurement'...")
    df = pd.read_csv(RAW_DIR / "Supplier" / "Procurement KPI Analysis Dataset.csv", low_memory=False)
    raw_sups = sorted(df["Supplier"].unique())
    sup_df = pd.DataFrame({
        "raw_supplier_name": raw_sups,
        "normalized_supplier_name": [re.sub(r"_+", " ", s).strip() for s in raw_sups],
    })
    n_sup = copy_dataframe(conn, "procurement.suppliers", ["raw_supplier_name", "normalized_supplier_name"], sup_df)
    print(f"  -> procurement.suppliers: {n_sup:,} rows")

    with conn.cursor() as cur:
        cur.execute("SELECT raw_supplier_name, supplier_id FROM procurement.suppliers")
        sup_map = {r[0]: int(r[1]) for r in cur.fetchall()}

    o_dt = pd.to_datetime(df["Order_Date"])
    d_dt = pd.to_datetime(df["Delivery_Date"])
    flags_col = []
    for od, dd, defs in zip(o_dt, d_dt, df["Defective_Units"]):
        f = []
        if pd.isna(dd):
            f.append("NULL_DELIVERY_DATE")
        elif dd < od:
            f.append("DELIVERY_BEFORE_ORDER")
        if pd.isna(defs):
            f.append("NULL_DEFECTIVE_UNITS")
        flags_col.append(pg_array_literal(f))

    out = pd.DataFrame({
        "po_id": df["PO_ID"],
        "supplier_id": df["Supplier"].map(sup_map).astype(int),
        "raw_supplier_name": df["Supplier"],
        "order_date": df["Order_Date"],
        "delivery_date": df["Delivery_Date"],
        "item_category": df["Item_Category"],
        "order_status": df["Order_Status"],
        "quantity": df["Quantity"].astype(int),
        "unit_price": df["Unit_Price"].astype(float),
        "negotiated_price": df["Negotiated_Price"].astype(float),
        "defective_units": df["Defective_Units"].apply(lambda x: None if pd.isna(x) else int(x)),
        "compliance_flag": df["Compliance"].astype(str).str.strip().str.lower() == "yes",
        "dq_flags": flags_col,
    })
    # Ensure nullable int stays integer in CSV
    out["defective_units"] = pd.array(out["defective_units"], dtype="Int64")
    n = copy_dataframe(conn, "procurement.purchase_orders", list(out.columns), out)
    print(f"  -> procurement.purchase_orders: {n:,} rows")
    conn.commit()


def load_risk(conn) -> None:
    print("[LOAD] Loading Risk -> schema 'risk'...")
    df = pd.read_csv(RAW_DIR / "Risk" / "global_supply_chain_risk_2026.csv", low_memory=False)
    ports = sorted(set(df["Origin_Port"].unique()) | set(df["Destination_Port"].unique()))
    copy_dataframe(conn, "risk.ports", ["port_name"], pd.DataFrame({"port_name": ports}))

    out = pd.DataFrame({
        "shipment_id": df["Shipment_ID"],
        "event_date": df["Date"],
        "origin_port": df["Origin_Port"],
        "destination_port": df["Destination_Port"],
        "transport_mode": df["Transport_Mode"],
        "product_category": df["Product_Category"],
        "distance_km": df["Distance_km"].astype(float),
        "weight_mt": df["Weight_MT"].astype(float),
        "fuel_price_index": df["Fuel_Price_Index"].astype(float),
        "geopolitical_risk_score": df["Geopolitical_Risk_Score"].astype(float),
        "weather_condition": df["Weather_Condition"],
        "carrier_reliability_score": df["Carrier_Reliability_Score"].astype(float),
        "lead_time_days": df["Lead_Time_Days"].astype(float),
        "disruption_occurred": df["Disruption_Occurred"].astype(bool),
        "dq_flags": "{}",
    })
    n = copy_dataframe(conn, "risk.shipment_risk_events", list(out.columns), out)
    print(f"  -> risk.shipment_risk_events: {n:,} rows")
    conn.commit()


def populate_core_reference_maps(conn) -> None:
    print("[LOAD] Populating core.canonical_categories, dataset_category_map, canonical_locations, dataset_location_map...")
    canon_cats = [
        "Apparel & Footwear",
        "Automotive",
        "Beverages",
        "Cookware & Dining",
        "Electronics",
        "Fruits & Vegetables",
        "Furniture & Home",
        "Groceries & Perishables",
        "MRO & Industrial",
        "Office Supplies",
        "Packaging",
        "Pharmaceuticals",
        "Raw Materials",
        "Sports & Outdoors",
        "Textiles",
        "Toys",
    ]
    with conn.cursor() as cur:
        for c in canon_cats:
            cur.execute(
                "INSERT INTO core.canonical_categories (canonical_category_name) VALUES (%s) ON CONFLICT DO NOTHING",
                (c,),
            )
        cur.execute("SELECT canonical_category_name, canonical_category_id FROM core.canonical_categories")
        cat_id_map = dict(cur.fetchall())

        # Verified semantic category mapping dictionary
        cat_rules = {
            "Apparel": "Apparel & Footwear",
            "Women's Apparel": "Apparel & Footwear",
            "Men's Footwear": "Apparel & Footwear",
            "Clothing": "Apparel & Footwear",
            "Automotive": "Automotive",
            "Liquor / Spirits": "Beverages",
            "Wine / Beer / Other": "Beverages",
            "Tableware": "Cookware & Dining",
            "Cookware": "Cookware & Dining",
            "Kitchen Tools": "Cookware & Dining",
            "Electronics": "Electronics",
            "Computers": "Electronics",
            "Consumer Electronics": "Electronics",
            "Fruits & Vegetables": "Fruits & Vegetables",
            "Bedding & Bath": "Furniture & Home",
            "Storage": "Furniture & Home",
            "Furniture": "Furniture & Home",
            "Groceries": "Groceries & Perishables",
            "Perishables": "Groceries & Perishables",
            "Dairy": "Groceries & Perishables",
            "Seafood": "Groceries & Perishables",
            "Grains & Pulses": "Groceries & Perishables",
            "Oils & Fats": "Groceries & Perishables",
            "Bakery": "Groceries & Perishables",
            "Beverages": "Beverages",
            "MRO": "MRO & Industrial",
            "Office Supplies": "Office Supplies",
            "Packaging": "Packaging",
            "Pharmaceuticals": "Pharmaceuticals",
            "Raw Materials": "Raw Materials",
            "Sporting Goods": "Sports & Outdoors",
            "Outdoors": "Sports & Outdoors",
            "Outdoor": "Sports & Outdoors",
            "Fitness": "Sports & Outdoors",
            "Textiles": "Textiles",
            "Toys": "Toys",
        }

        # Collect distinct source categories directly from loaded DB tables
        source_cat_queries = [
            ("Customer_Orders", "SELECT DISTINCT category FROM co.products"),
            ("DataCo", "SELECT DISTINCT category_name FROM dataco.categories"),
            ("Inventory", "SELECT DISTINCT category FROM retail.demand_forecast_inventory"),
            ("Grocery_Inventory", "SELECT DISTINCT COALESCE(category_raw, '__NULL__') FROM grocery.inventory_records"),
            ("Supplier", "SELECT DISTINCT item_category FROM procurement.purchase_orders"),
            ("Risk", "SELECT DISTINCT product_category FROM risk.shipment_risk_events"),
            ("Vendor_Performance", "SELECT DISTINCT CASE classification WHEN 1 THEN 'Liquor / Spirits' ELSE 'Wine / Beer / Other' END FROM vp.products"),
        ]
        for sys_code, sql in source_cat_queries:
            cur.execute(sql)
            for (src_cat,) in cur.fetchall():
                if src_cat == "__NULL__":
                    cur.execute(
                        """
                        INSERT INTO core.dataset_category_map
                            (source_system_code, source_category_name, canonical_category_id, match_status)
                        VALUES (%s, %s, NULL, 'SOURCE_NULL')
                        ON CONFLICT DO NOTHING
                        """,
                        (sys_code, "__NULL__"),
                    )
                else:
                    target_name = cat_rules.get(src_cat)
                    target_id = cat_id_map.get(target_name) if target_name else None
                    status = "MAPPED" if target_id else "UNMAPPED"
                    cur.execute(
                        """
                        INSERT INTO core.dataset_category_map
                            (source_system_code, source_category_name, canonical_category_id, match_status)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT DO NOTHING
                        """,
                        (sys_code, src_cat, target_id, status),
                    )

        # Canonical locations (major shared US cities & global ports)
        canon_locs = [
            ("Atlanta", "GA", "USA"),
            ("Boston", "MA", "USA"),
            ("Chicago", "IL", "USA"),
            ("Dallas", "TX", "USA"),
            ("Denver", "CO", "USA"),
            ("Detroit", "MI", "USA"),
            ("Houston", "TX", "USA"),
            ("Joliet", "IL", "USA"),
            ("Los Angeles", "CA", "USA"),
            ("Miami", "FL", "USA"),
            ("Minneapolis", "MN", "USA"),
            ("New York", "NY", "USA"),
            ("Phoenix", "AZ", "USA"),
            ("Portland", "OR", "USA"),
            ("San Antonio", "TX", "USA"),
            ("San Francisco", "CA", "USA"),
            ("Seattle", "WA", "USA"),
            ("Antwerp", None, "Belgium"),
            ("Busan", None, "South Korea"),
            ("Dubai", None, "UAE"),
            ("Hamburg", None, "Germany"),
            ("Marseille", None, "France"),
            ("Rotterdam", None, "Netherlands"),
            ("Shanghai", None, "China"),
            ("Singapore", None, "Singapore"),
        ]
        for city, st, country in canon_locs:
            cur.execute(
                """
                INSERT INTO core.canonical_locations (city_name, state_code, country_name)
                VALUES (%s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (city, st, country),
            )
        cur.execute("SELECT LOWER(city_name), canonical_location_id FROM core.canonical_locations")
        loc_by_city = dict(cur.fetchall())

        wh_code_to_city = {
            "Warehouse_ATL": "atlanta",
            "Warehouse_BOS": "boston",
            "Warehouse_CHI": "chicago",
            "Warehouse_DEN": "denver",
            "Warehouse_HOU": "houston",
            "Warehouse_LA": "los angeles",
            "Warehouse_MIA": "miami",
            "Warehouse_NYC": "new york",
            "Warehouse_SEA": "seattle",
            "Warehouse_SF": "san francisco",
        }

        loc_sources = [
            ("Customer_Orders", "WAREHOUSE_CITY", "SELECT DISTINCT city FROM co.warehouses"),
            ("Customer_Orders", "CUSTOMER_CITY", "SELECT DISTINCT city FROM co.customers"),
            ("Logistic", "ORIGIN_WAREHOUSE", "SELECT DISTINCT warehouse_code FROM logistics.warehouses"),
            ("Logistic", "DESTINATION_CITY", "SELECT DISTINCT destination_city FROM logistics.shipments"),
            ("Risk", "PORT", "SELECT DISTINCT port_name FROM risk.ports"),
            ("DataCo", "ORDER_CITY", "SELECT DISTINCT order_city FROM dataco.orders"),
        ]
        for sys_code, role, sql in loc_sources:
            cur.execute(sql)
            for (raw_val,) in cur.fetchall():
                key = wh_code_to_city.get(raw_val, str(raw_val).strip().lower())
                cid = loc_by_city.get(key)
                status = "MAPPED" if cid else "UNMAPPED"
                cur.execute(
                    """
                    INSERT INTO core.dataset_location_map
                        (source_system_code, location_role, source_location_value, canonical_location_id, match_status)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                    """,
                    (sys_code, role, raw_val, cid, status),
                )
    conn.commit()
    print("  -> core reference maps populated.")


def refresh_materialized_views(conn) -> None:
    print("[MV] Refreshing vp.mv_vendor_performance_summary...")
    with conn.cursor() as cur:
        cur.execute("REFRESH MATERIALIZED VIEW vp.mv_vendor_performance_summary")
    conn.commit()
    print("[MV] Materialized view refreshed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="SupplyChainX PostgreSQL ETL Importer")
    parser.add_argument("--create-db", action="store_true", help="Create target database if missing")
    parser.add_argument("--apply-schema", action="store_true", help="Execute database/schema.sql")
    parser.add_argument("--load", action="store_true", help="Load all 22 CSV files into PostgreSQL")
    parser.add_argument("--apply-relationships", action="store_true", help="Execute database/relationships.sql")
    parser.add_argument("--refresh-mv", action="store_true", help="Refresh materialized views")
    parser.add_argument("--all", action="store_true", help="Run full end-to-end build and load")
    args = parser.parse_args()

    if args.all:
        args.create_db = True
        args.apply_schema = True
        args.load = True
        args.apply_relationships = True
        args.refresh_mv = True

    if not any([args.create_db, args.apply_schema, args.load, args.apply_relationships, args.refresh_mv]):
        parser.print_help()
        sys.exit(1)

    t0 = time.time()
    if args.create_db:
        create_database_if_missing()

    with connect_db(autocommit=False) as conn:
        try:
            if args.apply_schema:
                execute_sql_file(conn, SCHEMA_SQL, "schema.sql")

            if args.load:
                load_core_source_systems(conn)
                load_customer_orders(conn)
                load_dataco(conn)
                load_vendor_performance(conn)
                load_retail_inventory(conn)
                load_grocery_inventory(conn)
                load_logistics(conn)
                load_procurement(conn)
                load_risk(conn)
                populate_core_reference_maps(conn)

            if args.apply_relationships:
                execute_sql_file(conn, REL_SQL, "relationships.sql")

            if args.refresh_mv:
                refresh_materialized_views(conn)
        except Exception:
            conn.rollback()
            raise

    print(f"[DONE] Total elapsed time: {time.time() - t0:.2f}s")


if __name__ == "__main__":
    main()
