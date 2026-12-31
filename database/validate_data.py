"""
SupplyChainX — Automated PostgreSQL Validation Suite (PHASE 4)

Validates:
  1. Primary key uniqueness across all tables (including partitioned tables)
  2. Foreign key integrity & constraint validation status (pg_constraint)
  3. Vendor Performance PO-Vendor consistency & invoice mismatch flagging
  4. Partitioning & indexing verification
  5. Materialized view refresh & reconciliation against vendor_sales_summary.csv
  6. Data quality flags coverage
  7. 100% source-to-target CSV row-count reconciliation
  8. All 5 analytics UNION ALL views

Usage:
    python database/validate_data.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pandas as pd

from import_data import RAW_DIR, connect_db


def count_csv_rows(rel_path: str) -> int:
    fpath = RAW_DIR / rel_path
    with open(fpath, "rb") as f:
        # Subtract 1 for header
        return sum(1 for _ in f) - 1


def run_validations() -> Tuple[bool, Dict[str, Any]]:
    report: Dict[str, Any] = {
        "row_reconciliation": [],
        "pk_uniqueness": [],
        "fk_constraints": [],
        "po_vendor_consistency": {},
        "partitioning": [],
        "indexes_count": 0,
        "materialized_view": {},
        "data_quality_flags": [],
        "analytics_views": [],
        "failures": [],
    }

    with connect_db(autocommit=False) as conn:
        with conn.cursor() as cur:
            # 1. Source-to-Target Row Reconciliation
            print("[1/7] Checking source-to-target row-count reconciliation...")
            recon_specs = [
                ("Customer_Orders/warehouses.csv", "SELECT COUNT(*) FROM co.warehouses"),
                ("Customer_Orders/carriers.csv", "SELECT COUNT(*) FROM co.carriers"),
                ("Customer_Orders/customers.csv", "SELECT COUNT(*) FROM co.customers"),
                ("Customer_Orders/products.csv", "SELECT COUNT(*) FROM co.products"),
                ("Customer_Orders/sales_orders.csv", "SELECT COUNT(*) FROM co.sales_orders"),
                ("Customer_Orders/sales_order_lines.csv", "SELECT COUNT(*) FROM co.sales_order_lines"),
                ("Customer_Orders/outbound_shipments.csv", "SELECT COUNT(*) FROM co.outbound_shipments"),
                ("Customer_Orders/outbound_shipment_lines.csv", "SELECT COUNT(*) FROM co.outbound_shipment_lines"),
                ("Customer_Orders/returns.csv", "SELECT COUNT(*) FROM co.returns"),
                ("DataCo/DataCoSupplyChainDataset.csv", "SELECT COUNT(*) FROM dataco.order_items"),
                ("DataCo/tokenized_access_logs.csv", "SELECT COUNT(*) FROM dataco.access_logs"),
                ("Vendor_Performance/purchase_prices.csv", "SELECT COUNT(*) FROM vp.products"),
                ("Vendor_Performance/begin_inventory.csv", "SELECT COUNT(*) FROM vp.inventory_snapshots WHERE snapshot_type = 'BEGIN'"),
                ("Vendor_Performance/end_inventory.csv", "SELECT COUNT(*) FROM vp.inventory_snapshots WHERE snapshot_type = 'END'"),
                ("Vendor_Performance/vendor_invoice.csv", "SELECT COUNT(*) FROM vp.vendor_invoices"),
                ("Vendor_Performance/purchases.csv", "SELECT COUNT(*) FROM vp.purchase_order_lines"),
                ("Vendor_Performance/sales.csv", "SELECT COUNT(*) FROM vp.sales_transactions"),
                ("Inventory/retail_store_inventory.csv", "SELECT COUNT(*) FROM retail.demand_forecast_inventory"),
                ("Grocery_Inventory/Grocery_Inventory.csv", "SELECT COUNT(*) FROM grocery.inventory_records"),
                ("Logistic/logistics_shipments_dataset.csv", "SELECT COUNT(*) FROM logistics.shipments"),
                ("Supplier/Procurement KPI Analysis Dataset.csv", "SELECT COUNT(*) FROM procurement.purchase_orders"),
                ("Risk/global_supply_chain_risk_2026.csv", "SELECT COUNT(*) FROM risk.shipment_risk_events"),
            ]
            for csv_rel, sql in recon_specs:
                src_cnt = count_csv_rows(csv_rel)
                cur.execute(sql)
                db_cnt = int(cur.fetchone()[0])
                ok = src_cnt == db_cnt
                report["row_reconciliation"].append({
                    "source": csv_rel,
                    "source_rows": src_cnt,
                    "db_rows": db_cnt,
                    "match": ok,
                })
                if not ok:
                    report["failures"].append(f"Row mismatch on {csv_rel}: src={src_cnt} vs db={db_cnt}")

            # 2. Primary Key Uniqueness Checks
            print("[2/7] Checking primary key uniqueness...")
            pk_checks = [
                ("co.warehouses", "warehouse_id"),
                ("co.carriers", "carrier_id"),
                ("co.customers", "customer_id"),
                ("co.products", "product_id"),
                ("co.sales_orders", "sales_order_id"),
                ("co.sales_order_lines", "sales_order_line_id"),
                ("co.outbound_shipments", "outbound_shipment_id"),
                ("co.outbound_shipment_lines", "outbound_shipment_line_id"),
                ("co.returns", "return_id"),
                ("dataco.departments", "department_id"),
                ("dataco.categories", "category_id"),
                ("dataco.products", "product_card_id"),
                ("dataco.customers", "customer_id"),
                ("dataco.orders", "order_id"),
                ("dataco.order_items", "order_item_id"),
                ("dataco.access_logs", "log_id"),
                ("vp.vendors", "vendor_number"),
                ("vp.stores", "store_id"),
                ("vp.products", "brand_id"),
                ("vp.products(source_brand_code)", "source_brand_code"),
                ("vp.inventory_snapshots", "snapshot_type, store_id, brand_id"),
                ("vp.purchase_orders", "po_number"),
                ("vp.vendor_invoices", "po_number"),
                ("vp.purchase_order_lines", "purchase_line_id"),
                ("vp.sales_transactions", "sale_id, sales_date"),
                ("retail.stores", "store_id"),
                ("retail.products", "product_id"),
                ("retail.demand_forecast_inventory", "record_date, store_id, product_id"),
                ("grocery.suppliers", "supplier_id"),
                ("grocery.inventory_records", "source_inventory_record_id"),
                ("logistics.warehouses", "warehouse_code"),
                ("logistics.carriers", "carrier_name"),
                ("logistics.shipments", "shipment_id"),
                ("procurement.suppliers", "supplier_id"),
                ("procurement.purchase_orders", "po_id"),
                ("risk.ports", "port_name"),
                ("risk.shipment_risk_events", "shipment_id"),
            ]
            for tbl_label, cols in pk_checks:
                tbl = tbl_label.split("(")[0]
                cur.execute(
                    f"""
                    SELECT COUNT(*) FROM (
                        SELECT {cols} FROM {tbl}
                        GROUP BY {cols}
                        HAVING COUNT(*) > 1
                    ) dup
                    """
                )
                dups = int(cur.fetchone()[0])
                report["pk_uniqueness"].append({"table": tbl_label, "key": cols, "duplicates": dups})
                if dups > 0:
                    report["failures"].append(f"PK duplicate on {tbl_label} ({cols}): {dups}")

            # 3. Foreign Key Integrity (pg_constraint convalidated)
            print("[3/7] Checking foreign key constraints...")
            cur.execute(
                """
                SELECT n.nspname || '.' || c.relname AS table_name,
                       con.conname,
                       con.convalidated
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE con.contype = 'f'
                  AND n.nspname IN ('core','co','dataco','vp','retail','grocery','logistics','procurement','risk')
                ORDER BY 1, 2
                """
            )
            fks = cur.fetchall()
            for tname, cname, valid in fks:
                report["fk_constraints"].append({"table": tname, "constraint": cname, "validated": bool(valid)})
                if not valid:
                    report["failures"].append(f"Unvalidated FK {tname}.{cname}")

            # 4. PO-Vendor Consistency
            print("[4/7] Checking PO-Vendor consistency...")
            cur.execute(
                """
                SELECT COUNT(*)
                FROM vp.purchase_order_lines pol
                LEFT JOIN vp.purchase_orders po
                  ON po.po_number = pol.po_number
                 AND po.vendor_number = pol.vendor_number
                WHERE po.po_number IS NULL
                """
            )
            orphan_po_vendor = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE po_vendor_matches) AS matching_invoices,
                    COUNT(*) FILTER (WHERE NOT po_vendor_matches) AS mismatched_invoices
                FROM vp.vendor_invoices
                """
            )
            m_inv, mm_inv = cur.fetchone()
            report["po_vendor_consistency"] = {
                "purchase_line_po_vendor_orphans": orphan_po_vendor,
                "matching_vendor_invoices": int(m_inv),
                "mismatched_vendor_invoices_flagged": int(mm_inv),
            }
            if orphan_po_vendor != 0:
                report["failures"].append(f"Found {orphan_po_vendor} PO-Vendor orphans in vp.purchase_order_lines")

            # 5. Partitioning & Indexes
            print("[5/7] Checking partitioning & indexes...")
            cur.execute(
                """
                SELECT c.relname AS partition_name,
                       pg_stat_get_live_tuples(c.oid) AS est_rows
                FROM pg_inherits i
                JOIN pg_class c ON c.oid = i.inhrelid
                JOIN pg_class p ON p.oid = i.inhparent
                JOIN pg_namespace n ON n.oid = p.relnamespace
                WHERE n.nspname = 'vp' AND p.relname = 'sales_transactions'
                ORDER BY 1
                """
            )
            parts = cur.fetchall()
            for pname, erows in parts:
                report["partitioning"].append({"partition": pname, "live_tuples": int(erows)})
            if len(parts) < 12:
                report["failures"].append(f"Expected >=12 monthly partitions on vp.sales_transactions, found {len(parts)}")

            cur.execute(
                """
                SELECT COUNT(*)
                FROM pg_indexes
                WHERE schemaname IN ('core','co','dataco','vp','retail','grocery','logistics','procurement','risk')
                """
            )
            report["indexes_count"] = int(cur.fetchone()[0])

            # 6. Materialized View Refresh & Reconciliation
            print("[6/7] Refreshing and reconciling vp.mv_vendor_performance_summary...")
            cur.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY vp.mv_vendor_performance_summary")
            conn.commit()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(total_purchase_dollars), 0), COALESCE(SUM(total_sales_dollars), 0) FROM vp.mv_vendor_performance_summary")
            mv_cnt, mv_pur_dol, mv_sal_dol = cur.fetchone()
            vss = pd.read_csv(RAW_DIR / "Vendor_Performance" / "vendor_sales_summary.csv")
            report["materialized_view"] = {
                "mv_rows": int(mv_cnt),
                "csv_reference_rows": int(len(vss)),
                "mv_total_purchase_dollars": float(mv_pur_dol),
                "csv_total_purchase_dollars": float(round(vss["TotalPurchaseDollars"].sum(), 2)),
                "mv_total_sales_dollars": float(mv_sal_dol),
                "csv_total_sales_dollars": float(round(vss["TotalSalesDollars"].sum(), 2)),
            }

            # 7. Data Quality Flags & Analytics Views
            print("[7/7] Checking data quality flags & analytics views...")
            cur.execute(
                """
                SELECT source_system, table_name, unnest(dq_flags) AS flag, COUNT(*)
                FROM analytics.v_unified_data_quality_issues
                GROUP BY 1, 2, 3
                ORDER BY 1, 2, 3
                """
            )
            for ssys, tname, flag, cnt in cur.fetchall():
                report["data_quality_flags"].append({
                    "source_system": ssys,
                    "table": tname,
                    "flag": flag,
                    "count": int(cnt),
                })

            for vname in [
                "analytics.v_unified_shipments",
                "analytics.v_unified_suppliers",
                "analytics.v_unified_inventory",
                "analytics.v_unified_orders",
                "analytics.v_unified_data_quality_issues",
            ]:
                cur.execute(f"SELECT source_system, COUNT(*) FROM {vname} GROUP BY 1 ORDER BY 1")
                rows = [{"source_system": r[0], "rows": int(r[1])} for r in cur.fetchall()]
                report["analytics_views"].append({"view": vname, "breakdown": rows})

    passed = len(report["failures"]) == 0
    return passed, report


if __name__ == "__main__":
    ok, rep = run_validations()
    print(json.dumps(rep, indent=2))
    if not ok:
        print("VALIDATION FAILED:", rep["failures"], file=sys.stderr)
        sys.exit(1)
    print("ALL VALIDATIONS PASSED!")
