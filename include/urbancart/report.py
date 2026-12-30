from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path


def build_report(conn, business_date: dt.date, expected: list[str], files: dict) -> dict:
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT store_id, rows_loaded, rows_rejected, duplicates
                FROM urbancart.load_audit
                WHERE business_date = %s
                ORDER BY store_id
                """,
                (business_date,),
            )
            audit_rows = cur.fetchall()
            cur.execute(
                """
                SELECT reason, COUNT(*)
                FROM urbancart.rejects
                WHERE business_date = %s
                GROUP BY reason
                ORDER BY reason
                """,
                (business_date,),
            )
            reject_rows = cur.fetchall()
            cur.execute(
                """
                SELECT COALESCE(SUM(net_amount), 0)
                FROM urbancart.daily_store_sales
                WHERE business_date = %s
                """,
                (business_date,),
            )
            net_row = cur.fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    expected_sorted = sorted(expected)
    expected_set = set(expected_sorted)
    loaded_stores = [row[0] for row in audit_rows]
    loaded_set = set(loaded_stores)
    missing_stores = sorted(s for s in expected_sorted if s not in loaded_set)
    ignored_files = sorted(Path(p).name for s, p in files.items() if s not in expected_set)
    net_amount = Decimal(str(net_row[0])).quantize(Decimal("0.01"))
    return {
        "business_date": business_date.isoformat(),
        "expected_stores": expected_sorted,
        "loaded_stores": loaded_stores,
        "missing_stores": missing_stores,
        "ignored_files": ignored_files,
        "rows_loaded": sum(int(row[1]) for row in audit_rows),
        "rows_rejected": sum(int(row[2]) for row in audit_rows),
        "duplicates": sum(int(row[3]) for row in audit_rows),
        "rejects_by_reason": {row[0]: int(row[1]) for row in reject_rows},
        "net_amount": f"{net_amount:.2f}",
    }
