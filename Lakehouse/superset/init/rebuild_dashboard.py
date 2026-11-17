#!/usr/bin/env python3
"""
Rebuild BOC Executive Lakehouse Dashboard with correct column names.
Drops all existing slices and the dashboard, then recreates cleanly.
"""
import json

from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db
    from superset.models.slice import Slice
    from superset.models.dashboard import Dashboard
    from superset.connectors.sqla.models import SqlaTable
    from flask_appbuilder.security.sqla.models import User

    admin = db.session.query(User).filter_by(username='admin').first()

    # ── 1. Wipe old slices & dashboard ──────────────────────────────────────
    for s in db.session.query(Slice).all():
        db.session.delete(s)
    for d in db.session.query(Dashboard).all():
        db.session.delete(d)
    db.session.commit()
    print("Cleaned up old slices & dashboards.")

    # ── 2. Fetch datasets keyed by table_name ────────────────────────────────
    tables = {t.table_name: t for t in db.session.query(SqlaTable).all()}
    print("Available tables:", list(tables.keys()))

    slices = []

    def make_table_slice(name, table_name, cols, order_col=None, order_desc=True):
        t = tables.get(table_name)
        if not t:
            print(f"  SKIP {table_name} — not found")
            return None
        # Only keep cols that actually exist in the synced metadata
        valid = {c.column_name for c in t.columns}
        all_cols = [c for c in cols if c in valid]
        if not all_cols:
            print(f"  SKIP {table_name} — no matching cols")
            return None
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": all_cols,
            "row_limit": 100,
            "include_search": True,
            "show_cell_bars": True,
            "table_timestamp_format": "smart_date",
        }
        if order_col and order_col in valid:
            params["order_by_cols"] = [json.dumps([order_col, not order_desc])]
        s = Slice(
            slice_name=name,
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin] if admin else [],
        )
        db.session.add(s)
        return s

    # ── 3. Create slices with REAL column names ──────────────────────────────

    # Chart 1 — Hourly Transaction Volumes
    slices.append(make_table_slice(
        "Hourly Transaction Volumes & Amounts (Core/Teller/Digital)",
        "txn_volume_hourly",
        ["dt", "hour_of_day", "source_system", "channel", "event_type",
         "txn_count", "total_amount", "avg_amount"],
        order_col="dt", order_desc=True,
    ))

    # Chart 2 — Customer 360
    slices.append(make_table_slice(
        "Customer 360: Segment & District Analysis",
        "customer_360",
        ["dt", "segment", "district", "language", "account_count",
         "kyc_status", "risk_rating", "loan_count"],
        order_col="account_count", order_desc=True,
    ))

    # Chart 3 — ATM Fleet Health
    slices.append(make_table_slice(
        "ATM Fleet Health: Cash Levels & Uptime",
        "atm_health_snapshot",
        ["dt", "hour_of_day", "atm_id", "atm_type", "state",
         "cash_level_pct", "branch_code"],
        order_col="cash_level_pct", order_desc=False,
    ))

    # Chart 4 — Card Authorization Summary
    slices.append(make_table_slice(
        "Card Authorization Performance & Approval Rates",
        "card_auth_summary",
        ["dt", "network", "card_type", "entry_mode", "total_auths",
         "approved_count", "approval_rate", "avg_amount"],
        order_col="total_auths", order_desc=True,
    ))

    # Chart 5 — FX Rates
    slices.append(make_table_slice(
        "Treasury FX Exchange Rates vs LKR",
        "fx_rates_latest",
        ["dt", "pair", "buy", "sell", "mid", "source"],
        order_col="pair", order_desc=False,
    ))

    # Chart 6 — Fraud / AML Alerts
    slices.append(make_table_slice(
        "AML / Fraud Alerts by Severity & Rule",
        "fraud_alert_dashboard",
        ["dt", "hour_of_day", "severity", "alert_count",
         "case_count", "str_count", "top_rule"],
        order_col="alert_count", order_desc=True,
    ))

    # Chart 7 — Interbank Net Positions
    slices.append(make_table_slice(
        "CEFTS Interbank Net Settlement Positions",
        "interbank_net_positions",
        ["dt", "counter_bank", "cefts_out_total", "cefts_in_total",
         "net_position", "txn_count"],
        order_col="net_position", order_desc=True,
    ))

    # Chart 8 — Digital Channel Usage
    slices.append(make_table_slice(
        "Digital Channel Usage (BOC Flex & SmartWeb)",
        "channel_usage_daily",
        ["dt", "source_system", "feature", "sessions",
         "unique_users", "failures", "failure_rate"],
        order_col="sessions", order_desc=True,
    ))

    # Chart 9 — Lending Portfolio
    slices.append(make_table_slice(
        "Credit & Lending Portfolio Quality (NPL / IFRS-9 Stages)",
        "lending_portfolio",
        ["dt", "product", "dpd_bucket", "loan_count", "total_outstanding",
         "avg_outstanding", "stage_1_count", "stage_2_count", "stage_3_count"],
        order_col="total_outstanding", order_desc=True,
    ))

    # Chart 10 — Inward Remittances
    slices.append(make_table_slice(
        "Inward Foreign Remittances by Country Corridor",
        "remittance_inflows",
        ["dt", "sender_country", "currency", "txn_count",
         "total_fcy", "total_lkr", "avg_rate"],
        order_col="total_lkr", order_desc=True,
    ))

    db.session.commit()

    # Filter out None results
    slices = [s for s in slices if s is not None]
    print(f"Created {len(slices)} slices.")

    # ── 4. Build 2-column grid layout ────────────────────────────────────────
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "GRID_ID": {"children": [], "id": "GRID_ID", "type": "GRID"},
        "HEADER_ID": {
            "id": "HEADER_ID", "type": "HEADER",
            "meta": {"text": "Bank of Ceylon – Executive Lakehouse Dashboard"},
        },
    }

    current_row = None
    for i, slc in enumerate(slices):
        if i % 2 == 0:
            row_id = f"ROW-{i // 2 + 1}"
            position[row_id] = {
                "children": [], "id": row_id, "type": "ROW",
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            position["GRID_ID"]["children"].append(row_id)
            current_row = row_id

        chart_id = f"CHART-{slc.id}"
        position[chart_id] = {
            "children": [], "id": chart_id, "type": "CHART",
            "meta": {
                "chartId": slc.id,
                "sliceName": slc.slice_name,
                "width": 6,
                "height": 50,
            },
        }
        position[current_row]["children"].append(chart_id)

    # ── 5. Create & publish Dashboard ────────────────────────────────────────
    dash = Dashboard(
        dashboard_title="Bank of Ceylon - Executive Lakehouse Dashboard",
        slug="boc-executive-lakehouse",
        published=True,
        position_json=json.dumps(position),
        slices=slices,
        owners=[admin] if admin else [],
    )
    db.session.add(dash)
    db.session.commit()
    print(f"Dashboard '{dash.dashboard_title}' created  (id={dash.id}, slug={dash.slug})")
    print("URL: http://localhost:8088/superset/dashboard/boc-executive-lakehouse/")
