#!/usr/bin/env python3
import json
import logging
from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db
    from superset.models.slice import Slice
    from superset.models.dashboard import Dashboard
    from superset.connectors.sqla.models import SqlaTable
    from flask_appbuilder.security.sqla.models import User

    admin_user = db.session.query(User).filter_by(username='admin').first()

    # Fetch tables
    tables = {t.table_name: t for t in db.session.query(SqlaTable).all()}
    print(f"Available tables: {list(tables.keys())}")

    # Remove existing slices/dashboards created previously with our title
    existing_dash = db.session.query(Dashboard).filter_by(dashboard_title="Bank of Ceylon - Executive Lakehouse Dashboard").first()
    if existing_dash:
        print("Cleaning up previous dashboard...")
        db.session.delete(existing_dash)
        db.session.commit()

    slices_to_add = []

    # Chart 1: Hourly Transaction Volume by Core System
    if 'txn_volume_hourly' in tables:
        t = tables['txn_volume_hourly']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["txn_hour", "source_system", "total_txns", "successful_txns", "failed_txns", "total_amount_lkr", "avg_amount_lkr"],
            "order_by_cols": ['["txn_hour", false]'],
            "row_limit": 50,
            "table_timestamp_format": "smart_date",
            "include_search": True,
            "show_cell_bars": True
        }
        s1 = Slice(
            slice_name="Hourly Transaction Volumes & Amounts by System",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s1)
        slices_to_add.append(s1)

    # Chart 2: Customer 360 - Segment & District Analytics
    if 'customer_360' in tables:
        t = tables['customer_360']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "groupby": ["district", "customer_segment"],
            "metrics": [
                {"expressionType": "SIMPLE", "aggregate": "COUNT", "column": {"column_name": "customer_id"}, "label": "Total Customers"},
                {"expressionType": "SIMPLE", "aggregate": "SUM", "column": {"column_name": "total_deposit_balance_lkr"}, "label": "Total Deposits (LKR)"},
                {"expressionType": "SIMPLE", "aggregate": "SUM", "column": {"column_name": "total_loan_balance_lkr"}, "label": "Total Loans (LKR)"}
            ],
            "order_desc": True,
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": True
        }
        s2 = Slice(
            slice_name="Customer 360: Deposits & Loans by District & Segment",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s2)
        slices_to_add.append(s2)

    # Chart 3: ATM Terminal Status & Cash Availability
    if 'atm_health_snapshot' in tables:
        t = tables['atm_health_snapshot']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["atm_id", "district", "province", "atm_model", "status", "cash_status", "current_cash_level_lkr", "uptime_pct_30d", "network_latency_ms"],
            "order_by_cols": ['["current_cash_level_lkr", true]'],
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": True
        }
        s3 = Slice(
            slice_name="ATM Terminal Fleet Health & Cash Replenishment",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s3)
        slices_to_add.append(s3)

    # Chart 4: Card Authorization & Fraud Summary
    if 'card_auth_summary' in tables:
        t = tables['card_auth_summary']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["auth_hour", "card_type", "card_scheme", "total_requests", "approved_count", "declined_count", "approval_rate_pct", "fraud_suspect_count", "total_auth_amount_lkr"],
            "order_by_cols": ['["auth_hour", false]'],
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": True
        }
        s4 = Slice(
            slice_name="Card Authorization Performance & Approval Rates",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s4)
        slices_to_add.append(s4)

    # Chart 5: Real-Time Foreign Exchange (FX) Rates
    if 'fx_rates_latest' in tables:
        t = tables['fx_rates_latest']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["currency_code", "mid_rate", "buy_rate", "sell_rate", "cbsl_indicative_rate", "day_change_pct", "effective_date"],
            "order_by_cols": ['["mid_rate", false]'],
            "row_limit": 50,
            "include_search": True
        }
        s5 = Slice(
            slice_name="Treasury Real-Time FX Exchange Rates vs LKR",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s5)
        slices_to_add.append(s5)

    # Chart 6: AML & Financial Crime Risk Alerts
    if 'fraud_alert_dashboard' in tables:
        t = tables['fraud_alert_dashboard']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["alert_hour", "rule_code", "severity", "alert_count", "affected_accounts", "total_at_risk_lkr", "auto_blocked_count", "analyst_review_pending"],
            "order_by_cols": ['["alert_hour", false]'],
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": True
        }
        s6 = Slice(
            slice_name="AML Fraud Alerts & Risk Exposure",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s6)
        slices_to_add.append(s6)

    # Chart 7: Lending Portfolio & Asset Quality
    if 'lending_portfolio' in tables:
        t = tables['lending_portfolio']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["loan_product", "facility_type", "total_facilities", "performing_count", "npl_count", "outstanding_balance_lkr", "npl_balance_lkr", "npl_ratio_pct"],
            "order_by_cols": ['["outstanding_balance_lkr", false]'],
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": True
        }
        s7 = Slice(
            slice_name="Credit & Lending Portfolio Quality (NPL Ratios)",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s7)
        slices_to_add.append(s7)

    # Chart 8: Inward Foreign Remittances by Corridor
    if 'remittance_inflows' in tables:
        t = tables['remittance_inflows']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["source_country", "corridor", "remittance_partner", "transfer_count", "total_lkr_payout", "avg_payout_lkr", "direct_to_account_pct"],
            "order_by_cols": ['["total_lkr_payout", false]'],
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": True
        }
        s8 = Slice(
            slice_name="Inward Foreign Remittances by Country Corridor",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s8)
        slices_to_add.append(s8)

    # Chart 9: Digital Channel Adoption (BOC Flex vs Internet Banking)
    if 'channel_usage_daily' in tables:
        t = tables['channel_usage_daily']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["usage_date", "channel", "active_users", "total_sessions", "fund_transfers_count", "bill_payments_count", "qr_txns_count", "avg_session_seconds"],
            "order_by_cols": ['["active_users", false]'],
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": True
        }
        s9 = Slice(
            slice_name="Digital Channel Usage (BOC Flex & SmartWeb)",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s9)
        slices_to_add.append(s9)

    # Chart 10: Lakehouse Silver Clean Events Stream (Trino Delta)
    if 'silver' in tables:
        t = tables['silver']
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["event_id", "source_system", "event_type", "event_timestamp", "status", "dq_status", "amount_lkr"],
            "order_by_cols": ['["event_timestamp", false]'],
            "row_limit": 50,
            "include_search": True
        }
        s10 = Slice(
            slice_name="Trino Federated Delta Lake: Silver Clean Stream",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin_user] if admin_user else []
        )
        db.session.add(s10)
        slices_to_add.append(s10)

    db.session.commit()
    print(f"Created {len(slices_to_add)} Slices.")

    # Build Dashboard Layout
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "GRID_ID": {"children": [], "id": "GRID_ID", "type": "GRID"},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": "Bank of Ceylon - Executive Lakehouse Dashboard"}}
    }

    # Generate a layout of 2 charts per row
    row_count = 0
    current_row = None

    for i, slc in enumerate(slices_to_add):
        if i % 2 == 0:
            row_count += 1
            row_id = f"ROW-{row_count}"
            position[row_id] = {
                "children": [],
                "id": row_id,
                "type": "ROW",
                "meta": {"background": "BACKGROUND_TRANSPARENT"}
            }
            position["GRID_ID"]["children"].append(row_id)
            current_row = row_id

        chart_id = f"CHART-{slc.id}"
        position[chart_id] = {
            "children": [],
            "id": chart_id,
            "type": "CHART",
            "meta": {
                "chartId": slc.id,
                "sliceName": slc.slice_name,
                "width": 6,
                "height": 50
            }
        }
        position[current_row]["children"].append(chart_id)

    # Create Dashboard
    dash = Dashboard(
        dashboard_title="Bank of Ceylon - Executive Lakehouse Dashboard",
        slug="boc-executive-lakehouse",
        published=True,
        position_json=json.dumps(position),
        slices=slices_to_add,
        owners=[admin_user] if admin_user else []
    )
    db.session.add(dash)
    db.session.commit()
    print(f"Successfully created and published Dashboard '{dash.dashboard_title}' (id={dash.id}, slug={dash.slug})!")
