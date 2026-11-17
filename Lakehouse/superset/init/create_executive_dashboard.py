#!/usr/bin/env python3
"""
Bank of Ceylon (BOC) Executive Lakehouse Dashboard Builder
Creates a rich visual dashboard featuring:
- Big Number KPI Cards (Active Customers, Lending Balance, Remittance Inflows)
- Donut / Pie Charts (Customer Segmentation, Remittance Corridors)
- Distribution Bar Charts (Lending Products, Digital Channel Features, Card Networks, AML Severity, Interbank Positions)
- Formatted Analytical Tables (Treasury FX Rates, ATM Fleet Health)
Removes empty/unneeded tables as requested.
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

    # 1. Clean up existing slices and dashboards
    print("Cleaning up previous slices & dashboards...")
    for s in db.session.query(Slice).all():
        db.session.delete(s)
    for d in db.session.query(Dashboard).all():
        db.session.delete(d)
    db.session.commit()

    # 2. Get available datasets
    tables = {t.table_name: t for t in db.session.query(SqlaTable).all()}
    print(f"Available tables: {list(tables.keys())}")

    slices = []

    # ─────────────────────────────────────────────────────────────
    # ROW 1: KEY PERFORMANCE INDICATORS (Big Number Total)
    # ─────────────────────────────────────────────────────────────
    # KPI 1: Total Active Customers
    if 'customer_360' in tables:
        t = tables['customer_360']
        p = {
            "viz_type": "big_number_total",
            "datasource": f"{t.id}__table",
            "metric": {
                "expressionType": "SIMPLE",
                "aggregate": "COUNT",
                "column": {"column_name": "masked_customer_id"},
                "label": "Total Customers"
            },
            "subheader": "Bank of Ceylon Unified Customer Base",
            "adhoc_filters": [],
            "y_axis_format": "SMART_NUMBER"
        }
        s = Slice(
            slice_name="Total Customers (360)",
            viz_type="big_number_total",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 4, 30))

    # KPI 2: Total Lending Portfolio Balance
    if 'lending_portfolio' in tables:
        t = tables['lending_portfolio']
        p = {
            "viz_type": "big_number_total",
            "datasource": f"{t.id}__table",
            "metric": {
                "expressionType": "SIMPLE",
                "aggregate": "SUM",
                "column": {"column_name": "total_outstanding"},
                "label": "Total Outstanding (LKR)"
            },
            "subheader": "Active Credit & Lending Assets",
            "adhoc_filters": [],
            "y_axis_format": "$,.2s"
        }
        s = Slice(
            slice_name="Total Lending Portfolio Balance",
            viz_type="big_number_total",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 4, 30))

    # KPI 3: Inward Remittances Processed
    if 'remittance_inflows' in tables:
        t = tables['remittance_inflows']
        p = {
            "viz_type": "big_number_total",
            "datasource": f"{t.id}__table",
            "metric": {
                "expressionType": "SIMPLE",
                "aggregate": "SUM",
                "column": {"column_name": "total_lkr"},
                "label": "Remittances Inflow (LKR)"
            },
            "subheader": "Foreign Worker Remittances Received",
            "adhoc_filters": [],
            "y_axis_format": "$,.2s"
        }
        s = Slice(
            slice_name="Total Inward Remittances (LKR)",
            viz_type="big_number_total",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 4, 30))

    # ─────────────────────────────────────────────────────────────
    # ROW 2: PIE & DONUT CHARTS (Segmentation & Corridors)
    # ─────────────────────────────────────────────────────────────
    # Donut 1: Customer Segmentation
    if 'customer_360' in tables:
        t = tables['customer_360']
        p = {
            "viz_type": "pie",
            "datasource": f"{t.id}__table",
            "groupby": ["segment"],
            "metric": {
                "expressionType": "SIMPLE",
                "aggregate": "COUNT",
                "column": {"column_name": "masked_customer_id"},
                "label": "Customers"
            },
            "donut": True,
            "show_legend": True,
            "show_labels": True,
            "labels_outside": True,
            "label_type": "key_percent",
            "adhoc_filters": [],
            "row_limit": 50
        }
        s = Slice(
            slice_name="Customer Segmentation Breakdown",
            viz_type="pie",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # Donut 2: Foreign Remittance Corridors
    if 'remittance_inflows' in tables:
        t = tables['remittance_inflows']
        p = {
            "viz_type": "pie",
            "datasource": f"{t.id}__table",
            "groupby": ["sender_country"],
            "metric": {
                "expressionType": "SIMPLE",
                "aggregate": "SUM",
                "column": {"column_name": "total_lkr"},
                "label": "Total Inflow (LKR)"
            },
            "donut": True,
            "show_legend": True,
            "show_labels": True,
            "labels_outside": True,
            "label_type": "key_percent",
            "adhoc_filters": [],
            "row_limit": 50
        }
        s = Slice(
            slice_name="Remittance Inflows by Source Country",
            viz_type="pie",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # ─────────────────────────────────────────────────────────────
    # ROW 3: BAR CHARTS (Lending & Digital Channels)
    # ─────────────────────────────────────────────────────────────
    # Bar 1: Lending Portfolio by Product
    if 'lending_portfolio' in tables:
        t = tables['lending_portfolio']
        p = {
            "viz_type": "dist_bar",
            "datasource": f"{t.id}__table",
            "groupby": ["product"],
            "columns": [],
            "metrics": [
                {
                    "expressionType": "SIMPLE",
                    "aggregate": "SUM",
                    "column": {"column_name": "total_outstanding"},
                    "label": "Total Outstanding (LKR)"
                }
            ],
            "show_legend": False,
            "show_bar_value": True,
            "bar_stacked": False,
            "order_desc": True,
            "y_axis_format": "SMART_NUMBER",
            "adhoc_filters": [],
            "row_limit": 50
        }
        s = Slice(
            slice_name="Lending Portfolio by Loan Product",
            viz_type="dist_bar",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # Bar 2: Digital Channel Usage by Feature
    if 'channel_usage_daily' in tables:
        t = tables['channel_usage_daily']
        p = {
            "viz_type": "dist_bar",
            "datasource": f"{t.id}__table",
            "groupby": ["feature"],
            "columns": [],
            "metrics": [
                {
                    "expressionType": "SIMPLE",
                    "aggregate": "SUM",
                    "column": {"column_name": "sessions"},
                    "label": "Total Sessions"
                }
            ],
            "show_legend": False,
            "show_bar_value": True,
            "bar_stacked": False,
            "order_desc": True,
            "y_axis_format": "SMART_NUMBER",
            "adhoc_filters": [],
            "row_limit": 50
        }
        s = Slice(
            slice_name="Digital Channel Usage (BOC Flex / SmartWeb)",
            viz_type="dist_bar",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # ─────────────────────────────────────────────────────────────
    # ROW 4: BAR CHARTS (Cards & AML Fraud)
    # ─────────────────────────────────────────────────────────────
    # Bar 3: Card Network Transactions & Approvals
    if 'card_auth_summary' in tables:
        t = tables['card_auth_summary']
        p = {
            "viz_type": "dist_bar",
            "datasource": f"{t.id}__table",
            "groupby": ["network"],
            "columns": [],
            "metrics": [
                {
                    "expressionType": "SIMPLE",
                    "aggregate": "SUM",
                    "column": {"column_name": "total_auths"},
                    "label": "Total Requests"
                },
                {
                    "expressionType": "SIMPLE",
                    "aggregate": "SUM",
                    "column": {"column_name": "approved_count"},
                    "label": "Approved"
                }
            ],
            "show_legend": True,
            "show_bar_value": True,
            "bar_stacked": False,
            "y_axis_format": "SMART_NUMBER",
            "adhoc_filters": [],
            "row_limit": 50
        }
        s = Slice(
            slice_name="Card Authorization Volume & Approvals by Network",
            viz_type="dist_bar",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # Bar 4: AML Fraud Alerts by Severity
    if 'fraud_alert_dashboard' in tables:
        t = tables['fraud_alert_dashboard']
        p = {
            "viz_type": "dist_bar",
            "datasource": f"{t.id}__table",
            "groupby": ["severity"],
            "columns": [],
            "metrics": [
                {
                    "expressionType": "SIMPLE",
                    "aggregate": "SUM",
                    "column": {"column_name": "alert_count"},
                    "label": "Total Alerts"
                },
                {
                    "expressionType": "SIMPLE",
                    "aggregate": "SUM",
                    "column": {"column_name": "case_count"},
                    "label": "Escalated Cases"
                }
            ],
            "show_legend": True,
            "show_bar_value": True,
            "bar_stacked": False,
            "y_axis_format": "SMART_NUMBER",
            "adhoc_filters": [],
            "row_limit": 50
        }
        s = Slice(
            slice_name="AML & Financial Crime Alerts by Severity",
            viz_type="dist_bar",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # ─────────────────────────────────────────────────────────────
    # ROW 5: INTERBANK POSITIONS & TREASURY FX RATES
    # ─────────────────────────────────────────────────────────────
    # Bar 5: CEFTS Interbank Net Settlement Positions
    if 'interbank_net_positions' in tables:
        t = tables['interbank_net_positions']
        p = {
            "viz_type": "dist_bar",
            "datasource": f"{t.id}__table",
            "groupby": ["counter_bank"],
            "columns": [],
            "metrics": [
                {
                    "expressionType": "SIMPLE",
                    "aggregate": "SUM",
                    "column": {"column_name": "net_position"},
                    "label": "Net Position (LKR)"
                }
            ],
            "show_legend": False,
            "show_bar_value": True,
            "bar_stacked": False,
            "y_axis_format": "SMART_NUMBER",
            "adhoc_filters": [],
            "row_limit": 50
        }
        s = Slice(
            slice_name="CEFTS Interbank Net Settlement Positions",
            viz_type="dist_bar",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # Table 1: Treasury Foreign Exchange Rates
    if 'fx_rates_latest' in tables:
        t = tables['fx_rates_latest']
        p = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["pair", "buy", "sell", "mid", "source"],
            "adhoc_filters": [],
            "row_limit": 50,
            "include_search": True,
            "show_cell_bars": False
        }
        s = Slice(
            slice_name="Treasury Live FX Exchange Rates vs LKR",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 6, 50))

    # ─────────────────────────────────────────────────────────────
    # ROW 6: ATM FLEET HEALTH MONITOR (Table)
    # ─────────────────────────────────────────────────────────────
    if 'atm_health_snapshot' in tables:
        t = tables['atm_health_snapshot']
        p = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "all_columns": ["atm_id", "branch_code", "atm_type", "state", "cash_level_pct"],
            "order_by_cols": ['["cash_level_pct", true]'],
            "adhoc_filters": [],
            "row_limit": 100,
            "include_search": True,
            "show_cell_bars": True
        }
        s = Slice(
            slice_name="ATM Terminal Fleet Health & Cash Replenishment",
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(p),
            owners=[admin] if admin else []
        )
        db.session.add(s)
        slices.append((s, 12, 50))

    db.session.commit()
    print(f"Created {len(slices)} visual slices.")

    # ─────────────────────────────────────────────────────────────
    # BUILD DASHBOARD GRID LAYOUT
    # ─────────────────────────────────────────────────────────────
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "GRID_ID": {"children": [], "id": "GRID_ID", "type": "GRID"},
        "HEADER_ID": {
            "id": "HEADER_ID",
            "type": "HEADER",
            "meta": {"text": "Bank of Ceylon - Executive Lakehouse Dashboard"}
        }
    }

    # Layout into structured rows based on slice definitions
    row_idx = 0
    current_row_id = None
    accumulated_width = 0

    all_slice_objects = []

    for slc, width, height in slices:
        all_slice_objects.append(slc)
        if current_row_id is None or (accumulated_width + width > 12):
            row_idx += 1
            current_row_id = f"ROW-{row_idx}"
            position[current_row_id] = {
                "children": [],
                "id": current_row_id,
                "type": "ROW",
                "meta": {"background": "BACKGROUND_TRANSPARENT"}
            }
            position["GRID_ID"]["children"].append(current_row_id)
            accumulated_width = 0

        chart_id = f"CHART-{slc.id}"
        position[chart_id] = {
            "children": [],
            "id": chart_id,
            "type": "CHART",
            "meta": {
                "chartId": slc.id,
                "sliceName": slc.slice_name,
                "width": width,
                "height": height
            }
        }
        position[current_row_id]["children"].append(chart_id)
        accumulated_width += width

    # Create and publish the Dashboard
    dash = Dashboard(
        dashboard_title="Bank of Ceylon - Executive Lakehouse Dashboard",
        slug="boc-executive-lakehouse",
        published=True,
        position_json=json.dumps(position),
        slices=all_slice_objects,
        owners=[admin] if admin else []
    )
    db.session.add(dash)
    db.session.commit()
    print(f"Executive Dashboard successfully published! (id={dash.id}, slug={dash.slug})")
    print("URL: http://localhost:8088/superset/dashboard/boc-executive-lakehouse/")
