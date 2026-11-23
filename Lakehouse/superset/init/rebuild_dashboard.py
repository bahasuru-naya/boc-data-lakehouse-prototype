#!/usr/bin/env python3
"""Build or update the BOC dashboard without touching other dashboards."""
import json
import os

from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db
    from superset.models.slice import Slice
    from superset.models.dashboard import Dashboard
    from superset.models.core import Database
    from superset.connectors.sqla.models import SqlaTable
    from flask_appbuilder.security.sqla.models import User

    admin = db.session.query(User).filter_by(username='admin').first()
    if admin is None:
        raise RuntimeError("Superset admin user is missing; create it before building the dashboard")

    gold_uri = os.environ.get("BOC_GOLD_DATABASE_URI")
    if not gold_uri:
        raise RuntimeError("BOC_GOLD_DATABASE_URI is required to provision the Gold datasets")

    gold_database = db.session.query(Database).filter_by(
        database_name="BOC Gold Mart (PostgreSQL)"
    ).first()
    if gold_database is None:
        gold_database = Database(
            database_name="BOC Gold Mart (PostgreSQL)",
            sqlalchemy_uri=gold_uri,
            expose_in_sqllab=True,
            allow_run_async=False,
            allow_ctas=False,
            allow_cvas=False,
            allow_dml=False,
        )
        db.session.add(gold_database)
        db.session.commit()
    elif gold_database.sqlalchemy_uri != gold_uri:
        gold_database.sqlalchemy_uri = gold_uri
        db.session.commit()

    table_descriptions = {
        "txn_volume_hourly": "Hourly transaction volume and amounts by source and channel",
        "customer_360": "Customer segment, district, KYC and risk summaries",
        "atm_health_snapshot": "ATM health and cash-level snapshots",
        "card_auth_summary": "Card authorization counts and approval rates",
        "fx_rates_latest": "Latest foreign-exchange rates",
        "fraud_alert_dashboard": "Fraud and AML alert summaries",
        "interbank_net_positions": "Interbank net settlement positions",
        "channel_usage_daily": "Daily digital-channel usage and failures",
        "lending_portfolio": "Loan portfolio and delinquency summaries",
        "remittance_inflows": "Remittance totals by country and currency",
    }

    for table_name, description in table_descriptions.items():
        dataset = db.session.query(SqlaTable).filter_by(
            database_id=gold_database.id,
            schema="gold",
            table_name=table_name,
        ).first()
        if dataset is None:
            dataset = SqlaTable(
                table_name=table_name,
                schema="gold",
                database=gold_database,
                description=description,
                owners=[admin],
            )
            db.session.add(dataset)
            db.session.flush()
        else:
            dataset.description = description
            dataset.owners = [admin]

        dataset.fetch_metadata(commit=False)
        db.session.commit()

    dashboard = db.session.query(Dashboard).filter_by(slug="boc-executive-lakehouse").first()
    previous_slices = list(dashboard.slices) if dashboard else []

    tables = {
        dataset.table_name: dataset
        for dataset in db.session.query(SqlaTable).filter_by(
            database_id=gold_database.id,
            schema="gold",
        ).all()
    }
    print("Available tables:", list(tables.keys()))

    security_manager = app.appbuilder.sm
    gamma_role = security_manager.find_role("Gamma")
    if gamma_role is None:
        raise RuntimeError("Superset Gamma role is missing after `superset init`")

    def grant_access(permission_name, resource_name):
        permission_view = security_manager.find_permission_view_menu(
            permission_name,
            resource_name,
        )
        if permission_view is None:
            security_manager.add_permission_view_menu(permission_name, resource_name)
            permission_view = security_manager.find_permission_view_menu(
                permission_name,
                resource_name,
            )
        if permission_view is None:
            raise RuntimeError(f"Unable to create {permission_name} permission for {resource_name}")
        if permission_view not in gamma_role.permissions:
            security_manager.add_permission_role(gamma_role, permission_view)
        if permission_view not in gamma_role.permissions:
            raise RuntimeError(f"Unable to grant {permission_name} permission to Gamma")

    grant_access("database_access", gold_database.perm)
    for dataset in tables.values():
        grant_access("datasource_access", dataset.perm)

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

    def make_visual_slice(name, table_name, viz_type, metric_col, groupby=None,
                          time_col=None, time_grain_sqla="P1D"):
        t = tables.get(table_name)
        if not t:
            print(f"  SKIP {name} — dataset {table_name} not found")
            return None
        columns = {c.column_name: c for c in t.columns}
        if metric_col not in columns or any(c not in columns for c in (groupby or [])):
            print(f"  SKIP {name} — required columns not found")
            return None
        metric = {
            "expressionType": "SIMPLE",
            "column": {"column_name": metric_col, "type": columns[metric_col].type},
            "aggregate": "SUM",
            "label": f"SUM({metric_col})",
        }
        params = {
            "viz_type": viz_type,
            "datasource": f"{t.id}__table",
            "metrics": [metric],
            "groupby": groupby or [],
            "show_legend": True,
            "row_limit": 100,
            "color_scheme": "supersetColors",
        }
        if time_col and time_col in columns:
            params.update({
                "x_axis": time_col,
                "time_column": time_col,
                "time_grain_sqla": time_grain_sqla,
                "time_range": "No filter",
                "x_axis_time_format": "smart_date",
            })
        chart = Slice(
            slice_name=name,
            viz_type=viz_type,
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            owners=[admin],
        )
        db.session.add(chart)
        return chart

    # Additional visuals complement the detailed table charts.
    slices.extend([
        make_visual_slice("Transaction Volume Trend", "txn_volume_hourly",
                          "echarts_timeseries_line", "txn_count", ["channel"], "dt"),
        make_visual_slice("Transaction Amount by Channel", "txn_volume_hourly",
                          "echarts_timeseries_bar", "total_amount", ["channel"], "dt"),
        make_visual_slice("Customer Accounts by Segment", "customer_360",
                          "pie", "account_count", ["segment"]),
        make_visual_slice("Fraud Alerts by Severity", "fraud_alert_dashboard",
                          "pie", "alert_count", ["severity"]),
        make_visual_slice("Card Approval Rate Trend", "card_auth_summary",
                          "echarts_timeseries_line", "approval_rate", ["network"], "dt"),
        make_visual_slice("Daily Digital Sessions", "channel_usage_daily",
                          "echarts_timeseries_bar", "sessions", ["source_system"], "dt"),
        make_visual_slice("Loan Exposure by Product", "lending_portfolio",
                          "dist_bar", "total_outstanding", ["product"]),
        make_visual_slice("Remittances by Country", "remittance_inflows",
                          "pie", "total_lkr", ["sender_country"]),
    ])

    slices = [s for s in slices if s is not None]
    if not slices:
        raise RuntimeError("No Gold datasets were imported; refusing to publish an empty dashboard")

    db.session.commit()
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
    if dashboard:
        dashboard.dashboard_title = "Bank of Ceylon - Executive Lakehouse Dashboard"
        dashboard.published = True
        dashboard.position_json = json.dumps(position)
        dashboard.slices = slices
        dashboard.owners = [admin]
        dashboard.roles = [
            role
            for role in (
                app.appbuilder.sm.find_role("Admin"),
                app.appbuilder.sm.find_role("Gamma"),
            )
            if role is not None
        ]
        dash = dashboard
    else:
        dash = Dashboard(
            dashboard_title="Bank of Ceylon - Executive Lakehouse Dashboard",
            slug="boc-executive-lakehouse",
            published=True,
            position_json=json.dumps(position),
            slices=slices,
            owners=[admin],
            roles=[
                role
                for role in (
                    app.appbuilder.sm.find_role("Admin"),
                    app.appbuilder.sm.find_role("Gamma"),
                )
                if role is not None
            ],
        )
        db.session.add(dash)
    db.session.commit()

    for previous_slice in previous_slices:
        still_used = db.session.query(Dashboard.id).filter(
            Dashboard.slices.any(Slice.id == previous_slice.id)
        ).first()
        if still_used is None:
            db.session.delete(previous_slice)
    db.session.commit()

    print(f"Dashboard '{dash.dashboard_title}' created  (id={dash.id}, slug={dash.slug})")
    print("URL: http://localhost:8088/superset/dashboard/boc-executive-lakehouse/")
