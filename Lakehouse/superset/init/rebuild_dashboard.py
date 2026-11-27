#!/usr/bin/env python3
"""Build or update the BOC Executive Lakehouse dashboard without touching other dashboards."""
import json
import os
import uuid

from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db
    from superset.models.slice import Slice
    from superset.models.dashboard import Dashboard
    from superset.models.core import Database
    from superset.connectors.sqla.models import SqlaTable
    from flask_appbuilder.security.sqla.models import User

    admin = db.session.query(User).filter_by(username="admin").first()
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

    def build_simple_metric(dataset, col_name, agg="SUM", label=None):
        col = next((c for c in dataset.columns if c.column_name == col_name), None)
        if col is None:
            return None
        metric_label = label or f"{agg}({col_name})"
        return {
            "expressionType": "SIMPLE",
            "column": {
                "column_name": col.column_name,
                "type": col.type or "DOUBLE PRECISION",
                "id": col.id,
                "filterable": True,
                "groupby": True,
            },
            "aggregate": agg,
            "hasCustomLabel": bool(label),
            "label": metric_label,
            "optionName": f"metric_{uuid.uuid4().hex[:10]}",
        }

    def build_query_context(dataset, form_data, queries):
        return json.dumps({
            "datasource": {"id": dataset.id, "type": "table"},
            "force": False,
            "queries": queries,
            "form_data": form_data,
            "result_format": "json",
            "result_type": "full",
        })

    def make_kpi_slice(name, table_name, metric_col, agg="SUM", subheader="",
                       number_format="SMART_NUMBER", metric_label=None):
        t = tables.get(table_name)
        if not t:
            return None
        metric = build_simple_metric(t, metric_col, agg=agg, label=metric_label)
        if not metric:
            return None
        params = {
            "viz_type": "big_number_total",
            "datasource": f"{t.id}__table",
            "metric": metric,
            "adhoc_filters": [],
            "header_font_size": 0.45,
            "subheader": subheader,
            "subheader_font_size": 0.15,
            "y_axis_format": number_format,
            "time_range": "No filter",
            "url_params": {},
        }
        queries = [{
            "metrics": [metric],
            "columns": [],
            "orderby": [],
            "extras": {"having": "", "where": ""},
            "time_range": "No filter",
            "row_limit": 1,
        }]
        s = Slice(
            slice_name=name,
            viz_type="big_number_total",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            query_context=build_query_context(t, params, queries),
            owners=[admin],
        )
        db.session.add(s)
        return s

    def make_pie_slice(name, table_name, metric_col, groupby_col, agg="SUM",
                       number_format="SMART_NUMBER", metric_label=None):
        t = tables.get(table_name)
        if not t:
            return None
        cols = {c.column_name for c in t.columns}
        if groupby_col not in cols:
            return None
        metric = build_simple_metric(t, metric_col, agg=agg, label=metric_label)
        if not metric:
            return None
        params = {
            "viz_type": "pie",
            "datasource": f"{t.id}__table",
            "metric": metric,
            "groupby": [groupby_col],
            "adhoc_filters": [],
            "color_scheme": "supersetColors",
            "donut": True,
            "innerRadius": 45,
            "outerRadius": 72,
            "show_labels": True,
            "labels_outside": False,
            "label_line": False,
            "label_type": "percent",
            "show_legend": True,
            "legendType": "scroll",
            "number_format": number_format,
            "row_limit": 25,
            "sort_by_metric": True,
            "time_range": "No filter",
        }
        queries = [{
            "columns": [groupby_col],
            "metrics": [metric],
            "orderby": [[metric, False]],
            "extras": {"having": "", "where": ""},
            "time_range": "No filter",
            "row_limit": 25,
        }]
        s = Slice(
            slice_name=name,
            viz_type="pie",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            query_context=build_query_context(t, params, queries),
            owners=[admin],
        )
        db.session.add(s)
        return s

    def make_echarts_slice(name, table_name, viz_type, metric_col, x_axis,
                           groupby=None, agg="SUM", is_time=True,
                           stacked=False, area=False, y_format="SMART_NUMBER",
                           y_title="", metric_label=None, row_limit=100):
        t = tables.get(table_name)
        if not t:
            return None
        cols = {c.column_name for c in t.columns}
        if x_axis not in cols or any(g not in cols for g in (groupby or [])):
            return None
        metric = build_simple_metric(t, metric_col, agg=agg, label=metric_label)
        if not metric:
            return None
        groupby = groupby or []
        params = {
            "viz_type": viz_type,
            "datasource": f"{t.id}__table",
            "x_axis": x_axis,
            "metrics": [metric],
            "groupby": groupby,
            "adhoc_filters": [],
            "color_scheme": "supersetColors",
            "show_legend": True,
            "legendType": "scroll",
            "rich_tooltip": True,
            "tooltipTimeFormat": "smart_date",
            "y_axis_format": y_format,
            "y_axis_title": y_title,
            "x_axis_title_margin": 15,
            "y_axis_title_margin": 50,
            "row_limit": row_limit,
            "time_range": "No filter",
            "truncateYAxis": False,
            "order_desc": True,
        }
        if is_time:
            params.update({
                "time_grain_sqla": "P1D",
                "x_axis_time_format": "smart_date",
                "seriesType": "line" if viz_type == "echarts_timeseries_line" else "bar",
                "area": area,
                "opacity": 0.25 if area else 0.9,
                "markerEnabled": viz_type == "echarts_timeseries_line",
                "markerSize": 5,
            })
        else:
            params.update({
                "x_axis_sort": metric["label"],
                "x_axis_sort_asc": False,
                "show_value": False,
                "x_axis_label_rotation": 25,
            })
        if stacked:
            params["stack"] = "Stack"

        q_cols = [x_axis] + groupby
        query_obj = {
            "columns": q_cols,
            "metrics": [metric],
            "orderby": [[metric, False]] if not is_time else [],
            "extras": {"having": "", "where": ""},
            "time_range": "No filter",
            "row_limit": row_limit,
        }
        if is_time:
            query_obj["granularity"] = x_axis
            query_obj["extras"]["time_grain_sqla"] = "P1D"

        s = Slice(
            slice_name=name,
            viz_type=viz_type,
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            query_context=build_query_context(t, params, [query_obj]),
            owners=[admin],
        )
        db.session.add(s)
        return s

    def make_table_slice(name, table_name, cols, order_col=None, order_desc=True):
        t = tables.get(table_name)
        if not t:
            return None
        valid = {c.column_name for c in t.columns}
        all_cols = [c for c in cols if c in valid]
        if not all_cols:
            return None
        params = {
            "viz_type": "table",
            "datasource": f"{t.id}__table",
            "query_mode": "raw",
            "all_columns": all_cols,
            "adhoc_filters": [],
            "row_limit": 100,
            "page_length": 15,
            "include_search": True,
            "show_cell_bars": True,
            "color_pn": True,
            "table_timestamp_format": "smart_date",
            "time_range": "No filter",
        }
        orderby = []
        if order_col and order_col in valid:
            params["order_by_cols"] = [json.dumps([order_col, not order_desc])]
            orderby = [[order_col, not order_desc]]
        queries = [{
            "columns": all_cols,
            "orderby": orderby,
            "extras": {"having": "", "where": ""},
            "time_range": "No filter",
            "row_limit": 100,
        }]
        s = Slice(
            slice_name=name,
            viz_type="table",
            datasource_type="table",
            datasource_id=t.id,
            params=json.dumps(params),
            query_context=build_query_context(t, params, queries),
            owners=[admin],
        )
        db.session.add(s)
        return s

    # ── KPI Cards (Overview Top Row) ─────────────────────────────────────────
    kpi_slices = [
        make_kpi_slice("Total Transactions", "txn_volume_hourly", "txn_count",
                       agg="SUM", subheader="Core, Teller & Mobile Flex",
                       number_format=",.0f", metric_label="Transactions"),
        make_kpi_slice("Total Transaction Value (LKR)", "txn_volume_hourly", "total_amount",
                       agg="SUM", subheader="Settled Volume (LKR)",
                       number_format="SMART_NUMBER", metric_label="LKR Volume"),
        make_kpi_slice("Active Loan Portfolio (LKR)", "lending_portfolio", "total_outstanding",
                       agg="SUM", subheader="Total Credit Outstanding",
                       number_format="SMART_NUMBER", metric_label="LKR Outstanding"),
        make_kpi_slice("Fraud & AML Alerts", "fraud_alert_dashboard", "alert_count",
                       agg="SUM", subheader="Monitored Risk Alerts",
                       number_format=",.0f", metric_label="Alerts"),
    ]

    # ── Tab 1 Visuals (Overview & Customer/Risk) ─────────────────────────────
    overview_visuals = [
        make_echarts_slice(
            "Daily Transaction Volume by Channel", "txn_volume_hourly",
            "echarts_timeseries_line", "txn_count", x_axis="dt",
            groupby=["channel"], agg="SUM", is_time=True, area=True,
            y_format=",.2s", y_title="Transactions", metric_label="Txn Count",
        ),
        make_echarts_slice(
            "Daily Transaction Value by Channel (LKR)", "txn_volume_hourly",
            "echarts_timeseries_bar", "total_amount", x_axis="dt",
            groupby=["channel"], agg="SUM", is_time=True, stacked=True,
            y_format=",.2s", y_title="Amount (LKR)", metric_label="Total LKR",
        ),
        make_pie_slice(
            "Customer Accounts by Segment", "customer_360",
            "account_count", "segment", agg="SUM", metric_label="Accounts",
        ),
        make_pie_slice(
            "Fraud & AML Alerts by Severity", "fraud_alert_dashboard",
            "alert_count", "severity", agg="SUM", metric_label="Alerts",
        ),
        make_pie_slice(
            "Inward Remittances by Country (LKR)", "remittance_inflows",
            "total_lkr", "sender_country", agg="SUM", number_format=",.2s",
            metric_label="Total LKR",
        ),
    ]

    # ── Tab 2 Visuals (Channels, Credit, ATM & Treasury) ─────────────────────
    ops_visuals = [
        make_echarts_slice(
            "Card Approval Rate by Network", "card_auth_summary",
            "echarts_timeseries_line", "approval_rate", x_axis="dt",
            groupby=["network"], agg="AVG", is_time=True,
            y_format=".1%", y_title="Approval Rate", metric_label="Avg Approval Rate",
        ),
        make_echarts_slice(
            "Daily Digital Banking Sessions", "channel_usage_daily",
            "echarts_timeseries_bar", "sessions", x_axis="dt",
            groupby=["source_system"], agg="SUM", is_time=True, stacked=True,
            y_format=",.2s", y_title="Sessions", metric_label="Sessions",
        ),
        make_echarts_slice(
            "Loan Exposure by Product (LKR)", "lending_portfolio",
            "echarts_timeseries_bar", "total_outstanding", x_axis="product",
            groupby=[], agg="SUM", is_time=False,
            y_format=",.2s", y_title="Outstanding (LKR)", metric_label="Total Outstanding",
        ),
        make_echarts_slice(
            "CEFTS Interbank Net Settlement Positions", "interbank_net_positions",
            "echarts_timeseries_bar", "net_position", x_axis="counter_bank",
            groupby=[], agg="SUM", is_time=False,
            y_format=",.2s", y_title="Net Position (LKR)", metric_label="Net Position",
        ),
        make_pie_slice(
            "ATM Fleet Health Status", "atm_health_snapshot",
            "atm_id", "state", agg="COUNT", metric_label="ATM Snapshots",
        ),
        make_echarts_slice(
            "Digital Channel Failure Rate Trend", "channel_usage_daily",
            "echarts_timeseries_line", "failure_rate", x_axis="dt",
            groupby=["source_system"], agg="AVG", is_time=True,
            y_format=".2%", y_title="Failure Rate", metric_label="Avg Failure Rate",
        ),
    ]

    # ── Tab 3 Detailed Gold Mart Tables ──────────────────────────────────────
    table_slices = [
        make_table_slice(
            "Hourly Transaction Volumes & Amounts (Core/Teller/Digital)",
            "txn_volume_hourly",
            ["dt", "hour_of_day", "source_system", "channel", "event_type",
             "txn_count", "total_amount", "avg_amount"],
            order_col="dt", order_desc=True,
        ),
        make_table_slice(
            "Customer 360: Segment & District Analysis",
            "customer_360",
            ["dt", "segment", "district", "language", "account_count",
             "kyc_status", "risk_rating", "loan_count"],
            order_col="account_count", order_desc=True,
        ),
        make_table_slice(
            "ATM Fleet Health: Cash Levels & Uptime",
            "atm_health_snapshot",
            ["dt", "hour_of_day", "atm_id", "atm_type", "state",
             "cash_level_pct", "branch_code"],
            order_col="cash_level_pct", order_desc=False,
        ),
        make_table_slice(
            "Card Authorization Performance & Approval Rates",
            "card_auth_summary",
            ["dt", "network", "card_type", "entry_mode", "total_auths",
             "approved_count", "approval_rate", "avg_amount"],
            order_col="total_auths", order_desc=True,
        ),
        make_table_slice(
            "Treasury FX Exchange Rates vs LKR",
            "fx_rates_latest",
            ["dt", "pair", "buy", "sell", "mid", "source"],
            order_col="pair", order_desc=False,
        ),
        make_table_slice(
            "AML / Fraud Alerts by Severity & Rule",
            "fraud_alert_dashboard",
            ["dt", "hour_of_day", "severity", "alert_count",
             "case_count", "str_count", "top_rule"],
            order_col="alert_count", order_desc=True,
        ),
        make_table_slice(
            "CEFTS Interbank Net Settlement Positions",
            "interbank_net_positions",
            ["dt", "counter_bank", "cefts_out_total", "cefts_in_total",
             "net_position", "txn_count"],
            order_col="net_position", order_desc=True,
        ),
        make_table_slice(
            "Digital Channel Usage (BOC Flex & SmartWeb)",
            "channel_usage_daily",
            ["dt", "source_system", "feature", "sessions",
             "unique_users", "failures", "failure_rate"],
            order_col="sessions", order_desc=True,
        ),
        make_table_slice(
            "Credit & Lending Portfolio Quality (NPL / IFRS-9 Stages)",
            "lending_portfolio",
            ["dt", "product", "dpd_bucket", "loan_count", "total_outstanding",
             "avg_outstanding", "stage_1_count", "stage_2_count", "stage_3_count"],
            order_col="total_outstanding", order_desc=True,
        ),
        make_table_slice(
            "Inward Foreign Remittances by Country Corridor",
            "remittance_inflows",
            ["dt", "sender_country", "currency", "txn_count",
             "total_fcy", "total_lkr", "avg_rate"],
            order_col="total_lkr", order_desc=True,
        ),
    ]

    kpi_slices = [s for s in kpi_slices if s is not None]
    overview_visuals = [s for s in overview_visuals if s is not None]
    ops_visuals = [s for s in ops_visuals if s is not None]
    table_slices = [s for s in table_slices if s is not None]

    slices = kpi_slices + overview_visuals + ops_visuals + table_slices
    if not slices:
        raise RuntimeError("No Gold datasets were imported; refusing to publish an empty dashboard")

    db.session.commit()
    print(f"Created {len(slices)} slices.")

    # ── Build Tabbed Executive Layout ────────────────────────────────────────
    tabs_id = "TABS-BOC-EXEC"
    tab1_id = "TAB-OVERVIEW"
    tab2_id = "TAB-OPERATIONS"
    tab3_id = "TAB-TABLES"

    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": [tabs_id], "id": "ROOT_ID", "type": "ROOT"},
        "GRID_ID": {"children": [], "id": "GRID_ID", "parents": ["ROOT_ID"], "type": "GRID"},
        "HEADER_ID": {
            "id": "HEADER_ID",
            "type": "HEADER",
            "meta": {"text": "Bank of Ceylon — Executive Lakehouse Dashboard"},
        },
        tabs_id: {
            "id": tabs_id,
            "type": "TABS",
            "parents": ["ROOT_ID"],
            "children": [tab1_id, tab2_id, tab3_id],
            "meta": {},
        },
        tab1_id: {
            "id": tab1_id,
            "type": "TAB",
            "parents": ["ROOT_ID", tabs_id],
            "children": [],
            "meta": {"text": "Executive Overview"},
        },
        tab2_id: {
            "id": tab2_id,
            "type": "TAB",
            "parents": ["ROOT_ID", tabs_id],
            "children": [],
            "meta": {"text": "Channels, Credit & Risk"},
        },
        tab3_id: {
            "id": tab3_id,
            "type": "TAB",
            "parents": ["ROOT_ID", tabs_id],
            "children": [],
            "meta": {"text": "Gold Data Marts"},
        },
    }

    row_counter = [0]

    def add_row(tab_id, chart_specs, height=48):
        row_counter[0] += 1
        row_id = f"ROW-{row_counter[0]}"
        position[row_id] = {
            "id": row_id,
            "type": "ROW",
            "parents": ["ROOT_ID", tabs_id, tab_id],
            "children": [],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        position[tab_id]["children"].append(row_id)
        for slc, width in chart_specs:
            cid = f"CHART-{slc.id}"
            position[cid] = {
                "id": cid,
                "type": "CHART",
                "parents": ["ROOT_ID", tabs_id, tab_id, row_id],
                "children": [],
                "meta": {
                    "chartId": slc.id,
                    "sliceName": slc.slice_name,
                    "width": width,
                    "height": height,
                },
            }
            position[row_id]["children"].append(cid)

    def add_banner(tab_id, title, subtitle):
        row_counter[0] += 1
        row_id = f"ROW-{row_counter[0]}"
        md_id = f"MARKDOWN-{row_counter[0]}"
        position[row_id] = {
            "id": row_id,
            "type": "ROW",
            "parents": ["ROOT_ID", tabs_id, tab_id],
            "children": [md_id],
            "meta": {"background": "BACKGROUND_WHITE"},
        }
        position[md_id] = {
            "id": md_id,
            "type": "MARKDOWN",
            "parents": ["ROOT_ID", tabs_id, tab_id, row_id],
            "children": [],
            "meta": {
                "width": 12,
                "height": 11,
                "code": f"### {title}\n{subtitle}",
            },
        }
        position[tab_id]["children"].append(row_id)

    # Tab 1: Executive Overview
    add_banner(
        tab1_id,
        "Bank of Ceylon — Executive Lakehouse Telemetry",
        "Real-time Gold Mart KPIs across Core Banking, Digital Channels, Credit Portfolio, Fraud/AML & Inward Remittances.",
    )
    if kpi_slices:
        w = max(3, 12 // len(kpi_slices))
        add_row(tab1_id, [(s, w) for s in kpi_slices], height=28)
    if len(overview_visuals) >= 2:
        add_row(tab1_id, [(overview_visuals[0], 6), (overview_visuals[1], 6)], height=50)
    if len(overview_visuals) > 2:
        rem = overview_visuals[2:]
        w = max(4, 12 // len(rem))
        add_row(tab1_id, [(s, w) for s in rem], height=48)

    # Tab 2: Channels, Credit & Risk
    add_banner(
        tab2_id,
        "Digital Channels, Card Networks, Credit Exposure & ATM Health",
        "Operational health and settlement breakdown across Card Networks, BOC Flex / SmartWeb, Lending Products, CEFTS & ATMs.",
    )
    for i in range(0, len(ops_visuals), 2):
        pair = ops_visuals[i:i + 2]
        w = 6 if len(pair) == 2 else 12
        add_row(tab2_id, [(s, w) for s in pair], height=50)

    # Tab 3: Gold Data Marts
    add_banner(
        tab3_id,
        "PostgreSQL Gold Data Mart Explorer",
        "Searchable, sortable tabular snapshots of all 10 analytical Gold Mart tables.",
    )
    for i in range(0, len(table_slices), 2):
        pair = table_slices[i:i + 2]
        w = 6 if len(pair) == 2 else 12
        add_row(tab3_id, [(s, w) for s in pair], height=52)

    css = """
    .dashboard-header-container .header-title { font-weight: 700; letter-spacing: -0.02em; }
    .dashboard-component-chart-holder { border-radius: 10px; box-shadow: 0 2px 10px rgba(15, 23, 42, 0.06); }
    """

    if dashboard:
        dashboard.dashboard_title = "Bank of Ceylon - Executive Lakehouse Dashboard"
        dashboard.published = True
        dashboard.position_json = json.dumps(position)
        dashboard.css = css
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
            css=css,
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
