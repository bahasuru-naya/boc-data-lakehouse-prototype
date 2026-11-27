#!/usr/bin/env python3
"""Validate all charts on the BOC Executive Lakehouse dashboard."""
import json
import os
from superset.app import create_app

app = create_app()
client = app.test_client()

with app.app_context():
    from superset import db
    from superset.models.dashboard import Dashboard

    dash = db.session.query(Dashboard).filter_by(slug="boc-executive-lakehouse").first()
    if not dash or not dash.slices:
        raise SystemExit("Dashboard boc-executive-lakehouse is missing or has no charts")

    admin_pwd = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
    login_resp = client.post(
        "/api/v1/security/login",
        json={"username": "admin", "password": admin_pwd, "provider": "db"},
    )
    if login_resp.status_code != 200:
        raise SystemExit(f"Failed to authenticate admin for dashboard validation: {login_resp.status_code}")
    token = (login_resp.get_json() or {}).get("access_token")
    headers = {"Authorization": f"Bearer {token}"}

    slices = dash.slices
    print(f"Dashboard slices: {len(slices)}")
    all_ok = True
    for s in slices:
        t_cols = {c.column_name for c in s.datasource.columns}
        params = json.loads(s.params)
        missing = set()

        if s.viz_type == "table":
            missing = set(params.get("all_columns", [])) - t_cols
        elif s.viz_type == "pie":
            if not params.get("metric"):
                missing.add("metric")
            missing |= set(params.get("groupby", [])) - t_cols
        elif s.viz_type == "big_number_total":
            if not params.get("metric"):
                missing.add("metric")
        elif s.viz_type.startswith("echarts_"):
            if params.get("x_axis") and params["x_axis"] not in t_cols:
                missing.add(params["x_axis"])
            missing |= set(params.get("groupby", [])) - t_cols

        if not s.query_context:
            missing.add("query_context")

        resp = client.get(f"/api/v1/chart/{s.id}/data/", headers=headers)
        if resp.status_code != 200:
            status = f"DATA_ERR({resp.status_code}): {resp.get_data(as_text=True)[:120]}"
            all_ok = False
        else:
            payload = resp.get_json() or {}
            rows = len((payload.get("result") or [{}])[0].get("data", []))
            if missing:
                status = f"MISSING: {missing}"
                all_ok = False
            elif rows == 0:
                status = "WARN_EMPTY_ROWS"
            else:
                status = f"OK ({rows} rows)"
        print(f"  [{status}] [{s.viz_type}] {s.slice_name}")

    print(f"Dashboard: {dash.dashboard_title} (published={dash.published}, slices={len(dash.slices)})")

    if all_ok:
        print("\nAll charts validated OK - dashboard is ready in browser!")
    else:
        raise SystemExit("Dashboard chart validation failed")
