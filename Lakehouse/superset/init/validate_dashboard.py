#!/usr/bin/env python3
import json
from superset.app import create_app
app = create_app()
with app.app_context():
    from superset import db
    from superset.models.slice import Slice
    from superset.models.dashboard import Dashboard

    slices = db.session.query(Slice).all()
    print(f"Slices: {len(slices)}")
    all_ok = True
    for s in slices:
        t_cols = {c.column_name for c in s.datasource.columns}
        params = json.loads(s.params)
        chart_cols = set(params.get("all_columns", []))
        missing = chart_cols - t_cols
        if missing:
            status = f"MISSING: {missing}"
            all_ok = False
        else:
            status = "OK"
        print(f"  [{status}] {s.slice_name}")

    dash = db.session.query(Dashboard).filter_by(slug="boc-executive-lakehouse").first()
    if dash:
        print(f"Dashboard: {dash.dashboard_title} (published={dash.published}, slices={len(dash.slices)})")
    else:
        print("Dashboard: NOT FOUND")

    if all_ok:
        print("\nAll charts validated OK - dashboard should work in browser!")
