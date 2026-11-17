#!/usr/bin/env python3
import sys
import logging
from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db
    from superset.connectors.sqla.models import SqlaTable

    tables = db.session.query(SqlaTable).all()
    print(f"Found {len(tables)} tables to sync metadata for:")
    for t in tables:
        print(f"Syncing columns for {t.schema}.{t.table_name} (db={t.database.database_name})...")
        try:
            t.fetch_metadata()
            db.session.merge(t)
            db.session.commit()
            print(f" -> Success: {len(t.columns)} columns synced: {[c.column_name for c in t.columns]}")
        except Exception as e:
            print(f" -> Error syncing {t.table_name}: {e}")
            db.session.rollback()

    print("All table metadata sync completed!")
