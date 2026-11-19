import os

from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db
    from flask_appbuilder.security.sqla.models import User

    security_manager = app.appbuilder.sm
    admin = db.session.query(User).filter_by(username="admin").first()
    if admin is None:
        admin_role = security_manager.find_role("Admin")
        if admin_role is None:
            raise RuntimeError("Superset Admin role is missing after `superset init`")

        admin = security_manager.add_user(
            username="admin",
            first_name="Admin",
            last_name="User",
            email="admin@boc.lk",
            role=admin_role,
            password=os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin"),
        )
        if admin is None:
            raise RuntimeError("Superset failed to create the local admin user")
        db.session.commit()
