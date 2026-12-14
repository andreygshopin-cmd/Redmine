"""One-time CFO enrollment and authorization inside the user write transaction."""

from sqlalchemy import text

CFO_ROLE = "CFO"
INITIAL_CFO_LOGIN = "andrey.shopin@sms-a.ru"


class AccountAccessDenied(Exception):
    pass


def _roles(value):
    return {role.strip() for role in (value or "").split(",") if role.strip()}


def provision_cfo(connection):
    # Run before default account seeding. Never elevate a newly created account by its name.
    connection.execute(text("""
        CREATE TABLE IF NOT EXISTS app_access_migrations (
            name TEXT PRIMARY KEY, applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """))
    first_run = connection.execute(text("""
        INSERT INTO app_access_migrations (name) VALUES ('initial-cfo-v1')
        ON CONFLICT (name) DO NOTHING RETURNING name
    """)).first()
    if not first_run:
        return
    users = connection.execute(text("SELECT id, login, roles, must_change_password FROM app_users")).mappings().all()
    for user in users:
        roles = _roles(user["roles"])
        eligible = (user["login"] == INITIAL_CFO_LOGIN and "Admin" in roles and not user["must_change_password"])
        if eligible == (CFO_ROLE in roles):
            continue
        roles.discard(CFO_ROLE)
        if eligible:
            roles.add(CFO_ROLE)
        connection.execute(text("""
            UPDATE app_users SET roles = :roles, reset_password_token_hash = NULL,
                reset_password_expires_at = NULL, updated_at = CURRENT_TIMESTAMP WHERE id = :id
        """), {"roles": ",".join(sorted(roles)), "id": user["id"]})


def authorize_user_change(connection, actor, target_id=None, new_roles=""):
    """Lock the affected accounts together so a concurrent promotion cannot bypass protection."""
    actor_id = actor.get("id")
    actor_cfo = CFO_ROLE in actor.get("roles", ())
    requested = _roles(new_roles)
    if CFO_ROLE in requested and not actor_cfo:
        raise AccountAccessDenied("Выдавать право CFO может только администратор с правом CFO.")
    lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
    leaving_management = actor_cfo and actor_id == target_id and not {"Admin", CFO_ROLE}.issubset(requested)
    rows = connection.execute(text("""
        SELECT id, login, roles, must_change_password FROM app_users
        WHERE id = :actor OR id = :target OR :check_successor ORDER BY id
    """ + lock), {"actor": actor_id, "target": target_id, "check_successor": leaving_management}).mappings().all()
    accounts = {row["id"]: row for row in rows}
    current = accounts.get(actor_id)
    if (not current or current["login"] != actor["login"] or current["must_change_password"]
            or "Admin" not in _roles(current["roles"])
            or (actor_cfo and CFO_ROLE not in _roles(current["roles"]))):
        raise AccountAccessDenied("Права изменились. Войдите заново.")
    target = accounts.get(target_id)
    if target and CFO_ROLE in _roles(target["roles"]):
        if not actor_cfo:
            raise AccountAccessDenied("Менять или удалять учётную запись CFO может только администратор с правом CFO.")
        if leaving_management and not any(
                row["id"] != actor_id and {"Admin", CFO_ROLE}.issubset(_roles(row["roles"])) for row in rows):
            raise AccountAccessDenied("Должен остаться хотя бы один администратор с правом CFO.")
    return target
