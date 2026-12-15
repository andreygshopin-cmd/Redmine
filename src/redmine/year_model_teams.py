"""Stable identities for the annual model's built-in cost and allocation rows."""

TEAM_NAMES = {
    "staff_received": "Сотрудники с других направлений",
    "staff_given": "Отдали другим направлениям",
    "company_overhead": "Накладные",
    "company_achh": "АХЧ",
    "overhead_distribution": "Распределяем по другим направлениям",
}
LEGACY_TEAM_NAMES = {"company_achh": "АЧХ"}
TRANSFER_ROLES = ("staff_received", "staff_given")
DIRECTION_ROLES = TRANSFER_ROLES
COMPANY_ROLES = (*TRANSFER_ROLES, "company_overhead", "company_achh", "overhead_distribution")
SIGNED_ROLES = set(TRANSFER_ROLES)
CALCULATED_ROLE = "overhead_distribution"


def default_roles(direction):
    return COMPANY_ROLES if direction.get("company") else DIRECTION_ROLES


def team_sort_key(item):
    role = item.get("team_role")
    return (list(TEAM_NAMES).index(role) + 1 if role in TEAM_NAMES else 0, item["name"])
