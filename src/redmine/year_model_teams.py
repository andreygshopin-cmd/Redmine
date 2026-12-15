"""Stable identities for the annual model's built-in cost and allocation rows."""

from decimal import Decimal

TEAM_NAMES = {
    "staff_received": "Сотрудники с других направлений",
    "staff_given": "Отдали другим направлениям",
    "direction_overhead": "Накладные и АХЧ",
    "company_overhead": "Накладные",
    "company_achh": "АХЧ",
    "overhead_distribution": "Распределяем по другим направлениям",
}
LEGACY_TEAM_NAMES = {"company_achh": "АЧХ"}
TRANSFER_ROLES = ("staff_received", "staff_given")
DIRECTION_ROLES = (*TRANSFER_ROLES, "direction_overhead")
COMPANY_ROLES = (*TRANSFER_ROLES, "company_overhead", "company_achh", "overhead_distribution")
SIGNED_ROLES = set(TRANSFER_ROLES)
CALCULATED_ROLES = {"overhead_distribution", "direction_overhead"}


def default_roles(direction):
    return COMPANY_ROLES if direction.get("company") else DIRECTION_ROLES


def team_sort_key(item):
    role = item.get("team_role")
    return (list(TEAM_NAMES).index(role) + 1 if role in TEAM_NAMES else 0, item["name"])


def split_overhead(amount, weights):
    """Split a signed amount in millions exactly to the ruble, in direction order."""
    total = sum(weights)
    if not total or not amount:
        return [Decimal(0)] * len(weights)
    rubles = int(abs(amount).scaleb(6))
    shares, remainders = zip(*(divmod(rubles * weight, total) for weight in weights))
    # Largest remainders receive the remaining rubles, with stable ties.
    result = list(shares)
    remaining = rubles - sum(shares)
    for i in sorted(range(len(weights)), key=remainders.__getitem__, reverse=True)[:remaining]:
        result[i] += 1
    sign = -1 if amount < 0 else 1
    return [Decimal(sign * share).scaleb(-6) for share in result]
