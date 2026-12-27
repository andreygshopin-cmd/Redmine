"""Names and note references within a single version of the annual plan."""

from collections import defaultdict
from decimal import Decimal
import re


# Keep in sync with noteParts in year-model-crm.js. TODO and // apply to a whole line.
NOTE_COMMENTS = re.compile(r"^[^\S\n]*(?://|(?P<todo>TODO[^\S\n]*:))[^\n]*|/\*.*?(?:\*/|\Z)", re.M | re.S | re.I)
NOTE_LIMITS = {"topic": 12001, "decision": 10000}
DECISION_LINE = re.compile(r"\s*Minus\s+decision\s*:\s*(.*?)\s*$", re.I)
COST_LINE = re.compile(r"\s*[CС]ost\s*:\s*(.*?)\s*$", re.I)
COST_TYPES = ("duty", "bonuses", "premium")
DEAL_LINE = re.compile(r"\s*(?:-\s*)?Deal\s*:\s*(.*?)\s*$", re.I)


def reference_key(name):
    return re.sub(r"\s*\.\s*", ".", " ".join(name.casefold().split()))


def deal_mask_parts(text, directions):
    # Both names can contain dots. Prefer the longest known direction and keep the original mask on rename.
    key = reference_key(text)
    direction = max((d for d in directions if key.startswith(d + ".")), key=len, default=None)
    if not direction:
        return None, ""
    return direction, text.split(".", direction.count(".") + 1)[-1].strip()


def active_note(note):
    note = (note or "").replace("\r\n", "\n").replace("\r", "\n")
    return NOTE_COMMENTS.sub(lambda match: "\n" * match[0].count("\n"), note)


def check_decisions(items):
    directions = {d["id"]: d["name"] for d in items if d["kind"] == "direction"}
    totals = next((d.get("cost_totals", {}) for d in items if d.get("company")), {})
    decisions = [d for d in items if d["kind"] == "decision"]
    index = defaultdict(list)
    for item in decisions:
        direction = directions.get(item.get("direction_id"))
        if direction and item.get("name"):
            index[reference_key(f'{direction}.{item["name"]}')].append(item)

    errors = []
    checked = 0
    for item in decisions:
        lines = list(enumerate(active_note(item.get("note")).split("\n"), 1))
        refs = [(n, match[1]) for n, line in lines if (match := DECISION_LINE.fullmatch(line))]
        costs = [(n, match[1].lower()) for n, line in lines if (match := COST_LINE.fullmatch(line))]
        if not refs and not costs:
            continue
        checked += 1
        row = {"id": item["id"], "name": item["name"], "direction": directions.get(item.get("direction_id"), ""),
               "amount": item["amount"]}
        if costs:
            row.update(line=costs[0][0], reference=" + ".join(f"Cost: {key}" for _, key in costs))
            seen = set()
            if refs:
                row["message"] = "Нельзя совмещать Cost и Minus decision в одном решении."
            else:
                for number, key in costs:
                    if key not in COST_TYPES:
                        row.update(line=number, message="После Cost: укажите duty, bonuses или premium.")
                    elif key in seen:
                        row.update(line=number, message=f"Повторяется Cost: {key}.")
                    elif totals.get(key) is None:
                        row.update(line=number, message=f"Нет годового итога Cost: {key}. Заполните модель из зарплат.")
                    if "message" in row:
                        break
                    seen.add(key)
            if "message" not in row:
                expected = Decimal(sum(totals[key] for key in seen)).scaleb(-6)
                difference = Decimal(item["amount"]) - expected
                if not difference:
                    continue
                row.update(expected=format(expected, "f"), difference=format(difference, "f"),
                           message="Сумма не совпадает с «Итого по году» в зарплатах.")
            errors.append(row)
            continue
        line, name = refs[0]
        targets = index.get(reference_key(name), [])
        row.update(line=line, reference=name)
        if len(refs) > 1:
            row["message"] = "Оставьте одну ссылку Minus decision."
        elif not all(name.partition(".")):
            row["message"] = "Укажите ссылку в формате Minus decision: Направление.Решение."
        elif not targets:
            row["message"] = "Решение не найдено."
        elif len(targets) > 1:
            row["message"] = "Найдено несколько решений с таким названием."
        elif targets[0]["id"] == item["id"]:
            row["message"] = "Решение ссылается на себя."
        else:
            target = targets[0]
            expected = -Decimal(target["amount"])
            difference = Decimal(item["amount"]) - expected
            if not difference:
                continue
            row.update(target_id=target["id"], expected=format(expected, "f"), difference=format(difference, "f"),
                       message="Суммы должны быть равны с противоположным знаком.")
        errors.append(row)
    return {"checked": checked, "errors": errors}


def _rewrite_note(note, changes, direction_names):
    # Mask comments without changing offsets so spacing, CRLF and comments survive a rename.
    masked = NOTE_COMMENTS.sub(lambda m: re.sub(r"[^\n]", "\0", m[0]), note)
    lines = note.split("\n")
    for number, line in enumerate(masked.split("\n")):
        visible = line.replace("\0", "")
        match = DEAL_LINE.fullmatch(visible)
        kind = "topic" if match else "decision"
        match = match or DECISION_LINE.fullmatch(visible)
        if not match or not match[1]:
            continue
        if kind == "topic" and "*" in match[1]:
            direction, mask = deal_mask_parts(match[1], direction_names)
            new_name = direction_names.get(direction)
            replacement = f"{new_name}.{mask}" if new_name else None
        else:
            replacement = changes.get((kind, reference_key(match[1])))
        if not replacement:
            continue
        positions = [pos for pos, char in enumerate(line) if char != "\0"]
        start, end = positions[match.start(1)], positions[match.end(1) - 1] + 1
        original = lines[number]
        comments = "".join(original[i] for i in range(start, end) if line[i] == "\0")
        lines[number] = original[:start] + replacement + comments + original[end:]
    return "\n".join(lines)


def renamed_notes(items, old, clean):
    """Return one new note per affected event, never modifying previous versions."""
    kind = old["kind"]
    if kind not in {"topic", "decision", "direction"} or (
            old["name"] == clean["name"] and old.get("direction_id") == clean.get("direction_id")):
        return {}
    directions = {d["id"]: d["name"] for d in items if d["kind"] == "direction"}
    direction_names = {reference_key(name): clean["name"] if key == old["id"] else None
                       for key, name in directions.items()} if kind == "direction" else {}
    events = [i for i in items if i["kind"] in NOTE_LIMITS]
    changes = {}
    names = defaultdict(list)
    for event in events:
        direction = directions[event["direction_id"]]
        key = (event["kind"], reference_key(f'{direction}.{event["name"]}'))
        names[key].append(event["id"])
        if event["id"] == old["id"]:
            changes[key] = f'{directions[clean["direction_id"]]}.{clean["name"]}'
        elif event["direction_id"] == old["id"]:
            changes[key] = f'{clean["name"]}.{event["name"]}'
    # A legacy duplicate cannot be resolved by name. Never redirect it arbitrarily.
    changes = {key: value for key, value in changes.items() if len(names[key]) == 1}
    updates = {}
    for event in events:
        data = clean if event["id"] == old["id"] else event
        note = data.get("note") or ""
        if not note:
            continue
        updated = _rewrite_note(note, changes, direction_names)
        if updated == note:
            continue
        if len(updated) > NOTE_LIMITS[event["kind"]]:
            raise ValueError(f'После переименования ссылка не помещается в примечание «{data["name"]}». '
                             'Сократите примечание или новое название.')
        updates[event["id"]] = updated
    return updates
