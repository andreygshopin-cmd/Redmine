from datetime import UTC, datetime

import pytest
from sqlalchemy import update

from src.redmine import year_model_store as store
from src.redmine.year_model_references import check_decisions
from tests.test_year_model import environment, snapshot
from tests.test_year_model_crm import crm


def create(client, direction, name, note="", amount="0", kind="decision", status=200):
    data = {"name": name, "direction_id": direction, "note": note, "confidence": "high",
            "expected_date": "2027-01-01", "amount": amount}
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": kind, "data": data})
    assert response.status_code == status, response.text
    return response.json().get("id")


def edit(client, item, status=200, **changes):
    payload = {"year": 2027, "kind": item["kind"], "revision": item["revision"], "data": {**item, **changes}}
    response = client.put("/api/year-model/items/" + item["id"], json=payload)
    assert response.status_code == status, response.text
    return response.json()


def items(client, **params):
    return {i["id"]: i for i in snapshot(client, **params)["items"]}


@pytest.mark.parametrize("kind", ["topic", "decision"])
def test_unique_names_across_topics_and_decisions_per_direction(environment, kind):
    client, _, _ = environment
    a, b = [d["id"] for d in snapshot(client)["directions"][:2]]
    create(client, a, "Тема 1.2", kind="topic")
    create(client, a, "  тема  1. 2 ", kind=kind, status=422)
    create(client, a, "Закупка", kind="decision")
    create(client, a, "ЗАКУПКА", kind=kind, status=422)
    key = create(client, b, "Закупка", kind=kind)
    other = create(client, b, "Другое", kind=kind)
    before = items(client)
    edit(client, before[key], direction_id=a, status=422)
    edit(client, before[other], name="закупка", status=422)
    assert items(client) == before
    edit(client, before[key], amount="10")


def test_decision_control_is_exact_and_independent_of_crm_filters(environment, crm):
    client, _, _ = environment
    a, b = [d["id"] for d in snapshot(client)["directions"][:2]]
    target = create(client, a, "Смета.1", amount="-7.123456")
    note = "Заметка\nMinus decision: alpha . смета.1 /* текст */"
    source = create(client, b, "Перенос", note, "7.123455")
    create(client, b, "Верно", note, "7.123456")
    create(client, a, "Нет", "Minus decision: Beta.Нет")
    create(client, a, "Игнорировать", "// Minus decision: Beta.Нет\n/*\nMinus decision: Alpha.Смета.1\n*/")
    report = client.get("/api/year-model/crm-check?year=2027&confidence=fact").json()["decision_check"]
    assert report["checked"] == 3
    errors = {r["name"]: r for r in report["errors"]}
    assert set(errors) == {"Перенос", "Нет"}
    row = errors["Перенос"]
    assert (row["id"], row["target_id"], row["line"]) == (source, target, 2)
    assert (row["amount"], row["expected"], row["difference"]) == ("7.123455", "7.123456", "-0.000001")
    assert "не найдено" in errors["Нет"]["message"]
    edit(client, items(client)[source], amount="7.123456")
    create(client, b, "Нет")
    assert snapshot(client)["decision_check"] == {"checked": 3, "errors": []}
    edit(client, items(client)[target], amount="7.123456")
    assert len(snapshot(client)["decision_check"]["errors"]) == 2
    create(client, a, "Ошибка", "- Deal: Beta.Ошибка", kind="topic")
    report = client.get("/api/year-model/crm-check?year=2027").json()
    assert report["reference_errors"] and len(report["decision_check"]["errors"]) == 2
    revision = items(client)[target]["revision"]
    response = client.request("DELETE", "/api/year-model/items/" + target,
                              json={"year": 2027, "kind": "decision", "data": {}, "revision": revision})
    assert response.status_code == 200
    errors = snapshot(client)["decision_check"]["errors"]
    assert len(errors) == 2 and all("не найдено" in row["message"] for row in errors)
    assert items(client)[source]["note"] == note


def test_cost_decisions_follow_published_company_totals_and_plan_date(environment, crm):
    client, user, engine = environment
    user.update(id=7, roles=["CFO"])
    path = "/api/year-model/team-costs?year=2027"
    direction = snapshot(client)["directions"][0]["id"]
    create(client, direction, "Дежурства", "Сost: duty", "-0.123456")
    create(client, direction, "Бонусы", "Cost: bonuses", "0")
    create(client, direction, "Премии", "Cost: premium", "-1")
    create(client, direction, "Все", "Cost: duty\nCost: bonuses\nCost: premium", "-1.123457")
    create(client, direction, "Пропуск", "// Cost: bonuses\nTODO: Cost: duty\n/* Cost: premium */")
    before = snapshot(client)
    assert before["decision_check"]["checked"] == 4
    assert all("Нет годового итога" in e["message"] for e in before["decision_check"]["errors"])
    company = client.get(path).json()["company_costs"]
    totals = dict(duty=-123456, bonuses=0, premium=-1000001)
    payload = {"owner": 7, "teams": [], "company_costs": {**company, **totals}}
    assert client.put(path, json=payload).json() == {"updated": 0}
    assert client.put(path, json=payload).status_code == 409
    assert client.get(path).json()["company_costs"]["bonuses"] == 0
    current = snapshot(client)
    assert current["directions"][-1]["summary"] == before["directions"][-1]["summary"]
    report = client.get("/api/year-model/crm-check?year=2027").json()["decision_check"]
    assert report["checked"] == 4
    mismatch, = report["errors"]
    assert (mismatch["name"], mismatch["expected"], mismatch["difference"]) == ("Премии", "-1.000001", "0.000001")
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2020, 1, 1, tzinfo=UTC)))
    newer = client.get(path).json()["company_costs"]
    assert client.put(path, json={**payload, "company_costs": {**newer, "premium": None}}).is_success
    assert snapshot(client, as_of="2020-01-02")["decision_check"] == report
    user["roles"] = ["Finance"]
    assert client.put(path, json=payload).status_code == 403
    company = items(client)[company["id"]]
    assert company["cost_totals"]["premium"] is None
    edit(client, company, note="Компания", cost_totals=totals)
    assert items(client)[company["id"]]["cost_totals"]["premium"] is None
    assert len(snapshot(client)["decision_check"]["errors"]) == 2
    assert snapshot(client, year=2028)["decision_check"]["checked"] == 0


def test_cost_decisions_reject_duplicates_mixed_and_unknown_sources():
    rows = [{"kind": "decision", "id": i, "name": str(i), "note": note, "amount": "0"}
            for i, note in enumerate(["Cost: duty\nCost: DUTY", "Cost: bad", "Cost: duty\nMinus decision: A.B"])]
    company = {"kind": "direction", "name": "Компания", "id": 8, "company": True, "cost_totals": {"duty": 0}}
    assert len(check_decisions([company, *rows])["errors"]) == 3


def test_invalid_or_ambiguous_decisions_are_not_treated_as_zero():
    direction = {"kind": "direction", "id": "d", "name": "А"}

    def row(key, name, note=""):
        return {"kind": "decision", "id": key, "direction_id": "d", "name": name, "note": note, "amount": "0"}

    ref = "Minus decision: А.Цель"
    result = check_decisions([direction, row(1, "Цель"), row(2, "Цель"), row(3, "Дубль", ref),
                              row(4, "Две", ref + "\n" + ref), row(5, "На себя", "Minus decision: А.На себя"),
                              row(6, "Формат", "Minus decision: "), row(7, "Без ссылки", "Просто текст")])
    assert result["checked"] == 4
    assert {r["id"] for r in result["errors"]} == {3, 4, 5, 6}


def test_rename_rewrites_active_qualified_references_in_both_kinds_and_preserves_history(environment):
    client, _, engine = environment
    a, b = [d["id"] for d in snapshot(client)["directions"][:2]]
    deal = create(client, a, "План.1", kind="topic")
    decision = create(client, b, "Бюджет", amount="5")
    text = ("Пример: - Deal: Alpha.План.1\r\n//- Deal: Alpha.План.1\r\n"
            "/*\r\nMinus decision: Beta.Бюджет\r\n*/\r\n"
            "- Deal: Alpha.План.10\r\n- Deal: Beta.План.1\r\n"
            "- Deal: Alpha.План.1 /* причина */\r\nMinus decision: Beta.Бюджет")
    topics = [create(client, a, kind, text, amount="0", kind=kind) for kind in ("topic", "decision")]
    unrelated = create(client, b, "План.1", kind="topic")
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 9, 1, tzinfo=UTC)))
    before = items(client)
    edit(client, before[deal], name="План.2")
    one = items(client)
    edit(client, one[decision], direction_id=a, name="Бюджет новый")
    two = items(client)
    expected = text.replace("План.1 /* причина */", "План.2 /* причина */").removesuffix("Beta.Бюджет")
    for key in topics:
        assert one[key]["recorded_at"] == one[deal]["recorded_at"]
        assert two[key]["note"] == expected + "Alpha.Бюджет новый"
        assert two[key]["revision"] == before[key]["revision"] + 2
        assert two[key]["amount"] == "0"
        edit(client, before[key], name="Старый редактор", status=409)
    assert two[unrelated] == before[unrelated]
    assert items(client, as_of="2026-09-02") == before
    edit(client, two[a], name="Новое направление")
    after = items(client)
    for key in topics:
        assert after[key]["revision"] == two[key]["revision"] + 1
        assert after[key]["note"].endswith("- Deal: Новое направление.План.2 /* причина */\r\n"
                                            "Minus decision: Новое направление.Бюджет новый")


def test_rename_keeps_deal_mask_and_updates_only_its_direction(environment):
    client, _, _ = environment
    a, b = [d["id"] for d in snapshot(client)["directions"][:2]]
    target = create(client, a, "Джокеры: 2026", kind="topic")
    note = "- Deal: Alpha.Джокеры:*\n// - Deal: Alpha.Джокеры:*\n- Deal: Beta.Тема*"
    source = create(client, b, "План", note, kind="topic")
    edit(client, items(client)[target], name="Джокеры: 2027")
    assert items(client)[source]["note"] == note
    edit(client, items(client)[a], name="КОТ")
    assert items(client)[source]["note"] == note.replace("Alpha.", "КОТ.", 1)


def test_overlong_rewritten_note_rolls_back_the_whole_rename(environment):
    client, _, _ = environment
    a = snapshot(client)["directions"][0]["id"]
    source = create(client, a, "А")
    ref = "\nMinus decision: Alpha.А"
    create(client, a, "Короткое", ref)
    create(client, a, "Длинное", "x" * (10000 - len(ref)) + ref)
    before = items(client)
    result = edit(client, before[source], name="Новое название", status=422)
    assert "Длинное" in result["detail"] and items(client) == before
