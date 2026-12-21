from io import BytesIO

import pytest
from openpyxl import load_workbook

from src.redmine import year_model_crm as check
from tests.test_year_model import environment, snapshot
from tests.test_year_model_crm import AS_OF, PORTAL, crm, topic


def rule(name, note, direction="КОТ"):
    return topic(id=direction + ":" + name, name=name, direction_name=direction,
                 kind="topic", url="", note=note)


def link(number):
    return f"{PORTAL}/crm/deal/details/{number}/"


def test_dependency_order_and_multiple_exclusions(crm):
    all_deals = "\n".join(link(n) for n in (10, 20, 30))
    topics = [
        rule("А", all_deals + "\n- Deal: КОТ.Б\n-Deal: КОТ.Г"),
        rule("Б", all_deals + "\n- Deal: кот . Сделки   2026\n- Deal: КОТ.Г"),
        rule("Г", link(30)),
        rule("Сделки 2026", link(10)),
        rule("Сделки 2026", link(20), "Продажи АСУРЭО"),
    ]
    report = check.reconcile(topics, 2027, PORTAL, AS_OF, check_coverage=True)
    assert [row["deal_ids"] for row in report["rows"]] == [[10], [20], [30], [10], [20]]
    assert [row["crm_amount"] for row in report["rows"]] == [1, 2.5, 5, 1, 2.5]
    assert len(report["duplicate_pairs"]) == 2
    assert not report["coverage"]["deals"]
    assert crm["reads"] == [AS_OF]


def test_deal_mask_excludes_all_matching_topics_after_their_own_exclusions(crm):
    all_deals = "\n".join(link(n) for n in (10, 20, 30))
    topics = [
        rule("План", all_deals + "\n- Deal: КОТ.Джокеры:*\n- Deal: кот . джокеры:"),
        rule("Джокеры:", link(10)),
        rule("Джокеры: 2026", all_deals + "\n- Deal: КОТ.Оставить"),
        rule("Оставить", link(30)),
        rule("Джокеры", link(30)),
        rule("Джокеры: 2026", link(30), "АСУРЭО"),
    ]
    report = check.reconcile(topics, 2027, PORTAL, AS_OF, selected_topics={topics[0]["id"]})
    row, = report["rows"]
    assert row["deal_ids"] == [30] and row["crm_amount"] == 5
    assert not row["problems"] and crm["reads"] == [AS_OF]


def test_mask_respects_dotted_direction_and_literal_punctuation(crm):
    topics = [
        rule("План", link(10) + "\n" + link(20) + "\n- Deal: кот . тп . *[а]?*"),
        rule("Джокеры: [А]?.2026", link(10), "КОТ.ТП"),
        rule("Джокеры: А1", link(20), "КОТ.ТП"),
        rule("ТП.Джокеры: [А]?.2026", link(20)),
    ]
    report = check.reconcile(topics, 2027, PORTAL, AS_OF)
    assert report["rows"][0]["deal_ids"] == [20]


def test_mask_validation_reports_each_cyclic_line_and_missing_matches_before_calculation(crm):
    note = ("- Deal: КОТ.Джокеры:*\n- Deal: КОТ.Джокеры: Б\n- Deal: КОТ.Нет*\n"
            "- Deal: КОТ.*\n- Deal: КОТ.Джокеры: А*")
    topics = [rule("План", note), rule("Джокеры: А", link(10)), rule("Джокеры: Б", "- Deal: КОТ.План")]
    items = [{"kind": "direction", "name": "КОТ", "id": "d"}, *topics]
    result = check.validate_note(note, "", 2027, AS_OF, PORTAL, items=items, topic_id=topics[0]["id"])
    errors = {row["line"]: row["error"] for row in result["lines"]}
    assert result["lines"][0]["matched_topics"] == ["КОТ.Джокеры: А", "КОТ.Джокеры: Б"]
    assert result["lines"][2]["matched_topics"] == []
    assert "КОТ.План" in result["lines"][3]["matched_topics"]
    assert result["lines"][3]["total_amount"] == "9"
    assert "Джокеры: Б" in errors[1] and "Петля" in errors[1]
    assert "Петля" in errors[2] and "Петля" in errors[4]
    assert "Не найдено дело" in errors[3] and not errors[5]
    with pytest.raises(check.InvalidDealReferences) as error:
        check.reconcile(topics, 2027, PORTAL, AS_OF)
    messages = [row["message"] for row in error.value.errors]
    assert any("Нет*" in message for message in messages)
    assert any("План → КОТ.Джокеры: Б → КОТ.План" in message for message in messages)
    assert not crm["reads"]


def test_mask_preview_lists_topics_per_active_rule_without_reading_crm(environment, crm):
    client, _, _ = environment
    alpha, beta = snapshot(client)["directions"][:2]
    for direction, kind, name, amount in [(alpha, "topic", "Джокеры: Б", "0.20000001"),
                                          (alpha, "topic", "Джокеры: А", "0.1"),
                                          (alpha, "topic", "Джокеры", "1"),
                                          (alpha, "decision", "Джокеры: В", "20"),
                                          (beta, "topic", "Джокеры: Г", "0")]:
        data = {"name": name, "direction_id": direction["id"], "confidence": "none",
                "expected_date": "2027-01-01", "amount": amount}
        response = client.post("/api/year-model/items", json={"year": 2027, "kind": kind, "data": data})
        assert response.status_code == 200
    note = ("// - Deal: Alpha.*\n- Deal: Alpha.Джокеры:*\n- Deal: Beta.*: г\n"
            "/* - Deal: Beta.* */\n- Deal: Alpha.Джокеры\n- Deal: Alpha.*Нет*")
    response = client.post("/api/year-model/crm-note-validation", json={"year": 2027, "note": note})
    assert response.status_code == 200
    rows = response.json()["lines"]
    assert [row["line"] for row in rows] == [2, 3, 5, 6]
    assert [row["mask"] for row in rows] == [True, True, False, True]
    assert [row["matched_topics"] for row in rows] == [
        ["Alpha.Джокеры: А", "Alpha.Джокеры: Б"], ["Beta.Джокеры: Г"], ["Alpha.Джокеры"], []]
    assert [row["matched_amounts"] for row in rows] == [["0.1", "0.20000001"], ["0"], ["1"], []]
    assert [row["total_amount"] for row in rows] == ["0.30000001", "0", "1", "0"]
    assert [row["line"] for row in rows if row["error"]] == [6]
    assert not crm["reads"]


def test_partial_product_selection_excludes_whole_deal_but_not_unlinked_invoices(crm):
    crm["invoices"][1]["parentId2"] = 10
    crm["invoices"][0]["product"] = ["Special"]
    crm["invoices"].append({**crm["invoices"][1], "id": 5, "parentId2": None})
    topics = [
        rule("А", "CRM: Продукты = Test product\n" + link(10) + "\n- Deal: КОТ.Б"),
        rule("Б", "CRM: Продукты = Special"),
    ]
    report = check.reconcile(topics, 2027, PORTAL, AS_OF, check_coverage=True)
    a, b = report["rows"]
    assert a["deal_ids"] == [] and a["crm_amount"] == a["unlinked_invoice_amount"] == 2.5
    assert b["deal_ids"] == [10] and b["crm_amount"] == 1
    assert not report["duplicate_pairs"]
    missing, = report["coverage"]["deals"]
    assert missing["partial"] and [i["id"] for i in missing["invoices"]] == [2]


def test_comments_and_empty_target(crm):
    topics = [rule("А", link(10) + "\n// - Deal: КОТ.А\n/*\n- Deal: Ошибка\n*/\n- Deal: КОТ.Б"),
              rule("Б", "Нет сделок")]
    report = check.reconcile(topics, 2027, PORTAL, AS_OF)
    assert [row["deal_ids"] for row in report["rows"]] == [[10]]
    assert not check.has_crm_reference(topics[1])


@pytest.mark.parametrize("reference", ["- Deal:", "- Deal: тема", "- Deal: .А", "- Deal: КОТ.", "-Deal КОТ.А"])
def test_invalid_syntax_never_runs_exclusions(reference, crm):
    with pytest.raises(check.InvalidDealReferences, match="Направление.Тема"):
        check.reconcile([rule("А", reference)], 2027, PORTAL, AS_OF)
    assert crm["reads"] == []


def test_report_all_bad_names_ambiguity_and_cycles_before_reading_snapshots(crm):
    topics = [rule("А", link(10) + "\n- Deal: КОТ.Б\n- Deal: Другой.Б"),
              rule("Б", "- Deal: КОТ.В"), rule("В", "- Deal: КОТ.А"),
              rule("Г", "- Deal: КОТ.Г\n- Deal: КОТ.Д"), rule("Д", ""), rule("д", "")]
    with pytest.raises(check.InvalidDealReferences) as error:
        check.reconcile(topics, 2027, PORTAL, AS_OF, check_coverage=True)
    errors = error.value.errors
    assert len(errors) == 4
    assert any(e["line"] == 3 and e["topic"] == "КОТ.А" and "Другой.Б" in e["message"] for e in errors)
    assert any("неоднозначна" in e["message"] for e in errors)
    assert any("КОТ.А → КОТ.Б → КОТ.В → КОТ.А" in e["message"] for e in errors)
    assert any("КОТ.Г → КОТ.Г" in e["message"] for e in errors)
    assert not crm["reads"]


@pytest.mark.parametrize("reference", ["Beta.Б.2026", "Beta.Б.*"])
def test_check_preview_export_and_draft_repair_use_entire_plan(environment, crm, reference):
    client, _, _ = environment
    alpha, beta = snapshot(client)["directions"][:2]

    def create(direction, name, note, confidence):
        data = {"name": name, "direction_id": direction["id"], "confidence": confidence,
                "expected_date": "2027-01-01", "amount": "1", "note": note}
        response = client.post("/api/year-model/items", json={"year": 2027, "kind": "topic", "data": data})
        assert response.status_code == 200
        return {"year": 2027, "name": name, "topic_id": response.json()["id"],
                "direction_id": direction["id"], "note": note}

    a = create(alpha, "А", f"CRM: Продукты = Test product\n- Deal: {reference}", "fact")
    b = create(beta, "Б.2026", "CRM: Воронка = Pipeline A; Стадия = Signed", "none")
    url = "/api/year-model/crm-check?year=2027&confidence=fact"
    preview = "/api/year-model/crm-deals"
    export = f"/api/year-model/directions/{alpha['id']}/export?year=2027"
    report = client.get(url).json()
    row, = report["rows"]
    assert row["deal_ids"] == [10] and row["copy_amount"] == "1"
    assert not report["coverage"]["deals"] and not report["duplicate_pairs"]
    assert client.post(preview, json=a).json()["copy_amount"] == "1"
    sheet = load_workbook(BytesIO(client.get(export).content)).active
    assert [row[5] for row in sheet.values if row[0] == "Сделка"] == [10]
    assert not any(row[1] == "Б.2026" for row in sheet.values)
    crm["reads"].clear()
    # Unsaved edits replace (rather than duplicate) the topic, including its qualified name.
    for draft in [{**b, "note": b["note"] + "\n- Deal: Alpha.А"}, {**b, "name": "Другое"},
                  {**b, "direction_id": alpha["id"]}]:
        assert client.post(preview, json=draft).status_code == 409
    bad = create(beta, "Ошибка", "- Deal: КОТ.Нет дела", "none")
    report = client.get(url).json()
    assert not report["rows"] and report["coverage"] is None
    assert report["reference_errors"][0]["id"] == bad["topic_id"]
    assert client.post(preview, json=a).status_code == 409
    assert client.get(export).status_code == 409
    assert not crm["reads"]
    assert client.post(preview, json={**bad, "note": a["note"]}).json()["copy_amount"] == "1"
    assert len(crm["reads"]) == 1
