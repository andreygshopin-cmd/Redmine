from io import BytesIO

import pytest
from openpyxl import load_workbook
from openpyxl.cell.rich_text import CellRichText, TextBlock

from src.redmine.year_model_references import active_note
from tests.test_year_model import environment, snapshot


def create(client, kind, **data):
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": kind, "data": data})
    assert response.status_code == 200, response.text
    return response.json()["id"]


def workbook(client, path):
    response = client.get(path, params={"year": 2027})
    assert response.status_code == 200, response.text
    assert response.headers["content-disposition"].endswith('.xlsx"')
    return load_workbook(BytesIO(response.content), rich_text=True)


@pytest.mark.parametrize("with_decision,bad_reference", [(False, False), (True, False), (True, True)])
def test_metrolog_export_without_topics(environment, with_decision, bad_reference):
    client, _, _ = environment
    other = snapshot(client)["directions"][0]
    metrolog = create(client, "direction", name="Метролог")
    if with_decision:
        create(client, "decision", direction_id=metrolog, name="Подготовка", amount="-1.25",
               confidence="high", expected_date="2027-01-15", note="TODO: уточнить сумму")
    if bad_reference:
        create(client, "topic", direction_id=other["id"], name="Другое дело", amount="1",
               confidence="high", expected_date="2027-01-15", note="- Deal: Нет.Такого дела")
    sheet = workbook(client, f"/api/year-model/directions/{metrolog}/export").active
    assert sheet["A1"].value.startswith("Метролог · план на 2027")
    assert sheet["A2"].value == "Тип" and sheet.max_column == 11
    if with_decision:
        assert sheet.max_row == 3
        assert [cell.value for cell in sheet[3][:3]] == ["Решение", "Подготовка", -1.25]
        assert sheet["D3"].value == "уточнить сумму"
        assert sheet["J3"].value == "TODO: уточнить сумму"
    else:
        assert sheet.max_row == 2


def test_todo_is_inactive_and_does_not_consume_following_rules():
    note = "  TODO: проверить /* сумму\r\nCRM: Продукты = КОТ\r\ntodo: ещё\r\n- Deal: КОТ.Счета"
    assert active_note(note) == "\nCRM: Продукты = КОТ\n\n- Deal: КОТ.Счета"


def test_direction_export_widths_and_todo_text(environment):
    client, _, _ = environment
    direction = create(client, "direction", name="Проверка")
    for day, note in enumerate(["TODO: =1+1", "Нет задачи\nTODO:  \n/*\nTODO: пропустить\n*/"], 1):
        create(client, "decision", direction_id=direction, name=f"Проверка {day}", amount="1",
               confidence="high", expected_date=f"2027-01-0{day}", note=note)
    sheet = workbook(client, f"/api/year-model/directions/{direction}/export").active
    assert [cell.value for cell in sheet[2]] == [
        "Тип", "Название", "План, млн ₽", "TODO", "CRM, млн ₽", "ID сделки", "Заказчик",
        "Уверенность", "Ожидаемая дата", "Примечание", "Уточнение"]
    assert "A1:K1" in sheet.merged_cells
    for col in "ACEFHI":
        assert sheet.column_dimensions[col].width == len(sheet[f"{col}2"].value) + 2
    for col, width in {"B": 41.6, "G": 18, "J": 52, "K": 22}.items():
        assert sheet.column_dimensions[col].width == width
    assert sheet["D3"].value == "=1+1" and sheet["D3"].data_type == "s"
    assert sheet["D4"].value is None


def assert_grid(book):
    for sheet in book:
        for row in sheet.iter_rows(min_row=2 if sheet.merged_cells.ranges else 1):
            for cell in row:
                for side in ("left", "right", "top", "bottom"):
                    assert getattr(cell.border, side).style == "thin", (sheet.title, cell.coordinate, side)
        if sheet.merged_cells.ranges:
            assert sheet["A1"].border.left.style == sheet.cell(1, sheet.max_column).border.right.style == "thin"


def test_event_order_attention_and_todo_rich_text_in_both_exports(environment):
    client, _, _ = environment
    direction = create(client, "direction", name="Проверка")
    note = "=текст\nTODO: уточнить сумму\n// TODO: не выделять\n/*\nTODO: отключено\n*/\n  TODO:   позвонить\nTODO:\nКонец"
    for name, confidence, day in [("Решение", "fact", 1), ("Янтарь", "high", 2),
                                  ("альфа", "high", 3), ("Низкая", "low", 4), ("Факт", "fact", 5)]:
        decision = name == "Решение"
        create(client, "decision" if decision else "topic", direction_id=direction, name=name,
               amount="-2.5" if decision else "1.23456789", attention=name in ("альфа", "Решение"),
               confidence=confidence, expected_date=f"2027-01-{day:02d}", note=note)

    by_direction = workbook(client, f"/api/year-model/directions/{direction}/export")
    general = workbook(client, "/api/year-model/export")
    assert_grid(by_direction)
    assert_grid(general)
    detail_rows = list(by_direction.active.iter_rows(min_row=3))
    all_rows = list(general["Темы и решения"].iter_rows(min_row=2))
    assert [row[1].value for row in all_rows] == sorted(
        (row[1].value for row in all_rows), key=lambda kind: kind == "Решение")
    general_rows = [row for row in all_rows if row[0].value == "Проверка"]
    for row in detail_rows:
        todo = row[3]
        assert todo.value == "уточнить сумму\nпозвонить"
        assert todo.alignment.wrap_text and todo.font.color.rgb == row[2].font.color.rgb
    for rows, name, amount, comment in [(detail_rows, 1, 2, 9), (general_rows, 2, 4, 6)]:
        assert [row[name].value for row in rows] == ["Факт", "альфа", "Янтарь", "Низкая", "Решение"]
        for row in rows:
            flagged = row[name].value in ("альфа", "Решение")
            assert row[amount].value == (-2.5 if row[name].value == "Решение" else 1.23456789)
            assert row[amount].number_format == "#,##0.00"
            assert (row[amount].font.color.rgb == "FFFF0000") == flagged
            assert row[comment].data_type == "s" and str(row[comment].value) == note
            assert isinstance(row[comment].value, CellRichText) == flagged
            if flagged:
                blocks = [part for part in row[comment].value if isinstance(part, TextBlock)]
                assert [(part.text, part.font.color.rgb) for part in blocks] == [
                    ("уточнить сумму", "FFFF0000"), ("позвонить", "FFFF0000")]
