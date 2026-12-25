"""Check the browser's XLSX with an independent reader and fictional data only."""

from io import BytesIO
from pathlib import Path
import shutil
import subprocess

from openpyxl import load_workbook
import pytest


def test_browser_salary_workbook():
    node = shutil.which("node")
    if not node or int(subprocess.check_output([node, "-p", "process.versions.node.split('.')[0]"])) < 22:
        pytest.skip("Node 22+ is required for browser JS module tests")
    script = """
        import {payrollWorkbook} from './src/redmine/static/payroll-export.js';
        import {calculate,prepareImport} from './src/redmine/static/payroll-model.js';
        const rows = [
            {name:'=1+1',redmine:'A & B <test>',monthly:-125,actual:-100,paid:-120,center:'A & B',role:'R',rate:0.5,office:'1',
             extra:-10,extraYtd:-9.75,bonus:-15,bonusYtd:-17.5,premium:-2.25,premiumYtd:-2.25},
            {name:'Другой сотрудник',monthly:-65,actual:-110,paid:-100,center:'A & B',role:'R',rate:1},
        ];
        const slots = prepareImport(2027,{1:{hours:100,overhead:-50,previousOverhead:5},
            12:{nextOverhead:-2.5}},1,rows,()=>true);
        const file = payrollWorkbook(calculate(2027,slots),2027,1);
        process.stdout.write(Buffer.from(await file.arrayBuffer()));
    """
    binary = subprocess.check_output([node, "--input-type=module", "-e", script],
                                     cwd=Path(__file__).resolve().parents[1])
    book = load_workbook(BytesIO(binary), data_only=True)
    assert book.sheetnames == ["Сводка", "Сотрудники", "Центры затрат"]
    summary, staff, centers = book.worksheets
    assert (staff.max_column, staff.max_row, staff.freeze_panes) == (233, 5, "B3")
    assert staff["J2"].value == staff["AB2"].value == "Ставка"
    assert staff["J3"].value == staff["AB3"].value == 0.5
    assert staff["P3"].value == staff["AH3"].value == "1"
    assert staff["A3"].value == "=1+1" and staff["A3"].data_type == "s"
    assert staff["B3"].value == "A & B <test>"
    assert not staff["A3"].font.bold and staff["A4"].font.bold
    assert not staff["B4"].font.bold
    assert staff["O3"].value == -1.25
    assert staff["F5"].value == summary["B5"].value == 20
    assert staff["N5"].value == summary["C5"].value == -220
    assert staff.cell(5, 226).value == summary["O5"].value == -10
    assert staff.cell(5, 230).value == summary["P5"].value == -2300
    assert summary["P6"].value == -47.5
    assert summary["B7"].value == 0.25
    assert summary["C7"].value == -10
    assert summary["O8"].value == -2.5
    assert summary["C9"].value == -2.25
    assert all(summary.cell(7, col).value == -10 for col in range(4, 15))
    assert summary["D8"].value is None and summary["D9"].value is None
    assert summary["P7"].value == staff.cell(5,231).value == -9.75 - 11 * 10
    assert summary["P8"].value == staff.cell(5,232).value == -17.5
    assert summary["P9"].value == staff.cell(5,233).value == -2.25
    assert summary["P10"].value == -2377 - 11 * 10
    assert "0.00" in summary["P7"].number_format and "0.00" in staff["O3"].number_format
    assert [cell.value for cell in staff[2]].count("Бонусы ЕСН_год") == 12
    assert (centers.max_column, centers.max_row, centers.freeze_panes) == (24, 4, "B3")
    assert centers["A3"].value == "A & B"
    assert {str(area) for area in centers.merged_cells.ranges} == {"A1:N1", "O1:S1", "T1:U1", "V1:X1"}
    assert centers["O1"].value == "Итого за 2027 год, ₽"
    assert centers.column_dimensions["P"].width == 16.8
    assert [cell.value for cell in centers[2][14:21]] == [
        "Итого на зарплату", "Итого с накладными", "Дежурства и переработки",
        "Бонусы", "Премии", "2028", "Итого на зарплату",
    ]
    assert centers["T1"].value == "С учётом переносов"
    assert centers["V1"].value == "Роль на проекте · R"
    for row in (3, 4):
        assert [cell.value for cell in centers[row][16:19]] == [-120, -15, -2.25]
        assert all("0.00" in cell.number_format for cell in centers[row][16:19])
    assert centers["B3"].value == 20 and centers["T3"].value == -10
    assert centers["O3"].value == centers["V3"].value == -2310
    assert centers["U4"].value == summary["P5"].value
    assert centers["P3"].value == centers["P4"].value == -2360
    assert centers["W4"].value == -110 and centers["X4"].value == 1.5
    assert centers["X4"].number_format == centers["X3"].number_format == "0.0"
    assert staff["J5"].number_format == "0.000"
    formulas, people, report = load_workbook(BytesIO(binary), data_only=False).worksheets
    assert report["O3"].value == "=SUM(C3:N3)"
    assert report["U4"].value == "=SUM(B4,O4,T4)"
    for column in "QRS":
        assert report[column + "4"].value == f"=SUM({column}3:{column}3)"
    assert report["P3"].value == "=(1)*(SUM($O$3:$O$3)+SUM('Сводка'!$C$6:$N$6))"
    assert report["P4"].value == "=SUM(P3:P3)"
    assert report["W4"].data_type == "n"
    assert formulas["P5"].value == "=SUM(B5:O5)"
    assert formulas["C5"].value == "='Сотрудники'!N5"
    assert formulas["C7"].value == "='Сотрудники'!U5"
    assert formulas["C10"].value == "=SUM(C5:C9)"
    assert people["N5"].value == "=SUM(N3:N4)"
    assert people["A3"].data_type == "s"
    assert people.cell(3, 230).value.startswith("=SUM(F3,N3,")
    assert people.cell(3, 231).value.startswith("=SUM(G3,U3,")


def test_standalone_centers_export_has_no_personal_rows_or_other_sheet_references():
    node = shutil.which("node")
    if not node or int(subprocess.check_output([node, "-p", "process.versions.node.split('.')[0]"])) < 22:
        pytest.skip("Node 22+ is required for browser JS module tests")
    script = """
        import {centersWorkbook} from './src/redmine/static/payroll-export.js';
        import {calculate} from './src/redmine/static/payroll-model.js';
        const rows = [
            {name:'PRIVATE_1',center:'X',role:'Роль',actual:-20,rate:0,office:'1',extra:-1.25,bonus:0,premium:-3},
            {name:'PRIVATE_2',center:'X',role:'Роль',actual:-100,rate:0.375},
            {name:'PRIVATE_3',center:'АХЧ',role:'Роль',actual:-300,rate:1,office:'0'},
            {name:'PRIVATE_4',center:'Y',role:'Роль',actual:-40,rate:1,office:1},
        ];
        const model = calculate(2027,{1:{rows,overhead:-7.25,previousOverhead:150},12:{overhead:-12.75,nextOverhead:-800}});
        const file = centersWorkbook(model,2027);
        process.stdout.write(Buffer.from(await file.arrayBuffer()));
    """
    binary = subprocess.check_output([node, "--input-type=module", "-e", script],
                                     cwd=Path(__file__).resolve().parents[1])
    assert b"PRIVATE_" not in binary and b"sheet2.xml" not in binary
    book = load_workbook(BytesIO(binary), data_only=True)
    assert book.sheetnames == ["Центры затрат"]
    sheet = book.active
    assert sheet.freeze_panes == "B3"
    assert "O1:S1" in sheet.merged_cells
    assert sheet["O2"].value == "Итого на зарплату"
    assert sheet["P2"].value == "Итого с накладными"
    data = {row[0].value: row for row in sheet.iter_rows(min_row=3)}
    assert data["Y"][15].value == 0
    assert data["X"][14].value == -120
    assert data["X"][15].value == -120 and data["АХЧ"][15].value == -360
    assert data["Итого"][15].value == -480 and data["Итого"][20].value == -460
    assert [c.value for c in data["Итого"][16:19]] == [-1.25, 0, -3]
    assert data["X"][23].value == 0.375 and data["X"][23].number_format == "0.0"
    formulas = load_workbook(BytesIO(binary), data_only=False).active
    assert all("!" not in cell.value for row in formulas for cell in row if cell.data_type == "f")
    weights = {row[0].value: row[15].value for row in formulas.iter_rows(min_row=3, max_row=5)}
    assert weights["X"] == "=(0.25)*(SUM($O$3:$O$5)+(-20))"
    assert weights["АХЧ"] == "=(0.75)*(SUM($O$3:$O$5)+(-20))"
    assert weights["Y"] == "=(0)*(SUM($O$3:$O$5)+(-20))"
    assert formulas["P6"].value == "=SUM(P3:P5)"
