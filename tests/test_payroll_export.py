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
            {name:'=1+1',redmine:'A & B <test>',monthly:-125,actual:-100,paid:-120},
            {name:'Другой сотрудник',monthly:-65,actual:-110,paid:-100},
        ];
        const slots = prepareImport(2027,{1:{hours:100,overhead:-50,previousOverhead:5},
            12:{nextOverhead:-2.5}},1,rows,()=>true);
        const file = payrollWorkbook(calculate(2027,slots),2027,1);
        process.stdout.write(Buffer.from(await file.arrayBuffer()));
    """
    binary = subprocess.check_output([node, "--input-type=module", "-e", script],
                                     cwd=Path(__file__).resolve().parents[1])
    book = load_workbook(BytesIO(binary), data_only=True)
    assert book.sheetnames == ["Сводка", "Сотрудники"]
    summary, staff = book.worksheets
    assert (staff.max_column, staff.max_row, staff.freeze_panes) == (177, 5, "B3")
    assert staff["A3"].value == "=1+1" and staff["A3"].data_type == "s"
    assert staff["B3"].value == "A & B <test>"
    assert staff["L3"].value == -1.25
    assert staff["G5"].value == summary["B5"].value == 20
    assert staff["K5"].value == summary["C5"].value == -220
    assert staff.cell(5, 176).value == summary["O5"].value == -10
    assert staff.cell(5, 177).value == summary["P5"].value == -2300
    assert summary["P6"].value == -47.5
    assert summary["P7"].value == -2347.5
    formulas, people = load_workbook(BytesIO(binary), data_only=False).worksheets
    assert formulas["P5"].value == "=SUM(B5:O5)"
    assert formulas["C5"].value == "='Сотрудники'!K5"
    assert people["K5"].value == "=SUM(K3:K4)"
    assert people["A3"].data_type == "s"
    assert people.cell(3, 177).value.startswith("=SUM(G3,K3,")
