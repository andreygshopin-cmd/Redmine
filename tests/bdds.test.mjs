import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {createRequire} from "node:module";
import test from "node:test";
import {annualTotals, calculatePeriods, distribute, editAmount, excelRange, incomeDetails, parseCellValue, parseMoney, parseRules, yearSum} from "../src/redmine/static/bdds-calc.js";

const columns = {
  finance: {credit: "Кредиты", interest: "% по кредиту и возвратные выплаты", deposit: "Депозиты",
    deposit_interest: "% по депозиту и возврат средств"},
  fund: {fund: "НВФ СМС"},
  expenses: {salary: "з/п", overtime: "переработки", planned: "плановые",
    unplanned: "HR/ PR, неплановые", hr: "Бонусы, премии", expense_fund: "НВФ СМС",
    license: "Лиценз. платежи и дивиденды", tax: "НДС и др. налоги"},
  balances: {sber: "Сбер", raiff: "Райф"}
};
const empty = () => Object.fromEntries(Object.keys({...columns.finance, ...columns.fund, ...columns.expenses, ...columns.balances})
  .map(k => [k, Array(k in columns.balances ? 13 : 14).fill(null)]));
const a = {product:"КОТ", deal:"Лицензия (А+Б)", deal_id: 42, amounts:[500, 101, ...Array(11).fill(0), 200],
  invoices:[
    {id: 5, title:"Предыдущий год", period:0, due:"2025-11-30", amount:500},
    {id: 6, title:"Аванс", period:1, due:"2026-01-02", amount:40},
    {id: 7, title:"Остаток", period:1, due:"2026-01-30", amount:61},
    {id: 8, title:"Следующий год", period:13, due:"2027-01-01", amount:200},
  ]};
const b = {product:"КОТ сервис", deal:"Продление", deal_id: 50, amounts:[0, 0, 202, ...Array(11).fill(0)],
  invoices:[{id: 9, title:"Услуги", period:2, due:"2026-02-01", amount:202}]};
const c = {product:"Другое", deal:"Обучение", amounts:[0, 101, ...Array(12).fill(0)]};
const category = name => ({name, note:"CRM: Продукт = " + name});

test("year reconciliation: wildcard, literal names, overlaps even when missing offsets duplicate", () => {
  const cat = {name:"ПО", note:"Текст примечания\nCRM: Продукт = кот*\nCRM:Продукт = Лицензия (А+Б)"};
  const dist = distribute([a,b,c], [cat,category("Ли*ия (А+Б)")]);
  assert.deepEqual(dist.total.slice(0,3),[1000,202,202]);
  assert.equal(dist.total[13],400);
  assert.equal(yearSum(dist.total),404);
  assert.deepEqual(dist.missing.map(r => r.deal), ["Обучение"]);
  assert.deepEqual(dist.overlaps[0].matched, ["ПО","Ли*ия (А+Б)"]);
  assert.equal(yearSum(distribute([a,b], [category("кот")]).total), 101);
  assert.equal(yearSum(distribute([a,b], [category("про*л*е")]).total), 202);
  assert.throws(() => parseRules("CRM: Продукт =  "));
  assert.equal(distribute([{...a,amounts:[23,...Array(13).fill(0)]}],[]).missing.length,0);
});

test("income details keep only matching products and periods, grouping by deal ID once", () => {
  const service = {...a, product:"Поддержка", amounts:[0,-101,...Array(12).fill(0)],
    invoices:[{id:10, title:"Корректировка", period:1, due:"2026-01-15", amount:-101}]};
  const orphan = {...c, deal_id:null, invoices:[{id:11, period:1, due:"2026-01-16", amount:101}]};
  const dist = distribute([a,b,service,orphan],[category("КОТ"),{name:"Всё",note:"CRM: Продукт = *\nCRM: Продукт = КОТ"}]);
  const ids = (index,p) => incomeDetails(dist.sources[index],p).flatMap(d => d.invoices.map(i => i.id));
  assert.deepEqual(ids(0,1),[6,7]);
  assert.deepEqual(ids(1,1),[6,10,7,11]);
  assert.deepEqual(ids(1,0),[5]);
  assert.deepEqual(ids(1,13),[8]);
  assert.deepEqual(ids(0,"year"),[6,7]);
  assert.deepEqual(ids(1,"year"),[6,10,7,9,11]);
  assert.deepEqual(ids(1,12),[]);
  assert.deepEqual(incomeDetails(dist.sources[1],1).map(d => [d.id,d.total]),[[42,0],[null,101]]);
});

test("annual totals only use January to December flows and the final balance", () => {
  const values = empty();
  values.credit[0] = 9000;
  values.salary[13] = -800;
  values.credit[1] = 100;
  values.salary[12] = -1;
  values.raiff[0] = 20;
  values.sber[1] = 90;
  values.sber[12] = 220;
  const annual = annualTotals(calculatePeriods(a.amounts,values,columns), values, columns);
  assert.equal(annual.amounts.credit,100);
  assert.equal(annual.amounts.salary,-1);
  assert.equal(annual.amounts.sber,220);
  assert.equal(annual.amounts.raiff,null);
  assert.equal(annual.total,200);
  assert.equal(annual.check,0);
});

test("signed cash flows and balances use kopecks, including zero and December", () => {
  assert.equal(parseMoney("−1 234,56"),-123456);
  assert.equal(parseMoney(""),null);
  assert.equal(parseMoney("0"),0);
  assert.throws(() => parseMoney("1.234"));
  const v = empty();
  v.credit[1] = 100;
  v.salary[1] = -110;
  v.deposit[1] = 10;
  v.tax[1] = -1;
  v.sber[0] = 80;
  v.raiff[0] = 20;
  v.raiff[1] = 200;
  v.sber[12] = 1;
  const rows = calculatePeriods(a.amounts, v, columns);
  assert.deepEqual(rows[1], {total:100,check:0});
  assert.equal(rows[2].check,200);
  assert.equal(rows[12].check,-1);
  assert.equal(rows[0].check,null);
  assert.equal(rows[13].check,null);
});

test("BDDS: precise millions and Excel rows with blank and zero cells", () => {
  assert.equal(parseMoney("−1 234,56",true),-123456000000);
  assert.equal(parseMoney("1.25",true),125000000);
  assert.equal(parseMoney(",00000001",true),1);
  assert.equal(parseMoney("0",true),0);
  assert.equal(parseMoney("",true),null);
  for (const n of [-99999999999999,-123456789,0,1,125000000,99999999999999]) {
    for (const unit of [true,false]) assert.equal(parseMoney(editAmount(n,unit),unit),n);
  }
  assert.equal(parseMoney("1,000000001",true),100000000);
  assert.equal(parseMoney("-1.2345678999",true),-123456789);
  assert.equal(parseMoney("−0,000000009",true),0);
  assert.equal(parseMoney("999999,999999999",true),99999999999999);
  for (const bad of ["1000000","1,000000001руб","+",".","=1+2","abc"]) {
    assert.throws(() => parseMoney(bad,true));
  }
  assert.deepEqual(excelRange("1\t2\t\r\n\t0\t\r\n"),[["1","2",""],["","0",""]]);
  assert.deepEqual(excelRange("1\r\n\r\n"),[["1"],[""]]);
  assert.throws(() => excelRange("1\t2\n3"));
});

test("BDDS: arithmetic in millions is exact until the result is truncated to kopecks", () => {
  const parseCellAmount = input => parseCellValue(input).amount;
  assert.deepEqual(parseCellValue("-1,02"),{amount:-102000000,formula:""});
  assert.deepEqual(parseCellValue("=0"),{amount:0,formula:"=0"});
  assert.deepEqual(parseCellValue(" 0,1 + 0.2 "),{amount:30000000,formula:"0,1 + 0.2"});
  assert.equal(parseCellAmount(""),null);
  assert.equal(parseCellAmount("=1 + 2 * 3 - 0,5"),650000000);
  assert.equal(parseCellAmount("=(2,5 + 0.5) / 3"),100000000);
  assert.equal(parseCellAmount("−(1+2)*-0,1"),30000000);
  assert.equal(parseCellAmount("1/3*3"),100000000);
  assert.equal(parseCellAmount("1/-3"),-33333333);
  assert.equal(parseCellAmount("0,3-0.2-0,1"),0);
  assert.equal(parseCellAmount("1 000 000 / 10"),10000000000000);
  assert.equal(parseCellAmount(".000000009 * 2"),1);
  assert.throws(() => parseCellAmount("2/(1-1)"),/ноль/);
  for (const bad of ["=", "1+", "1+()", "2(3)", "=1.2.3", "(1", "3)", "alert(1)", "A1+2", "999999+1", "(1)".repeat(200)]) {
    assert.throws(() => parseCellAmount(bad));
  }
});

let chromium;
try { ({chromium} = createRequire(import.meta.url)("playwright")); }
catch (error) { if (error.code !== "MODULE_NOT_FOUND") throw error; }

async function openBudget(t, categories = [], rows = [a,b]) {
  const browser = await chromium.launch({channel:"chrome"});
  t.after(() => browser.close());
  const context = await browser.newContext({offline:true,viewport:{width:1366,height:800}});
  const page = await context.newPage();
  const errors = [], writes = [], exported = [];
  page.on("pageerror", e => errors.push(e.message));
  page.setDefaultTimeout(5000);
  const html = readFileSync("src/redmine/templates/bitrix_cash_flow.html","utf8")
    .replace("__BITRIX_TOP_NAV__","").replace("__BITRIX_TOP_NAV_CSS__","");
  const plan = {revision:0, values:empty(), categories, values_date:null};
  await page.route("**/*",route => {
    const req = route.request();
    const {pathname,origin,searchParams} = new URL(req.url());
    if (origin !== "https://bdds.test") return route.abort();
    if (pathname === "/") return route.fulfill({contentType:"text/html; charset=utf-8",body:html});
    if (/^\/static\/bdds(-calc)?\.(js|css)$/.test(pathname)) return route.fulfill({path:"src/redmine"+pathname});
    if (pathname === "/api/bitrix/bdds/export") {
      exported.push(req.postDataJSON());
      return route.fulfill({contentType:"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",body:"test"});
    }
    if (pathname !== "/api/bitrix/bdds") return route.abort();
    if (req.method() === "PUT") {
      const payload = req.postDataJSON();
      writes.push(payload);
      Object.assign(plan,payload,{revision:plan.revision+1});
      return route.fulfill({json:{revision:plan.revision}});
    }
    const current = searchParams.get("current") === "true";
    const today = "2026-12-29", snapshot = "2026-12-26";
    return route.fulfill({json:{year:2026,dates:[snapshot],today,as_of:current?today:snapshot,current,snapshot,check_threshold_kopecks:2_000_000,
      server_time:"2026-12-29T19:58:00Z",timezone:"Europe/Samara",edit_token:current?"today-view":undefined,
      rows, portal:"https://crm.example.org", report_total:rows.reduce((total,row) => total + yearSum(row.amounts),0), plan, columns}});
  });
  await page.goto("https://bdds.test/");
  await page.waitForSelector("#budget tbody");
  return {page,errors,writes,exported};
}

async function showArchive(page) {
  await page.selectOption("#snapshot","2026-12-26");
  await page.click("#filters [type=submit]");
  await page.waitForSelector("#version .archive");
}

test("BDDS: opens on today, allows read-only snapshots and resets to today on reload", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  async function checkToday() {
    await page.waitForSelector("#amount-credit-1");
    assert.equal(await page.inputValue("#snapshot"),"today");
    assert.equal(await page.isVisible("#today"),false);
    assert.match(await page.innerText("#version"),/на 29\.12\.2026/);
    assert.match(await page.innerText("#periodTitle"),/Срез счетов: 26\.12\.2026/);
  }
  await checkToday();
  await showArchive(page);
  assert.equal(await page.locator("#budget textarea").count(),0);
  assert.match(await page.innerText("#version"),/на 26\.12\.2026/);
  await page.reload();
  await checkToday();
  assert.deepEqual(writes,[]);
  assert.deepEqual(errors,[]);
});

test("BDDS: both fund columns and license are independent and counted once in every total", {skip:!chromium}, async t => {
  const {page,errors,writes,exported} = await openBudget(t,[category("пусто")]);
  const headings = page.locator("#budget thead tr:first-child th");
  assert.deepEqual(await headings.allTextContents(),["Период, млн ₽","Доходы","Финансы","НВФ СМС",
    "Расходы","Итого","Остатки на счетах","Проверка"]);
  const line = "2px solid rgb(161, 185, 202)";
  const borders = async () => {
    assert.ok(await headings.evaluateAll((cells, line) =>
      cells.slice(0,-1).every(e => getComputedStyle(e).borderRight === line),line));
    assert.ok(await page.locator("#budget tbody tr").evaluateAll((rows,line) =>
      rows.every(row => [0,1,5,6,14,15,17].every(i => getComputedStyle(row.cells[i]).borderRight === line)),line));
    assert.ok(await page.locator("#budget thead tr:nth-child(2) th").evaluateAll((cells,line) =>
      [0,4,12,14].every(i => getComputedStyle(cells[i]).borderRight === line),line));
  };
  await borders();
  // The production page injects Golos when rendering the HTML template.
  await page.route("**/static/fonts/GolosText-700.ttf", route =>
    route.fulfill({path:"src/redmine/static/fonts/GolosText-700.ttf",contentType:"font/ttf"}));
  await page.addStyleTag({content:'@font-face { font-family: Golos; font-weight: 700; src: url("/static/fonts/GolosText-700.ttf"); }'});
  await page.evaluate(() => document.fonts.load("700 10px Golos"));
  for (const width of [1366,390]) {
    await page.setViewportSize({width,height:800});
    const sizes = await page.locator("#budget thead tr:first-child th.balance, #budget thead tr:nth-child(2) th.finance").evaluateAll(cells => cells.map(cell => {
      const range = document.createRange();
      const walker = document.createTreeWalker(cell,NodeFilter.SHOW_TEXT);
      const lines = new Set();
      while (walker.nextNode()) {
        range.selectNodeContents(walker.currentNode);
        for (const rect of range.getClientRects()) if (rect.width) lines.add(Math.round(rect.top));
      }
      return [lines.size,parseFloat(getComputedStyle(cell).fontSize),cell.scrollWidth <= cell.clientWidth + 1];
    }));
    assert.deepEqual(sizes,[[1,10,true],[1,10,true],[3,10,true],[1,10,true],[3,10,true]]);
    assert.ok(await page.locator("#budget th.interest").evaluateAll(cells =>
      cells.length === 2 && cells.every(e => e.offsetWidth < 90)));
    assert.ok(await page.locator("#budget thead tr:nth-child(2) .expense").evaluateAll(cells =>
      cells.length === 8 && cells.every(e => e.offsetWidth <= 64 && e.scrollWidth <= e.clientWidth + 1)));
  }
  await page.setViewportSize({width:1366,height:800});
  assert.deepEqual((await page.locator("#budget thead tr:nth-child(2) .expense").allTextContents()).slice(-4),
    ["Бонусы, премии","НВФ СМС","Лиценз. платежи и дивиденды","НДС и др. налоги"]);
  const fund = page.getByLabel("Январь: НВФ СМС",{exact:true});
  const expense = page.getByLabel("Январь: Расходы: НВФ СМС",{exact:true});
  const license = page.locator("#amount-license-1");
  await fund.click();
  await page.keyboard.type("=2+1");
  await page.keyboard.press("ArrowRight");
  assert.equal(await page.evaluate(() => document.activeElement.id),"amount-salary-1");
  await pasteText(fund,"=2+1 //Фонд\n-2");
  await expense.click();
  await page.keyboard.press("ArrowRight");
  assert.ok(await license.evaluate(e => e === document.activeElement));
  await pasteText(expense,"=-3/3 //Расход\t-1,5 //Лицензия\n-0,5\t-0,5");
  assert.equal(await page.innerText("#total1"),"0,5");
  assert.equal(await page.innerText("#total2"),"-3,0");
  assert.equal(await page.innerText("#annual-fund"),"1,0");
  assert.equal(await page.innerText("#annual-expense_fund"),"-1,5");
  assert.equal(await page.innerText("#annual-license"),"-2,0");
  assert.equal(await page.innerText("#totalyear"),"-2,5");
  assert.equal(await page.innerText("#checkyear"),"-2,500");
  const download = page.waitForEvent("download");
  await page.click("#export");
  await download;
  assert.deepEqual(exported[0].rows[13].slice(5,15),[100000000,0,0,0,0,0,-150000000,-200000000,0,-250000000]);
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].formulas,{"fund-1":"=2+1","expense_fund-1":"=-3/3"});
  assert.deepEqual(writes[0].comments,{"fund-1":"Фонд","expense_fund-1":"Расход","license-1":"Лицензия"});
  await showArchive(page);
  await borders();
  assert.equal(await page.innerText("#totalyear"),"-2,5");
  assert.deepEqual(errors,[]);
});

test("BDDS: finance expressions, comment colour, range validation and saved amounts", {skip:!chromium}, async t => {
  const {page,errors,writes,exported} = await openBudget(t);
  const loan = page.locator("#amount-interest-1");
  await loan.click();
  await page.keyboard.type("=-(2,5+0.5)/3");
  await page.keyboard.press("ArrowRight");
  assert.equal(await page.evaluate(() => document.activeElement.id),"amount-deposit-1");
  assert.equal(await loan.inputValue(),"-1,0");
  await page.keyboard.press("ArrowRight");
  const deposit = page.locator("#amount-deposit_interest-1");
  await deposit.press("Enter");
  await deposit.fill("2*0,15 //");
  assert.equal(await deposit.evaluate(field => {
    const preview = field.nextElementSibling.getBoundingClientRect();
    const rect = field.getBoundingClientRect();
    return Math.abs(rect.left-preview.left)<1 && Math.abs(rect.top-preview.top)<1;
  }),true);
  await deposit.fill("2*0,15 //Возврат");
  const note = page.locator(".note-preview .cell-note");
  assert.equal(await note.innerText(),"//Возврат");
  assert.equal(await note.evaluate(e => getComputedStyle(e).color),"rgb(21, 95, 194)");
  await deposit.press("Enter");
  assert.equal(await deposit.inputValue(),"0,3");
  await deposit.hover();
  assert.equal(await page.locator(".note-tip .cell-note").innerText(),"Возврат");
  assert.equal(await page.innerText("#totalyear"),"-0,7");
  await deposit.press("Enter");
  assert.equal(await deposit.inputValue(),"2*0,15 //Возврат");
  await deposit.fill("1/0");
  await deposit.press("Enter");
  assert.match(await deposit.evaluate(e => e.validationMessage),/ноль/);
  await deposit.press("Escape");
  assert.equal(await deposit.inputValue(),"0,3");
  await pasteText(loan,"1*3\t1/0");
  assert.match(await page.innerText("#error"),/ноль/);
  assert.equal(await loan.inputValue(),"-1,0");
  await pasteText(loan,"-2/4\t=2+2");
  assert.equal(await page.innerText("#totalyear"),"3,8");
  await page.keyboard.press("Control+z");
  assert.equal(await page.innerText("#totalyear"),"-0,7");
  const download = page.waitForEvent("download");
  await page.click("#export");
  await download;
  assert.deepEqual(exported[0].rows[13].slice(0,4),[0,-100000000,0,30000000]);
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].values.interest[1],-100000000);
  assert.equal(writes[0].values.deposit_interest[1],30000000);
  assert.deepEqual(writes[0].comments,{"deposit_interest-1":"Возврат"});
  assert.deepEqual(writes[0].formulas,{"interest-1":"=-(2,5+0.5)/3","deposit_interest-1":"2*0,15"});
  await page.reload();
  await loan.waitFor();
  assert.equal(await loan.inputValue(),"-1,0");
  await loan.dblclick();
  assert.equal(await loan.inputValue(),"=-(2,5+0.5)/3");
  await loan.fill("=-(2,5 + 0.5) / 3 + 0,001 - 0,001");
  assert.ok(await loan.evaluate(e => e.scrollWidth <= e.clientWidth + 1));
  await loan.press("Escape");
  await deposit.press("Enter");
  assert.equal(await deposit.inputValue(),"2*0,15 //Возврат");
  await deposit.fill("=0,6 / 2 //Возврат");
  await deposit.press("Enter");
  assert.equal(await deposit.inputValue(),"0,3");
  assert.equal(await page.locator("td.unsaved").count(),1);
  await page.keyboard.press("Control+z");
  assert.equal(await page.isDisabled("#save"),true);
  await page.keyboard.press("Control+y");
  await deposit.press("Enter");
  assert.equal(await deposit.inputValue(),"=0,6 / 2 //Возврат");
  await deposit.press("Escape");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[1].formulas["deposit_interest-1"],"=0,6 / 2");
  await deposit.click();
  await page.keyboard.type("0,3");
  await page.keyboard.press("Enter");
  await loan.press("Delete");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[2].formulas,{});
  assert.equal(writes[2].values.interest[1],null);
  assert.equal(writes[2].values.deposit_interest[1],30000000);
  assert.equal(writes[2].comments["deposit_interest-1"],"Возврат");
  assert.deepEqual(errors,[]);
});

test("BDDS: historical view, picker, category changes, current version and persistence", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  await showArchive(page);
  assert.equal(await page.locator("#budget tbody tr").count(),15);
  assert.deepEqual((await page.locator("#budget tbody th").allTextContents()).slice(-3),["Декабрь","Итого за год","2027"]);
  assert.equal(await page.locator("#budget textarea").count(),0);
  const salary = page.getByLabel("Январь: з/п");
  assert.equal(await page.innerText("#version .archive"),"Для ввода сумм нажмите «На сегодня».");
  assert.equal(await page.locator("#today").evaluate(e => getComputedStyle(e).backgroundColor),"rgb(22, 50, 74)");
  await page.click("#addCategory");
  assert.equal(await page.isChecked("#border"),false);
  await page.click(".format");
  assert.equal(await page.isChecked("#onlyProducts"),true);
  assert.equal(await page.isChecked("#onlyFree"),true);
  assert.equal(await page.locator("#options label:visible").count(),2);
  const free = () => page.locator("#options label.free-product").allTextContents();
  assert.deepEqual(await free(),["Продукт: КОТ","Продукт: КОТ сервис"]);
  const productColor = () => page.getByLabel("Продукт: КОТ",{exact:true}).evaluate(box => getComputedStyle(box.parentElement).color);
  assert.equal(await productColor(),"rgb(7, 90, 197)");
  await page.getByLabel("Продукт: КОТ", {exact:true}).check();
  assert.notEqual(await productColor(),"rgb(7, 90, 197)");
  await page.uncheck("#onlyProducts");
  await page.fill("#search","Продление");
  await page.getByLabel("Сделка: Продление").check();
  await page.click("#insert");
  await page.click("#copy");
  assert.equal(await page.inputValue("#name"),"КОТ; Продление");
  await page.check("#border");
  await page.click("#editor [type=submit]");
  await page.check("#skipPrompt");
  await page.click("#savePrompt [value=later]");
  assert.equal(await page.locator("#budget th.unsaved").count(),1);
  assert.equal(await page.locator("#budget td.thick").count(),15);
  const divider = await page.locator("#budget thead .block-end").first().evaluate(e => getComputedStyle(e).borderRight);
  assert.equal(divider,"2px solid rgb(161, 185, 202)");
  assert.ok(await page.locator("#budget .thick").evaluateAll((cells, line) =>
    cells.every(e => getComputedStyle(e).borderRight === line),divider));
  assert.ok(await page.locator("#budget .annual > *").evaluateAll((cells, line) =>
    cells.every(e => getComputedStyle(e).borderTop === line),divider));
  assert.ok(await page.locator("#budget tbody tr:first-child > *").evaluateAll((cells, line) =>
    cells.every(e => getComputedStyle(e).borderBottom === line),divider));
  assert.equal(await page.innerText(".annual .income-link"),"0,0");
  assert.equal(await page.locator("#budget td.income:empty").count(),10);
  await page.click(".annual .income-link");
  assert.match(await page.innerText("#incomeTitle"),/Итого за год 2026/);
  assert.equal(await page.innerText("#incomeTotal"),"3,03 ₽");
  assert.deepEqual(await page.locator("#incomeRows a").allTextContents(),["42","6","7","50","9"]);
  await page.keyboard.press("Escape");
  await page.click("#addCategory");
  await page.click(".format");
  assert.deepEqual(await free(),[]);
  assert.equal(await page.isVisible("#noOptions"),true);
  await page.uncheck("#onlyFree");
  assert.equal(await page.locator("#options label:visible").count(),2);
  await page.uncheck("#onlyProducts");
  assert.equal(await page.locator("#options label:visible").count(),4);
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await page.click(".edit");
  await page.fill("#note","CRM: Продукт = кот с*");
  await page.click(".format");
  assert.deepEqual(await free(),["Продукт: КОТ"]);
  assert.equal(await page.locator("#options label:visible").count(),1);
  await page.uncheck("#onlyProducts");
  assert.deepEqual(await page.locator("#options label:visible").allTextContents(),["Продукт: КОТ","Сделка: Лицензия (А+Б)"]);
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  assert.equal(await page.innerText("#total1"),"0,0");
  assert.equal(await page.locator("#issues details").count(),0);
  await page.getByRole("button",{name:/Январь: КОТ;/}).click();
  assert.match(await page.innerText("#incomeTitle"),/Январь 2026/);
  assert.match(await page.innerText("#incomeMeta"),/26.12.2026.*Сделок: 1.*Счетов: 2/);
  assert.equal(await page.innerText("#incomeTotal"),"1,01 ₽");
  assert.deepEqual(await page.locator("#incomeRows a").evaluateAll(links => links.map(l => [l.href,l.target])),[
    ["https://crm.example.org/crm/deal/details/42/","_blank"],
    ["https://crm.example.org/crm/type/31/details/6/","_blank"],
    ["https://crm.example.org/crm/type/31/details/7/","_blank"],
  ]);
  assert.match(await page.innerText("#incomeRows"),/Аванс.*02.01.2026.*0,40/);
  await page.keyboard.press("Escape");
  await page.getByRole("button",{name:/2027: КОТ;/}).click();
  assert.equal(await page.locator("#incomeRows a").last().innerText(),"8");
  await page.click("#incomeDetails .dismiss");
  assert.equal(writes.length,0);
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].values,undefined);
  await page.click("#today");
  await page.waitForSelector("#budget textarea");
  assert.equal(await page.locator("#budget textarea").count(),208);
  await salary.press("Enter");
  await salary.fill("-0,00000102");
  assert.equal(await page.getAttribute("#annual-salary","title"),"-1,02 ₽");
  assert.equal(await page.getAttribute("#totalyear","title"),"2,01 ₽");
  assert.equal(await page.getAttribute("#checkyear","title"),"2,01 ₽");
  assert.equal(await page.getAttribute("#total1","title"),"-0,01 ₽");
  assert.equal(await page.innerText("#total1"),"-0,0");
  assert.equal(await page.locator("#check1.invalid").count(),0);
  assert.equal(await page.innerText("#check1"),"-0,000");
  await page.getByLabel("2025: Сбер").press("Enter");
  await page.getByLabel("2025: Сбер").fill("0,00000001");
  assert.equal(await page.locator("#check1.invalid").count(),0);
  assert.equal(await page.innerText("#check1"),"0,000");
  await page.fill("#year", "2027");
  await page.click("#save");
  assert.equal(writes.length,1);
  assert.equal(await page.inputValue("#year"),"2026");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[1].values.salary[1],-102);
  await page.click(".edit");
  page.once("dialog", dialog => dialog.accept());
  await page.click("#remove");
  assert.equal(await page.locator("#issues tbody tr").count(),2);
  await page.click("#addCategory");
  await page.click(".format");
  assert.equal((await free()).length,2);
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  for (const width of [1366,390]) {
    await page.setViewportSize({width,height:800});
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    const scrolls = await page.getByRole("region",{name:"Таблица БДДС"}).evaluate(e => e.scrollWidth > e.clientWidth);
    assert.equal(scrolls,width === 390);
  }
  assert.deepEqual(errors,[]);
});

test("BDDS: insert, move and save categories, remember the prompt setting and preserve precise amounts", {skip:!chromium}, async t => {
  const big = {...a, amounts:[50100000,125000000,...Array(11).fill(0),100000000]};
  const {page,errors,writes} = await openBudget(t,[category("КОТ"),category("Конец")],[big,b]);
  const headers = () => page.locator("#budget .edit").allTextContents();
  assert.equal(await page.locator("#reconciliation").evaluate(e => e.nextElementSibling.querySelector("#budget") !== null),true);
  assert.equal(await page.innerText("#budget .annual .income-link"),"1,3");
  assert.equal(await page.innerText("#total1"),"1,3");
  assert.equal(await page.locator("#budget .adjacent .income-link").first().evaluate(e => getComputedStyle(e).color),"rgb(112, 119, 128)");
  await page.click("#addCategory");
  await page.fill("#name","Сервис");
  await page.fill("#note","CRM: Продукт = КОТ сервис");
  await page.selectOption("#position","1");
  await page.click("#editor [type=submit]");
  await page.check("#skipPrompt");
  await page.click("#savePrompt [value=save]");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].categories.map(c => c.name),["КОТ","Сервис","Конец"]);
  await page.reload();
  await page.waitForSelector("#budget .edit");
  assert.deepEqual(await headers(),["КОТ","Сервис","Конец"]);
  await page.getByRole("button",{name:"Конец",exact:true}).click();
  await page.selectOption("#position","0");
  await page.click("#editor [type=submit]");
  assert.deepEqual(await headers(),["Конец","КОТ","Сервис"]);
  assert.equal(await page.isVisible("#savePrompt"),false);
  assert.equal(writes.length,1);
  await page.getByRole("button",{name:"Конец",exact:true}).click();
  await page.check("#askAgain");
  await page.click("#editor [type=submit]");
  await page.click("#savePrompt [value=save]");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[1].categories.map(c => c.name),["Конец","КОТ","Сервис"]);
  const salary = page.getByLabel("Январь: з/п");
  await salary.dblclick();
  await salary.fill("-1,23456789");
  await salary.blur();
  assert.equal(await salary.inputValue(),"-1,2");
  assert.equal(await page.innerText("#annual-salary"),"-1,2");
  await salary.press("Enter");
  assert.equal(await salary.inputValue(),"-1,23456789");
  await salary.blur();
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[2].values.salary[1],-123456789);
  assert.deepEqual(errors,[]);
});

test("BDDS: checks use the absolute unrounded discrepancy for each month and the year", {skip:!chromium}, async t => {
  const {page,errors} = await openBudget(t);
  const field = page.locator("#amount-credit-1");
  await field.click();
  await pasteText(field,"0,01999999\n-0,01999999\n0,02\n-0,02\n0,01999999");
  const flagged = () => page.locator("#budget td.invalid").evaluateAll(cells => cells.map(c => c.id));
  assert.deepEqual(await flagged(),["check3","check4"]);
  assert.equal(await page.innerText("#check1"),"0,020");
  assert.equal(await page.innerText("#checkyear"),"0,020");
  await pasteText(page.locator("#amount-credit-6"),"0,00000001");
  assert.deepEqual(await flagged(),["check3","check4","checkyear"]);
  await page.keyboard.press("Control+z");
  assert.deepEqual(await flagged(),["check3","check4"]);
  assert.deepEqual(errors,[]);
});

test("BDDS: entering a monthly expense changes only that month without a prompt", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const prompts = [];
  page.on("dialog", async dialog => { prompts.push(dialog.message()); await dialog.dismiss(); });
  async function enter(label, value) {
    const input = page.getByLabel(label,{exact:true});
    await input.press("Enter");
    await input.fill(value);
    await input.press("Enter");
  }
  await enter("Январь: Кредиты","125");
  await enter("Январь: Сбер","80");
  await enter("2025: НДС и др. налоги","-0,000005");
  await enter("2027: НДС и др. налоги","-0,000009");
  await enter("Декабрь: НДС и др. налоги","-0,1");
  assert.equal(prompts.length,0);
  await enter("Октябрь: НДС и др. налоги","-0,15500012");
  assert.equal(await page.inputValue("#amount-tax-11"),"");
  assert.equal(await page.inputValue("#amount-tax-12"),"-0,1");
  assert.equal(await page.innerText("#annual-tax"),"-0,3");
  assert.equal(await page.innerText("#total10"),"-0,2");
  assert.equal(await page.innerText("#check10"),"-0,155");
  await enter("Сентябрь: НДС и др. налоги","-0,15500012");
  await enter("Сентябрь: НДС и др. налоги","");
  assert.deepEqual(prompts,[]);
  assert.equal(writes.length,0);
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].values.tax,[-500,...Array(9).fill(null),-15500012,null,-10000000,-900]);
  assert.equal(writes[0].values.credit[2],null);
  assert.equal(writes[0].values.sber[2],null);
  assert.deepEqual(errors,[]);
});

async function pasteText(field, text, html = "") {
  await field.evaluate((input, {text, html}) => {
    const data = new DataTransfer();
    data.setData("text/plain", text);
    if (html) data.setData("text/html", html);
    input.dispatchEvent(new ClipboardEvent("paste",{bubbles:true,cancelable:true,clipboardData:data}));
  },{text, html});
}

test("BDDS: paste Excel's full numeric values, not the displayed decimals, and retain them after reload", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const field = page.locator("#amount-credit-1");
  await field.click();
  await pasteText(field,"1,2\t-2,0\t\r\n0,0\t0,0\t3,25\r\n",
    '<html xmlns:x="urn:schemas-microsoft-com:office:excel"><body><!--StartFragment--><table>' +
    '<tr><td class=xl65 x:num="1.23456789" x:fmla="=A5+B5">1,2</td><td x:num="-1.999999999">-2,0</td><td></td></tr>' +
    '<tr><td x:num=1.99E-08>0,0</td><td x:num="0">0,0</td><td x:num>3,25</td></tr>' +
    '</table><!--EndFragment--></body></html>');
  assert.equal(await page.innerText("#error"),"");
  assert.equal(await field.inputValue(),"1,2");
  assert.equal(await page.innerText("#total1"),"-0,8");
  await page.keyboard.press("Control+z");
  assert.equal(await page.isDisabled("#save"),true);
  await page.keyboard.press("Control+y");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  const {values, formulas} = writes[0];
  assert.deepEqual(values.credit.slice(1,3),[123456789,1]);
  assert.deepEqual(values.interest.slice(1,3),[-199999999,0]);
  assert.deepEqual(values.deposit.slice(1,3),[null,325000000]);
  assert.deepEqual(formulas,{});
  await page.reload();
  await field.press("Enter");
  assert.equal(await field.inputValue(),"1,23456789");
  assert.deepEqual(errors,[]);
});

test("BDDS: single Excel cells in selection and editor, fallback when metadata doesn't match", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const first = page.locator("#amount-credit-1");
  await first.click();
  await page.keyboard.press("Shift+ArrowDown");
  await pasteText(page.locator("#amount-credit-2"),"1,2\r\n",'<table><tr><td x:num="1.23456789">1,2</td></tr></table>');
  await first.press("Enter");
  await first.fill("=2+0 //План");
  await first.evaluate(input => input.setSelectionRange(3,4));
  await pasteText(first,"0,1\r\n",'<td x:num="0.12345678">0,1</td>');
  assert.equal(await first.inputValue(),"=2+0,12345678 //План");
  await first.press("Enter");
  const target = page.locator("#amount-credit-3");
  await target.click();
  await pasteText(target,"1,3\t2,4",'<table><tr><td colspan=2 x:num="99.99">99</td></tr></table>');
  await pasteText(page.locator("#amount-credit-4"),"0,1",'<table><tr><td x:num="1+2">0,1</td></tr></table>');
  await pasteText(page.locator("#amount-credit-5"),"0,0",'<table><tr><td x:num="1e-8">0,0</td></tr></table>');
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].values.credit.slice(1,6),[212345678,123456789,130000000,10000000,1]);
  assert.equal(writes[0].values.interest[3],240000000);
  assert.equal(writes[0].comments["credit-1"],"План");
  assert.deepEqual(errors,[]);
});

test("BDDS: excess decimal places in an Excel block are truncated without losing comments or undo", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const field = page.locator("#amount-unplanned-11");
  await field.click();
  await pasteText(field,"-1,2345678999 //План 0,123456789\t2.999999999\r\n0,000000009\t-0,000000019\r\n");
  assert.equal(await page.innerText("#error"),"");
  assert.equal(await page.locator("td.unsaved").count(),4);
  await page.keyboard.press("Control+z");
  assert.equal(await page.isDisabled("#save"),true);
  await page.keyboard.press("Control+y");
  await field.press("Enter");
  assert.equal(await field.inputValue(),"-1,23456789 //План 0,123456789");
  await field.blur();
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].values.unplanned.slice(11,13),[-123456789,0]);
  assert.deepEqual(writes[0].values.hr.slice(11,13),[299999999,-1]);
  assert.equal(writes[0].comments["unplanned-11"],"План 0,123456789");
  assert.deepEqual(errors,[]);
});

test("BDDS: Excel paste from active cell is atomic, respects units, and never fills unrelated months", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t,[category("Категория")]);
  const prompts = [];
  page.on("dialog", async d => { prompts.push(d.message()); await d.dismiss(); });
  async function paste(id, text) {
    const field = page.locator("#amount-" + id);
    await field.focus();
    await pasteText(field, text);
  }
  assert.equal(await page.locator("#amount-credit-1").count(),1);
  assert.equal(await page.isDisabled("#save"),true);
  await page.press("#amount-credit-1","Enter");
  await page.fill("#amount-credit-1","1,25");
  await page.press("#amount-deposit_interest-3","Enter");
  await page.fill("#amount-deposit_interest-3","0,7");
  await paste("deposit_interest-2","0,12\t\t-1,23456789\t-0.1\r\n\t\t-2\t0\r\n");
  assert.equal(await page.inputValue("#amount-deposit_interest-2"),"0,1");
  assert.equal(await page.innerText("#total2"),"-1,2");
  assert.equal(await page.innerText("#total3"),"-2,0");
  assert.equal(await page.inputValue("#amount-deposit_interest-3"),"");
  assert.equal(await page.inputValue("#amount-overtime-3"),"0,0");
  await paste("salary-4","-1\n-2\n-3\n");
  await paste("sber-1","1 200,50 //остаток\t23.45\n0\t-30\n");
  assert.equal((await page.inputValue("#amount-sber-1")).replace(/\s/g,""),"1200,5");
  await paste("salary-3","-9\t-5\n-4\tтекст\n");
  assert.match(await page.innerText("#error"),/Ничего не вставлено.*Апрель: переработки/);
  assert.equal(await page.inputValue("#amount-salary-3"),"-2,0");
  await paste("tax-1","-1\t-2");
  assert.match(await page.innerText("#error"),/Диапазон выходит/);
  assert.equal(await page.inputValue("#amount-tax-1"),"");
  await paste("credit-12","5\n6");
  assert.match(await page.innerText("#error"),/Диапазон выходит/);
  assert.equal(await page.inputValue("#amount-credit-12"),"");
  await paste("raiff-7","5\t6");
  assert.equal(await page.inputValue("#amount-raiff-7"),"");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  const v = writes[0].values;
  assert.equal(v.credit[1],125000000);
  assert.equal(v.deposit_interest[2],12000000);
  assert.equal(v.deposit_interest[3],null);
  assert.deepEqual(v.salary.slice(1,8),[null,-123456789,-200000000,-100000000,-200000000,-300000000,null]);
  assert.deepEqual(v.overtime.slice(2,5),[-10000000,0,null]);
  assert.deepEqual(writes[0].comments,{"sber-1":"остаток"});
  assert.deepEqual(v.sber.slice(1,3),[120050000000,0]);
  assert.deepEqual(v.raiff.slice(1,3),[2345000000,-3000000000]);
  assert.deepEqual(prompts,[]);
  await page.reload();
  await page.waitForSelector("#budget tbody");
  await showArchive(page);
  assert.match(await page.getAttribute("#budget td.commented","data-comment"),/остаток/);
  assert.equal(await page.locator("#budget textarea").count(),0);
  await page.click("#today");
  await page.waitForSelector("#budget textarea");
  await page.press("#amount-salary-2","Enter");
  assert.equal(await page.inputValue("#amount-salary-2"),"-1,23456789");
  assert.deepEqual(errors,[]);
});

test("BDDS: arrows select across totals, Enter and double click edit; Escape restores saved comments", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const field = page.locator("#amount-sber-1");
  await field.click();
  assert.equal(await field.isEditable(),false);
  assert.equal(await field.evaluate(e => getComputedStyle(e).outlineStyle),"solid");
  const move = async (key, id) => {
    await page.keyboard.press(key);
    assert.equal(await page.evaluate(() => document.activeElement.id),"amount-" + id);
    assert.equal(await page.locator("#budget textarea:not([readonly])").count(),0);
  };
  await move("ArrowLeft","tax-1");
  await move("ArrowRight","sber-1");
  await move("ArrowUp","sber-0");
  await move("ArrowDown","sber-1");
  await page.click("#amount-tax-12");
  await move("ArrowDown","tax-13");
  await move("ArrowUp","tax-12");
  await page.click("#amount-raiff-12");
  await move("ArrowDown","raiff-12");
  assert.equal(await page.isDisabled("#save"),true);
  await field.press("Enter");
  await field.fill("2 //Счёт //1");
  await field.press("ArrowLeft");
  assert.equal(await field.isEditable(),true);
  await move("Enter","sber-2");
  assert.equal(await field.inputValue(),"2,0");
  assert.equal(await page.locator("td.commented.unsaved").count(),1);
  assert.equal(await field.evaluate(e => getComputedStyle(e.parentElement,"::after").borderTopWidth),"8px");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].comments["sber-1"],"Счёт //1");
  assert.equal(await page.locator("td.unsaved").count(),0);
  await field.dblclick();
  assert.equal(await field.inputValue(),"2 //Счёт //1");
  await field.fill("2 //" + "Подробный комментарий ".repeat(6));
  assert.equal(await field.evaluate(e => e.clientHeight > 40 && e.scrollHeight <= e.clientHeight + 1),true);
  assert.equal(await field.evaluate(e => e.clientHeight === e.nextElementSibling.clientHeight),true);
  await field.fill("2 //Другое");
  assert.equal(await page.locator("td.unsaved").count(),1);
  await field.press("Escape");
  assert.equal(await page.isDisabled("#save"),true);
  assert.equal(await page.locator("td.unsaved").count(),0);
  await field.press("Enter");
  assert.equal(await field.inputValue(),"2 //Счёт //1");
  await field.fill("2");
  await field.blur();
  assert.equal(await page.locator("td.commented").count(),0);
  await page.route("**/api/bitrix/bdds?*",route => route.fulfill({status:409,json:{detail:"Конфликт"}}));
  await page.click("#save");
  await page.getByText("Конфликт",{exact:true}).waitFor();
  assert.equal(await page.locator("td.unsaved").count(),1);
  assert.deepEqual(errors,[]);
});

test("BDDS: typing over a selected amount preserves the first digit and the comment", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const field = page.locator("#amount-credit-1");
  await field.click();
  await page.keyboard.type("12,5");
  assert.equal(await field.inputValue(),"12,5");
  await page.keyboard.press("Enter");
  await page.keyboard.press("ArrowUp");
  await page.keyboard.type("43");
  assert.equal(await field.inputValue(),"43");
  await page.keyboard.press("Escape");
  assert.equal(await field.inputValue(),"12,5");
  await field.press("Enter");
  await field.fill("12,5 //Аванс");
  await field.press("Enter");
  await page.keyboard.press("ArrowUp");
  await page.keyboard.type("0,75");
  assert.equal(await field.inputValue(),"0,75 //Аванс");
  await page.keyboard.press("Enter");
  await page.click("#amount-salary-12");
  await page.keyboard.type("-3.25");
  assert.equal(await page.inputValue("#amount-salary-12"),"-3.25");
  await page.keyboard.press("Enter");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].values.credit[1],75000000);
  assert.equal(writes[0].comments["credit-1"],"Аванс");
  assert.equal(writes[0].values.salary[12],-325000000);
  assert.deepEqual(errors,[]);
});

test("BDDS: arrows commit direct number entry but keep invalid edits and explicit text editing in place", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const field = page.locator("#amount-sber-1");
  await field.click();
  await page.keyboard.type("12,5");
  await page.keyboard.press("ArrowRight");
  assert.equal(await page.evaluate(() => document.activeElement.id),"amount-raiff-1");
  assert.equal(await field.isEditable(),false);
  assert.equal(await field.inputValue(),"12,5");
  assert.deepEqual(await field.evaluate(e => [
    getComputedStyle(e.parentElement).backgroundColor, getComputedStyle(e.parentElement).borderBottomWidth,
    getComputedStyle(e).boxShadow
  ]),["rgb(255, 248, 235)","1px","none"]);
  await page.keyboard.type("-");
  await page.keyboard.press("ArrowDown");
  assert.equal(await page.evaluate(() => document.activeElement.id),"amount-raiff-1");
  await page.keyboard.type("2");
  await page.keyboard.press("ArrowLeft");
  await page.keyboard.type("8");
  await page.keyboard.press("ArrowLeft");
  assert.equal(await page.evaluate(() => document.activeElement.id),"amount-tax-1");
  await field.dblclick();
  await field.fill("8 //Аванс");
  await field.press("ArrowLeft");
  assert.equal(await field.isEditable(),true);
  await field.press("Enter");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].values.sber[1],800000000);
  assert.equal(writes[0].values.raiff[1],-200000000);
  assert.equal(writes[0].comments["sber-1"],"Аванс");
  assert.deepEqual(errors,[]);
});

test("BDDS: Shift selects a reversible range, paste fills all cells and Del clears only selected cells", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const prompts = [];
  page.on("dialog", async d => { prompts.push(d.message()); await d.dismiss(); });
  const start = page.locator("#amount-salary-1");
  const end = page.locator("#amount-overtime-2");
  const selected = () => page.locator("#budget td.selected textarea").evaluateAll(fields => fields.map(e => e.id));
  await end.click();
  await page.keyboard.press("Shift+ArrowUp");
  await page.keyboard.press("Shift+ArrowLeft");
  assert.deepEqual(await selected(),["amount-salary-1","amount-overtime-1","amount-salary-2","amount-overtime-2"]);
  await pasteText(page.locator("#budget textarea:focus"),"-1,5 //план\r\n");
  assert.equal(await page.locator("td.commented.unsaved").count(),4);
  assert.equal(await page.innerText("#total1"),"-3,0");
  assert.equal(await page.innerText("#total2"),"-3,0");
  await page.keyboard.press("Shift+ArrowRight");
  assert.deepEqual(await selected(),["amount-overtime-1","amount-overtime-2"]);
  await page.keyboard.press("Delete");
  assert.equal(await page.locator("td.commented.unsaved").count(),2);
  assert.equal(await page.innerText("#total1"),"-1,5");
  await page.keyboard.press("Escape");
  assert.deepEqual(await selected(),[]);
  await start.click();
  await end.click({modifiers:["Shift"]});
  assert.equal((await selected()).length,4);
  const other = await page.context().newPage();
  await other.bringToFront();
  await page.bringToFront();
  assert.equal((await selected()).length,4);
  await pasteText(page.locator("#budget textarea:focus"),"8\t7");
  assert.match(await page.innerText("#error"),/не совпадает/);
  assert.equal(await start.inputValue(),"-1,5");
  await pasteText(page.locator("#budget textarea:focus"),"-1\t-2\n-3\tтекст");
  assert.match(await page.innerText("#error"),/Ничего не вставлено/);
  assert.equal(await start.inputValue(),"-1,5");
  await pasteText(page.locator("#budget textarea:focus"),"-1\t-2\n-3\t-4");
  assert.equal(await start.inputValue(),"-1,0");
  assert.equal(await end.inputValue(),"-4,0");
  await page.keyboard.press("ArrowRight");
  assert.deepEqual(await selected(),[]);
  await start.click();
  await page.keyboard.press("Delete");
  assert.equal(await start.inputValue(),"");
  assert.equal(await end.inputValue(),"-4,0");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].values.salary.slice(1,3),[null,-300000000]);
  assert.deepEqual(writes[0].values.overtime.slice(1,3),[-200000000,-400000000]);
  assert.deepEqual(writes[0].comments,{});
  assert.deepEqual(prompts,[]);
  assert.deepEqual(errors,[]);
});

test("BDDS: Ctrl+C copies exact numbers for Excel and notes for pasting in another area", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const first = page.locator("#amount-credit-1");
  await first.click();
  await pasteText(first,"=1 + 0,23456789 //Аванс\t0\n\t-0,00000001 //Платёж\n");
  assert.equal(await first.inputValue(),"1,2");
  await page.click("#amount-interest-2");
  await first.click({modifiers:["Shift"]});
  // Capture the browser's copy event without overwriting the user's clipboard.
  await page.evaluate(() => {
    window.testClipboard = new DataTransfer();
    document.addEventListener("copy",event => {
      window.handled = event.defaultPrevented;
      for (const type of event.clipboardData.types) {
        window.testClipboard.setData(type,event.clipboardData.getData(type));
      }
      event.clipboardData.clearData();
    }, {once:true});
  });
  await page.keyboard.press("Control+c");
  assert.equal(await page.evaluate(() => window.handled),true);
  assert.equal(await page.evaluate(() => window.testClipboard.getData("text/plain")),
    "1,23456789\t0\r\n\t-0,00000001\r\n");
  assert.equal(await page.locator("td.selected").count(),4);
  await page.keyboard.press("Delete");
  assert.equal(await page.isDisabled("#save"),true);
  const target = page.locator("#amount-sber-3");
  await target.click();
  await target.evaluate(input => input.dispatchEvent(new ClipboardEvent("paste",{
    bubbles:true,cancelable:true,clipboardData:window.testClipboard
  })));
  assert.equal(await page.inputValue("#amount-sber-3"),"1,2");
  assert.equal(await page.inputValue("#amount-raiff-3"),"0,0");
  assert.equal(await page.inputValue("#amount-sber-4"),"");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].values.sber.slice(3,5),[123456789,null]);
  assert.deepEqual(writes[0].values.raiff.slice(3,5),[0,-1]);
  assert.deepEqual(writes[0].comments,{"sber-3":"Аванс","raiff-4":"Платёж"});
  assert.deepEqual(writes[0].formulas,{"sber-3":"=1 + 0,23456789"});
  assert.deepEqual(errors,[]);
});

test("BDDS: copying one value, blank rows and selected editor text", {skip:!chromium}, async t => {
  const {page,errors} = await openBudget(t);
  const field = page.locator("#amount-credit-1");
  const copy = () => page.locator("#budget textarea:focus").evaluate(input => {
    const data = new DataTransfer();
    const event = new ClipboardEvent("copy",{bubbles:true,cancelable:true,clipboardData:data});
    input.dispatchEvent(event);
    return event.defaultPrevented ? data.getData("text/plain") : null;
  });
  await field.click();
  assert.deepEqual(excelRange(await copy()),[[""]]);
  await page.keyboard.type("10,25");
  await page.keyboard.press("Enter");
  await field.click();
  assert.equal(await copy(),"10,25");
  await page.keyboard.press("Shift+ArrowDown");
  assert.deepEqual(excelRange(await copy()),[["10,25"],[""]]);
  await field.dblclick();
  assert.equal(await copy(),null);
  assert.deepEqual(errors,[]);
});

test("BDDS: copy across totals skips calculated cells, without overwriting an absent balance", {skip:!chromium}, async t => {
  const {page,errors} = await openBudget(t);
  await page.click("#amount-tax-12");
  await page.keyboard.type("-3");
  await page.keyboard.press("ArrowRight");
  await page.keyboard.type("4");
  await page.keyboard.press("ArrowLeft");
  await page.keyboard.press("ArrowDown");
  await page.keyboard.type("-5");
  await page.keyboard.press("ArrowDown");
  await page.click("#amount-sber-12",{modifiers:["Shift"]});
  const text = await page.locator("#budget textarea:focus").evaluate(input => {
    window.testClipboard = new DataTransfer();
    input.dispatchEvent(new ClipboardEvent("copy",{bubbles:true,cancelable:true,clipboardData:window.testClipboard}));
    return window.testClipboard.getData("text/plain");
  });
  assert.deepEqual(excelRange(text),[["-3","4"],["-5",""]]);
  await page.click("#amount-sber-2");
  await page.keyboard.type("6");
  await page.keyboard.press("Enter");
  const target = page.locator("#amount-tax-1");
  await target.click();
  await target.evaluate(input => input.dispatchEvent(new ClipboardEvent("paste",{
    bubbles:true,cancelable:true,clipboardData:window.testClipboard
  })));
  assert.equal(await page.inputValue("#amount-tax-1"),"-3,0");
  assert.equal(await page.inputValue("#amount-sber-1"),"4,0");
  assert.equal(await page.inputValue("#amount-tax-2"),"-5,0");
  assert.equal(await page.inputValue("#amount-sber-2"),"6,0");
  assert.equal(await page.innerText("#total1"),"-3,0");
  assert.deepEqual(errors,[]);
});

test("BDDS: selection skips calculated totals and never writes outside editable periods", {skip:!chromium}, async t => {
  const {page,errors} = await openBudget(t);
  await page.click("#amount-tax-12");
  await page.keyboard.press("Shift+ArrowRight");
  assert.equal(await page.locator("td.selected").count(),2);
  await pasteText(page.locator("#budget textarea:focus"),"3");
  assert.equal(await page.innerText("#total12"),"3,0");
  assert.equal(await page.inputValue("#amount-sber-12"),"3,0");
  await page.click("#amount-credit-12");
  await page.keyboard.press("Shift+ArrowDown");
  await pasteText(page.locator("#budget textarea:focus"),"5");
  assert.equal(await page.innerText("#annual-credit"),"5,0");
  assert.equal(await page.inputValue("#amount-credit-13"),"5,0");
  await page.keyboard.press("Delete");
  assert.equal(await page.innerText("#annual-credit"),"0,0");
  assert.equal(await page.inputValue("#amount-credit-13"),"");
  assert.equal(await page.innerText("#total12"),"3,0");
  assert.deepEqual(errors,[]);
});

test("BDDS: Ctrl+Z restores ranges, precision, comments, totals and saved state one action at a time", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const first = page.locator("#amount-credit-1"), last = page.locator("#amount-interest-2");
  await first.click();
  await pasteText(first,"1,23456789 //Аванс\t0\n\t-0,1 //Комиссия");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  await first.click();
  await page.keyboard.press("Control+z");
  assert.equal(await first.inputValue(),"1,2");
  await last.click({modifiers:["Shift"]});
  await pasteText(last,"7 //Замена");
  assert.equal(await page.innerText("#totalyear"),"28,0");
  await page.keyboard.press("Delete");
  assert.equal(await page.innerText("#totalyear"),"0,0");
  await page.keyboard.press("Delete");
  await page.keyboard.press("Control+z");
  assert.equal(await page.locator("td.commented.unsaved").count(),4);
  assert.equal(await page.innerText("#totalyear"),"28,0");
  assert.match(await last.getAttribute("data-comment"),/Замена/);
  await pasteText(last,"1\t2\n3\tошибка");
  assert.match(await page.innerText("#error"),/Ничего не вставлено/);
  await page.keyboard.press("Control+z");
  assert.equal(await page.innerText("#error"),"");
  assert.equal(await page.innerText("#totalyear"),"1,1");
  assert.equal(await page.innerText("#check2"),"-0,100");
  assert.equal(await page.inputValue("#amount-interest-1"),"0,0");
  assert.equal(await page.inputValue("#amount-credit-2"),"");
  assert.match(await last.getAttribute("data-comment"),/Комиссия/);
  assert.equal(await page.locator("#budget .unsaved").count(),0);
  assert.equal(await page.isDisabled("#save"),true);
  await first.press("Enter");
  assert.equal(await first.inputValue(),"1,23456789 //Аванс");
  await first.fill("1,23456789 //Другая запись");
  await first.press("ArrowRight");
  await first.press("Enter");
  await page.keyboard.press("Control+z");
  assert.match(await first.getAttribute("data-comment"),/Аванс/);
  assert.equal(writes.length,1);
  assert.deepEqual(errors,[]);
});

test("BDDS: Undo reverses typing, category changes and pasting into an open cell", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const expense = page.locator("#amount-salary-10");
  await expense.click();
  await page.keyboard.type("-3,2");
  await page.keyboard.press("ArrowDown");
  assert.equal(await page.innerText("#annual-salary"),"-3,2");
  assert.equal(await page.inputValue("#amount-salary-12"),"");
  await page.keyboard.press("Control+z");
  assert.equal(await page.isDisabled("#save"),true);
  const field = page.locator("#amount-credit-1");
  await field.click();
  await page.keyboard.type("12");
  await page.keyboard.press("Control+z");
  assert.equal(await field.inputValue(),"");
  assert.equal(await page.isDisabled("#save"),true);
  await field.press("Enter");
  await field.fill("2 //Ввод");
  await pasteText(field,"5\t6\n7\t8");
  assert.equal(await page.innerText("#totalyear"),"26,0");
  await page.click("#addCategory");
  await page.fill("#name","КОТ");
  await page.fill("#note","CRM: Продукт = КОТ");
  await page.click("#editor [type=submit]");
  await page.click("#savePrompt [value=later]");
  assert.equal(await page.locator("th.unsaved").count(),1);
  await page.keyboard.press("Control+z");
  assert.equal(await page.locator("#budget .edit").count(),0);
  assert.equal(await page.innerText("#totalyear"),"26,0");
  await field.press("Enter");
  await field.evaluate(input => input.dispatchEvent(new KeyboardEvent("keydown", {
    key:"я",code:"KeyZ",ctrlKey:true,bubbles:true,cancelable:true
  })));
  assert.match(await field.getAttribute("data-comment"),/Ввод/);
  assert.equal(await page.innerText("#totalyear"),"2,0");
  await page.keyboard.press("Control+z");
  assert.equal(await field.inputValue(),"");
  assert.equal(await page.isDisabled("#save"),true);
  assert.equal(writes.length,0);
  assert.deepEqual(errors,[]);
});

test("BDDS: Ctrl+Y replays range paste and deletion in order, preserving notes, precision and totals", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const first = page.locator("#amount-credit-1"), last = page.locator("#amount-interest-2");
  await first.click();
  await pasteText(first,"1,23456789 //Аванс\t0\n\t-0,1 //Комиссия");
  await last.click({modifiers:["Shift"]});
  await page.keyboard.press("Delete");
  await page.keyboard.press("Control+z");
  await page.keyboard.press("Control+z");
  assert.equal(await page.isDisabled("#save"),true);
  await page.keyboard.press("Control+y");
  assert.equal(await page.locator("td.commented.unsaved").count(),2);
  assert.equal(await page.inputValue("#amount-interest-1"),"0,0");
  assert.equal(await page.inputValue("#amount-credit-2"),"");
  assert.equal(await page.innerText("#totalyear"),"1,1");
  assert.equal(await page.innerText("#check2"),"-0,100");
  assert.match(await last.getAttribute("data-comment"),/Комиссия/);
  await last.evaluate(input => input.dispatchEvent(new KeyboardEvent("keydown", {
    key:"н",code:"KeyY",ctrlKey:true,bubbles:true,cancelable:true
  })));
  assert.equal(await page.locator("td.unsaved").count(),0);
  assert.equal(await page.innerText("#totalyear"),"0,0");
  assert.equal(await page.isDisabled("#save"),true);
  await page.keyboard.press("Control+z");
  assert.equal(writes.length,0);
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].values.credit[1],123456789);
  assert.deepEqual(writes[0].comments,{"credit-1":"Аванс","interest-2":"Комиссия"});
  await first.click();
  await page.keyboard.press("Control+y");
  assert.equal(await first.inputValue(),"1,2");
  assert.equal(await page.isDisabled("#save"),true);
  assert.deepEqual(errors,[]);
});

test("BDDS: redo works after undoing active input; only a new change discards redo", {skip:!chromium}, async t => {
  const {page,errors} = await openBudget(t);
  const field = page.locator("#amount-credit-1");
  await field.click();
  await page.keyboard.type("12,5");
  await page.keyboard.press("Control+z");
  assert.equal(await field.inputValue(),"");
  await page.keyboard.press("Control+y");
  assert.equal(await field.inputValue(),"12,5");
  assert.equal(await field.isEditable(),false);
  await page.keyboard.press("Control+z");
  await page.keyboard.press("Delete");
  await pasteText(field,"ошибка\t3");
  await field.press("Enter");
  await page.keyboard.press("Control+y");
  assert.equal(await field.inputValue(),"12,5");
  await page.keyboard.press("Control+z");
  await page.keyboard.type("9");
  await page.keyboard.press("Control+y");
  assert.equal(await field.inputValue(),"9");
  await page.keyboard.press("Enter");
  await page.keyboard.press("Control+y");
  assert.equal(await field.inputValue(),"9,0");
  await page.keyboard.press("Control+z");
  assert.equal(await field.inputValue(),"");
  assert.deepEqual(errors,[]);
});

test("BDDS: redo restores single expenses and categories without prompting or saving", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  const prompts = [];
  page.on("dialog", async dialog => { prompts.push(dialog.message()); await dialog.accept(); });
  await page.click("#amount-salary-10");
  await page.keyboard.type("-3,2");
  await page.keyboard.press("Enter");
  await page.click("#addCategory");
  await page.fill("#name","КОТ");
  await page.fill("#note","CRM: Продукт = КОТ");
  await page.click("#editor [type=submit]");
  await page.click("#savePrompt [value=later]");
  await page.keyboard.press("Control+z");
  await page.keyboard.press("Control+z");
  assert.equal(await page.innerText("#annual-salary"),"0,0");
  assert.equal(await page.locator("#budget .edit").count(),0);
  await page.keyboard.press("Control+y");
  assert.equal(await page.innerText("#annual-salary"),"-3,2");
  await page.keyboard.press("Control+y");
  assert.equal(await page.innerText("#budget .edit"),"КОТ");
  assert.equal(await page.isVisible("#savePrompt"),false);
  assert.equal(prompts.length,0);
  assert.equal(writes.length,0);
  assert.deepEqual(errors,[]);
});

test("BDDS: failed save keeps the undo stack and undo across midnight preserves the actual edit date", {skip:!chromium}, async t => {
  const {page,errors,writes} = await openBudget(t);
  await page.clock.install();
  const field = page.locator("#amount-credit-1");
  await field.click();
  await pasteText(field,"1 //Вчера\t2");
  await page.clock.fastForward(180000);
  await pasteText(field,"3 //Сегодня\t4");
  await page.route("**/api/bitrix/bdds?*",route => route.fulfill({status:503,json:{detail:"Ошибка сохранения"}}),{times:1});
  await page.click("#save");
  await page.getByText("Ошибка сохранения",{exact:true}).waitFor();
  await page.keyboard.press("Control+z");
  assert.equal(await page.innerText("#total1"),"3,0");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes.length,1);
  assert.equal(writes[0].edited_on,"2026-12-29");
  assert.deepEqual(writes[0].earlier_versions,{});
  assert.deepEqual(writes[0].comments,{"credit-1":"Вчера"});
  assert.deepEqual(errors,[]);
});

test("BDDS: export includes the current draft; edits across midnight keep both versions", {skip:!chromium}, async t => {
  const {page,errors,writes,exported} = await openBudget(t,[category("КОТ")]);
  await page.clock.install();
  const field = page.locator("#amount-credit-1");
  await field.press("Enter");
  await field.fill("1+1 //Вчера");
  await field.blur();
  await page.clock.fastForward(180000);
  await field.press("Enter");
  await field.fill("=6/2 //Сегодня");
  await field.blur();
  await page.keyboard.press("Control+z");
  assert.equal(await field.inputValue(),"2,0");
  await page.clock.fastForward(86400000);
  await page.keyboard.press("Control+y");
  assert.equal(await field.inputValue(),"3,0");
  const download = page.waitForEvent("download");
  await page.click("#export");
  assert.equal((await download).suggestedFilename(),"БДДС-2026-2026-12-30.xlsx");
  assert.equal(exported[0].rows.length,15);
  assert.equal(exported[0].rows[1][1],300000000);
  assert.equal(exported[0].rows[13][14],300000101);
  assert.equal(exported[0].comments["credit-1"],"Сегодня");
  assert.equal(writes.length,0);
  assert.equal(await page.locator("td.unsaved").count(),1);
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].edit_token,"today-view");
  assert.equal(writes[0].edited_on,"2026-12-30");
  const earlier = writes[0].earlier_versions["2026-12-29"];
  assert.equal(earlier.values.credit[1],200000000);
  assert.deepEqual(earlier.comments,{"credit-1":"Вчера"});
  assert.deepEqual(earlier.formulas,{"credit-1":"1+1"});
  assert.deepEqual(writes[0].formulas,{"credit-1":"=6/2"});
  assert.deepEqual(errors,[]);
});

test("BDDS: entering and pasting expenses leaves later formulas and comments untouched", {skip:!chromium}, async t => {
  const {page,writes,errors} = await openBudget(t);
  const prompts = [];
  page.on("dialog", async dialog => { prompts.push(dialog.message()); await dialog.accept(); });
  const start = page.locator("#amount-salary-10");
  const end = page.locator("#amount-salary-12");
  await pasteText(end,"-5+1 //Декабрь");
  await start.press("Enter");
  await start.fill("-6 / 3 //Октябрь");
  await start.press("Enter");
  await end.press("Enter");
  assert.equal(await end.inputValue(),"-5+1 //Декабрь");
  await end.press("Escape");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(writes[0].formulas,{"salary-10":"-6 / 3","salary-12":"-5+1"});
  await pasteText(start,"-3");
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.deepEqual(prompts,[]);
  assert.deepEqual(writes[1].formulas,{"salary-12":"-5+1"});
  assert.deepEqual(writes[1].values.salary.slice(10,13),[-300000000,null,-400000000]);
  assert.equal(writes[1].comments["salary-12"],"Декабрь");
  assert.deepEqual(errors,[]);
});
