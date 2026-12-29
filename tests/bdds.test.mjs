import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {createRequire} from "node:module";
import test from "node:test";
import {calculatePeriods, distribute, parseMoney, parseRules, yearSum} from "../src/redmine/static/bdds-calc.js";

const columns = {
  finance: {credit: "Кредиты", deposit: "Депозиты"},
  expenses: {salary: "з/п", overtime: "переработки", planned: "плановые", unplanned: "неплановые",
    hr: "HR/ PR, бонусы", fund: "НВФ СМС", interest: "% по кредиту", tax: "НДС и др. налоги"},
  balances: {sber: "Сбер", raiff: "Райф"}
};
const empty = () => Object.fromEntries(Object.keys({...columns.finance, ...columns.expenses, ...columns.balances})
  .map(k => [k, Array(k in columns.balances ? 13 : 14).fill(null)]));
const a = {product:"КОТ", deal:"Лицензия (А+Б)", amounts:[500, 101, ...Array(11).fill(0), 200]};
const b = {product:"КОТ сервис", deal:"Продление", amounts:[0, 0, 202, ...Array(11).fill(0)]};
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

let chromium;
try { ({chromium} = createRequire(import.meta.url)("playwright")); }
catch (error) { if (error.code !== "MODULE_NOT_FOUND") throw error; }

test("BDDS: historical view, picker, category changes, current version and persistence", {skip:!chromium}, async t => {
  const browser = await chromium.launch({channel:"chrome"});
  t.after(() => browser.close());
  const page = await browser.newPage({offline:true,viewport:{width:1366,height:800}});
  const errors = [], writes = [];
  page.on("pageerror", e => errors.push(e.message));
  page.setDefaultTimeout(5000);
  const html = readFileSync("src/redmine/templates/bitrix_cash_flow.html","utf8")
    .replace("__BITRIX_TOP_NAV__","").replace("__BITRIX_TOP_NAV_CSS__","");
  const plan = {revision:0, values:empty(), categories:[], values_date:null};
  await page.route("**/*",route => {
    const req = route.request();
    const {pathname,origin,searchParams} = new URL(req.url());
    if (origin !== "https://bdds.test") return route.abort();
    if (pathname === "/") return route.fulfill({contentType:"text/html; charset=utf-8",body:html});
    if (/^\/static\/bdds(-calc)?\.(js|css)$/.test(pathname)) return route.fulfill({path:"src/redmine"+pathname});
    if (pathname !== "/api/bitrix/bdds") return route.abort();
    if (req.method() === "PUT") {
      const payload = req.postDataJSON();
      writes.push(payload);
      Object.assign(plan,payload,{revision:plan.revision+1});
      return route.fulfill({json:{revision:plan.revision}});
    }
    const current = searchParams.has("current");
    const today = "2026-12-29", snapshot = "2026-12-26";
    return route.fulfill({json:{year:2026,dates:[snapshot],today,as_of:current?today:snapshot,current,snapshot,
      rows:[a,b], report_total:303, plan, columns}});
  });
  await page.goto("https://bdds.test/");
  await page.waitForSelector("#budget input");
  assert.equal(await page.locator("#budget tbody tr").count(),14);
  assert.equal(await page.locator("#budget input").count(),166);
  const salary = page.getByLabel("Январь: з/п");
  assert.equal(await salary.isEditable(),false);
  await page.click("#addCategory");
  assert.equal(await page.isChecked("#border"),false);
  await page.click(".format");
  await page.getByLabel("Продукт: КОТ", {exact:true}).check();
  await page.fill("#search","Продление");
  await page.getByLabel("Сделка: Продление").check();
  await page.click("#insert");
  await page.click("#copy");
  assert.equal(await page.inputValue("#name"),"КОТ; Продление");
  await page.check("#border");
  await page.click("#editor [type=submit]");
  assert.equal(await page.locator("#budget td.thick").count(),14);
  assert.equal(await page.innerText("#total1"),"1,01");
  assert.equal(await page.locator("#issues details").count(),0);
  await page.click("#save");
  await page.getByText("Сохранено",{exact:true}).waitFor();
  assert.equal(writes[0].values,undefined);
  await page.click("#today");
  await page.waitForSelector("#budget input:not([readonly])");
  await salary.fill("-1,02");
  assert.equal(await page.innerText("#total1"),"-0,01");
  assert.equal(await page.locator("#check1.invalid").count(),1);
  await page.getByLabel("2025: Сбер").fill("0,01");
  assert.equal(await page.locator("#check1.invalid").count(),0);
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
  for (const width of [1366,390]) {
    await page.setViewportSize({width,height:800});
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    assert.equal(await page.locator(".grid").first().evaluate(e => e.scrollWidth > e.clientWidth), true);
  }
  assert.deepEqual(errors,[]);
});
