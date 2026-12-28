// Run with Node 22+, Playwright, Chrome and the project's Python environment.
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFileSync} from "node:fs";
import {createRequire} from "node:module";
import test from "node:test";
import {newKeyFile, protect, readKeyFile, reveal} from "../src/redmine/static/payroll-crypto.js";
import {payrollImportFiles} from "../src/redmine/static/payroll-xlsx.js";

const require = createRequire(import.meta.url);
let chromium;
try {
  ({chromium} = require("playwright"));
} catch (error) {
  if (error.code !== "MODULE_NOT_FOUND") throw error;
}

async function downloadTemplate(page) {
  const ready = page.waitForEvent("download");
  await page.click("#export + #downloadTemplate");
  const file = await ready;
  assert.equal(file.suggestedFilename(),"Шаблон_YearModel_1_2027.xlsx");
  return readFileSync(await file.path());
}

function filledTemplate(template,ytd=-120) {
  return execFileSync("python",["-c",`
from io import BytesIO
import sys
from openpyxl import load_workbook
book = load_workbook(BytesIO(sys.stdin.buffer.read()))
assert len(book.worksheets) == 1
sheet = book.active
assert sheet.freeze_panes == "C3"
assert sheet.max_column == 23 and sheet["A2"].value == "#" and sheet["B2"].value == "ФИО"
assert {str(r) for r in sheet.merged_cells.ranges} == {"I1:K1","O1:Q1","R1:T1","U1:W1"}
assert all("начислено в текущем году" in sheet[col+"2"].value for col in "JPSV")
assert all(cell.value is None for row in sheet.iter_rows(min_row=3) for cell in row)
for col,value in dict(B="Fiction",C="Redmine Fiction",G=1,H=-120,I=int(sys.argv[1]),J=-95,K=-5,M="Demo",
                      O=-20,P=-15,R=-30,S=-25,U=-40,V=-35).items():
    sheet[col+"3"] = value
data = BytesIO()
book.save(data)
sys.stdout.buffer.write(data.getvalue())
`,String(ytd)],{input:template});
}

async function payrollPage(t) {
  const browser = await chromium.launch({channel:"chrome"});
  t.after(() => browser.close());
  const page = await browser.newPage({offline:true});
  page.setDefaultTimeout(5000);
  const key = newKeyFile();
  const state = {year:2027,owner:1,months:{},revision:0,keyId:null};
  const team = {id:"1",name:"Demo",direction:"Other",revision:1,rubles:Array(14).fill(0)};
  const server = {conflict:false, writes:0, teamStatus:200,teams:[team]};
  const html = readFileSync("src/redmine/templates/salaries.html","utf8")
    .replaceAll("{{salary_assets}}","/static").replaceAll("{{year}}","2027").replaceAll("{{month}}","1");
  await page.route("**/*",route => {
    const request = route.request();
    const {origin,pathname} = new URL(request.url());
    if (origin !== "https://payroll.test") return route.abort();
    if (pathname === "/salaries") return route.fulfill({contentType:"text/html; charset=utf-8",body:html});
    if (/^\/static\/(?:payroll-[a-z]+|salaries|year-model)\.(?:js|css)$/.test(pathname)) {
      return route.fulfill({path:"src/redmine"+pathname});
    }
    if (pathname === "/api/salaries/access") return route.fulfill({json:{owner:1}});
    if (pathname === "/api/salaries/years/2027") {
      if (request.method() === "PUT") {
        server.writes++;
        if (server.conflict) return route.fulfill({status:409,json:{}});
        server.lastWrite = request.postDataJSON();
        const {months,keyId} = request.postDataJSON();
        Object.assign(state,{months,keyId,revision:state.revision+1});
      }
      return route.fulfill({json:state});
    }
    if (pathname === "/api/year-model/team-costs") {
      if (request.method() === "PUT") server.published = request.postDataJSON();
      return route.fulfill({status:server.teamStatus,json:{owner:1,year:2027,teams:server.teams,transfers:server.transfers,company_costs:server.company,updated:1}});
    }
    return route.abort();
  });

  await page.goto("https://payroll.test/salaries");
  await page.waitForSelector("#openKey:enabled");
  await page.setInputFiles("#key",{name:"test.key",mimeType:"application/octet-stream",buffer:Buffer.from(key)});
  await page.waitForSelector("#workspace");
  return {page, server, key, state};
}

const browserTest = {skip: !chromium && "Requires Playwright and Chrome"};

test("Redmine repair is limited to project problems and analysis filters only the final leaders",browserTest,async t=>{
  const browser = await chromium.launch({channel:"chrome"});
  t.after(()=>browser.close());
  const page = await browser.newPage({offline:true});
  page.setDefaultTimeout(5000);
  const key = newKeyFile(), master = await readKeyFile(key);
  const file = {name:"test.key",mimeType:"application/octet-stream",buffer:Buffer.from(key)};
  const slots = {1:{rows:[{name:"A",redmine:"First",center:"B"}]},2:{rows:[
    {name:"A",redmine:"First",center:"A"},{name:"B",redmine:"Second",center:"Bench"}]}};
  const payroll = {months:await protect(slots,master,7,2027,1),owner:7,year:2027,revision:1,keyId:master.id};
  const directions = ["Alpha","Beta","Gamma","Скамейка"];
  const centers = {a:"Alpha",b:"Beta",bench:"Скамейка"};
  const report = {start:"2027-01-01",end:"2027-02-28",through:"2027-02-15",snapshots:["2027-02-15"],
    employee_directions:directions,project_directions:directions,centers,people:[
      {user:"First",user_id:1,hours:{Alpha:20,Beta:40,Gamma:35},own:5,unassigned:0},
      {user:"Second",user_id:2,hours:{Gamma:3},own:0,unassigned:0}]};
  const item = {product:"P",project:"Demo",user:"Absent",user_id:3,center:"B",hours:"2",monthly_hours:{"2":"2"}};
  const hours = {day:"2027-02-15",dates:["2027-02-15"],destinations:centers,items:[
    {...item,reason:"Нужен новый срез",can_reassign:false},
    {...item,project:"Fix",reason:"Не назначен центр",center:"",can_reassign:true},
    {...item,reason:"",can_reassign:false}]};
  const load = name=>readFileSync("src/redmine/templates/redmine_"+name+".html","utf8");
  const form = load("analysis").replaceAll("{{start}}",report.start).replaceAll("{{end}}",report.end)
    .replaceAll("{{today}}",report.through);
  const table = load("hours").replace("{{mode}}","hours")
    .replace("<!-- payroll-check -->",'<button id="checkPayroll"></button><input type="file" id="payrollKey" hidden>');
  const requests = [];
  await page.route("**/*",route=>{
    const request = route.request();
    const {origin,pathname} = new URL(request.url());
    if (origin!=="https://payroll.test") return route.abort();
    if (pathname==="/hours" || pathname==="/analysis")
      return route.fulfill({contentType:"text/html; charset=utf-8",body:pathname==="/hours"?table:form});
    if (/^\/static\/[a-z-]+\.(?:css|js)$/.test(pathname)) return route.fulfill({path:"src/redmine"+pathname});
    requests.push(request.method()+" "+pathname);
    if (pathname==="/api/year-model/redmine") return route.fulfill({json:hours});
    if (pathname==="/api/year-model/redmine/analysis") return route.fulfill({json:report});
    if (pathname==="/api/salaries/years/2027") return route.fulfill({json:payroll});
    if (pathname==="/api/salaries/access") return route.fulfill({json:{owner:7}});
    return route.abort();
  });
  await page.goto("https://payroll.test/hours");
  await page.waitForSelector("#rows .repair");
  await page.setInputFiles("#payrollKey",file);
  await page.getByText("Скрыть проверку зарплат").waitFor();
  assert.match(await page.innerText("#rows"),/Нет сотрудника/);
  assert.equal(await page.locator("#rows .repair").count(),1);
  assert.match(await page.locator("#rows .repair").getAttribute("aria-label"),/Fix/);
  await page.goto("https://payroll.test/analysis");
  await page.waitForSelector("#show:enabled");
  assert.match(await page.innerText("#coverage"),/15.02.2027/);
  const chooser = page.waitForEvent("filechooser");
  await page.click("#show");
  await (await chooser).setFiles(file);
  await page.waitForSelector("#rows tr");
  assert.equal(await page.locator("#rows tr").count(),1);
  assert.deepEqual((await page.locator("#rows td").allTextContents()).map(s=>s.replace(/\s/g,"")),
    ["First","Alpha","Beta","40","100","40%"]);
  const requestCount = requests.length;
  await page.click("#origin summary");
  await page.check('#origin input[value="Скамейка"]');
  assert.equal(await page.locator("#rows tr").count(),2);
  await page.click("#target summary");
  assert.ok(await page.isChecked('#target input[value="Скамейка"]'));
  await page.uncheck('#target input[value="Beta"]');
  assert.equal(await page.locator("#rows tr").count(),1);
  assert.equal(await page.innerText("#rows td:first-child"),"Second");
  assert.equal(requests.length,requestCount);
  assert.ok(requests.every(r=>r.startsWith("GET ")));
  await page.keyboard.press("Escape");
  await page.setViewportSize({width:375,height:667});
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
  await page.fill("#start","2027-01-20");
  await page.locator("#rows tr").waitFor({state:"detached"});
});

async function transferPage(t,companyCosts) {
  const {html,model,details} = JSON.parse(execFileSync("python",["-c",`
import json, pytest, sys
from tests.test_year_model_redmine import environment, source, transfer_payload, snapshot, PATH
with pytest.MonkeyPatch.context() as patch:
    fixture = environment.__wrapped__(patch)
    env = next(fixture)
    client = env[0]
    report = source.__wrapped__(env)
    assert client.put(PATH, json=transfer_payload(report)).is_success
    team = next(t for t in client.get(PATH).json()["teams"] if t["name"]=="Team 0")
    change = dict(id=team["id"],revision=team["revision"],rubles=[None]*11+[9651032,None,None])
    assert client.put(PATH, json={"owner":7,"teams":[change]}).is_success
    totals = json.loads(sys.argv[1])
    if totals:
        company = client.get(PATH).json()["company_costs"]
        assert client.put(PATH, json={"owner":7,"teams":[],"company_costs":{**company,**totals}}).is_success
    data = snapshot(client)
    details = {}
    for team in data["items"]:
        if team.get("team_role") in ("staff_given", "staff_received") and float(team["monthly_costs"][0]):
            path = "/api/year-model/transfer-details/" + team["id"]
            for suffix in ("", "?month=1"):
                details[path+suffix] = client.get(path+suffix).json()
    print(json.dumps(dict(html=client.get("/year-model").text, model=data, details=details)))
    fixture.close()
`,JSON.stringify(companyCosts ?? null)],{encoding:"utf8"}));
  const browser = await chromium.launch({channel:"chrome"});
  t.after(() => browser.close());
  const page = await browser.newPage({offline:true});
  page.setDefaultTimeout(5000);
  await page.route("**/*",route => {
    const {origin,pathname,searchParams} = new URL(route.request().url());
    if (origin !== "https://payroll.test") return route.abort();
    if (pathname === "/year-model") return route.fulfill({contentType:"text/html; charset=utf-8",body:html});
    if (/^\/static\/(?:year-model|year-model-crm|center-select|payroll-[a-z]+)\.(?:js|css)$/.test(pathname))
      return route.fulfill({path:"src/redmine"+pathname});
    if (pathname === "/api/year-model/view-settings") return route.fulfill({json:{collapsed_directions:[]}});
    if (pathname === "/api/year-model") return route.fulfill({json:model});
    const key = pathname+(searchParams.has("month") ? "?month="+searchParams.get("month") : "");
    if (details[key]) return route.fulfill({json:details[key]});
    return route.abort();
  });
  await page.goto("https://payroll.test/year-model?year=2027");
  return {page,model,details};
}

test("team roster reuses the verified key across teams, clears names and expires on idle or account change",browserTest,async t=>{
  const {page,model} = await transferPage(t);
  await page.clock.install();
  const key = newKeyFile(), master = await readKeyFile(key);
  const file = text=>({name:"test.key",mimeType:"application/octet-stream",buffer:Buffer.from(text)});
  const slots = {
    1:{rows:[{name:"Андреев Пётр",center:"Team 1"},{name:"Яковлев Антон",center:"TEAM   0",role:"Инженер",rate:0.5}]},
    2:{rows:[{name:"Белов Николай",center:"Team 1"},{name:"Петров Иван",center:"Team 1"}]},
    10:{rates:{"андреев пётр":0.75},rows:[{name:"Яковлев Антон",center:"Team 0",monthly:-123456,role:"Аналитик"},
      {name:"Другая команда",center:"Team 2",rate:3},{name:"Абрамов Семён",center:"Team 0",role:" ",rate:0.25},
      {name:"Сидоров Иван",center:"Team 0",role:" Разработчик ",rate:0},
      {name:"Андреев Пётр",center:" tEaM  0 ",role:"Разработчик",rate:1},{name:"Белов Николай",center:"team\u00a01",role:"Аналитик",rate:1}]},
    11:{hours:168}
  };
  const snapshot = {months:await protect(slots,master,7,2027,1),owner:7,year:2027,revision:1,keyId:master.id};
  const requests = [];
  let owner = 7, prompts = 0;
  page.on("filechooser",()=>prompts++);
  await page.route("**/api/salaries/**",route=>{
    const request = route.request(), path = new URL(request.url()).pathname;
    requests.push(request.method()+" "+path);
    if (path === "/api/salaries/years/2027") return route.fulfill({json:snapshot});
    if (path === "/api/salaries/access") return route.fulfill({json:{owner}});
    return route.abort();
  });
  const team = model.items.find(item=>item.kind==="team" && item.name==="Team 0");
  const button = page.getByRole("button",{name:"Состав команды: Team 0",exact:true});
  await button.waitFor();
  const eligible = model.items.filter(item=>item.kind==="team" && (!item.team_role || item.team_role==="company_achh"));
  assert.equal(await page.locator("[data-roster]").count(),eligible.length);
  const edit = page.locator('.team-name[data-edit="'+team.id+'"]');
  assert.ok(await button.evaluate(el=>
    el.getBoundingClientRect().left >= el.previousElementSibling.getBoundingClientRect().right-1));
  const chooser = page.waitForEvent("filechooser");
  await button.click();
  await (await chooser).setFiles(file(newKeyFile()));
  await page.getByText(/Не удалось открыть состав/).waitFor();
  const names = page.locator("#rosterNames tbody td:first-child");
  const roles = page.locator("#rosterNames tbody td:nth-child(2)");
  const rates = page.locator("#rosterNames tbody td.roster-rate");
  const total = page.locator("#rosterNames tfoot td");
  const colors = ()=>page.locator("#rosterNames .roster-role").evaluateAll(els=>els.map(el=>getComputedStyle(el).backgroundColor));
  const sorted = ["Яковлев Антон","Андреев Пётр","Сидоров Иван","Абрамов Семён"];
  assert.equal(await names.count(),0);
  assert.equal(await page.locator("#editor").isVisible(),false);
  await page.setInputFiles("#rosterKey",file(key));
  await page.waitForSelector("#rosterMonth");
  assert.deepEqual(await page.locator("#rosterMonth option").allTextContents(),["Октябрь 2027","Февраль 2027","Январь 2027"]);
  assert.equal(await page.inputValue("#rosterMonth"),"10");
  assert.deepEqual(await names.allTextContents(),sorted);
  assert.deepEqual(await roles.allTextContents(),["Аналитик","Разработчик","Разработчик","Без роли"]);
  assert.deepEqual(await rates.allTextContents(),["0,5","0,75","0","0,25"]);
  assert.equal(await total.innerText(),"1,5");
  assert.equal(await page.innerText("#rosterNames tfoot th"),"Итого по команде");
  const [analyst,developer,otherDeveloper] = await colors();
  assert.notEqual(analyst,developer);
  assert.equal(developer,otherDeveloper);
  assert.equal(await page.innerText("#rosterStatus"),"Сотрудников: 4");
  assert.doesNotMatch(await page.innerText("#rosterDialog"),/123456|Белов/);
  const reads = requests.length;
  await page.selectOption("#rosterMonth","2");
  assert.equal(await names.count(),0);
  assert.match(await page.innerText("#rosterStatus"),/нет сотрудников/);
  assert.equal(await total.innerText(),"0");
  await page.setViewportSize({width:375,height:667});
  await page.selectOption("#rosterMonth","1");
  assert.deepEqual(await names.allTextContents(),["Яковлев Антон"]);
  assert.deepEqual(await roles.allTextContents(),["Инженер"]);
  assert.equal(await total.innerText(),"0,5");
  assert.ok(await page.locator("#rosterDialog").evaluate(el=>el.scrollWidth<=el.clientWidth));
  assert.equal(requests.length,reads);
  assert.ok(requests.every(url=>url.startsWith("GET ")));
  await page.keyboard.press("Escape");
  await names.first().waitFor({state:"detached"});
  assert.equal(await page.inputValue("#rosterKey"),"");
  const all = page.getByRole("button",{name:"Состав всех команд: Alpha",exact:true});
  assert.equal(await all.innerText(),"Состав всех команд");
  assert.ok(await all.evaluate(el=>el.previousElementSibling.hasAttribute("data-export-direction")));
  await all.click();
  await names.first().waitFor();
  const sizes = page.locator("#rosterNames tbody th span");
  const subtotals = page.locator("#rosterNames tbody th.roster-rate");
  assert.deepEqual(await sizes.allTextContents(),["4","1"]);
  assert.deepEqual(await subtotals.allTextContents(),["1,5","1"]);
  assert.equal(await total.innerText(),"2,5");
  assert.equal(await page.innerText("#rosterNames tfoot th"),"Итого по направлению");
  assert.deepEqual(await colors(),[analyst,developer,developer,analyst]);
  assert.ok(await page.locator("#rosterNames").evaluate(el=>{
    el.style.maxHeight="190px";
    const footer = el.querySelector("tfoot td");
    const pinned = ()=>Math.abs(footer.getBoundingClientRect().bottom-el.getBoundingClientRect().bottom)<2;
    if (el.scrollWidth>el.clientWidth || el.scrollHeight<=el.clientHeight || !pinned()) return false;
    el.scrollTop=el.scrollHeight;
    return pinned();
  }));
  assert.deepEqual(await names.allTextContents(),[...sorted,"Белов Николай"]);
  assert.deepEqual(await roles.allTextContents(),["Аналитик","Разработчик","Разработчик","Без роли","Аналитик"]);
  assert.equal(await page.innerText("#rosterStatus"),"Команд: 2 · Сотрудников: 5");
  assert.equal(prompts,1);
  assert.deepEqual(requests.slice(reads),["GET /api/salaries/years/2027","GET /api/salaries/access"]);
  await page.selectOption("#rosterMonth","2");
  assert.deepEqual(await sizes.allTextContents(),["0","2"]);
  assert.deepEqual(await names.allTextContents(),["Белов Николай","Петров Иван"]);
  assert.deepEqual(await rates.allTextContents(),["1","—"]);
  assert.equal(await page.innerText("#rosterNames tfoot small"),"Без ставки: 1");
  assert.deepEqual(await subtotals.allTextContents(),["0","1"]);
  assert.equal(await total.innerText(),"1");
  await page.keyboard.press("Escape");
  await names.first().waitFor({state:"detached"});
  const afterAll = requests.length;
  const second = page.getByRole("button",{name:"Состав команды: Team 1",exact:true});
  await second.click();
  await names.first().waitFor();
  assert.equal(prompts,1);
  assert.equal(await page.inputValue("#rosterMonth"),"10");
  assert.deepEqual(await names.allTextContents(),["Белов Николай"]);
  assert.equal(await total.innerText(),"1");
  assert.deepEqual(await colors(),[analyst]);
  assert.deepEqual(requests.slice(afterAll),["GET /api/salaries/years/2027","GET /api/salaries/access"]);
  await page.evaluate(()=>{
    Object.defineProperty(document,"hidden",{value:true,configurable:true});
    document.dispatchEvent(new Event("visibilitychange"));
    delete document.hidden;
  });
  await names.first().waitFor({state:"detached"});
  assert.equal(await page.locator("#rosterDialog").isVisible(),false);
  owner = 8;
  await button.click();
  await page.getByText(/Не удалось открыть состав/).waitFor();
  assert.equal(await names.count(),0);
  await page.keyboard.press("Escape");
  owner = 7;
  const retry = page.waitForEvent("filechooser");
  await button.click();
  await (await retry).setFiles(file(key));
  await names.first().waitFor();
  await page.keyboard.press("Escape");
  await names.first().waitFor({state:"detached"});
  await page.clock.fastForward(15*60*1000+1000);
  const afterIdle = page.waitForEvent("filechooser");
  await second.click();
  await (await afterIdle).setFiles([]);
  assert.equal(prompts,3);
  assert.equal(await names.count(),0);
  await page.keyboard.press("Escape");
  const toggle = page.locator('[data-toggle="'+team.direction_id+'"]');
  await toggle.click();
  assert.equal(await button.isVisible(),false);
  assert.equal(await all.isVisible(),false);
  await toggle.click();
  await edit.click();
  await page.waitForSelector("#editor[open]");
});

test("CFO can open both monthly and annual transfers by employee center and product/project", browserTest, async t => {
  const {page,model,details} = await transferPage(t);
  const positive = page.locator(".team-cost.positive-cost");
  await positive.waitFor();
  assert.equal(await positive.getAttribute("data-period"),"11");
  assert.equal(await positive.evaluate(td=>getComputedStyle(td).color),"rgb(179, 30, 33)");
  for (const team of model.items.filter(t=>details["/api/year-model/transfer-details/"+t.id])) {
    const given = team.team_role === "staff_given";
    for (const period of [1,0]) {
      await page.click(`button[data-transfer="${team.id}"][data-period="${period}"]`);
      await page.waitForSelector("#transferDialog[open] .transfer-center").catch(async error=>{
        throw new Error(`${team.name} / ${period}: ${await page.locator("#transferDialog").textContent()}`,{cause:error});
      });
      assert.match(await page.innerText("#transferTitle"),period ? /Январь 2027/ : /2027 год/);
      const groups = page.locator("#transferBody .transfer-center td:first-child");
      assert.deepEqual(await groups.allTextContents(),["Team 0","Team 1"]);
      assert.equal(await page.locator("#transferBody .transfer-person").count(),2);
      const toggle = page.locator("#transferBody .transfer-hours").first();
      const rows = page.locator("#transferBody .transfer-projects:visible tbody tr");
      assert.equal(await rows.count(),0);
      await toggle.click();
      assert.equal(await toggle.getAttribute("aria-expanded"),"true");
      const cells = () => rows.evaluateAll(rows=>rows.map(tr=>Array.from(tr.cells,td=>td.textContent.replace(/\s/g,""))));
      const sign = given ? "" : "-";
      const project = given ? "ProjectЦентрпроекта:Team2" : "Project";
      assert.deepEqual(await cells(),[["B",project,"2",sign+"2000"],["C",project,"1,5",sign+"1500"]]);
      assert.equal(await page.innerText("#transferBody tfoot td:nth-child(2)"),"5,5");
      assert.equal((await page.innerText("#transferBody tfoot td:last-child")).replace(/\s/g,""),given ? "3900" : "-3900");
      await toggle.click();
      assert.equal(await toggle.getAttribute("aria-expanded"),"false");
      assert.equal(await rows.count(),0);
      const total = await page.innerText("#transferBody tfoot");
      await page.click('#transferGrouping [value="project"]');
      assert.deepEqual(await groups.allTextContents(),["B / Project","C / Project"]);
      assert.deepEqual(await page.locator("#transferBody .transfer-center td:nth-child(2)").allTextContents(),["4","1,5"]);
      assert.deepEqual((await page.locator("#transferBody .transfer-center td:last-child").allTextContents())
        .map(s=>s.replace(/\s/g,"")),[sign+"2400",sign+"1500"]);
      await toggle.click();
      assert.equal(await page.innerText("#transferBody .transfer-projects:visible th:first-child"),"Центр затрат сотрудника");
      assert.deepEqual(await cells(),[["Team0","2",sign+"2000"]]);
      assert.equal(await page.innerText("#transferBody tfoot"),total);
      await page.click('#transferGrouping [value="center"]');
      assert.deepEqual(await groups.allTextContents(),["Team 0","Team 1"]);
      assert.equal(await page.innerText("#transferBody tfoot"),total);
      await page.click("#transferDialog .close");
    }
  }
  assert.equal(Object.keys(details).length,4);
});

test("legacy transfer centers use monthly payroll locally and totals stay outside scrolling rows", browserTest, async t=>{
  const {page,model,details} = await transferPage(t);
  const team = model.items.find(t=>t.team_role==="staff_received" && Number(t.monthly_costs[0]));
  const amounts = page.locator(`[data-transfer="${team.id}"]`);
  await amounts.first().waitFor();
  const sizes = await amounts.evaluateAll(cells=>Object.fromEntries(cells.map(el=>[
    el.dataset.period,{size:parseFloat(getComputedStyle(el).fontSize),value:el.textContent,classes:el.className}
  ])));
  assert.ok(sizes[1].size < sizes[2].size,JSON.stringify(sizes));
  assert.equal(sizes[0].size,sizes[2].size);
  const key = newKeyFile(), master = await readKeyFile(key);
  const slots = {1:{rows:[]},2:{rows:[]}};
  const people = Array.from({length:50},(_,i)=>{
    const name = "Person "+i;
    slots[1].rows.push({redmine:name,center:"Team 0"});
    slots[2].rows.push({redmine:name,center:"Team 1"});
    const periods = [1,2].map(month=>({month,name,hours:"1",rubles:month===1 ? -5 : -15,choices:["Old team"],
      projects:[{product:"P",project:i===0 ? "Both months" : "Work "+month,hours:"1",rubles:month===1 ? -5 : -15}]}));
    return {name,hours:"2",rubles:-20,periods};
  });
  slots[1].rows.push({redmine:"  Person 0 ",center:"Team 0"});
  const snapshot = {months:await protect(slots,master,7,2027,1),owner:7,year:2027,revision:1,keyId:master.id};
  await page.route("**/api/salaries/years/2027",r=>r.fulfill({json:snapshot}));
  await page.route("**/api/salaries/access",r=>r.fulfill({json:{owner:7}}));
  details["/api/year-model/transfer-details/"+team.id].detail = {months:[1,2],days:["2027-02-20"],people,rubles:-1000};
  await page.click(`button[data-transfer="${team.id}"][data-period="0"]`);
  await page.waitForSelector("#lookupEmployeeCenters");
  await page.setInputFiles("#transferKey",{name:"test.key",mimeType:"application/octet-stream",buffer:Buffer.from(key)});
  await page.waitForSelector("#transferLookup",{state:"hidden"});
  assert.deepEqual(await page.locator("#transferBody .transfer-center td:first-child").allTextContents(),["Team 0","Team 1"]);
  assert.deepEqual(await page.locator("#transferBody .transfer-center td:last-child").allTextContents(),["-250","-750"]);
  await page.click('#transferGrouping [value="project"]');
  await page.locator("#transferBody .transfer-hours").first().click();
  assert.deepEqual(await page.locator("#transferBody .transfer-projects:visible tbody tr")
    .evaluateAll(rows=>rows.map(tr=>Array.from(tr.cells,td=>td.textContent))),[["Team 0","1","-5"],["Team 1","1","-15"]]);
  await page.click('#transferGrouping [value="center"]');
  for (const [width,height] of [[1280,720],[375,667]]) {
    await page.setViewportSize({width,height});
    const scroll = page.locator("#transferBody .transfer-scroll");
    const footer = page.locator("#transferBody tfoot");
    const box = await footer.boundingBox();
    const dialog = await page.locator("#transferDialog").boundingBox();
    assert.ok(Math.abs(dialog.y+dialog.height-box.y-box.height)<3);
    for (const ratio of [0,.5,1]) {
      await scroll.evaluate((el,r)=>{el.scrollTop=el.scrollHeight*r;},ratio);
      assert.equal((await footer.boundingBox()).y,box.y);
    }
    const last = await page.locator("#transferBody .transfer-person").last().boundingBox();
    assert.ok(last.y + last.height <= box.y+1 && last.y >= dialog.y);
    const toggle = page.locator("#transferBody .transfer-hours").last();
    await toggle.click();
    const project = page.locator("#transferBody .transfer-projects:visible tbody td:nth-child(2)");
    assert.equal(await project.innerText(),"Work 2");
    const rect = await project.boundingBox();
    assert.ok(rect.y + rect.height <= box.y+1 && rect.y >= dialog.y);
    assert.equal((await footer.boundingBox()).y,box.y);
    await toggle.click();
  }
});

function monthFile(month, buffer, year = 2027) {
  return {name:`YearModel_${month}_${year}.xlsx`,mimeType:"application/octet-stream",buffer};
}

test("import periods come from valid, unique file names and are ordered numerically", () => {
  const files = [monthFile(12),monthFile(2),{name:"Шаблон_YearModel_01_2027 (1).XLSX"},monthFile(10)];
  assert.deepEqual(payrollImportFiles(files,2027).map(i=>i.month),[1,2,10,12]);
  for (const name of ["YearModel_2027.xlsx","test.xlsx","YearModel_13_2027.xlsx","0_2027.xlsx","001_2027.xlsx"]) {
    assert.throws(()=>payrollImportFiles([{name}],2027),/определить месяц и год/);
  }
  assert.throws(()=>payrollImportFiles([monthFile(1),monthFile("01")],2027),/два файла/);
  assert.throws(()=>payrollImportFiles([monthFile(1,null,2026)],2027),/2026.*2027/);
});

test("unmatched center in the team preview lists source months once in calendar order", browserTest, async t => {
  const {page,server} = await payrollPage(t);
  const workbook = filledTemplate(await downloadTemplate(page));
  await page.route("**/api/year-model/team-costs?*",route=>route.fulfill({json:{owner:1,year:2027,teams:[]}}));
  await page.setInputFiles("#file",[monthFile(11,workbook),monthFile(2,workbook)]);
  await page.waitForSelector("#teamDialog[open]");
  assert.equal(await page.innerText("#teamSkipped li"),"Demo — Нет команды с таким названием. Источник: февраль, ноябрь 2027.");
  assert.equal(server.writes,0);
});

test("bulk import reads in month order, previews teams once and saves all months together", browserTest, async t => {
  const {page,server,state,key} = await payrollPage(t);
  const workbook = filledTemplate(await downloadTemplate(page));
  assert.equal(await page.locator("#file").evaluate(el=>el.multiple),true);
  const files = [10,2,1].map(m=>monthFile(m,workbook));
  await page.setInputFiles("#file",files);
  await page.waitForSelector("#teamDialog[open]");
  assert.equal(await page.inputValue("#month"),"10");
  assert.equal(server.writes,0);
  await page.click("#teamSkip");
  await page.click("#saveNow");
  await page.waitForSelector("#state:not(.dirty)");
  assert.equal(server.writes,1);
  assert.deepEqual(Object.keys(await reveal(state,await readKeyFile(key))),["1","2","10"]);
  const prompt = page.waitForEvent("dialog");
  const upload = page.setInputFiles("#file",files);
  const dialog = await prompt;
  assert.match(dialog.message(),/январь, февраль, октябрь/);
  await dialog.dismiss();
  await upload;
  assert.equal(await page.isDisabled("#save"),true);
});

test("a bad period or unreadable workbook leaves the entire selection unapplied", browserTest, async t => {
  const {page,server} = await payrollPage(t);
  const book = filledTemplate(await downloadTemplate(page));
  const good = monthFile(1,book);
  const wrongYear = monthFile(2,book,2026);
  for (const [files,reason] of [
    [[wrongYear],/2026.*2027/],
    [[good,wrongYear],/2026.*2027/],
    [[good,monthFile("01",book)],/два файла/],
    [[monthFile(3,Buffer.from("invalid")),good],/YearModel_3_2027.*прочитать книгу/],
  ]) {
    await page.setInputFiles("#file",files);
    await page.waitForSelector("#upload:enabled");
    assert.match(await page.innerText("#message.error"),reason);
    assert.equal(await page.inputValue("#month"),"1");
    assert.equal(await page.isDisabled("#save"),true);
    assert.equal(await page.isDisabled("#removeMonth"),true);
    assert.equal(await page.locator("dialog[open]").count(),0);
  }
  assert.equal(server.writes,0);
});

test("a single month mismatch can be cancelled or resolved using either month", browserTest, async t => {
  const {page,key,state} = await payrollPage(t);
  const file = monthFile(2,filledTemplate(await downloadTemplate(page)));
  const select = async () => {
    await page.setInputFiles("#file",file);
    await page.waitForSelector("#importMonthDialog[open]");
    assert.match(await page.innerText("#useFormMonth"),/Январь/);
    assert.match(await page.innerText("#useFileMonth"),/Февраль/);
  };
  await select();
  await page.keyboard.press("Escape");
  await page.waitForSelector("#upload:enabled");
  assert.equal(await page.isDisabled("#save"),true);
  for (const [choice,month] of [["#useFormMonth","1"],["#useFileMonth","2"]]) {
    await select();
    await page.click(choice);
    await page.click("#teamSkip");
    assert.equal(await page.inputValue("#month"),month);
    await page.click("#saveNow");
    await page.waitForSelector("#state:not(.dirty)");
  }
  assert.deepEqual(Object.keys(await reveal(state,await readKeyFile(key))),["1","2"]);
});

test("empty team resets are visible in the preview and sent only after confirmation",browserTest,async t=>{
  const {page,server} = await payrollPage(t);
  server.teams.push({id:"old",name:"Без сотрудников",direction:"Other",revision:3,rubles:Array(14).fill(-200)});
  await page.setInputFiles("#file",monthFile(1,filledTemplate(await downloadTemplate(page))));
  const row = page.locator("#teamPreview tr").filter({hasText:"Без сотрудников"});
  await row.waitFor();
  assert.match(await row.innerText(),/Нет сотрудников/);
  assert.equal(await row.locator("td:nth-last-child(2)").innerText(),"0");
  await row.getByRole("button").click();
  assert.equal(await page.locator("#teamPreview .team-period:visible").count(),14);
  assert.equal(server.published,undefined);
  await page.click("#teamPublish");
  await page.waitForSelector("#saveDialog[open]");
  assert.deepEqual(server.published.teams.find(t=>t.id==="old"),{id:"old",revision:3,rubles:Array(14).fill(0)});
});

test("positive monthly correction appears in red before publishing the complete payroll",browserTest, async t=>{
  const {page,server} = await payrollPage(t);
  const template = await downloadTemplate(page);
  await page.setInputFiles("#file",[monthFile(1,filledTemplate(template)),monthFile(2,filledTemplate(template,-90))]);
  await page.waitForSelector("#teamDialog[open]");
  for (const selector of ["#centers tbody td.positive-cost","#teamPreview td.positive-cost"]) {
    const cell = page.locator(selector);
    assert.ok(await cell.isVisible());
    assert.equal(await cell.innerText(),"30");
    assert.equal(await cell.evaluate(td=>getComputedStyle(td).color),"rgb(179, 30, 33)");
  }
  await page.click("#teamPublish");
  await page.waitForSelector("#saveDialog[open]");
  assert.deepEqual(server.published.teams[0].rubles.slice(1,3),[-115,30]);
});

test("CFO previews and publishes Redmine hours without transmitting employee names or rates", browserTest, async t => {
  const {page,server} = await payrollPage(t);
  server.company = {id:"company",revision:1};
  server.transfers = {day:"2027-01-31",centers:{demo:"one"},token:"test",rows:[
    {month:1,user_id:100,user:"Redmine Fiction",hours:"14",destination:"two"},
    {month:1,user_id:101,user:"Missing Fiction",hours:"2",destination:"two"},
  ],teams:[{direction_id:"one",direction:"A",name:"Отдали другим направлениям",role:"staff_given",rubles:Array(14).fill(0)},
    {direction_id:"two",direction:"B",name:"Сотрудники с других направлений",role:"staff_received",rubles:Array(14).fill(0)}]};
  server.transfers.teams[0].rubles[1] = 4;
  server.transfers.teams[1].rubles[1] = -4;
  const buffer = filledTemplate(await downloadTemplate(page));
  await page.setInputFiles("#file",monthFile(1,buffer));
  await page.waitForSelector("#teamDialog[open]");
  assert.match(await page.innerText("#transferSummary"),/31.01.2027/);
  assert.match(await page.innerText("#transferSummary"),/Неполный расчёт.*Январь/);
  assert.match(await page.innerText("#teamSkipped"),/Нет сотрудника в зарплатах: Missing Fiction/);
  assert.match(await page.innerText("#companyCostSummary"),/дежурства и переработки/);
  const expected = {};
  for (const [key,field] of Object.entries({duty:"extraCost",bonuses:"bonusCost",premium:"premiumCost"})) {
    expected[key] = Number((await page.innerText("#overview ."+field+" td:last-child")).replace(/\s/g,""));
  }
  const rows = await page.locator("#teamPreview tr:visible .difference").allTextContents();
  assert.deepEqual(rows.slice(-2),["+6","-6"]);
  const dialogs = [];
  page.on("dialog", async dialog=>{dialogs.push(dialog.message()); await dialog.accept();});
  await page.click("#teamPublish");
  await page.waitForSelector("#saveDialog[open]");
  assert.deepEqual(dialogs,[]);
  assert.deepEqual(server.published.transfers,{token:"test",months:[1],lines:[{row:0,origin:"one",origin_center:"demo",rubles:10}]});
  assert.deepEqual(server.published.company_costs,{...server.company,...expected});
  assert.doesNotMatch(JSON.stringify(server.published),/Fiction|hourly|salary/);
});

test("decision legend inserts payroll rules and copies signed company totals",browserTest,async t=>{
  const {page} = await transferPage(t,{duty:-1234567,bonuses:0,premium:-2});
  await page.locator('[data-add="decision"]').first().click();
  const copy = page.locator("#copyDecisionAmount");
  assert.ok(await copy.isDisabled());
  await page.getByRole("button",{name:"Cost: duty",exact:true}).click();
  await copy.click();
  assert.equal(await page.inputValue('#editForm [name="amount"]'),"-1,234567");
  await page.getByRole("button",{name:"Cost: premium",exact:true}).click();
  await copy.click();
  assert.equal(await page.inputValue("#topicNote"),"Cost: duty\nCost: premium");
  assert.equal(await page.inputValue('#editForm [name="amount"]'),"-1,234569");
  await page.fill("#topicNote","Сost: bonuses");
  await copy.click();
  assert.equal(await page.inputValue('#editForm [name="amount"]'),"0,000000");
  await page.fill("#topicNote","Cost: unknown");
  assert.ok(await copy.isDisabled());
});

test("overhead fill confirms overwrites through December without touching earlier months or adjacent years",browserTest,async t=>{
  const {page,key,state,server} = await payrollPage(t);
  const edit = async (period,amount)=>{
    const cell = page.locator('input[data-period="'+period+'"]');
    await cell.fill(amount);
    await cell.press("Enter");
    await page.waitForSelector("#saveDialog[open]");
    await page.click("#saveLater");
  };
  const questions = [];
  let accept = false;
  page.on("dialog", async dialog=>{
    questions.push(dialog.message());
    if (accept) await dialog.accept();
    else await dialog.dismiss();
  });
  await edit(0,"75");
  await edit(13,"-25");
  await edit(12,"0");
  assert.deepEqual(questions,[]);
  await edit(1,"-50");
  assert.equal(questions.length,1);
  assert.equal(await page.inputValue('input[data-period="2"]'),"");
  assert.equal(await page.inputValue('input[data-period="12"]'),"0");
  await edit(11,"-40");
  accept = true;
  await edit(10,"-55,25");
  assert.equal(questions.length,3);
  assert.match(questions.at(-1),/-55,25/);
  assert.match(questions.at(-1),/Будут заменены введённые суммы: ноябрь, декабрь/);
  assert.equal(await page.inputValue('input[data-period="9"]'),"");
  assert.equal(await page.innerText("#overview .overhead td:last-child"),"-166");
  assert.equal(server.writes,0);
  await page.click("#save");
  await page.waitForSelector("#state:not(.dirty)");
  const data = await reveal(state,await readKeyFile(key));
  assert.deepEqual(Object.keys(data),["1","10","11","12"]);
  assert.deepEqual(data[1],{previousOverhead:75,overhead:-50});
  assert.equal(data[12].nextOverhead,-25);
  assert.deepEqual([10,11,12].map(m=>data[m].overhead),[-55.25,-55.25,-55.25]);
  await edit(10,"0");
  assert.equal(questions.length,4);
  assert.equal(await page.inputValue('input[data-period="12"]'),"0");
  await edit(10,"");
  assert.equal(questions.length,4);
});

test("offer to save salary edits separately from publishing team costs", browserTest, async t => {
  const {page, server, key, state} = await payrollPage(t);
  const prompt = page.locator("#saveDialog[open]");
  const template = await downloadTemplate(page);
  await page.setInputFiles("#file",monthFile(1,filledTemplate(template)));
  await page.waitForSelector("#teamDialog[open]");
  assert.equal(await prompt.count(),0);
  await page.click("#teamSkip");
  await page.click("#saveLater");
  assert.equal(server.writes,0);

  await page.click("#fillTeams");
  await page.click("#teamPublish");
  await page.click("#saveNow");
  await page.waitForSelector("#state:not(.dirty)");
  assert.equal(server.writes,1);
  const employee = (await reveal(state,await readKeyFile(key)))[1].rows[0];
  assert.deepEqual([employee.name,employee.actual,employee.extraYtd,employee.bonusYtd,employee.premiumYtd],
    ["Fiction",-95,-15,-25,-35]);
  assert.deepEqual(await downloadTemplate(page),template);
  await page.selectOption("#month","2");
  assert.equal(await prompt.count(),0);

  assert.equal(await page.locator("#hours").count(),0);
  assert.equal(await page.innerText("#cancel"),"Отменить");
  assert.equal(await page.innerText("#remove"),"Удалить год");
  assert.equal(await page.locator("#overview tr.hours input").count(),12);
  const hours = page.getByLabel("Рабочие часы · Февраль");
  await hours.fill("0");
  await hours.press("Enter");
  assert.equal(await hours.getAttribute("aria-invalid"),"true");
  assert.equal(await prompt.count(),0);
  await hours.fill("150");
  await hours.press("Enter");
  await page.click("#saveLater");
  await page.click("#centerTotals");
  await page.click("#saveLater");
  await page.fill("#search","Fict");
  assert.equal(await prompt.count(),0);
  await page.press("#search","Enter");
  await page.click("#saveLater");
  server.teamStatus = 500;
  await page.click("#fillTeams");
  await page.click("#saveLater");
  server.conflict = true;
  await page.click("#backToModel");
  await page.click("#saveNow");
  await page.waitForSelector("#message.error");
  assert.equal(server.writes,2);
  assert.equal(await page.isVisible("#state.dirty"),true);
  server.conflict = false;
  await page.fill("input[data-period='2']","-222");
  page.once("dialog",dialog=>dialog.dismiss());
  await page.click("#save");
  await page.waitForSelector("#state:not(.dirty)");
  assert.equal(await prompt.count(),0);
  assert.equal(server.writes,3);
  const saved = await reveal(state,await readKeyFile(key));
  assert.equal(saved[2].hours,150);
  assert.equal(saved[2].overhead,-222);
});

test("duplicate upload warns in the overview and Excel; deleting a month restores forecasts", browserTest, async t => {
  const {page, server, key, state} = await payrollPage(t);
  const workbook = filledTemplate(await downloadTemplate(page));
  const accept = () => page.once("dialog",d=>d.accept());
  const save = async () => {
    await page.click("#saveNow");
    await page.waitForSelector("#state:not(.dirty)");
  };
  const upload = async () => {
    await page.setInputFiles("#file",monthFile(await page.inputValue("#month"),workbook));
    await page.click("#teamSkip");
    await save();
  };
  const cell = (row,period)=>page.locator("#overview tr."+row+" td").nth(period);
  const warning = page.locator("#overview .zero-salary");
  assert(await page.isDisabled("#removeMonth"));
  await upload();
  assert.equal(await cell("extraCost",2).textContent(),"-20");
  await page.selectOption("#month","2");
  assert(await page.isDisabled("#removeMonth"));
  await upload();
  assert.equal(await warning.count(),2);
  for (const row of ["source","cost"]) {
    assert.equal(await cell(row,2).evaluate(el=>getComputedStyle(el).color),"rgb(179, 30, 33)");
  }
  assert.equal(await cell("extraCost",3).textContent(),"-10");
  accept();
  const download = page.waitForEvent("download");
  await page.click("#export");
  const bytes = readFileSync(await (await download).path());
  execFileSync("python",["-c",`
from io import BytesIO
import sys
from openpyxl import load_workbook
book = load_workbook(BytesIO(sys.stdin.buffer.read()), data_only=True)
summary = book.worksheets[0]
assert summary["D4"].value == "Excel" and summary["D5"].value == 0
assert all(summary[c].font.color.rgb == "FFB31E21" for c in ("D4","D5"))
assert summary["E7"].value == -10
assert book.worksheets[2]["Q3"].value == -120
`],{input:bytes});
  page.once("dialog",d=>d.dismiss());
  await page.click("#removeMonth");
  assert.equal(await warning.count(),2);
  accept();
  await page.click("#removeMonth");
  await page.click("#saveLater");
  assert.equal(await warning.count(),0);
  assert.equal(await cell("source",2).textContent(),"Прогноз");
  assert.equal(await cell("extraCost",2).textContent(),"-20");
  assert.equal(server.writes,2);
  accept();
  await page.click("#cancel");
  await page.waitForSelector("#overview .zero-salary");
  accept();
  await page.click("#removeMonth");
  await save();
  assert.equal(server.lastWrite.action,"delete_months");
  assert.deepEqual(server.lastWrite.deleted,["2"]);
  const remaining = await reveal(state,await readKeyFile(key));
  assert.deepEqual(Object.keys(remaining),["1"]);
  assert.equal(remaining[1].rows[0].extra,-20);
  await page.selectOption("#month","1");
  await page.fill("input[data-period='0']","-30");
  await page.press("input[data-period='0']","Enter");
  await save();
  accept();
  await page.click("#removeMonth");
  await save();
  assert.deepEqual((await reveal(state,await readKeyFile(key)))[1],{previousOverhead:-30});
  assert(await page.isDisabled("#removeMonth"));
});
