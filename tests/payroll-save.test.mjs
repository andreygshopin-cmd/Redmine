// Run with Node 22+, Playwright, Chrome and the project's Python environment.
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFileSync} from "node:fs";
import {createRequire} from "node:module";
import test from "node:test";
import {newKeyFile, readKeyFile, reveal} from "../src/redmine/static/payroll-crypto.js";
import {BREAKDOWN_SOURCE} from "../src/redmine/static/payroll-model.js";

const require = createRequire(import.meta.url);
let chromium;
try {
  ({chromium} = require("playwright"));
} catch (error) {
  if (error.code !== "MODULE_NOT_FOUND") throw error;
}

function workbook() {
  return execFileSync("python",["-c",`
from io import BytesIO
import json, sys
from openpyxl import Workbook
columns = json.load(sys.stdin.buffer)
book = Workbook()
sheet = book.active
sheet.append(["Затраты на зарплату"])
sheet.append([label for key,label in columns])
row = dict(name="Fiction", center="Demo", paid=-120, actual=-95, salaryNext=-5, monthly=-120, rate=1)
sheet.append([row.get(key) for key,label in columns])
data = BytesIO()
book.save(data)
sys.stdout.buffer.write(data.getvalue())
`],{input:JSON.stringify(BREAKDOWN_SOURCE)});
}

test("offer to save salary edits separately from publishing team costs", {
  skip: !chromium && "Requires Playwright and Chrome",
}, async t => {
  const browser = await chromium.launch({channel:"chrome"});
  t.after(() => browser.close());
  const page = await browser.newPage({offline:true});
  page.setDefaultTimeout(5000);
  const key = newKeyFile();
  const state = {year:2027,owner:1,months:{},revision:0,keyId:null};
  const team = {id:"1",name:"Demo",direction:"Other",revision:1,rubles:Array(14).fill(0)};
  let conflict = false, writes = 0, teamStatus = 200;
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
        writes++;
        if (conflict) return route.fulfill({status:409,json:{}});
        const {months,keyId} = request.postDataJSON();
        Object.assign(state,{months,keyId,revision:state.revision+1});
      }
      return route.fulfill({json:state});
    }
    if (pathname === "/api/year-model/team-costs") {
      return route.fulfill({status:teamStatus,json:{owner:1,year:2027,teams:[team],updated:1}});
    }
    return route.abort();
  });

  const prompt = page.locator("#saveDialog[open]");
  await page.goto("https://payroll.test/salaries");
  await page.waitForSelector("#openKey:enabled");
  await page.setInputFiles("#key",{name:"test.key",mimeType:"application/octet-stream",buffer:Buffer.from(key)});
  await page.waitForSelector("#workspace");
  await page.setInputFiles("#file",{name:"test.xlsx",mimeType:"application/octet-stream",buffer:workbook()});
  await page.waitForSelector("#teamDialog[open]");
  assert.equal(await prompt.count(),0);
  await page.click("#teamSkip");
  await page.click("#saveLater");
  assert.equal(writes,0);

  await page.click("#fillTeams");
  await page.click("#teamPublish");
  await page.click("#saveNow");
  await page.waitForSelector("#state:not(.dirty)");
  assert.equal(writes,1);
  assert.equal((await reveal(state,await readKeyFile(key)))[1].rows[0].name,"Fiction");
  await page.selectOption("#month","2");
  assert.equal(await prompt.count(),0);

  await page.fill("#hours","150");
  await page.press("#hours","Enter");
  await page.click("#saveLater");
  await page.click("#centerTotals");
  await page.click("#saveLater");
  await page.fill("#search","Fict");
  assert.equal(await prompt.count(),0);
  await page.press("#search","Enter");
  await page.click("#saveLater");
  teamStatus = 500;
  await page.click("#fillTeams");
  await page.click("#saveLater");
  conflict = true;
  await page.click("#backToModel");
  await page.click("#saveNow");
  await page.waitForSelector("#message.error");
  assert.equal(writes,2);
  assert.equal(await page.isVisible("#state.dirty"),true);
  conflict = false;
  await page.fill("input[data-period='2']","-222");
  await page.click("#save");
  await page.waitForSelector("#state:not(.dirty)");
  assert.equal(await prompt.count(),0);
  assert.equal(writes,3);
  const saved = await reveal(state,await readKeyFile(key));
  assert.equal(saved[2].hours,150);
  assert.equal(saved[2].overhead,-222);
});
