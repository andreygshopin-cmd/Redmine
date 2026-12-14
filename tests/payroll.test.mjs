import assert from "node:assert/strict";
import test from "node:test";
import {calculate, prepareImport, workingHours, decimal, SOURCE} from "../src/redmine/static/payroll-model.js";
import {newKeyFile, readKeyFile, protect, reveal} from "../src/redmine/static/payroll-crypto.js";
import {overviewReport, staffReport, overheadField} from "../src/redmine/static/payroll-report.js";

test("annual costs include adjacent years once, overhead is separate and signed", () => {
  const slots = prepareImport(2027, {}, 1, [row("A",-125,-100,-120),row("B",-65,-110,-100)],()=>true);
  for (const [i,value] of [[0,25],[1,-10],[2,0],[12,-5.5],[13,-7]]) {
    const [month,field] = overheadField(i);
    slots[month] = {...slots[month],[field]:value};
  }
  const model = calculate(2027,slots);
  const report = overviewReport(model,2027);
  const values = key => report.rows.find(r => r.key === key).values;
  assert.deepEqual(report.titles.slice(-3),["Декабрь",2028,"Итого по году"]);
  assert.equal(report.titles[0],2026);
  assert.equal(values("cost")[0],20);
  assert.equal(values("cost")[13],-10);
  assert.equal(values("cost")[14],-2300);
  assert.equal(values("overhead")[14],2.5);
  assert.equal(values("overhead")[2],0);
  assert.equal(values("overhead")[3],null);
  assert.equal(values("combined")[14],-2297.5);
  for (const expanded of [true,false]) {
    const staff = staffReport(model.people,2027,1,expanded);
    assert.equal(staff.columns.length,expanded ? 177 : 34);
    assert.equal(staff.totals.at(-1),values("cost")[14]);
    assert.equal(staff.totals[6],20);
    assert.equal(staff.totals.at(-2),-10);
    assert.equal(staff.totals[10],-220);
    const filtered = staffReport(model.people,2027,1,expanded,"a");
    assert.equal(filtered.rows.length,1);
    assert.equal(filtered.totals.at(-1),-1475);
    assert.equal(filtered.totals.at(-2),null);
  }
});

function row(name, monthly, actual, paid) {
  return { name, monthly, actual, paid, bonus: 999 };
}

test("source, decimal inputs and Monday–Friday norm", () => {
  assert.equal(SOURCE.length, 18);
  assert.equal(decimal("−1 234,50"), -1234.5);
  assert.equal(decimal(""), null);
  assert.ok(Number.isNaN(decimal("3,1,1")));
  assert.equal(workingHours(2027, 2), 160);
  assert.equal(workingHours(2024, 2), 168);
});

test("two prompts cover only eligible employees, retaining nulls and zero values", () => {
  const calls = [];
  const slots = prepareImport(2027, {1:{overhead:-1000, hours:150}}, 1, [
    row("A", -450, -300, -350), row("B", -150, -220, -200),
    row("C", 0, null, null), row("D", 120, 25, 30)
  ], (kind,n) => { calls.push([kind,n]); return true; });
  assert.deepEqual(calls, [["previous",2], ["next",1]]);
  const {people:[a,b,c,d], periods} = calculate(2027, slots);
  assert.equal(a.previous, 50);
  assert.equal(a.next, null);
  assert.equal(a.months[1].cost, -350);
  assert.equal(a.months[1].hourly, -3);
  assert.equal(a.months[2].hourly, -450 / 160);
  assert.equal(a.months[12].cost, -450);
  assert.equal(a.months[12].bonus, undefined);
  assert.equal(b.next, -20);
  assert.equal(b.months[1].cost, -200);
  assert.equal(c.months[1].cost, null);
  assert.equal(c.months[1].paid, null);
  assert.equal(c.months[1].actual, null);
  assert.equal(c.months[2].cost, 0);
  assert.equal(d.previous, -5);
  assert.equal(periods[1].overhead, -1000);
  assert.equal(periods[2].overhead, null);
  assert.equal(periods[1].cost, -520);
});

test("prior adjustment affects both next-year condition and formula, gaps use forecasts", () => {
  const jan = prepareImport(2027, {}, 1, [row(" A ", -40, -60, -80)], () => true);
  const march = prepareImport(2027, jan, 3, [row("a", -70, -160, -170)], k => k === "next");
  const a = calculate(2027, march).people[0];
  assert.equal(a.previous, 20);
  assert.equal(a.next, -10);
  assert.equal(a.months[1].cost, -80);
  assert.equal(a.months[2].cost, -40);
  assert.equal(a.months[3].cost, -50);
  assert.equal(a.months[4].cost, -70);
  assert.equal(a.months[3].cost + a.months[2].cost + a.months[1].cost + a.previous + a.next, -160);
  const revised = prepareImport(2027, march, 2, [row("A", -10, -100, -120)], () => true);
  assert.equal(calculate(2027, revised).people[0].months[3].cost, -50);
  assert.equal(calculate(2027, revised).people[0].months[4].cost, -70);
});

test("declining both transfers leaves actuals in month, next roster stops old forecasts", () => {
  const first = prepareImport(2027, {}, 11, [row("A", 10, 40, 30), row("B", 15, 5, 6)], () => false);
  const last = prepareImport(2027, first, 12, [row("A", 10, 80, 80)], () => assert.fail());
  const {people:[a,b]} = calculate(2027,last);
  assert.equal(a.months[10], undefined);
  assert.equal(a.months[11].cost, 40);
  assert.equal(a.months[12].cost, 40);
  assert.equal(a.next, null);
  assert.equal(b.previous, null);
  assert.equal(b.months[11].cost, 5);
  assert.equal(b.months[12], undefined);
});

test("ciphertext is bound to the key, owner, year, revision and complete set of periods", async () => {
  const file = newKeyFile();
  const master = await readKeyFile(file);
  const slots = {1:{rows:[row("Sample", -20, -40, -30)]}, 2:{hours:150,overhead:200}};
  const months = await protect(slots, master, 1, 2027, 2);
  const state = {months, owner:1, year:2027, revision:2, keyId:master.id};
  assert.ok(!JSON.stringify(months).includes("Sample"));
  assert.deepEqual(await reveal(state,await readKeyFile(file)), slots);
  assert.notDeepEqual(await protect(slots, master, 1, 2027, 2), months);
  await assert.rejects(reveal(state, await readKeyFile(newKeyFile())));
  for (const edit of [{owner:2},{year:2026},{revision:1},{months:{1:months[1]}},
      {months:{1:months[2],2:months[1]}}, {months:{...months,1:{...months[1],ciphertext:months[2].ciphertext}}}]) {
    await assert.rejects(reveal({...state,...edit},master));
  }
});
