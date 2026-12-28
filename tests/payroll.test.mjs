import assert from "node:assert/strict";
import test from "node:test";
import {calculate, chooseTransfers, prepareImport, workingHours, decimal, setRate, SOURCE, SUPPLEMENTS} from "../src/redmine/static/payroll-model.js";
import {calendarDate} from "../src/redmine/static/payroll-calendar.js";
import {displayRubles} from "../src/redmine/static/payroll-tables.js";
import {newKeyFile, readKeyFile, protect, reveal} from "../src/redmine/static/payroll-crypto.js";
import {centerReport, overviewReport, staffReport, overheadField} from "../src/redmine/static/payroll-report.js";
import {planTeamCosts, planTransfers, payrollExclusions, teamCostPayload, teamCostPreview} from "../src/redmine/static/payroll-teams.js";
import {payrollColumns} from "../src/redmine/static/payroll-xlsx.js";
import {spendingLeaders} from "../src/redmine/static/redmine-leaders.js";

test("Redmine leaders use all directions, home hours, ties and the closing roster",()=>{
  const person = (user_id,hours,own=0,unassigned=0)=>({user_id,user:"User "+user_id,hours,own,unassigned});
  const people = [person(1,{One:25,Two:40,Three:30},5),person(2,{Two:10,Three:10}),
    person(3,{Two:10},11),person(4,{Two:10},10),person(5,{Three:10},0,3),
    person(6,{Two:10}),person(7,{One:10}),person(8,{One:11})];
  const roster = people.slice(0,7).map(p=>({redmine:p.user,center:p.user_id===7 ? "B" : "A"}));
  roster.push({...roster[5]});
  const result = spendingLeaders({people,centers:{a:"One",b:"Two"}},roster);
  assert.deepEqual(result.rows,[
    {user:"User 7",origin:"Two",target:"One",hours:10,total:10,share:1},
    {user:"User 1",origin:"One",target:"Two",hours:40,total:100,share:.4}]);
  assert.deepEqual(result.issues.map(r=>r.user),["User 5","User 6","User 8"]);
});

test("Redmine uses actual month rates and a unique name, never same-direction hours or salary forecasts",()=>{
  const model = calculate(2027,{1:{hours:160,rows:[
    {name:"X",redmine:"First Name",center:"A",monthly:-160000},
    {name:"Y",redmine:"Other",center:"A2",monthly:-80000},
    {name:"Z",redmine:"Other",center:"B",monthly:-90000},
  ]}});
  const plan = {changes:[],skipped:[]};
  const source = {day:"2027-02-28",token:"test",centers:{a:"one",a2:"one",b:"two"},rows:[
    {month:1,user_id:1,user:"First   NAME",hours:"3.5",destination:"two"},
    {month:1,user_id:1,user:"First Name",hours:"6",destination:"one"},
    {month:1,user_id:2,user:"Other",hours:"7",destination:"two"},
    {month:2,user_id:1,user:"First Name",hours:"5",destination:"two"},
  ],teams:[{direction_id:"one",role:"staff_given",rubles:Array(14).fill(0)},
    {direction_id:"two",role:"staff_received",rubles:Array(14).fill(0)}]};
  planTransfers(model,source,plan);
  assert.deepEqual(plan.changes.map(c=>c.changed[1]),[3500,-3500]);
  assert.match(plan.transferSummary,/нет импорта зарплат: Февраль\./);
  assert.equal(plan.skipped.length,1);
  assert.match(plan.skipped[0].reason,/Неоднозначное/);
  assert.doesNotMatch(plan.transferSummary,/заменит сохранённые суммы/);
  source.teams[0].rubles[1] = 5000;
  const replacement = {changes:[],skipped:[]};
  planTransfers(model,source,replacement);
  assert.match(replacement.transferSummary,/заменит сохранённые суммы за месяцы: Январь\./);
  assert.deepEqual(teamCostPayload(1,plan),{owner:1,teams:[],transfers:{
    token:"test",months:[1],lines:[{row:0,origin:"one",origin_center:"a",rubles:3500}]}});
});

test("Redmine hours without monthly payroll imports explain the gap without proposing changes",()=>{
  const plan = {changes:[],skipped:[]};
  const source = {day:"2026-12-26",centers:{},rows:[11,1,1].map(month=>({month,user_id:1,user:"X"}))};
  planTransfers(calculate(2026,{}),source,plan);
  assert.match(plan.transferSummary,/нет импорта зарплат: Январь, Ноябрь\./);
  assert.equal(plan.transfers,undefined);
  assert.deepEqual(plan.changes,[]);
});

test("Redmine exclusion filter hides internal hours and groups only problems by month",()=>{
  const person = {name:"X",redmine:"User",center:"A",monthly:-160000};
  const model = calculate(2026,{1:{rows:[person]},2:{rows:[{...person,center:"B"}]},3:{rows:[{...person,monthly:0}]}});
  const project = {center:"B",user:"User",user_id:11,monthly_hours:{1:"8",2:"2",3:"3",4:"4.5",5:"1"}};
  const unknown = {...project,user:"Other",user_id:12,monthly_hours:{1:"5"}};
  const missing = {...project,center:"",reason:"Нет привязки"};
  const ignored = {...project,user_id:13,center:"<центр затрат сотрудника>",reason:""};
  const internal = {...project,center:"A2",monthly_hours:{1:"7"}};
  const report = {items:[project,unknown,missing,ignored,internal],destinations:{a:"one",a2:"one",b:"two"}};
  const excluded = payrollExclusions(model,report);
  assert.equal(excluded.size,2);
  assert.equal(excluded.has(internal),false);
  const records = [...excluded.get(project)];
  assert.deepEqual(records.map(([,v])=>v.hours),[3,5.5]);
  assert.deepEqual(records[0][1].months,["Март"]);
  assert.deepEqual(records[1][1].months,["Апрель","Май"]);
  assert.match(records[0][0],/стоимость часа/);
  assert.match(records[1][0],/импорта зарплат/);
  assert.match([...excluded.get(unknown).keys()][0],/Нет сотрудника/);
});

test("two-row payroll headers map all four groups by caption and preserve the original layout",()=>{
  const headers = [
    "#","ФИО","ФИО в Redmine","Старт работы","Завершение работы","Должности","Ставка","Затраты в месяц на зарплату",
    "Затраты с начала года"," В т. ч. начислено в текущем году","В т.ч. для выплаты в следующем году",
    "Относим к АХЧ","Центр затрат","Роль на проекте",
    "Дежур/Перер с начала года"," В т. ч. Дежур/Перер начислено в текущем году","В т.ч. Дежур/Перер для выплаты в следующем году",
    "Бонусы с начала года"," В т. ч. бонусы начислено в текущем году","В т.ч. бонусы для выплаты в следующем году",
    "Премии с начала года"," В т. ч. премии начислено в текущем году","В т.ч. премии для выплаты в следующем году",
  ];
  const columns = payrollColumns(new Map([...headers.entries()].reverse()),true);
  const legacy = headers.map(label=>label.replace("начислено","проведено"));
  assert.deepEqual(payrollColumns(legacy.entries(),true),columns);
  assert.throws(()=>payrollColumns([...headers,legacy[9]].entries(),true),/начислено/);
  assert.equal(columns.size,22);
  assert.deepEqual([8,9,10,14,15,16,17,18,19,20,21,22].map(i=>columns.get(i)[0]),
    ["paid","actual","salaryNext","extra","extraYtd","extraNext","bonus","bonusYtd","bonusNext","premium","premiumYtd","premiumNext"]);
  assert.throws(()=>payrollColumns(headers.slice(0,-1).entries(),true),/Премии для выплаты/);
  assert.throws(()=>payrollColumns([...headers,headers[10]].entries(),true),/для выплаты/);
  assert.equal(payrollColumns(SOURCE.map(([,label])=>label).entries()).size,18);
});

test("explicit transfers use cumulative signed amounts separately for each employee and category",()=>{
  const noPrompt = ()=>assert.fail("new imports do not need manual transfers");
  const jan = {name:"A",center:"X",paid:-120,actual:-95,salaryNext:-5,
    extra:-60,extraYtd:-40,extraNext:-4,bonus:100,bonusYtd:90,bonusNext:1,premium:-30,premiumYtd:-30,premiumNext:null};
  const feb = {...jan,paid:-230,actual:-200,salaryNext:-12,
    extra:-110,extraYtd:-85,extraNext:0,bonus:150,bonusYtd:130,bonusNext:8,premium:-90,premiumYtd:-80,premiumNext:-5};
  const b = {name:"B",center:"Y",paid:-10,actual:0,salaryNext:null};
  const first = prepareImport(2027,{},1,[jan,b],noPrompt);
  const slots = prepareImport(2027,first,2,[feb],noPrompt);
  const model = calculate(2027,JSON.parse(JSON.stringify(slots)));
  const [a,other] = model.people;
  assert.deepEqual([other.previous,other.months[1].cost,other.next],[10,-10,0]);
  const report = staffReport(model.people,2027,2,true);
  for (const [key,expected] of [
    ["cost",[30,-115,-103,-12,-200]],["extraCost",[25,-56,-54,0,-85-55*10]],
    ["bonusCost",[-20,99,43,8,130]],["premiumCost",[10,-30,-55,-5,-80]],
  ]) {
    const state = key==="cost" ? a : a.supplements[key];
    assert.deepEqual([state.previous,a.months[1][key],a.months[2][key],state.next,
      report.rows[0][report.columns.findIndex(c=>c.key==="annual"&&c.component===key)]],expected);
    assert.deepEqual(model.periods[2].eligible[key],{previous:0,next:0});
  }
  const summary=overviewReport(model,2027);
  assert.equal(summary.rows.find(row=>row.key==="combined").values[14],-235-55*10);
  assert.deepEqual(centerReport(model,2027).totals.slice(16,21),[-110-55*10,150,-90,-12,-200]);
  assert.deepEqual(calculate(2027,prepareImport(2027,slots,2,[feb],noPrompt)),calculate(2027,slots));
  const revised = calculate(2027,prepareImport(2027,slots,1,[{...jan,actual:-85},b],noPrompt)).people[0];
  assert.deepEqual([revised.previous,revised.months[1].cost,revised.months[2].cost,revised.next],[30,-115,-103,-12]);
});

test("prior-year amounts do not affect monthly costs in any of the four groups",()=>{
  const row = {name:"A",paid:120,actual:100,salaryNext:5,extra:60,extraYtd:40,extraNext:4,
    bonus:100,bonusYtd:90,bonusNext:1,premium:30,premiumYtd:20,premiumNext:2};
  const revised = {...row,actual:120,extraYtd:60,bonusYtd:100,premiumYtd:30};
  const [a] = calculate(2027,{1:{rows:[row]},2:{rows:[revised]}}).people;
  for (const [key,cost] of [
    ["cost",115],["extraCost",56],["bonusCost",99],["premiumCost",28],
  ]) {
    const state = key==="cost" ? a : a.supplements[key];
    assert.deepEqual([a.months[1][key],a.months[2][key],state.previous],[cost,0,0]);
  }
});

test("each payroll group uses cumulative costs less deferred and all preceding months, not the prior year",()=>{
  const rows = (ytd,posted,deferred) => [{name:"A",
    paid:ytd,actual:posted,salaryNext:deferred,
    extra:ytd*2,extraYtd:posted*2,extraNext:deferred*2,
    bonus:ytd*3,bonusYtd:posted*3,bonusNext:deferred*3,
    premium:ytd*4,premiumYtd:posted*4,premiumNext:deferred*4,
  }];
  const slots = {1:{rows:rows(-100,-95,-10)},2:{rows:rows(-180,-170,-20)},3:{rows:rows(-300,-280,-30)}};
  const report = overviewReport(calculate(2027,slots),2027);
  for (const [key,factor] of [["cost",1],["extraCost",2],["bonusCost",3],["premiumCost",4]]) {
    const values = report.rows.find(row=>row.key===key).values;
    assert.deepEqual([values[0],...values.slice(1,4),values[13]],[20,-90,-70,-110,-30].map(v=>v*factor));
    assert.equal(values[14],-280*factor + (key==="extraCost" ? -180*9 : 0));
  }
});

test("recalculating a saved import changes only the reversed prior-year transfer in the team preview",()=>{
  const row = {name:"A",center:"X",paid:-120,actual:-95,salaryNext:-5};
  const model = calculate(2027,{1:{rows:[row]}});
  const team = {name:"X",rubles:[-25,-115,...Array(11).fill(0),-5]};
  const plan = planTeamCosts(model,2027,[team]);
  assert.deepEqual(teamCostPreview(plan.changes[0]).periods,[
    {index:0,before:-25n,after:25n,difference:50n},
  ]);
});

test("new imports preserve old months, deduct forecasts, reset zero transfers and skip blank groups",()=>{
  const old = prepareImport(2027,{},1,[{name:"A",paid:-120,actual:-100,monthly:-40,bonus:-25,bonusYtd:-25}],()=>true);
  const row = {name:"A",paid:-210,actual:-210,salaryNext:null,bonus:null,bonusYtd:null,bonusNext:null};
  const mixed = prepareImport(2027,old,3,[row],()=>assert.fail());
  const model = calculate(2027,mixed);
  const [a] = model.people;
  assert.deepEqual([a.previous,a.months[1].cost,a.months[2].cost,a.months[3].cost,a.next],[0,-120,-40,-50,0]);
  assert.equal(a.months[3].bonusCost,null);
  assert.equal(a.supplements.bonusCost.sum,-25);
  const report = staffReport(model.people,2027,3,true);
  assert.equal(report.columns.find(c=>c.month===1&&c.key==="bonusYtd").label,"Бонусы ЕСН_год");
  assert.equal(report.columns.find(c=>c.month===3&&c.key==="salaryNext").label,"В т.ч. для выплаты в следующем году");
  assert.equal(report.rows[0][report.columns.findIndex(c=>c.month===3&&c.key==="cost")],-50);
  const replaced = prepareImport(2027,old,1,[row],()=>assert.fail());
  assert.equal(replaced[1].transfers,undefined);
  assert.equal(calculate(2027,replaced).people[0].months[1].cost,-210);
});

test("department styling follows the displayed Redmine name, month, and search",()=>{
  const rows = [{name:"Отдел",redmine:"  "},{name:"A",redmine:"Alice"}];
  const {people} = calculate(2027,{1:{rows},3:{rows:[{name:"A",redmine:""}]}});
  assert.deepEqual(staffReport(people,2027,1,false).departments,[true,false]);
  assert.deepEqual(staffReport(people,2027,2,true,"alice").departments,[false]);
  assert.deepEqual(staffReport(people,2027,3,false,"A").departments,[true]);
});

const overheadTeam = {id:"H",name:"Накладные",direction:"Компания",revision:4,rubles:Array(14).fill(0)};

test("team preview shows signed differences for changed periods only and includes preserved amounts in totals",()=>{
  const team = {rubles:[-100000,-101964488,...Array(12).fill(0)]};
  const changed = [null,-102184488,...Array(12).fill(null)];
  assert.deepEqual(teamCostPreview({team,changed}),{
    before:-102064488n,after:-102284488n,difference:-220000n,
    periods:[{index:1,before:-101964488n,after:-102184488n,difference:-220000n}],
  });
});

test("offsetting month and adjacent-year changes remain visible even with a zero team difference",()=>{
  const team = {rubles:[-15,-80,...Array(12).fill(0)]};
  const changed = [0,0,-80,...Array(10).fill(null),-15];
  const preview = teamCostPreview({team,changed});
  assert.equal(preview.difference,0n);
  assert.deepEqual(preview.periods.map(p=>[p.index,p.difference]),[[0,15n],[1,80n],[2,-80n],[13,-15n]]);
});

test("publish salary totals and separate overhead, including signed transfers and forecasts",()=>{
  const data = [
    {name:"Private 1",center:"X",actual:-90.6,paid:-100.6,monthly:-12.25,bonus:-500,bonusYtd:-900},
    {name:"Private 2",center:"X",actual:-110.6,paid:-100.6,monthly:-20.25,office:1,extraYtd:-100},
  ];
  const slots = prepareImport(2027,{1:{overhead:-8000,previousOverhead:45}},1,data,()=>true);
  const model = calculate(2027,slots);
  const team = {id:"T",name:"X",direction:"Direction",revision:7,rubles:Array(14).fill(0)};
  const plan = planTeamCosts(model,2027,[team],overheadTeam);
  const expected = [10,-201,...Array(11).fill(-33),-10];
  assert.deepEqual(teamCostPayload(12,plan),{owner:12,teams:[
    {id:"T",revision:7,rubles:expected},
    {id:"H",revision:4,rubles:[45,-8000,...Array(12).fill(null)]},
  ]});
  const updated = {...overheadTeam,rubles:[45,-8000,...Array(12).fill(0)]};
  assert.deepEqual(planTeamCosts(model,2027,[{...team,rubles:expected}],updated),{changes:[],skipped:[],unchanged:2});
});

test("company totals publish alone when supplements change, preserving missing and zero",()=>{
  const company = {id:"company",revision:2,duty:-10,bonuses:0,premium:-15};
  const model = calculate(2027,{1:{rows:[{name:"Private",extraYtd:-10,bonusYtd:0,monthly:-100}]}});
  const plan = planTeamCosts(model,2027,[],null,null,company);
  const totals = {id:"company",revision:2,duty:-120,bonuses:0,premium:null};
  assert.deepEqual(teamCostPayload(7,plan),{owner:7,teams:[],company_costs:totals});
  assert.equal(planTeamCosts(model,2027,[],null,null,totals).companyCosts,undefined);
});

test("overhead alone uses the built-in company team, preserves blanks and transfers zero",()=>{
  const model = calculate(2027,{
    1:{previousOverhead:100.5,overhead:-1234.56},2:{overhead:0},12:{overhead:-10,nextOverhead:-25.5},
  });
  const other = {...overheadTeam,id:"other",direction:"Alpha"};
  const company = {...overheadTeam,rubles:Array(14).fill(-10)};
  const plan = planTeamCosts(model,2027,[other],company);
  assert.deepEqual(teamCostPayload(1,plan).teams,[
    {id:"H",revision:4,rubles:[101,-1235,0,...Array(10).fill(null),-26]},
  ]);
  const missing = planTeamCosts(model,2027,[other]);
  assert.equal(missing.changes.length,0);
  assert.equal(missing.skipped[0].name,"Накладные");
  assert.deepEqual(planTeamCosts(calculate(2027,{}),2027,[],company),{changes:[],skipped:[],unchanged:0});
  const positive = planTeamCosts(calculate(2027,{4:{overhead:1}}),2027,[],company);
  assert.equal(positive.changes[0].changed[4],1);
  assert.deepEqual(positive.skipped,[]);
});

test("a payroll center named Накладные cannot replace the overhead row",()=>{
  const model = calculate(2027,{1:{rows:[{name:"A",center:"Накладные",actual:-100}],overhead:-300}});
  const plan = planTeamCosts(model,2027,[],overheadTeam);
  assert.equal(plan.skipped.length,1);
  assert.equal(plan.changes.length,1);
  assert.equal(plan.changes[0].changed[1],-300);
});

test("center warnings use only exact imported months, not carried assignments or forecasts",()=>{
  const staff = (name,center) => ({name,center,actual:-100,monthly:-100});
  const slots = {
    1:{rows:[staff("A","Энергетика - управление"),staff("B","Энергетика - управление")]},
    11:{rows:[staff("A","Энергетика"),staff("B"," Энергетика ")]},
    12:{rows:[staff("A","Энергетика")]},
  };
  const team = {name:"Энергетика - управление",rubles:Array(14).fill(0)};
  const warnings = () => planTeamCosts(calculate(2026,slots),2026,[team]).skipped;
  assert.deepEqual(warnings(),[{name:"Энергетика",reason:"Нет команды с таким названием. Источник: ноябрь, декабрь 2026."}]);
  delete slots[12];
  assert.equal(warnings()[0].reason,"Нет команды с таким названием. Источник: ноябрь 2026.");
  delete slots[11];
  assert.deepEqual(warnings(),[]);
});

test("missing centers warn only for employees with a Redmine name in that specific import",()=>{
  const department = {name:"Отдел",redmine:" ",center:"",actual:-10,rate:1};
  const a = {name:"Иванов Иван",redmine:"Иван Иванов",center:"",actual:-20};
  const b = {name:"Петров Пётр",redmine:"Пётр Петров",center:"  "};
  const teams = [{name:"Без центра",rubles:Array(14).fill(0)}];
  const slots = {1:{rows:[department]},2:{rows:[{...a,redmine:null}]}};
  assert.deepEqual(planTeamCosts(calculate(2026,slots),2026,teams).skipped,[]);
  slots[4] = {rows:[department,a,b]};
  slots[7] = {rows:[a,{...b,redmine:""}]};
  const plan = planTeamCosts(calculate(2026,slots),2026,teams);
  assert.deepEqual(plan.skipped,[
    {name:a.name,reason:"Не указан центр затрат. Источник: апрель, июль 2026."},
    {name:b.name,reason:"Не указан центр затрат. Источник: апрель 2026."},
  ]);
  assert.deepEqual(teamCostPayload(9,plan),{owner:9,teams:[]});
});

test("team matching combines payroll spelling variants without clearing the team or its forecast",()=>{
  const team = {id:"T",revision:1,name:"ЗВК.NET",rubles:Array(14).fill(-500)};
  const other = {...team,id:"U",name:"Группа  разработки"};
  const slots = {
    1:{rows:[{name:"A",center:"ЗВК.Net",actual:-100,monthly:-100},
      {name:"B",center:" звк.NET ",actual:-200,monthly:-200},
      {name:"C",center:" ГРУППА\u00a0  разработки ",actual:-25,monthly:-25}]},
    3:{rows:[{name:"A",center:"ЗВК.NET",actual:-350,monthly:-150},
      {name:"C",center:"Группа разработки",actual:-75,monthly:-25}]}
  };
  const model = calculate(2027,slots);
  const plan = planTeamCosts(model,2027,[team,other]);
  assert.deepEqual(plan.skipped,[]);
  assert.equal(plan.changes.length,2);
  const changes = new Map(teamCostPayload(9,plan).teams.map(t=>[t.id,t.rubles]));
  assert.deepEqual(changes.get("T"),[null,-300,-300,...Array(10).fill(-150),null]);
  assert.deepEqual(changes.get("U"),[null,...Array(12).fill(-25),null]);
  const duplicate = {...other,id:"V",name:"группа разработки"};
  const ambiguous = planTeamCosts(model,2027,[team,other,duplicate]);
  assert.deepEqual(ambiguous.changes.map(c=>c.team.id),["T"]);
  assert.deepEqual(ambiguous.skipped.map(s=>s.reason),["Несколько команд с таким названием. Источник: январь, март 2027."]);
});

test("positive payroll corrections are published but unmatched or duplicate teams are skipped",()=>{
  const rows = ["","X","x","XX","Y","Z"].map((center,i)=>({name:"P"+i,center,actual:center==="Z"?5:-100}));
  const teams = ["Без центра","X","Y","Y","Z"].map((name,i)=>({id:String(i),revision:1,name,rubles:Array(14).fill(0)}));
  const plan = planTeamCosts(calculate(2027,{1:{rows}}),2027,teams);
  assert.deepEqual(plan.skipped.map(s=>s.name),["XX","Y"]);
  assert.ok(plan.skipped.every(item=>item.reason.endsWith("Источник: январь 2027.")));
  assert.equal(plan.changes.length,2);
  assert.equal(plan.changes[0].team.name,"X");
  assert.equal(plan.changes[0].changed[1],-200);
  assert.equal(plan.changes[1].team.name,"Z");
  assert.equal(plan.changes[1].changed[1],5);
});

test("positive November adjustment replaces the accumulated expense without losing January to October",()=>{
  const slots = {};
  for (let m=1;m<=12;m++) {
    const actual = -11338075*Math.min(m,10) + (m>=11 ? 9651032 : 0) - (m===12 ? 11338075 : 0);
    slots[m] = {rows:[{name:"A",center:"КОТ",actual}]};
  }
  const team = {id:"T",revision:1,name:"КОТ",rubles:[3268716,...Array(10).fill(0),-103729718,-11338075,0]};
  const plan = planTeamCosts(calculate(2026,slots),2026,[team]);
  assert.deepEqual(plan.skipped,[]);
  assert.deepEqual(teamCostPayload(9,plan).teams[0].rubles.slice(1,13),[...Array(10).fill(-11338075),9651032,null]);
  assert.equal(teamCostPreview(plan.changes[0]).difference,0n);
});

test("teams absent from payroll clear all months and transfers once, but not overhead or ambiguous teams",()=>{
  const team = {id:"T",revision:2,name:"Пустая",rubles:Array(14).fill(-500)};
  const staffed = {id:"S",revision:1,name:"А",rubles:Array(14).fill(0)};
  const duplicate = {...team,name:"Дубль",id:"D"};
  const overhead = {...overheadTeam,rubles:Array(14).fill(-500)};
  const model = calculate(2027,{3:{rows:[{name:"A",center:"А",actual:0}]}});
  const plan = planTeamCosts(model,2027,[staffed,team,duplicate,{...duplicate,id:"D2"}],overhead);
  assert.deepEqual(teamCostPayload(9,plan).teams,[{id:"T",revision:2,rubles:Array(14).fill(0)}]);
  assert.equal(teamCostPreview(plan.changes[0]).after,0n);
  assert.equal(plan.skipped[0].name,"Дубль");
  assert.equal(plan.unchanged,1);
  const updated = {...team,rubles:Array(14).fill(0)};
  assert.deepEqual(planTeamCosts(model,2027,[staffed,updated],overhead),{changes:[],skipped:[],unchanged:2});
  for (const slots of [{},{2:{overhead:-500}},{4:{rows:[{name:"Отдел",center:""}]}}]) {
    assert.deepEqual(planTeamCosts(calculate(2027,slots),2027,[team],overhead).changes,[]);
  }
});

test("a move clears the former team's forecast, not earlier payroll, blank salaries or missing prior months",()=>{
  const staff = (center,actual,monthly)=>({name:"A",center,actual,monthly});
  const model = calculate(2027,{
    2:{rows:[staff("X",-100,-100)]},4:{rows:[staff("Y",-300,-90)]},
    6:{rows:[staff("X",null,null)]},8:{rows:[staff("Y",-500,-80)]},
  });
  const team = {id:"T",revision:1,name:"X",rubles:Array(14).fill(-500)};
  const plan = planTeamCosts(model,2027,[team]);
  assert.deepEqual(teamCostPayload(9,plan).teams[0].rubles,[
    null,null,-100,-100,0,0,null,null,0,0,0,0,0,null,
  ]);
  assert.deepEqual([...plan.changes[0].empty],[4,5,8,9,10,11,12]);
});

test("no amount preserves the plan but an explicit zero resets a monthly cost",()=>{
  const model = calculate(2027,{11:{rows:[{name:"A",center:"X",actual:0,monthly:-15.25}]}});
  const team = {id:"T",revision:1,name:"X",rubles:Array(14).fill(-500)};
  const result = teamCostPayload(9,planTeamCosts(model,2027,[team]));
  assert.deepEqual(result.teams[0].rubles,[...Array(11).fill(null),0,-15,null]);
});

test("company АХЧ combines case variants but not different center names",()=>{
  const rows = ["АХЧ","АЧХ","ахч","АХЧ 2"].map((center,i)=>({name:"P"+i,center,actual:-100,office:1}));
  const team = {id:"office",name:"АХЧ",direction:"Компания",revision:2,rubles:Array(14).fill(0)};
  const model = calculate(2027,{1:{rows}});
  const plan = planTeamCosts(model,2027,[team]);
  assert.deepEqual(plan.skipped.map(s=>s.name),["АЧХ","АХЧ 2"].sort(new Intl.Collator("ru").compare));
  assert.equal(plan.changes.length,1);
  assert.equal(plan.changes[0].changed[1],-200);
  const duplicate = planTeamCosts(model,2027,[team,{...team,id:"other",direction:"Alpha"}]);
  assert.equal(duplicate.changes.length,0);
});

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
    assert.equal(staff.columns.length,expanded ? 233 : 34);
    const annual = staff.columns.findIndex(c=>c.key==="annual");
    const next = staff.columns.findIndex(c=>c.key==="next");
    assert.equal(staff.totals[annual],values("cost")[14]);
    assert.equal(staff.totals[5],20);
    assert.equal(staff.totals[next],-10);
    assert.equal(staff.totals[staff.columns.findIndex(c=>c.key==="cost")],-220);
    const filtered = staffReport(model.people,2027,1,expanded,"a");
    assert.equal(filtered.rows.length,1);
    assert.equal(filtered.totals[annual],-1475);
    assert.equal(filtered.totals[next],null);
  }
});

test("display rounds rubles only after addition and suppresses negative zero", () => {
  assert.equal(displayRubles(-1.5),"-2");
  assert.equal(displayRubles(-0.49),"0");
  assert.equal(displayRubles(null),"");
  const slots = {1:{rows:[{name:"A",extraYtd:1.45},{name:"B",extraYtd:1.45}]}};
  const sum = overviewReport(calculate(2027,slots),2027).rows.find(r=>r.key==="extraCost").values[1];
  assert.equal(sum,2.9);
  assert.equal(displayRubles(sum),"3");
});

test("overtime averages only employee roster months, including zero, after the last upload",()=>{
  const overtime = (name,extra,center="X")=>({name,extra,extraYtd:extra,extraNext:0,salaryNext:null,center});
  const slots = {
    1:{rows:[overtime("A",-100),overtime("B",-90),overtime("E",null)]},
    3:{rows:[overtime("A",-100,"Y"),overtime("C",-18),{...overtime("D",-7),end:"2027-04-30"},overtime("E",-6)]},
  };
  const model = calculate(2027,slots);
  const [a,b,e,c,d] = model.people;
  assert.equal(model.periods[2].extraCost,null);
  assert.equal(a.months[3].extraCost,0);
  assert.equal(a.months[4].extraCost,-50);
  assert.equal(a.months[12].extraCost,-50);
  assert.equal(b.months[4],undefined);
  assert.equal(c.months[4].extraCost,-18);
  assert.equal(e.months[4].extraCost,-3);
  assert.equal(d.months[4].extraCost,-7);
  assert.equal(d.months[5],undefined);
  assert.equal(model.periods[4].cost,null);
  assert.equal(model.periods[4].extraCost,-78);
  const summary = overviewReport(model,2027);
  assert.equal(summary.rows.find(r=>r.key==="source").values[4],"Прогноз");
  assert.equal(summary.rows.find(r=>r.key==="combined").values[5],-71);
  assert.equal(centerReport(model,2027).rows.find(r=>r[0]==="Y")[16],-100-50*9);
  const replaced = calculate(2027,{...slots,4:{rows:[overtime("A",-160)]}});
  assert.equal(replaced.periods[4].extraCost,-60);
  assert.equal(replaced.periods[5].extraCost,-160/3);
  assert.equal(calculate(2027,{1:slots[1]}).periods[2].extraCost,-190);
});

test("zero salary alerts apply to Excel totals only, not empty cells or forecasts",()=>{
  const rows = [{name:"A",paid:-5,actual:-5,monthly:0,salaryNext:null}];
  const report = overviewReport(calculate(2027,{1:{rows},2:{rows},4:{rows:[{name:"B"}]}}),2027);
  assert.deepEqual(report.zeroSalary.flatMap((zero,i)=>zero?[i]:[]),[2]);
});

for (const {key,paid,actual} of SUPPLEMENTS) {
  test(key + ": transfers count once per category, separate people and months", () => {
    const questions = [];
    const months = prepareImport(2027,{},1,[
      {name:"A",[paid]:-80,[actual]:-60},
      {name:"B",[paid]:-90,[actual]:-95},
      {name:"C",[paid]:0,[actual]:0},
      {name:"D",[paid]:null,[actual]:null},
      {name:"E",[paid]:40,[actual]:35},
    ],(kind,count,component) => {questions.push([kind,count,component.key]);return true;});
    assert.deepEqual(questions,[["previous",2,key],["next",1,key]]);
    const result = calculate(2027,months);
    const values = overviewReport(result,2027).rows.find(r=>r.key===key).values;
    assert.equal(values[0],15);
    assert.equal(values[1],-130);
    assert.equal(values[13],-5);
    const forecast = key === "extraCost" ? -130 : null;
    assert.equal(values[14],-120 + (forecast ?? 0)*11);
    assert.equal(result.people[3].months[1][key],null);
    assert.ok(values.slice(2,13).every(v=>v===forecast));
    const march = prepareImport(2027,months,3,[{name:"A",[paid]:-170,[actual]:-160}],kind => kind === "next");
    const a = calculate(2027,march).people[0];
    assert.equal(a.supplements[key].previous,20);
    assert.equal(a.supplements[key].next,-10);
    assert.equal(a.months[1][key],-80);
    assert.equal(a.months[3][key],-90);
    assert.equal(a.months[1][key]+a.months[3][key]+20-10,-160);
  });
}

test("legacy data preserves salary choices and forecasts overtime only", () => {
  const original = {1:{rows:[{name:"A",actual:-100,paid:-120,monthly:-50,extra:-10,extraYtd:-9.75,
    bonus:-12,bonusYtd:-14,premium:4,premiumYtd:7}],takePrevious:true,takeNext:false,overhead:-5}};
  const reviewed = chooseTransfers(2027,original,1,(_,n,c)=>c.key!=="premiumCost");
  assert.equal(original[1].transfers,undefined);
  assert.equal(reviewed[1].takePrevious,true);
  const model = calculate(2027,reviewed);
  const amount = key => overviewReport(model,2027).rows.find(r=>r.key===key).values;
  assert.equal(amount("cost")[0],20);
  assert.equal(amount("extraCost")[0],0.25);
  assert.equal(amount("bonusCost")[13],-2);
  assert.equal(amount("premiumCost")[13],null);
  assert.equal(amount("premiumCost")[1],7);
  assert.equal(amount("combined")[1],-120-10-12+7-5);
  assert.equal(amount("combined")[2],-60);
  assert.equal(amount("combined")[14],-100-550-9.75-14+7-5-110);
  const staff = staffReport(model.people,2027,1,true);
  for (const {key} of SUPPLEMENTS) {
    const col = staff.columns.findIndex(c=>c.key==="annual" && c.component===key);
    assert.equal(staff.totals[col],amount(key)[14]);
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

test("inclusive employment weekdays affect forecasts and FTE, never the monthly base or actuals", () => {
  const person = {name:"A", monthly:-2300, actual:-44, start:"15.02.2027",end:"2027-03-05",rate:0.5,
    center:"Центр",role:"Инженер"};
  const slots = {1:{rows:[person]},2:{hours:100}};
  const model = calculate(2027,slots);
  const [a] = model.people;
  assert.equal(a.months[1].cost,-44);
  assert.equal(a.months[2].cost,-1150);
  assert.equal(a.months[2].hourly,-23);
  assert.equal(a.months[3].cost,-500);
  assert.equal(a.months[4].cost,0);
  assert.equal(a.months[4].monthly,-2300);
  assert.deepEqual(a.calendar.slice(1,5).map(c=>c.worked),[0,10,5,0]);
  const {totals} = centerReport(model,2027);
  assert.equal(totals[14],-1694);
  assert.equal(totals[15],-1694);
  assert.equal(totals[21],-1694);
  assert.equal(totals[22],-825);
  assert.ok(Math.abs(totals[23] - (0.25 + 0.5*5/23)/12)<1e-10);
  // A later actual absorbs the gap, including the prorated February forecast.
  slots[3] = {rows:[{...person,actual:-1700}]};
  assert.equal(calculate(2027,slots).people[0].months[3].cost,-506);
});

test("empty, one-sided, weekend-only and single-day intervals", () => {
  const rows = [{},{start:"2027-03-01"},{end:"2027-01-31"},
    {start:"06.02.2027",end:"07.02.2027"},{start:"1.2.2027",end:"1.2.2027"}]
    .map((dates,i)=>({name:"A"+i,monthly:200,rate:1,...dates}));
  const {people} = calculate(2027,{1:{rows}});
  assert.deepEqual(people.map(p=>p.months[2].cost),[200,0,0,0,10]);
  assert.deepEqual(people.map(p=>p.months[3].cost),[200,200,0,0,0]);
  assert.ok(Number.isNaN(calendarDate("29.02.2027")));
  assert.equal(calendarDate("29.02.2028"),Date.UTC(2028,1,29));
});

test("rates follow the previous filled month, backfill from first and respect zero and manual overrides",async ()=>{
  const record = rate=>({name:"A",center:"X",role:"R",monthly:100,rate});
  const base = {3:{rows:[record(null)]},4:{rows:[record(0.5)]},7:{rows:[record(0)]},9:{rows:[record(1)]}};
  const read = slots=>calculate(2027,slots).people[0];
  const rates = slots=>read(slots).calendar.slice(1).map(a=>a.rate);
  assert.deepEqual(rates(base),[.5,.5,.5,.5,.5,.5,0,0,1,1,1,1]);
  assert.equal(read(base).months[8].cost,100);
  assert.equal(read(base).months[2],undefined);
  assert.equal(read({3:base[3]}).calendar[1].fte,0);
  assert.equal(read({3:base[3]}).calendar[1].rate,null);
  const update = setRate(setRate(base,5,"a",.75),7,"a",.25);
  assert.deepEqual(rates(update),[.5,.5,.5,.5,.75,.75,.25,.25,1,1,1,1]);
  assert.deepEqual(setRate(setRate(update,7,"a",null),5,"a",null),base);
  assert.throws(()=>setRate(base,1,"a",-1),RangeError);
  const key = await readKeyFile(newKeyFile());
  const months = await protect(update,key,1,2027,3);
  const restored = await reveal({months,owner:1,year:2027,revision:3,keyId:key.id},key);
  assert.deepEqual(rates(restored),rates(update));
  const staff = staffReport([read(restored)],2027,3,true);
  assert.deepEqual(staff.rows[0].filter((_,i)=>staff.columns[i].key==="rate"),rates(update));
});

test("centers split salary and transfers by assignment, pooling employee-month medians and weighted staffing",()=>{
  const jan = {name:"A",center:"X",role:"R",rate:.5,actual:100,paid:120,monthly:120,bonusYtd:500};
  const jul = {...jan,center:"Y",role:"S",rate:1,actual:840,paid:820,monthly:200};
  const b = {name:"B",center:"Y",role:"R",rate:1,actual:50,monthly:50,end:"31.01.2027"};
  const c = {name:"C",center:" x ",role:"r",rate:.25,actual:60,monthly:60,end:"31.01.2027"};
  const slots = {1:{rows:[jan,b,c],takePrevious:true,overhead:900},7:{rows:[jul],takeNext:true}};
  const model = calculate(2027,slots);
  const {roles,rows:[x,y],totals} = centerReport(model,2027);
  assert.deepEqual(roles,["R","S"]);
  assert.deepEqual(x.slice(0,4),["X",-20,180,120]);
  assert.deepEqual(x.slice(14,21),[780,780+900*(780/1930),null,null,null,null,760]);
  assert.deepEqual(y.slice(14,21),[1150,1150+900*(1150/1930),null,null,null,40,1190]);
  assert.deepEqual(x.slice(21,23),[780,120]);
  assert.deepEqual(y.slice(21,23),[50,50]);
  assert.deepEqual(y.slice(24),[1100,200,.5]);
  assert.equal(totals[20],overviewReport(model,2027).rows.find(r=>r.key==="cost").values[14]);
  assert.equal(totals[14],totals[21]+totals[24]);
  assert.equal(totals[15],2830);
  assert.equal(totals[22],120);
  assert.equal(totals[23],(.5*6+1+.25)/12);
  assert.equal(totals[26],.5);
});

test("centers take each employee's latest nonblank paid amount and its own center, once per field",()=>{
  assert.equal(new Map(SOURCE).get("bonusYtd"),"Бонусы ЕСН_год");
  const slots = {
    1:{rows:[
      {name:"A",center:"X",extra:-4,bonus:-6.25,premium:-3,bonusYtd:-900},
      {name:"B",center:"X",extra:-1,bonus:-2,premium:-2.75,office:1},
    ]},
    4:{rows:[
      {name:"A",center:"Y",extra:-10.5,bonus:null,premium:0,extraYtd:-800,premiumYtd:-700,monthly:-15},
      {name:"C",center:"Y",extra:-3,bonus:-7.5,premium:null},
    ]},
    7:{rows:[{name:"A",center:"Z",extra:null,bonusYtd:-500,premium:null,monthly:-15,end:"2027-07-31"}]},
  };
  const report = centerReport(calculate(2027,slots),2027);
  assert.deepEqual(report.rows.map(r=>[r[0],...r.slice(16,19)]),[
    ["X",-1,-8.25,-2.75],["Y",-13.5,-7.5,0],["Z",null,null,null],
  ]);
  assert.deepEqual(report.totals.slice(16,19),[-14.5,-15.75,-2.75]);
  assert.equal(report.totals[14],report.totals[20]);
  assert.equal(report.totals[15],report.totals[14]);
  slots[4].rows[0].bonus = 0;
  assert.equal(centerReport(calculate(2027,slots),2027).totals[17],-9.5);
});

test("annual overhead and АХЧ are allocated exactly once, excluding adjacent periods and bonuses",()=>{
  const rows = [
    {name:"A",center:"X",actual:-90,paid:-100},
    {name:"B",center:"Y",actual:-330,paid:-300},
    {name:"C",center:" АХЧ ",office:1,actual:-40,paid:-30,bonusYtd:-77},
    {name:"D",center:"ахч",office:"1",actual:-10},
    {name:"E",center:"Z",actual:0},
  ];
  const slots = prepareImport(2027,{1:{overhead:-6.25,previousOverhead:600},12:{overhead:-13.75,nextOverhead:-800}},1,rows,()=>true);
  const model = calculate(2027,slots);
  const report = centerReport(model,2027);
  const byName = new Map(report.rows.map(r=>[r[0],r]));
  assert.deepEqual(report.titles.slice(13),["Декабрь","Итого на зарплату","Итого с накладными",
    "Дежурства и переработки","Бонусы","Премии","2028","Итого на зарплату"]);
  assert.equal(byName.size,4);
  assert.deepEqual(byName.get("АХЧ").slice(14,21),[-40,0,null,null,null,-10,-50]);
  assert.equal(byName.get("X")[15],-115);
  assert.equal(byName.get("Y")[15],-345);
  assert.equal(byName.get("Z")[15],0);
  assert.equal(report.totals[20],-470);
  assert.equal(report.totals[15],-460);
  assert.equal(report.rows.reduce((sum,r)=>sum+r[15],0),report.totals[15]);
  assert.equal(report.unallocated,0);
  model.periods[6].overhead = -1;
  assert.equal(centerReport(model,2027).rows.find(r=>r[0]==="X")[15],-115.25);
});

test("the employee flag splits mixed centers independently of their names and roles",()=>{
  const rows = [
    {name:"A",center:"X",role:"R",office:" 1 ",actual:-25},
    {name:"B",center:"X",role:"R",office:0,actual:-50},
    {name:"C",center:"X",role:"R",office:2,actual:-25},
    {name:"D",center:"АХЧ",role:"R",office:"",actual:-25},
    {name:"E",center:"Y",role:"R",office:"1,0",actual:-25},
  ];
  const report = centerReport(calculate(2027,{1:{rows,overhead:-10}}),2027);
  const byName = new Map(report.rows.map(r=>[r[0],r]));
  assert.deepEqual(byName.get("X").slice(14,22),[-100,-120,null,null,null,null,-100,-100]);
  assert.deepEqual(byName.get("АХЧ").slice(14,16),[-25,-40]);
  assert.deepEqual(byName.get("Y").slice(14,16),[-25,0]);
  assert.equal(report.totals[15],-160);
  assert.equal(report.totals[21],-150);
});

test("the monthly flag applies to subsequent forecasts until a new import and never changes earlier months",()=>{
  const a = {name:"A",center:"X",office:"1",actual:-30,monthly:-30};
  const b = {name:"B",center:"Y",actual:-10,monthly:-10};
  const slots = {9:{rows:[a,b]},12:{overhead:-20}};
  const prior = centerReport(calculate(2027,slots),2027);
  assert.deepEqual(prior.rows.map(r=>r[15]),[0,-180]);
  slots[11] = {rows:[{...a,office:"",actual:-90},{...b,actual:-30}]};
  const model = calculate(2027,slots);
  assert.deepEqual(model.people[0].months.slice(9).map(m=>m.office),["1","1","",""]);
  const report = centerReport(model,2027);
  assert.deepEqual(report.rows.map(r=>r[14]),[-120,-40]);
  assert.deepEqual(report.rows.map(r=>r[15]),[-108,-72]);
  assert.equal(report.totals[15],-180);
  assert.equal(report.unallocated,0);
});

test("zero allocation base preserves the undistributed amount without assigning costs to flagged staff",()=>{
  const model = calculate(2027,{1:{overhead:-20,rows:[
    {name:"office",center:"Y",office:1,actual:-100},
    {name:"staff",center:"X",actual:0},
  ]}});
  const report = centerReport(model,2027);
  assert.deepEqual(report.rows.map(r=>r[15]),[0,0]);
  assert.equal(report.totals[15],0);
  assert.equal(report.unallocated,-120);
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
