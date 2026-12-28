import {MONTHS, normalize} from "./payroll-model.js";
import {CENTER_COLUMNS, centerReport, overheadPeriods, overviewReport} from "./payroll-report.js";

// Model costs have six decimal places in millions of rubles. Round only
// after summing each center and period, to the nearest whole ruble.
function rubles(value) {
  if (value == null) return null;
  return Math.abs(value) < 0.5 ? 0 : Math.sign(value) * Math.round(Math.abs(value));
}

function transferCheck(model, source) {
  const names = new Map(), users = new Map();
  const centers = new Map(Object.entries(source.centers));
  for (const person of model.people) {
    for (const [month,entry] of person.months.entries()) {
      const name = normalize(entry?.redmine);
      if (!name || !model.periods[month]?.imported) continue;
      const key = month+":"+name;
      names.set(key,names.has(key) ? null : entry);
    }
  }
  for (const row of source.rows) {
    const key = row.month+":"+normalize(row.user);
    if (!users.has(key)) users.set(key,new Set());
    users.get(key).add(row.user_id);
  }
  return ({month,user,destination,hours,problem}) => {
    if (!model.periods[month]?.imported) return {missing:true,reason:"Нет импорта зарплат за месяц."};
    if (!destination) return {reason:"Нет однозначной привязки к направлению: "+problem};
    const key = month+":"+normalize(user);
    const entry = names.get(key);
    if (entry === undefined) return {reason:"Нет сотрудника в зарплатах: "+user};
    if (!entry || users.get(key).size > 1) return {reason:"Неоднозначное ФИО: "+user};
    const originCenter = normalize(entry.center);
    const origin = centers.get(originCenter);
    if (!origin) return {reason:"Не определено направление сотрудника: "+user+" ("+(entry.center || "нет центра")+")"};
    if (origin === destination) return {internal:true};
    if (!Number.isFinite(entry.hourly) || !entry.hourly || !(Number(hours)>0))
      return {reason:"Проверьте часы и стоимость часа: "+user};
    const amount = rubles(Math.abs(entry.hourly)*Number(hours));
    if (!Number.isSafeInteger(amount) || amount>1e15) return {reason:"Недопустимая сумма: "+user};
    return {origin,originCenter,amount};
  };
}

// Keep only explanations, never the decrypted payroll or rates, on the hours page.
export function payrollExclusions(model, report) {
  const rows = [];
  for (const item of report.items) {
    if (normalize(item.center) === "<центр затрат сотрудника>") continue;
    for (const [period,hours] of Object.entries(item.monthly_hours || {})) {
      if (Number(hours)) rows.push({item,month:Number(period),hours,user:item.user,user_id:item.user_id,
        destination:report.destinations[normalize(item.center)]});
    }
  }
  const check = transferCheck(model,{rows,centers:report.destinations});
  const exclusions = new Map();
  for (const row of rows) {
    if (row.item.reason) continue;
    const {reason} = check(row);
    if (!reason) continue;
    if (!exclusions.has(row.item)) exclusions.set(row.item,new Map());
    const groups = exclusions.get(row.item);
    if (!groups.has(reason)) groups.set(reason,{hours:0,months:[]});
    const group = groups.get(reason);
    group.hours += Number(row.hours);
    group.months.push(MONTHS[row.month-1]);
  }
  return exclusions;
}

export function planTransfers(model, source, plan) {
  if (source.warning) {
    plan.transferSummary = source.warning + " Переносы между направлениями не изменятся.";
    return;
  }
  const check = transferCheck(model,source);
  const months = new Set(), missingPayroll = new Set(), lines = [], amounts = new Map();
  const warnings = new Set(), incomplete = new Set();
  function add(direction,role,month,value) {
    const key = direction+":"+role;
    if (!amounts.has(key)) amounts.set(key,Array(14).fill(0));
    amounts.get(key)[month] += value;
  }
  for (const [index,row] of source.rows.entries()) {
    const {month,destination} = row;
    const {missing,internal,reason,origin,originCenter,amount} = check(row);
    if (missing) { missingPayroll.add(month); continue; }
    if (internal) { months.add(month); continue; }
    if (reason) {
      incomplete.add(month);
      warnings.add(`${MONTHS[month-1]}: ${reason}`);
      continue;
    }
    months.add(month);
    lines.push({row:index,origin,origin_center:originCenter,rubles:amount});
    add(origin,"staff_given",month,amount);
    add(destination,"staff_received",month,-amount);
  }
  for (const reason of warnings) plan.skipped.push({name:"Redmine",reason});
  const periods = [...months].sort((a,b)=>a-b);
  const date = source.day.split("-").reverse().join(".");
  const missing = [...missingPayroll].sort((a,b)=>a-b).map(m=>MONTHS[m-1]);
  const notice = missing.length
    ? ` Есть часы Redmine, но нет импорта зарплат: ${missing.join(", ")}. Переносы за эти месяцы не изменятся.`
    : "";
  if (!periods.length) {
    plan.transferSummary = `Redmine на ${date}: нет сопоставленных списаний за загруженные месяцы.${notice || " Переносы не изменятся."}`;
    return;
  }
  for (const team of source.teams) {
    const values = amounts.get(team.direction_id+":"+team.role);
    const changed = team.rubles.map((old,m)=>{
      const amount = values?.[m] ?? 0;
      return months.has(m) && amount !== old ? amount : null;
    });
    if (changed.some(v=>v!==null)) plan.changes.push({team,changed,transfer:true});
  }
  // Details may change even if the total for the month stays the same.
  let replacementNotice = "";
  if (lines.length || plan.changes.some(c=>c.transfer)) {
    plan.transfers = {token:source.token,months:periods,lines};
    const replaced = periods.filter(m=>incomplete.has(m) && source.teams.some(t=>t.rubles[m] !== 0))
      .map(m=>MONTHS[m-1]);
    if (replaced.length) replacementNotice = ` Неполный расчёт заменит сохранённые суммы за месяцы: ${replaced.join(", ")}.`;
  }
  plan.transferSummary = `Redmine на ${date}. Пересчёт: ${periods.map(m=>MONTHS[m-1]).join(", ")}. ${
    plan.transfers ? "Суммы и расшифровки за эти месяцы будут заменены." : "Нет межнаправленческих списаний."}${
    replacementNotice || (warnings.size ? " Внимание: расчёт неполный." : "")}${warnings.size ? " Проверьте пропуски ниже." : ""}${notice}`;
}

const costKeys = {duty:"extraCost",bonuses:"bonusCost",premium:"premiumCost"};

export function planTeamCosts(model, year, teams, overheadTeam, source, company) {
  const index = new Map();
  for (const team of teams) {
    if (!index.has(team.name)) index.set(team.name,[]);
    index.get(team.name).push(team);
  }
  const changes = [], skipped = [];
  let unchanged = 0;
  function skip(name,reason,months) {
    if (months?.size) {
      const labels = MONTHS.filter((_,i)=>months.has(i+1)).join(", ").toLowerCase();
      reason += `. Источник: ${labels} ${year}.`;
    }
    skipped.push({name,reason});
  }
  // Calendar assignments carry forward into forecasts. Only imported rows identify source months.
  const sourceMonths = new Map();
  for (const {history} of model.people) {
    const missing = new Set();
    let employee;
    history.forEach((row,month) => {
      if (!row) return;
      const center = (row.center ?? "").trim();
      if (!center) {
        if (normalize(row.redmine)) {
          employee = row.name?.trim() || row.redmine.trim();
          missing.add(month);
        }
        return;
      }
      if (!sourceMonths.has(center)) sourceMonths.set(center,new Set());
      sourceMonths.get(center).add(month);
    });
    if (missing.size) skip(employee,"Не указан центр затрат",missing);
  }
  // Each payroll import replaces the full roster until the next import.
  let latest = 0;
  const rosterMonth = model.periods.map((period,m)=>{
    if (period.imported) latest = m;
    return latest;
  });
  function propose(team,values,months,empty=new Set()) {
    const {name} = team;
    const amounts = values.map(rubles);
    if (amounts.every(value => value === null)) {
      skip(name,"Нет сумм за год",months);
      return;
    }
    if (amounts.some(value => value !== null && (!Number.isSafeInteger(value) || Math.abs(value) > 1e15))) {
      skip(name,"Сумма вне допустимого диапазона модели",months);
      return;
    }
    const changed = amounts.map((value,j) => value === team.rubles[j] ? null : value);
    if (changed.every(value => value === null)) {
      unchanged++;
      return;
    }
    changes.push({team,changed,empty});
  }
  const {rows,centerNames} = centerReport(model,year,{exactNames:true});
  for (const [i,row] of rows.entries()) {
    const name = centerNames[i];
    if (!name) continue;
    const candidates = index.get(name) ?? [];
    if (candidates.length !== 1) {
      const reason = candidates.length ? "Несколько команд с таким названием" : "Нет команды с таким названием";
      skip(row[0],reason,sourceMonths.get(name));
      continue;
    }
    const months = sourceMonths.get(name);
    const values = [...row.slice(1,CENTER_COLUMNS.annual),row[CENTER_COLUMNS.next]];
    const empty = new Set();
    for (let m=1;m<=12;m++) {
      if (values[m] == null && rosterMonth[m] && !months.has(rosterMonth[m])) {
        values[m] = 0;
        empty.add(m);
      }
    }
    propose(candidates[0],values,months,empty);
  }
  // A team missing for the entire year has no row in the salary report.
  if (sourceMonths.size) {
    for (const [name,candidates] of index) {
      if (sourceMonths.has(name)) continue;
      if (candidates.length > 1) {
        skip(name,"Несколько команд с таким названием");
        continue;
      }
      const zeros = candidates[0].rubles.map(()=>0);
      propose(candidates[0],zeros,null,new Set(zeros.keys()));
    }
  }
  const overhead = overheadPeriods(model.periods);
  if (overhead.some(value => value != null)) {
    if (overheadTeam) propose(overheadTeam,overhead);
    else skipped.push({name:"Накладные",reason:"В «Компании» нет команды «Накладные» за выбранный год"});
  }
  const plan = {changes,skipped,unchanged};
  if (company && model.periods.some(p=>p.imported)) {
    const annual = overviewReport(model,year).rows;
    const totals = {id:company.id,revision:company.revision};
    for (const [key,field] of Object.entries(costKeys)) {
      totals[key] = rubles(annual.find(row=>row.key===field).values.at(-1));
    }
    if (Object.keys(costKeys).some(key=>totals[key] !== (company[key] ?? null))) plan.companyCosts = totals;
  }
  if (source) planTransfers(model,source,plan);
  return plan;
}

// Do not send employee records, unmatched center names or the source workbook.
export function teamCostPayload(owner, plan) {
  return {owner, ...(plan.transfers ? {transfers:plan.transfers} : {}),
    ...(plan.companyCosts ? {company_costs:plan.companyCosts} : {}),
    teams:plan.changes.filter(c=>!c.transfer).map(({team,changed}) => ({
    id:team.id, revision:team.revision, rubles:changed,
  }))};
}

export function teamCostPreview({team,changed}) {
  // Fourteen valid ruble amounts can add up to more than Number.MAX_SAFE_INTEGER.
  let before = 0n, after = 0n;
  const periods = [];
  team.rubles.forEach((amount,index) => {
    const old = BigInt(amount);
    const next = BigInt(changed[index] ?? amount);
    before += old;
    after += next;
    if (old !== next) periods.push({index,before:old,after:next,difference:next-old});
  });
  return {before,after,difference:after-before,periods};
}

const money = new Intl.NumberFormat("ru-RU");
const signedMoney = new Intl.NumberFormat("ru-RU",{signDisplay:"exceptZero"});
function append(parent,tag,text) {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  parent.append(node);
  return node;
}

function appendAmounts(tr,{before,after,difference},highlight=false) {
  for (const value of [before,after]) {
    const cell = append(tr,"td",money.format(value));
    if (highlight && value > 0) cell.classList.add("positive-cost");
  }
  append(tr,"td",signedMoney.format(difference)).className = "difference";
}

export function showTeamPlan(plan,year) {
  const {changes,skipped,unchanged} = plan;
  const $ = id => document.getElementById(id);
  const labels = [String(year-1),...MONTHS,String(year+1)];
  const publish = changes.length || plan.transfers || plan.companyCosts;
  $("companyCostSummary").hidden = !plan.companyCosts;
  if (plan.companyCosts) {
    const show = key => plan.companyCosts[key] == null ? "нет данных" : money.format(plan.companyCosts[key])+" ₽";
    $("companyCostSummary").textContent = "Итого по году для решений: дежурства и переработки — "+show("duty")+
      ", бонусы — "+show("bonuses")+", премии — "+show("premium")+".";
  }
  $("transferSummary").hidden = !plan.transferSummary;
  $("transferSummary").textContent = plan.transferSummary || "";
  $("teamTitle").textContent = publish
    ? `Заполнить затраты команд в «Модели года» за ${year} год?`
    : `Затраты команд за ${year} год без изменений`;
  $("teamSummary").textContent = `К обновлению — ${changes.length} · Без изменений — ${unchanged} · Пропущено — ${skipped.length}`;
  const body = $("teamPreview");
  body.replaceChildren();
  for (const change of changes) {
    const {team} = change;
    const preview = teamCostPreview(change);
    const salaryMonth = period => !change.transfer && period.index >= 1 && period.index <= 12;
    const expanded = preview.periods.some(period => salaryMonth(period) && period.after > 0);
    const tr = body.insertRow();
    const toggle = append(append(tr,"th"),"button",team.name);
    toggle.type = "button";
    toggle.setAttribute("aria-expanded",String(expanded));
    if (change.empty?.size === 14) append(toggle.parentElement,"small","Нет сотрудников");
    append(tr,"td",team.direction);
    appendAmounts(tr,preview);
    const rows = preview.periods.map(period => {
      const row = body.insertRow();
      row.className = "team-period";
      row.hidden = !expanded;
      const label = labels[period.index] + (change.empty?.has(period.index) ? " · нет сотрудников" : "");
      append(row,"th",label).colSpan = 2;
      appendAmounts(row,period,salaryMonth(period));
      return row;
    });
    toggle.onclick = () => {
      const expand = toggle.getAttribute("aria-expanded") !== "true";
      toggle.setAttribute("aria-expanded",String(expand));
      for (const row of rows) row.hidden = !expand;
    };
  }
  $("teamTable").hidden = !changes.length;
  $("teamSkipped").replaceChildren();
  for (const {name,reason} of skipped) append($("teamSkipped"),"li",`${name} — ${reason}`);
  $("teamSkipped").hidden = !skipped.length;
  $("teamPublish").hidden = $("teamDisclosure").hidden = !publish;
  $("teamSkip").textContent = publish ? "Не заполнять" : "Закрыть";
  $("teamDialog").showModal();
  $("teamBody").scrollTop = 0;
  $("teamSkip").focus();
}
