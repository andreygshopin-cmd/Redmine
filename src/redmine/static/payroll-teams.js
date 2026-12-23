import {MONTHS} from "./payroll-model.js";
import {CENTER_COLUMNS, centerReport, overheadPeriods} from "./payroll-report.js";

// Model costs have six decimal places in millions of rubles. Round only
// after summing each center and period, to the nearest whole ruble.
function rubles(value) {
  if (value == null) return null;
  return Math.abs(value) < 0.5 ? 0 : Math.sign(value) * Math.round(Math.abs(value));
}

export function planTeamCosts(model, year, teams, overheadTeam) {
  const index = new Map();
  for (const team of teams) {
    if (!index.has(team.name)) index.set(team.name,[]);
    index.get(team.name).push(team);
  }
  const changes = [], skipped = [];
  let unchanged = 0;
  function propose(team,values) {
    const {name} = team;
    const amounts = values.map(rubles);
    if (amounts.every(value => value === null)) {
      skipped.push({name,reason:"Нет сумм за год"});
      return;
    }
    if (amounts.some(value => value !== null && (!Number.isSafeInteger(value) || Math.abs(value) > 1e15))) {
      skipped.push({name,reason:"Сумма вне допустимого диапазона модели"});
      return;
    }
    if (amounts.slice(1,13).some(value => value > 0)) {
      skipped.push({name,reason:"В одном из месяцев затраты положительные"});
      return;
    }
    const changed = amounts.map((value,j) => value === team.rubles[j] ? null : value);
    if (changed.every(value => value === null)) {
      unchanged++;
      return;
    }
    changes.push({team,changed});
  }
  const {rows,centerNames} = centerReport(model,year,{exactNames:true});
  for (const [i,row] of rows.entries()) {
    const name = centerNames[i];
    const candidates = index.get(name) ?? [];
    if (!name || candidates.length !== 1) {
      skipped.push({name:row[0], reason:!name ? "Не указан центр затрат" :
        candidates.length ? "Несколько команд с таким названием" : "Нет команды с таким названием"});
      continue;
    }
    propose(candidates[0],[...row.slice(1,CENTER_COLUMNS.annual),row[CENTER_COLUMNS.next]]);
  }
  const overhead = overheadPeriods(model.periods);
  if (overhead.some(value => value != null)) {
    if (overheadTeam) propose(overheadTeam,overhead);
    else skipped.push({name:"Накладные",reason:"В «Компании» нет команды «Накладные» за выбранный год"});
  }
  return {changes,skipped,unchanged};
}

// Do not send employee records, unmatched center names or the source workbook.
export function teamCostPayload(owner, plan) {
  return {owner, teams:plan.changes.map(({team,changed}) => ({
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

function appendAmounts(tr,{before,after,difference}) {
  append(tr,"td",money.format(before));
  append(tr,"td",money.format(after));
  append(tr,"td",signedMoney.format(difference)).className = "difference";
}

export function showTeamPlan(plan,year) {
  const {changes,skipped,unchanged} = plan;
  const $ = id => document.getElementById(id);
  const labels = [String(year-1),...MONTHS,String(year+1)];
  $("teamTitle").textContent = changes.length
    ? `Заполнить затраты команд в «Модели года» за ${year} год?`
    : `Затраты команд за ${year} год без изменений`;
  $("teamSummary").textContent = `К обновлению — ${changes.length} · Без изменений — ${unchanged} · Пропущено — ${skipped.length}`;
  const body = $("teamPreview");
  body.replaceChildren();
  for (const change of changes) {
    const {team} = change;
    const preview = teamCostPreview(change);
    const tr = body.insertRow();
    const toggle = append(append(tr,"th"),"button",team.name);
    toggle.type = "button";
    toggle.setAttribute("aria-expanded","false");
    append(tr,"td",team.direction);
    appendAmounts(tr,preview);
    const rows = preview.periods.map(period => {
      const row = body.insertRow();
      row.className = "team-period";
      row.hidden = true;
      append(row,"th",labels[period.index]).colSpan = 2;
      appendAmounts(row,period);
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
  $("teamPublish").hidden = $("teamDisclosure").hidden = !changes.length;
  $("teamSkip").textContent = changes.length ? "Не заполнять" : "Закрыть";
  $("teamDialog").showModal();
  $("teamBody").scrollTop = 0;
  $("teamSkip").focus();
}
