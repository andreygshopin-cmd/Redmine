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

const money = new Intl.NumberFormat("ru-RU");
function append(parent,tag,text) {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  parent.append(node);
  return node;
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
  for (const {team,changed} of changes) {
    const tr = body.insertRow();
    const details = append(append(tr,"th"),"details");
    append(details,"summary",team.name);
    const before = team.rubles.reduce((sum,value)=>sum+value,0);
    let after = before;
    changed.forEach((value,i) => {
      if (value === null) return;
      after += value - team.rubles[i];
      append(details,"div",`${labels[i]} · ${money.format(team.rubles[i])} → ${money.format(value)}`);
    });
    append(tr,"td",team.direction);
    append(tr,"td",money.format(before));
    append(tr,"td",money.format(after));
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
