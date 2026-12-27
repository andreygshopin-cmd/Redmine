import {MONTHS, SUPPLEMENTS, TEXT_FIELDS, normalize} from "./payroll-model.js";
import {CENTER_COLUMNS, centerReport, overviewReport, ROLE_LABELS, staffReport} from "./payroll-report.js";

const $ = id => document.getElementById(id);
const numbers = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:0});
const rate = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:4});
const headcount = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:1});
export const displayRubles = x => x == null ? "" : numbers.format(Math.abs(x) < 0.5 ? 0 : x);
const compactRubles = value => displayRubles(value).replaceAll("\u00a0","\u202f");
const calculated = new Set(["cost","hourly","previous","next",...SUPPLEMENTS.map(item=>item.key)]);

function cell(row, tag, value, css = "") {
  const node = document.createElement(tag);
  node.className = css;
  node.textContent = value ?? "";
  row.append(node);
  return node;
}

function monthButton(node, m, selected, title) {
  const button = cell(node, "button", title);
  button.dataset.month = m;
  button.setAttribute("aria-pressed", String(m === selected));
  button.title = "Открыть показатели за месяц";
}

export function overview(model, year, selected) {
  const {titles,rows,zeroSalary} = overviewReport(model, year);
  const table = $("overview");
  // Keep the editable cells and the tab order intact as totals change.
  if (!table.tHead) {
    const header = table.createTHead().insertRow();
    cell(header, "th", "Период");
    titles.forEach((title,i) => {
      const th = cell(header, "th", "");
      if (i > 0 && i < 13) {
        monthButton(th,i,selected,title);
        const button = th.firstElementChild;
        button.setAttribute("aria-label",title);
        button.dataset.short = title.slice(0,3);
      }
      else th.textContent = title;
    });
    const body = table.createTBody();
    for (const {key,label} of rows) {
      const row = body.insertRow();
      row.className = key;
      cell(row,"th",label);
      titles.forEach((title,i) => {
        const td = cell(row,"td","");
        td.dataset.periodLabel = title;
        if ((key === "overhead" && i < 14) || (key === "hours" && i > 0 && i < 13)) {
          const field = document.createElement("input");
          field.size = 7;
          field.inputMode = "decimal";
          field.autocomplete = "off";
          field.placeholder = "—";
          if (key === "hours") field.dataset.hoursMonth = i;
          else field.dataset.period = i;
          field.setAttribute("aria-label", `${label} · ${title}`);
          td.append(field);
        }
      });
    }
  }
  titles.forEach((_,i) => {
    const th = table.tHead.rows[0].cells[i+1];
    th.classList.toggle("current", i === selected);
    th.firstElementChild?.setAttribute("aria-pressed", String(i === selected));
  });
  rows.forEach(({key,values},r) => {
    values.forEach((value,i) => {
      const td = table.tBodies[0].rows[r].cells[i+1];
      td.classList.toggle("current", i === selected);
      const warning = !!zeroSalary[i] && (key === "source" || key === "cost");
      td.classList.toggle("zero-salary", warning);
      const field = td.firstElementChild;
      if (field) {
        if (document.activeElement !== field && !field.hasAttribute("aria-invalid")) {
          field.value = key === "hours" ? rate.format(value) : compactRubles(value);
          field.title = key === "hours" ? field.value : displayRubles(value);
        }
      } else if (key === "source") {
        td.textContent = value || "—";
        td.classList.toggle("actual",value === "Excel");
      } else {
        const label = key === "hours" && value != null ? rate.format(value) : compactRubles(value);
        const pending = i > 0 && i < 13 && !model.periods[i].imported && value == null && SUPPLEMENTS.some(s=>s.key===key);
        td.textContent = pending ? "" : label || "—";
        td.title = label;
      }
      if (key === "source" || warning) td.title = warning ? "Сумма зарплат за загруженный месяц равна нулю" : "";
    });
  });
}

export function centers(model, year, {overheadOnly=false} = {}) {
  const {titles,annualTitle,transferTitle,roles,rows,totals,unallocated} = centerReport(model,year);
  const table = $("centers"), select = $("centerJump");
  function fitAmount(td,value) {
    td.classList.toggle("large-amount",Math.round(Math.abs(value)) >= 100000000);
  }
  const warning = $("allocationWarning");
  warning.hidden = !unallocated;
  warning.textContent = unallocated
    ? "Не распределено " + displayRubles(unallocated) + " ₽. Сумма годовых зарплат центров без АХЧ равна нулю."
    : "";
  if (overheadOnly) {
    // Keep the current role, scroll position and all other cells while typing.
    const index = CENTER_COLUMNS.allocated;
    function update(row,values) {
      const td = row.cells[index];
      td.textContent = compactRubles(values[index]);
      fitAmount(td,values[index]);
    }
    rows.forEach((values,r) => update(table.tBodies[0].rows[r],values));
    if (table.tFoot) update(table.tFoot.rows[0],totals);
    return;
  }
  const previous = select.selectedIndex > 0 ? select.selectedOptions[0].textContent : null;
  select.replaceChildren(new Option("Перейти к роли…",""));
  table.replaceChildren();
  $("centersPanel").hidden = !rows.length;
  $("centerCount").textContent = rows.length;
  if (!rows.length) return;
  const head = table.createTHead();
  const groups = head.insertRow(), labels = head.insertRow();
  function single(i) {
    const th = cell(groups,"th",titles[i],style(i));
    th.rowSpan = 2;
    th.scope = "col";
  }
  function group(title, columns, start, css = "") {
    const th = cell(groups,"th",title,css);
    th.colSpan = columns.length;
    th.scope = "colgroup";
    for (const [j,label] of columns.entries()) {
      cell(labels,"th",label,style(start+j)).scope = "col";
    }
    return th;
  }
  single(0);
  single(1);
  const {annual,next} = CENTER_COLUMNS;
  group(`Затраты на зарплату · ${year} год, ₽`,titles.slice(2,annual),2,"boundary");
  group(annualTitle,titles.slice(annual,next),annual,"year-totals boundary").id = "center-annual";
  group(transferTitle,titles.slice(next),next,"boundary");
  roles.forEach((role,i) => {
    const th = group(role,ROLE_LABELS,titles.length+i*ROLE_LABELS.length,"role boundary");
    th.id = "center-role-" + i;
    select.add(new Option(role,th.id,false,role === previous));
  });
  function style(i) {
    if (!i) return "pinned";
    if (i === CENTER_COLUMNS.annual || i === CENTER_COLUMNS.salary) return "annual boundary";
    if (i === CENTER_COLUMNS.allocated) return "allocated boundary";
    if (i === CENTER_COLUMNS.extra) return "supplement extra boundary";
    if (i === CENTER_COLUMNS.bonus || i === CENTER_COLUMNS.premium) return "supplement";
    if (i === 2 || i === CENTER_COLUMNS.next) return "boundary";
    if (i >= titles.length) return (i-titles.length)%ROLE_LABELS.length === 0 ? "role-metric boundary" : "role-metric";
    return "";
  }
  function fill(row,values) {
    values.forEach((value,i) => {
      const count = i >= titles.length && (i-titles.length)%ROLE_LABELS.length === 2;
      const label = !i ? value : count && value != null ? headcount.format(value) : compactRubles(value);
      const td = cell(row,i ? "td" : "th",label,style(i));
      if (i >= 2 && i < annual && value >= 0.5) td.classList.add("positive-cost");
      if (i > 0 && i < titles.length) fitAmount(td,value);
    });
  }
  const body = table.createTBody();
  for (const values of rows) fill(body.insertRow(),values);
  fill(table.createTFoot().insertRow(),totals);
}

export function jumpToCenterColumn(id) {
  const grid = $("centerGrid");
  if (!id) grid.scrollLeft = 0;
  else grid.scrollLeft += $(id).getBoundingClientRect().left -
    grid.querySelector(".pinned").getBoundingClientRect().right;
}

function rateButton(td,person,month) {
  const {rateMonth,override,rate:value} = person.calendar[month];
  const button = cell(td,"button",value == null ? "—" : rate.format(value),"rate-edit");
  button.dataset.rateMonth = month;
  button.dataset.id = person.id;
  const origin = override ? "Ручная правка" : rateMonth ? "Ставка за " + MONTHS[rateMonth-1].toLowerCase() : "Ставка не задана";
  button.title = origin + ". Нажмите, чтобы изменить ставку за " + MONTHS[month-1].toLowerCase();
  button.setAttribute("aria-label",`Ставка · ${person.calendar[month].source.name} · ${MONTHS[month-1]} · ${button.textContent}`);
  if (rateMonth !== month) button.classList.add("inherited");
}

export function employees(people, year, selected) {
  const table = $("employees");
  const query = normalize($("search").value);
  const expanded = $("expand").checked;
  const {groups,columns,rows,totals,employees:visible,departments} = staffReport(people,year,selected,expanded,query);
  const layout = `${selected}:${expanded}:${groups.map(group=>group.fields.length).join(",")}`;
  if (!table.tHead || table.dataset.layout !== layout) {
    const head = document.createElement("thead");
    const titles = head.insertRow(), labels = head.insertRow();
    const pinned = cell(titles,"th","ФИО","pinned");
    pinned.rowSpan = 2;
    pinned.scope = "col";
    for (const [i,{title,fields,month}] of groups.entries()) {
      const th = cell(titles,"th","",month === selected ? "selected" : "");
      th.colSpan = fields.length - (i === 0 ? 1 : 0);
      th.scope = "colgroup";
      if (month) {
        th.id = "period-" + month;
        monthButton(th,month,selected,title);
      } else th.textContent = title;
    }
    table.replaceChildren(head);
    table.dataset.layout = layout;
    for (const col of columns.slice(1)) cell(labels,"th",col.label,columnStyle(col)).scope = "col";
  }
  function columnStyle({key,month,boundary}) {
    if (key === "name") return "pinned text";
    return [
      TEXT_FIELDS.has(key) ? "text" : "",
      key === "annual" ? "annual" : calculated.has(key) ? "calc" : month === selected ? "active" : "",
      boundary ? "boundary" : "",
    ].join(" ").trim();
  }
  const styles = columns.map(columnStyle);
  function fill(row, values, person) {
    values.forEach((value,i) => {
      const {key,month} = columns[i];
      if (person && key === "rate") {
        return rateButton(cell(row,"td","",styles[i]),person,month);
      }
      const text = TEXT_FIELDS.has(key) ? value : key === "rate" && value != null ? rate.format(value) : displayRubles(value);
      const td = cell(row, i === 0 ? "th" : "td", text, styles[i]);
      if (person && key === "cost" && value != null && !person.history[month]) {
        const {worked,days} = person.calendar[month];
        td.title = `Прогноз · рабочих дней в периоде работы ${worked} из ${days}`;
      }
      if (person && key === "extraCost" && value != null && !person.history[month]) {
        td.title = "Прогноз: среднее за загруженные месяцы сотрудника";
      }
    });
  }
  const body = document.createElement("tbody");
  rows.forEach((values,i) => {
    const row = body.insertRow();
    fill(row,values,visible[i]);
    if (departments[i]) row.cells[0].classList.add("department");
  });
  const foot = document.createElement("tfoot");
  fill(foot.insertRow(),totals);
  table.tBodies[0]?.remove();
  table.tFoot?.remove();
  table.append(body,foot);
  $("count").textContent = query ? `${rows.length} из ${people.length}` : people.length;
  $("gridWrap").hidden = !rows.length;
  $("empty").hidden = !!rows.length;
  $("empty").textContent = query ? "По вашему запросу никого не нашли." : "Выберите месяц и нажмите «Импорт из Excel».";
  positionGrid();
}

export function jumpTo(month) {
  const grid = $("grid");
  if ($("gridWrap").hidden) return;
  if (!month) grid.scrollLeft = 0;
  else if (month === 13) grid.scrollLeft = grid.scrollWidth;
  else {
    const pinned = grid.querySelector(".pinned").getBoundingClientRect();
    grid.scrollLeft += $("period-" + month).getBoundingClientRect().left - pinned.right;
  }
}

// Horizontal scrolling creates a separate CSS sticky container. Keep the two
// header rows and totals inside the same table, aligned to the page viewport.
function positionGrid() {
  const table = $("employees");
  if (!table.tHead || $("gridWrap").hidden) return;
  const rect = table.getBoundingClientRect();
  const head = table.tHead.offsetHeight, foot = table.tFoot.offsetHeight;
  const travel = Math.max(0,rect.height - head - foot);
  const top = Math.min(travel, Math.max(0,-rect.top));
  const bottom = Math.max(top-travel, Math.min(0,window.innerHeight - $("rail").offsetHeight - rect.bottom));
  table.tHead.style.transform = `translateY(${top}px)`;
  table.tFoot.style.transform = `translateY(${bottom}px)`;
}

export function installGrid() {
  const grid = $("grid"), rail = $("rail");
  grid.onscroll = () => { if (rail.scrollLeft !== grid.scrollLeft) rail.scrollLeft = grid.scrollLeft; };
  rail.onscroll = () => { if (grid.scrollLeft !== rail.scrollLeft) grid.scrollLeft = rail.scrollLeft; };
  function resize() {
    rail.firstElementChild.style.width = grid.scrollWidth + "px";
    rail.scrollLeft = grid.scrollLeft;
    positionGrid();
  }
  const observer = new ResizeObserver(resize);
  for (const id of ["employees","grid","settings","centersPanel","workspace"]) observer.observe($(id));
  window.addEventListener("resize", resize);
  window.addEventListener("scroll", positionGrid, {passive:true});
}
