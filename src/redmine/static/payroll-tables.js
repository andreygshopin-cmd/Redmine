import {SUPPLEMENTS, TEXT_FIELDS, normalize} from "./payroll-model.js";
import {overviewReport, staffReport} from "./payroll-report.js";

const $ = id => document.getElementById(id);
const numbers = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:0});
const rate = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:4});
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
  const {titles,rows} = overviewReport(model, year);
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
        if (key === "overhead" && i < 14) {
          const field = document.createElement("input");
          field.size = 7;
          field.inputMode = "decimal";
          field.autocomplete = "off";
          field.placeholder = "—";
          field.dataset.period = i;
          field.setAttribute("aria-label", `Накладные, ₽ · ${title}`);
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
      const field = td.firstElementChild;
      if (field) {
        if (document.activeElement !== field && !field.hasAttribute("aria-invalid")) {
          field.value = compactRubles(value);
          field.title = displayRubles(value);
        }
      } else if (key === "source") {
        td.textContent = value || "—";
        td.classList.toggle("actual",value === "Excel");
      } else {
        const label = key === "hours" && value != null ? rate.format(value) : compactRubles(value);
        const pending = i > 0 && i < 13 && !model.periods[i].imported && SUPPLEMENTS.some(s=>s.key===key);
        td.textContent = pending ? "" : label || "—";
        td.title = label;
      }
    });
  });
}

export function employees(people, year, selected) {
  const table = $("employees");
  const query = normalize($("search").value);
  const expanded = $("expand").checked;
  const {groups,columns,rows,totals} = staffReport(people,year,selected,expanded,query);
  const layout = `${selected}:${expanded}`;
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
  function fill(row, values) {
    values.forEach((value,i) => {
      const key = columns[i].key;
      const text = TEXT_FIELDS.has(key) ? value : key === "rate" && value != null ? rate.format(value) : displayRubles(value);
      cell(row, i === 0 ? "th" : "td", text, styles[i]);
    });
  }
  const body = document.createElement("tbody");
  for (const values of rows) fill(body.insertRow(), values);
  const foot = document.createElement("tfoot");
  fill(foot.insertRow(),totals);
  table.tBodies[0]?.remove();
  table.tFoot?.remove();
  table.append(body,foot);
  $("count").textContent = query ? `${rows.length} из ${people.length}` : people.length;
  $("gridWrap").hidden = !rows.length;
  $("empty").hidden = !!rows.length;
  $("empty").textContent = query ? "По вашему запросу никого не нашли." : "Выберите месяц и нажмите «Загрузить Excel».";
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
  for (const id of ["employees","grid","settings","workspace"]) observer.observe($(id));
  window.addEventListener("resize", resize);
  window.addEventListener("scroll", positionGrid, {passive:true});
}
