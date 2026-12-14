import {MONTHS, INFO, METRICS, TEXT_FIELDS, normalize} from "./payroll-model.js";

const $ = id => document.getElementById(id);
const numbers = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:2});
const rate = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:4});
const display = x => x == null ? "" : numbers.format(Math.abs(x) < 0.005 ? 0 : x);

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

export function overview(periods, selected) {
  const head = document.createElement("thead");
  const body = document.createElement("tbody");
  const rows = ["Период", "Накладные, ₽", "Рабочие часы", "Зарплаты, ₽", "Источник"].map((title,i) => {
    const row = (i === 0 ? head : body).insertRow();
    cell(row, "th", title);
    return row;
  });
  MONTHS.forEach((name, i) => {
    const m = i + 1, p = periods[m], css = m === selected ? "current" : "";
    monthButton(cell(rows[0], "th", "", css), m, selected, name);
    cell(rows[1], "td", display(p.overhead) || "—", css);
    cell(rows[2], "td", display(p.hours), css);
    cell(rows[3], "td", display(p.cost) || "—", css);
    cell(rows[4], "td", p.imported ? "Excel" : p.count ? "Прогноз" : "—",
      css + " kind" + (p.imported ? " actual" : ""));
  });
  const table = $("overview");
  if (table.querySelector("button[aria-pressed=true]")?.dataset.month === String(selected)) {
    table.tBodies[0].replaceWith(body);
  } else table.replaceChildren(head, body);
}

export function employees(people, year, selected) {
  const head = document.createElement("thead");
  const groups = head.insertRow(), labels = head.insertRow(), columns = [];
  function group(title, fields, m=0) {
    const header = cell(groups, "th", "", m === selected ? "selected" : "");
    header.colSpan = fields.length;
    header.scope = "colgroup";
    if (m) {
      header.id = "period-" + m;
      monthButton(header, m, selected, title);
    } else header.textContent = title;
    fields.forEach(([key,label], index) => {
      const css = [
        TEXT_FIELDS.has(key) ? "text" : "",
        ["cost","hourly","previous","next"].includes(key) ? "calc" : m === selected ? "active" : "",
        !index ? "boundary" : "",
      ].join(" ").trim();
      const th = cell(labels, "th", label, css);
      th.scope = "col";
      columns.push({key, m, css});
    });
    return header;
  }
  const pinned = cell(groups, "th", "ФИО", "pinned");
  pinned.rowSpan = 2;
  pinned.scope = "col";
  columns.push({key:"name", css:"pinned text"});
  group("Информация о сотруднике", INFO.slice(1));
  group(year - 1, [["previous","Затраты за предыдущий год"]]);
  MONTHS.forEach((name, i) => group(name, i + 1 === selected || $("expand").checked ? METRICS : [METRICS[3]], i+1));
  group(year + 1, [["next","Затраты на следующий год"]]).id = "end-year";
  const body = document.createElement("tbody");
  const query = normalize($("search").value);
  let shown = 0;
  for (const person of people) {
    const info = person.months[selected]?.name ? person.months[selected] : person.info;
    if (query && ![info.name, info.redmine, info.center, info.role, info.position].some(x => normalize(x).includes(query))) continue;
    const row = body.insertRow();
    for (const {key,m,css} of columns) {
      const source = m ? person.months[m] : (key === "previous" || key === "next") ? person : info;
      const value = source?.[key];
      const text = TEXT_FIELDS.has(key) ? value : key === "rate" && value != null ? rate.format(value) : display(value);
      cell(row, key === "name" ? "th" : "td", text, css);
    }
    shown++;
  }
  $("count").textContent = query ? `${shown} из ${people.length}` : people.length;
  const table = $("employees");
  if (table.tHead && table.tHead.textContent === head.textContent &&
      table.querySelector("button[aria-pressed=true]")?.dataset.month === String(selected)) {
    table.tBodies[0].replaceWith(body);
  } else table.replaceChildren(head, body);
  $("grid").hidden = !shown;
  $("empty").hidden = !!shown;
  $("empty").textContent = query ? "По вашему запросу никого не нашли." : "Выберите месяц и нажмите «Загрузить Excel».";
}

export function jumpTo(month) {
  const grid = $("grid");
  if (grid.hidden) return;
  if (!month) grid.scrollLeft = 0;
  else if (month === 13) grid.scrollLeft = grid.scrollWidth;
  else {
    const pinned = grid.querySelector(".pinned").getBoundingClientRect();
    grid.scrollLeft += $("period-" + month).getBoundingClientRect().left - pinned.right;
  }
}
