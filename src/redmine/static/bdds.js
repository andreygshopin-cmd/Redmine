import {annualTotals, calculatePeriods, distribute, incomeDetails, parseMoney, parseRules, periodAmount, yearSum} from "./bdds-calc.js";

const $ = id => document.getElementById(id);
const money = new Intl.NumberFormat("ru-RU", {minimumFractionDigits: 2, maximumFractionDigits: 2});
const fmt = value => money.format(value / 100);
const dateLabel = value => value.split("-").reverse().join(".");
const months = ["Январь", "Февраль", "Март", "Апрель", "Май", "Июнь",
  "Июль", "Август", "Сентябрь", "Октябрь", "Ноябрь", "Декабрь"];
const api = "/api/bitrix/bdds";
let report, allocation, editingIndex, dirty = false, valuesChanged = false, busy = false;

function el(tag, text = "", className = "") {
  const item = document.createElement(tag);
  item.textContent = text;
  if (className) item.className = className;
  return item;
}

function status(message) {
  $("status").textContent = message;
  $("status").classList.toggle("dirty", dirty);
  $("save").disabled = busy || !dirty;
}

function markChanged() {
  dirty = true;
  status("Есть несохранённые изменения");
}

function setBusy(value) {
  busy = value;
  $("report").inert = value;
  for (const field of $("filters").elements) field.disabled = value;
  $("save").disabled = busy || !dirty;
  $("addCategory").disabled = busy || !report;
}

async function request(params, options) {
  const response = await fetch(api + "?" + new URLSearchParams(params), options);
  const data = await response.json();
  if (response.status === 401) throw new Error("Сессия истекла. Войдите в систему заново.");
  if (!response.ok) {
    throw new Error(typeof data.detail === "string" ? data.detail :
      data.detail?.[0]?.msg || "Не удалось выполнить запрос.");
  }
  return data;
}

function versionInfo() {
  const {year, snapshot, today, as_of, plan, current} = report;
  $("periodTitle").textContent = year + " год · " + (snapshot ? "Срез счетов: " + dateLabel(snapshot) : "Нет срезов счетов");
  const source = plan.values_date ? "Версия от " + dateLabel(plan.values_date) + "." : "Сохранённых сумм нет.";
  const archive = today !== as_of;
  $("version").classList.toggle("archive", archive);
  $("version").textContent = "Финансы, расходы и остатки на " + dateLabel(as_of) + ". " + source +
    (archive ? " Для ввода сумм нажмите «На сегодня»." : " Изменения сохраняются сегодняшней датой.") +
    " Категории общие для всех срезов года.";
  $("today").hidden = current;
}

function restoreFilters() {
  if (!report) return;
  $("year").value = report.year;
  $("snapshot").value = report.current ? "today" : report.snapshot;
}

async function load(choice) {
  if (busy) return;
  if (dirty && !confirm("Открыть БДДС без сохранения изменений?")) return restoreFilters();
  const params = {};
  if ($("year").value) params.year = $("year").value;
  if (choice === "today") params.current = "true";
  else if (choice) params.captured_for_date = choice;
  setBusy(true);
  status("Загружаю БДДС...");
  $("error").textContent = "";
  try {
    const next = await request(params);
    const calculated = distribute(next.rows, next.plan.categories);
    report = next;
    dirty = valuesChanged = false;
    $("snapshot").replaceChildren(...report.dates.map(date => new Option(dateLabel(date), date)),
      new Option("На сегодня", "today"));
    restoreFilters();
    versionInfo();
    draw(calculated);
    $("report").hidden = false;
    status("");
  } catch (error) {
    restoreFilters();
    $("error").textContent = error.message;
    status(dirty ? "Есть несохранённые изменения" : "");
  } finally {
    setBusy(false);
  }
}

function validInputs() {
  const invalid = $("budget").querySelector("input:invalid");
  if (invalid) {
    invalid.focus();
    invalid.reportValidity();
  }
  return !invalid;
}

async function save() {
  if (!dirty || busy || !validInputs()) return;
  if (Number($("year").value) !== report.year ||
      $("snapshot").value !== (report.current ? "today" : report.snapshot)) {
    restoreFilters();
    $("error").textContent = "Год или дата не соответствовали открытой таблице. Вернул параметры таблицы. Проверьте их и нажмите «Сохранить» ещё раз.";
    return;
  }
  const {year, as_of, plan} = report;
  const changes = {revision: plan.revision, categories: plan.categories};
  if (valuesChanged) changes.values = plan.values;
  setBusy(true);
  status("Сохраняю...");
  $("error").textContent = "";
  try {
    const result = await request({year, as_of}, {
      method: "PUT", headers: {"Content-Type": "application/json"}, body: JSON.stringify(changes)
    });
    plan.revision = result.revision;
    if (valuesChanged) plan.values_date = as_of;
    dirty = valuesChanged = false;
    versionInfo();
    status("Сохранено");
  } catch (error) {
    $("error").textContent = error.message;
    status("Изменения не сохранены");
  } finally {
    setBusy(false);
  }
}

function updateTotals() {
  const periods = calculatePeriods(allocation.total, report.plan.values, report.columns);
  const annual = annualTotals(periods, report.plan.values, report.columns);
  for (const [key, amount] of Object.entries(annual.amounts)) {
    $("annual-" + key).textContent = amount === null ? "—" : fmt(amount);
  }
  function display({total, check}, i) {
    $("total" + i).textContent = fmt(total);
    const cell = $("check" + i);
    cell.textContent = check === null ? "—" : fmt(check);
    cell.classList.toggle("invalid", Boolean(check));
  }
  periods.forEach(display);
  display(annual, "year");
}

function manualCell(key, period, label, end) {
  if (period === "year") {
    const cell = el("td", "", end ? "block-end" : "");
    cell.id = "annual-" + key;
    if (key in report.columns.balances) cell.title = "Остаток на конец декабря";
    return cell;
  }
  const values = report.plan.values[key];
  const cell = el("td", "", end ? "amount block-end" : "amount");
  if (period >= values.length) {
    cell.textContent = "—";
    return cell;
  }
  const input = el("input");
  input.setAttribute("aria-label", label);
  input.inputMode = "decimal";
  input.readOnly = report.as_of !== report.today;
  function format() {
    input.value = values[period] === null ? "" : fmt(values[period]);
    input.title = input.readOnly ? "Для ввода нажмите «На сегодня»" : input.value;
    input.style.width = Math.max(14, input.value.length + 2) + "ch";
  }
  format();
  input.onfocus = () => {
    if (!input.readOnly) {
      input.value = input.value.replace(/\s/g, "");
      input.select();
    }
  };
  input.oninput = () => {
    try {
      values[period] = parseMoney(input.value);
      input.setCustomValidity("");
      updateTotals();
    } catch (error) {
      input.setCustomValidity(error.message);
    }
    valuesChanged = true;
    markChanged();
  };
  input.onblur = () => { if (input.validity.valid) format(); };
  input.onkeydown = event => {
    if (event.key === "Enter" && input.reportValidity()) {
      event.preventDefault();
      let nextRow = cell.parentElement.nextElementSibling;
      if (nextRow?.classList.contains("annual")) nextRow = nextRow.nextElementSibling;
      const next = nextRow?.cells[cell.cellIndex]?.querySelector("input");
      if (next) next.focus();
      else input.blur();
    }
  };
  cell.append(input);
  return cell;
}

function bitrixId(id, isDeal) {
  const cell = el("td");
  if (!id) return cell;
  const link = el("a", String(id));
  link.href = report.portal + "/crm/" + (isDeal ? "deal" : "type/31") + "/details/" + encodeURIComponent(id) + "/";
  link.target = "_blank";
  link.rel = "noopener noreferrer";
  link.setAttribute("aria-label", (isDeal ? "Сделка " : "Счёт ") + id + " в Bitrix");
  cell.append(link);
  return cell;
}

function showIncome(index, period, label) {
  const deals = incomeDetails(allocation.sources[index], period);
  const periodName = period === 0 || period === 13 ? label + " год" : label + " " + report.year;
  $("incomeTitle").textContent = report.plan.categories[index].name + " · " + periodName;
  const body = $("incomeRows");
  body.replaceChildren();
  let count = 0;
  for (const deal of deals) {
    const header = body.insertRow();
    header.className = "deal";
    const title = el("th", deal.title);
    title.colSpan = 3;
    title.scope = "row";
    header.append(bitrixId(deal.id, true), title, el("td", fmt(deal.total)));
    for (const invoice of deal.invoices) {
      count++;
      body.insertRow().append(bitrixId(invoice.id, false), el("td", invoice.title || "Счёт без названия"),
        el("td", invoice.product), el("td", dateLabel(invoice.due)), el("td", fmt(invoice.amount)));
    }
  }
  if (!count) {
    const empty = el("td", "За этот период в категории нет счетов.");
    empty.colSpan = 5;
    body.insertRow().append(empty);
  }
  const snapshot = report.snapshot ? "Срез счетов: " + dateLabel(report.snapshot) : "Нет среза счетов";
  $("incomeMeta").textContent = snapshot + " · Сделок: " + deals.filter(d => d.id).length + " · Счетов: " + count;
  $("incomeTotal").textContent = fmt(periodAmount(allocation.income[index], period)) + " ₽";
  $("incomeDetails").showModal();
  body.closest(".grid").scrollTo(0, 0);
}

function draw(calculated = distribute(report.rows, report.plan.categories)) {
  allocation = calculated;
  const {year, columns, plan: {categories}} = report;
  const table = $("budget");
  table.replaceChildren();
  const head = table.createTHead();
  const groupRow = head.insertRow(), labels = head.insertRow();
  function group(title, count, cls = "") {
    const th = el("th", title, cls);
    if (count) th.colSpan = count;
    else th.rowSpan = 2;
    groupRow.append(th);
  }
  function manualHeaders(title, fields, cls) {
    group(title, Object.keys(fields).length, cls);
    Object.values(fields).forEach(name => labels.append(el("th", name)));
    labels.lastElementChild.classList.add("block-end");
  }
  group("Период", 0, "period");
  group("Доходы", categories.length || 1, "income");
  if (!categories.length) {
    const th = el("th", "", "empty");
    const add = el("button", "+ Категория");
    add.onclick = () => edit();
    th.append(add);
    labels.append(th);
  }
  categories.forEach((category, i) => {
    const th = el("th", "", category.border ? "income thick" : "income");
    const button = el("button", category.name, "edit");
    button.title = "Изменить категорию: " + category.name;
    button.onclick = () => edit(i);
    th.append(button);
    labels.append(th);
  });
  manualHeaders("Финансы", columns.finance);
  manualHeaders("Расходы", columns.expenses, "expense");
  group("Итого");
  manualHeaders("Остатки на счетах", columns.balances, "balance");
  group("Проверка");
  const body = table.createTBody();
  function drawPeriod(label, p) {
    const tr = body.insertRow();
    if (p === 0 || p === 13) tr.className = "adjacent";
    if (p === "year") tr.className = "annual";
    const period = el("th", label, "period");
    period.scope = "row";
    tr.append(period);
    if (!categories.length) tr.append(el("td", "—", "empty"));
    categories.forEach((category, i) => {
      const cell = el("td", "", category.border ? "income thick" : "income");
      const button = el("button", fmt(periodAmount(allocation.income[i], p)), "income-link");
      button.title = "Показать сделки и счета";
      button.setAttribute("aria-haspopup", "dialog");
      button.setAttribute("aria-label", label + ": " + category.name + ", " + button.textContent + " ₽");
      button.onclick = () => showIncome(i, p, label);
      cell.append(button);
      tr.append(cell);
    });
    function manual(fields) {
      const keys = Object.keys(fields);
      keys.forEach((key, index) => tr.append(manualCell(key, p, label + ": " + fields[key], index === keys.length - 1)));
    }
    manual(columns.finance);
    manual(columns.expenses);
    const total = el("td", "", "total"), check = el("td");
    total.id = "total" + p;
    check.id = "check" + p;
    tr.append(total);
    manual(columns.balances);
    tr.append(check);
  }
  drawPeriod(String(year - 1), 0);
  months.forEach((month, i) => drawPeriod(month, i + 1));
  drawPeriod("Итого за год", "year");
  drawPeriod(String(year + 1), 13);
  updateTotals();
  reconcile();
}

function reconcile() {
  const annual = yearSum(allocation.total);
  const difference = annual - report.report_total;
  $("comparison").replaceChildren(
    el("span", "Доходы за " + report.year + " год: " + fmt(annual) + " ₽"),
    el("span", "Сводный отчёт: " + fmt(report.report_total) + " ₽"),
    el("strong", "Разница: " + fmt(difference) + " ₽", difference ? "bad" : "ok")
  );
  $("issues").replaceChildren();
  if (!report.snapshot) {
    $("comparison").textContent = "Проверка недоступна: нет сохранённых срезов счетов.";
    return;
  }
  for (const [title, rows, duplicate] of [
    ["Не вошли ни в одну категорию", allocation.missing, false],
    ["Вошли в несколько категорий", allocation.overlaps, true]
  ]) {
    if (!rows.length) continue;
    const details = el("details");
    details.open = true;
    details.append(el("summary", title + ": " + rows.length, "bad"));
    const grid = el("div", "", "grid");
    const table = el("table");
    const header = table.createTHead().insertRow();
    header.append(el("th", "Продукт (для отчета)"), el("th", "Сделка"));
    if (duplicate) header.append(el("th", "Категории"));
    header.append(el("th", "За год, ₽"));
    const body = table.createTBody();
    for (const row of rows) {
      const tr = body.insertRow();
      tr.append(el("td", row.product), el("td", row.deal));
      if (duplicate) tr.append(el("td", row.matched.join("; ")));
      tr.append(el("td", fmt(row.total)));
    }
    grid.append(table);
    details.append(grid);
    $("issues").append(details);
  }
}

function edit(index = -1) {
  if (!validInputs()) return;
  editingIndex = index;
  const category = report.plan.categories[index];
  $("editorTitle").textContent = category ? "Изменить категорию доходов" : "Новая категория доходов";
  $("name").value = category?.name || "";
  $("note").value = category?.note || "";
  $("border").checked = Boolean(category?.border);
  $("remove").hidden = !category;
  preview();
  $("category").showModal();
}

function preview() {
  $("preview").textContent = "";
  $("editorError").textContent = "";
  $("copy").disabled = true;
  try {
    const rules = parseRules($("note").value);
    if (!rules.length) {
      $("preview").textContent = "Нет правил CRM. В этом столбце будут нули.";
      return;
    }
    $("copy").disabled = false;
    const result = distribute(report.rows, [{note: $("note").value}]);
    $("preview").textContent = "Доходы за " + report.year + " год: " + fmt(yearSum(result.total)) + " ₽";
  } catch (error) {
    $("editorError").textContent = error.message;
  }
}

function applyCategory() {
  $("category").close();
  markChanged();
  draw();
}

$("editor").onsubmit = event => {
  event.preventDefault();
  const name = $("name").value.trim();
  const note = $("note").value.trim();
  const categories = report.plan.categories;
  try {
    parseRules(note);
    if (!name) throw new Error("Укажите название.");
    if (categories.some((c, i) => i !== editingIndex && c.name.toLowerCase() === name.toLowerCase())) {
      throw new Error("Категория с таким названием уже есть.");
    }
    if (editingIndex < 0 && categories.length >= 300) throw new Error("Можно добавить не более 300 категорий.");
    categories[editingIndex < 0 ? categories.length : editingIndex] = {name, note, border: $("border").checked};
  } catch (error) {
    $("editorError").textContent = error.message;
    return;
  }
  applyCategory();
};

$("remove").onclick = () => {
  const categories = report.plan.categories;
  if (!confirm("Удалить категорию «" + categories[editingIndex].name + "» для всех срезов " + report.year + " года?")) return;
  categories.splice(editingIndex, 1);
  applyCategory();
};

$("note").oninput = preview;
$("copy").onclick = () => {
  const names = [...new Set(parseRules($("note").value).map(rule => rule.value))];
  $("name").value = names.join("; ").slice(0, 250);
  $("name").focus();
};

document.querySelector(".format").onclick = () => {
  const taken = new Set();
  function markProducts(rows) {
    for (const row of rows) taken.add(row.product.toLowerCase());
  }
  allocation.sources.forEach((rows, i) => {
    if (i !== editingIndex) markProducts(rows);
  });
  try {
    markProducts(distribute(report.rows, [{note: $("note").value}]).sources[0]);
  } catch (error) {
    $("editorError").textContent = error.message;
    return;
  }
  const options = $("options");
  options.replaceChildren();
  $("search").value = "";
  $("choiceError").textContent = "";
  $("insert").disabled = true;
  const names = new Map();
  for (const {product, deal} of report.rows) {
    for (const [value, kind] of [[product, "Продукт"], [deal, "Сделка"]]) {
      if (!value || value === "—") continue;
      if (!names.has(value)) names.set(value, new Set());
      names.get(value).add(kind);
    }
  }
  if (!names.size) options.textContent = "В выбранном срезе нет счетов со сроком оплаты за эти годы.";
  const collator = new Intl.Collator("ru", {numeric: true});
  const sorted = [...names].sort(([a, x], [b, y]) =>
    Number(y.has("Продукт")) - Number(x.has("Продукт")) || collator.compare(a, b));
  for (const [value, kinds] of sorted) {
    const label = el("label", "", "checkbox");
    if (kinds.has("Продукт") && !taken.has(value.toLowerCase())) label.classList.add("free-product");
    const box = el("input");
    box.type = "checkbox";
    box.value = value;
    label.append(box, el("span", [...kinds].join(" / ") + ": " + value));
    options.append(label);
  }
  $("picker").showModal();
};
$("search").oninput = () => {
  const query = $("search").value.toLowerCase().trim();
  for (const label of $("options").children) label.hidden = !label.textContent.toLowerCase().includes(query);
};
$("options").onchange = () => {
  $("choiceError").textContent = "";
  $("insert").disabled = !$("options").querySelector(":checked");
};
$("choice").onsubmit = event => {
  event.preventDefault();
  const lines = [...$("options").querySelectorAll(":checked")].map(box => "CRM: Продукт = " + box.value);
  const note = $("note");
  const next = [note.value.trimEnd(), ...lines].filter(Boolean).join("\n");
  if (next.length > note.maxLength) {
    $("insert").disabled = true;
    $("choiceError").textContent = "В примечании не может быть больше 20 000 символов. Сократите выбор.";
    return;
  }
  note.value = next;
  $("picker").close();
  preview();
  note.focus();
  note.setSelectionRange(next.length, next.length);
};
for (const button of document.querySelectorAll(".dismiss")) {
  button.onclick = () => button.closest("dialog").close();
}

$("filters").onsubmit = event => {
  event.preventDefault();
  load($("snapshot").value);
};
$("today").onclick = () => { if ($("year").reportValidity()) load("today"); };
$("addCategory").onclick = () => edit();
$("save").onclick = save;
window.addEventListener("beforeunload", event => {
  if (!dirty) return;
  event.preventDefault();
  event.returnValue = "";
});
load();
