import {annualTotals, calculatePeriods, distribute, editAmount, excelRange, incomeDetails, parseCellValue, parseRules, periodAmount, yearSum} from "./bdds-calc.js?v=5";

const $ = id => document.getElementById(id);
const money = new Intl.NumberFormat("ru-RU", {minimumFractionDigits: 2, maximumFractionDigits: 2});
const fmt = value => money.format(value / 100);
const millions = new Intl.NumberFormat("ru-RU", {minimumFractionDigits: 1, maximumFractionDigits: 1});
const checkMillions = new Intl.NumberFormat("ru-RU", {minimumFractionDigits: 3, maximumFractionDigits: 3});
function compact(amount, format = millions) {
  if (amount === null) return "—";
  return format.format(amount / 100_000_000);
}
function setAmount(cell, amount, hint = "", format = millions) {
  cell.textContent = compact(amount, format);
  cell.title = [hint, amount === null ? "" : fmt(amount) + " ₽"].filter(Boolean).join(": ");
}
const dateLabel = value => value.split("-").reverse().join(".");
const months = ["Январь", "Февраль", "Март", "Апрель", "Май", "Июнь",
  "Июль", "Август", "Сентябрь", "Октябрь", "Ноябрь", "Декабрь"];
const api = "/api/bitrix/bdds";
const skipPromptKey = "bdds.skipCategorySavePrompt";
let skipPrompt = false;
try { skipPrompt = localStorage.getItem(skipPromptKey) === "true"; } catch { /* Storage is optional. */ }
function setSkipPrompt(value) {
  skipPrompt = value;
  try { localStorage.setItem(skipPromptKey, String(value)); } catch { /* Keep the tab preference. */ }
}
let report, allocation, editingIndex, dirty = false, busy = false;
let saved, editedOn = null, earlierVersions = {}, serverOffset = 0, businessDay;
const undoStack = [];
const redoStack = [];

function cellData({values, comments, formulas}) {
  return {values, comments, formulas};
}

function rememberSaved() {
  undoStack.length = 0;
  redoStack.length = 0;
  saved = structuredClone({...cellData(report.plan), categories: report.plan.categories});
  dirty = false;
  editedOn = null;
  earlierVersions = {};
  for (const cell of $("budget").querySelectorAll(".unsaved")) cell.classList.remove("unsaved");
}

function trackValues() {
  const day = businessDay.format(new Date(Date.now() + serverOffset));
  if (editedOn && editedOn !== day) {
    earlierVersions[editedOn] = structuredClone(cellData(report.plan));
  }
  editedOn = day;
}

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

function updateDirty(message = "Есть несохранённые изменения") {
  const changedCells = $("budget").querySelector("td.unsaved");
  if (!changedCells && !Object.keys(earlierVersions).length) editedOn = null;
  dirty = Boolean(changedCells || editedOn || JSON.stringify(report.plan.categories) !== JSON.stringify(saved.categories));
  status(dirty ? message : "");
}

function setBusy(value) {
  busy = value;
  $("report").inert = value;
  for (const field of $("filters").elements) field.disabled = value;
  $("save").disabled = busy || !dirty;
  $("addCategory").disabled = busy || !report;
  $("export").disabled = busy || !report;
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
  const {year, snapshot, as_of, plan, current} = report;
  $("periodTitle").textContent = year + " год · " + (snapshot ? "Срез счетов: " + dateLabel(snapshot) : "Нет срезов счетов");
  const source = plan.values_date ? "Версия от " + dateLabel(plan.values_date) + "." : "Сохранённых сумм нет.";
  $("version").replaceChildren("Финансы, расходы и остатки на " + dateLabel(as_of) + ". " + source + " ",
    current ? "Суммы сохраняются на дату ввода." : el("span", "Для ввода сумм нажмите «На сегодня».", "archive"),
    " Категории общие для всех срезов года.");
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
    report.plan.comments ??= {};
    report.plan.formulas ??= {};
    rememberSaved();
    serverOffset = next.server_time ? Date.parse(next.server_time) - Date.now() : 0;
    businessDay = new Intl.DateTimeFormat("sv-SE", {timeZone: next.timezone || "Europe/Samara"});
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
  const invalid = $("budget").querySelector("textarea:invalid");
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
  if (report.current) changes.edit_token = report.edit_token;
  if (editedOn) Object.assign(changes, {...cellData(plan),
    edited_on: editedOn, earlier_versions: earlierVersions});
  setBusy(true);
  status("Сохраняю...");
  $("error").textContent = "";
  try {
    const result = await request({year, as_of}, {
      method: "PUT", headers: {"Content-Type": "application/json"}, body: JSON.stringify(changes)
    });
    plan.revision = result.revision;
    if (editedOn) plan.values_date = result.values_date || editedOn;
    if (report.current && result.today) {
      report.as_of = report.today = result.today;
      report.edit_token = result.edit_token;
    }
    rememberSaved();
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
    setAmount($("annual-" + key), amount, key in report.columns.balances ? "Остаток на конец декабря" : "");
  }
  function display({total, check}, i) {
    setAmount($("total" + i), total);
    const cell = $("check" + i);
    setAmount(cell, check, "", checkMillions);
    cell.classList.toggle("invalid", Boolean(check));
  }
  periods.forEach(display);
  display(annual, "year");
}

async function exportExcel() {
  if (!report || busy || !validInputs()) return;
  const {year, snapshot, columns, plan} = report;
  const periods = calculatePeriods(allocation.total, plan.values, columns);
  const annual = annualTotals(periods, plan.values, columns);
  const rows = [0, ...months.map((_, i) => i + 1), "year", 13].map(period => {
    const {total, check} = period === "year" ? annual : periods[period];
    const manual = keys => Object.keys(keys).map(key =>
      period === "year" ? annual.amounts[key] : plan.values[key][period] ?? null);
    return [...allocation.income.map(amounts => periodAmount(amounts, period) || null),
      ...manual(columns.finance), ...manual(columns.fund), ...manual(columns.expenses), total, ...manual(columns.balances), check];
  });
  const as_of = editedOn || report.as_of;
  const payload = {year, snapshot, as_of, rows, comments: plan.comments, report_total: snapshot ? report.report_total : null,
    categories: plan.categories.map(({name, border}) => ({name, border: Boolean(border)}))};
  $("error").textContent = "";
  setBusy(true);
  try {
    const response = await fetch(api + "/export", {
      method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(payload)
    });
    if (!response.ok) throw new Error("Не удалось выгрузить БДДС в Excel. Проверьте авторизацию и повторите попытку.");
    const link = el("a");
    link.href = URL.createObjectURL(await response.blob());
    link.download = "БДДС-" + year + "-" + as_of + ".xlsx";
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 10000);
  } catch (error) {
    $("error").textContent = error.message;
  } finally {
    setBusy(false);
  }
}

function parseCell(raw) {
  const split = raw.indexOf("//");
  const comment = split < 0 ? "" : raw.slice(split + 2).replace(/[\t\r\n]+/g, " ").trim();
  if (comment.length > 2000) throw new Error("Сократите комментарий до 2000 символов.");
  return {...parseCellValue(split < 0 ? raw : raw.slice(0, split)), comment};
}

function editText(input, resultOnly = false) {
  const {key, period} = input.dataset;
  const {values, comments, formulas} = report.plan;
  const id = key + "-" + period;
  const value = editAmount(values[key][period], true);
  if (resultOnly) return value;
  return (formulas[id] || value) + (comments[id] ? " //" + comments[id] : "");
}

// Keep native selection and keyboard handling in the textarea; colour only its comment.
function showEditNote(input) {
  const cell = input.parentElement;
  input.classList.toggle("long-expression", !input.readOnly && input.value.length > 14);
  const split = input.value.indexOf("//");
  let preview = cell.querySelector(".note-preview");
  if (input.readOnly || split < 0 || !input.validity.valid) {
    preview?.remove();
    return;
  }
  if (!preview) {
    preview = el("div", "", "note-preview");
    preview.setAttribute("aria-hidden", "true");
    cell.append(preview);
  }
  preview.replaceChildren(input.value.slice(0, split), el("span", input.value.slice(split), "cell-note"));
  preview.style.width = input.clientWidth + "px";
  preview.style.height = input.clientHeight + "px";
  preview.scrollTop = input.scrollTop;
}

const noteTip = el("div", "", "note-tip");
noteTip.hidden = true;
noteTip.setAttribute("role", "tooltip");
document.body.append(noteTip);
function hideNote() { noteTip.hidden = true; }
document.addEventListener("scroll", hideNote, true);
$("budget").addEventListener("pointerover", event => {
  const cell = event.target.closest("td.commented");
  if (!cell || cell.querySelector("textarea:not([readonly])")) return;
  const target = cell.querySelector("textarea") || cell;
  noteTip.replaceChildren(el("div", target.dataset.comment, "cell-note"), target.dataset.hint);
  noteTip.hidden = false;
  const rect = cell.getBoundingClientRect();
  noteTip.style.left = Math.max(4, Math.min(rect.left, innerWidth - noteTip.offsetWidth - 12)) + "px";
  noteTip.style.top = (rect.bottom + noteTip.offsetHeight + 8 < innerHeight
    ? rect.bottom + 4 : Math.max(4, rect.top - noteTip.offsetHeight - 4)) + "px";
});
$("budget").addEventListener("pointerout", hideNote);

function setNote(target, comment, hint) {
  if (comment) {
    target.removeAttribute("title");
    target.dataset.comment = comment;
    target.dataset.hint = hint;
    target.setAttribute("aria-description", comment + ". " + hint);
  } else {
    target.title = hint;
    delete target.dataset.comment;
    delete target.dataset.hint;
    target.setAttribute("aria-description", "Введите число или выражение в млн ₽, после // можно добавить комментарий. Enter для редактирования.");
  }
}

function updateCell(input, format = true) {
  hideNote();
  const {key, period} = input.dataset;
  const id = key + "-" + period;
  const cell = input.closest("td");
  const amount = report.plan.values[key][period], comment = report.plan.comments[id];
  const differs = version => version.values[key][period] !== saved.values[key][period] ||
    version.comments[id] !== saved.comments[id] || version.formulas[id] !== saved.formulas[id];
  cell.classList.toggle("unsaved", !input.validity.valid || differs(report.plan) || Object.values(earlierVersions).some(differs));
  cell.classList.toggle("commented", Boolean(comment));
  setNote(input, comment, (amount === null ? "" : fmt(amount) + " ₽\n") + "Ввод в млн ₽");
  if (format) {
    input.value = amount === null ? "" : compact(amount);
    input.style.width = Math.max(6, input.value.length + 1) + "ch";
  }
  showEditNote(input);
}

function applyCell(input, {amount, comment, formula = ""}, track = true) {
  const {key, period} = input.dataset;
  const id = key + "-" + period;
  const {values, comments, formulas} = report.plan;
  if (cellChanged({key, period, amount, comment, formula})) {
    if (track) trackValues();
    values[key][period] = amount;
    if (comment) comments[id] = comment;
    else delete comments[id];
    if (formula) formulas[id] = formula;
    else delete formulas[id];
  }
  input.setCustomValidity("");
  updateCell(input, input.readOnly);
}

function captureCells(fields) {
  const {values, comments, formulas} = report.plan;
  const cells = fields.map(field => {
    const {key, period} = field.dataset;
    const id = key + "-" + period;
    return {key, period, amount: values[key][period], comment: comments[id] || "", formula: formulas[id] || ""};
  });
  // Daily snapshots are immutable. Restore their dates rather than logging undo as a new day's edit.
  return {cells, editedOn, earlierVersions: {...earlierVersions}};
}

function cellChanged({key, period, amount, comment, formula}) {
  const {values, comments, formulas} = report.plan;
  const id = key + "-" + period;
  return values[key][period] !== amount || (comments[id] || "") !== comment || (formulas[id] || "") !== formula;
}

function recordUndo(action) {
  if (action.categories) {
    if (JSON.stringify(action.categories) === JSON.stringify(report.plan.categories)) return;
  } else {
    action.cells = action.cells.filter(cellChanged);
    if (!action.cells.length) return;
  }
  redoStack.length = 0;
  undoStack.push(action);
  if (undoStack.length > 100) undoStack.shift();
}

function restoreCells(action) {
  editedOn = action.editedOn;
  earlierVersions = action.earlierVersions;
  for (const cell of action.cells) {
    const input = $("amount-" + cell.key + "-" + cell.period);
    input.readOnly = true;
    applyCell(input, cell, false);
  }
  updateTotals();
}

function replayChange(direction) {
  const redo = direction === "redo";
  const action = (redo ? redoStack : undoStack).pop();
  if (!action) return;
  // Capture the inverse before restoring. Replaying must not discard the remaining redo steps.
  const inverse = redo ? undoStack : redoStack;
  if (action.categories) {
    inverse.push({categories: report.plan.categories});
    report.plan.categories = action.categories;
    draw();
  } else {
    inverse.push(captureCells(action.cells.map(({key, period}) => $("amount-" + key + "-" + period))));
    restoreCells(action);
  }
  $("error").textContent = "";
  const message = redo ? "Изменение возвращено." : "Изменение отменено.";
  updateDirty(message + " Есть несохранённые изменения.");
  if (!dirty) status(message);
}

function historyShortcut(event) {
  if (!(event.ctrlKey || event.metaKey) || event.altKey || event.shiftKey || event.isComposing) return;
  const key = event.key.toLowerCase();
  if (event.code === "KeyZ" || key === "z" || key === "я") return "undo";
  if (event.code === "KeyY" || key === "y" || key === "н") return "redo";
}

document.addEventListener("keydown", event => {
  const direction = historyShortcut(event);
  if (!direction || event.defaultPrevented || !report || busy || document.querySelector("dialog[open]")) return;
  if (event.target.isContentEditable || event.target.matches("input, select, textarea:not([readonly])")) return;
  event.preventDefault();
  replayChange(direction);
});

let selection = null;

function clearSelection() {
  if (!selection) return;
  for (const field of selection.rows.flat()) field.parentElement.classList.remove("selected");
  selection = null;
}

function focusCell(next, extend) {
  const anchor = selection?.anchor || document.activeElement;
  clearSelection();
  next.focus({preventScroll: true});
  next.scrollIntoView({block: "nearest", inline: "nearest"});
  if (!extend || anchor === next || !anchor.matches("#budget textarea")) return;
  const first = anchor.closest("td"), last = next.closest("td");
  const top = first.parentElement.sectionRowIndex, bottom = last.parentElement.sectionRowIndex;
  const left = Math.min(first.cellIndex, last.cellIndex), right = Math.max(first.cellIndex, last.cellIndex);
  const body = first.closest("tbody");
  const rows = [];
  // Keep the original anchor when reversing direction. Totals have no input.
  for (let r = Math.min(top, bottom); r <= Math.max(top, bottom); r++) {
    const row = [];
    for (let c = left; c <= right; c++) {
      const cell = body.rows[r].cells[c];
      const field = cell.querySelector("textarea");
      if (!field) continue;
      cell.classList.add("selected");
      row.push(field);
    }
    if (row.length) rows.push(row);
  }
  selection = {anchor, rows};
}

function deleteSelection(input) {
  const fields = selection ? selection.rows.flat() : [input];
  const before = captureCells(fields);
  for (const field of fields) applyCell(field, {amount: null, comment: ""});
  recordUndo(before);
  $("error").textContent = "";
  updateTotals();
  updateDirty();
}

const budgetClipboard = "application/x-bdds-range";

function copySelection(input, clipboard) {
  const rows = selection?.rows || [[input]];
  const width = Math.max(...rows.map(row => row.length));
  if (rows.some(row => row.some(field => !field.validity.valid))) {
    throw new Error("Исправьте ошибку в выделенных ячейках перед копированием.");
  }
  // Excel gets exact numbers. The internal format keeps formulas, notes and ragged rows.
  const text = rows.map(row => Array.from({length: width}, (_, i) =>
    row[i] ? editText(row[i], true) : "").join("\t")).join("\r\n");
  clipboard.setData("text/plain", text && rows.length === 1 ? text : text + "\r\n");
  clipboard.setData(budgetClipboard, JSON.stringify(rows.map(row => row.map(field => editText(field)))));
}

// Excel encodes the unformatted number in x:num, sometimes in scientific notation.
// Move the decimal point as text to avoid rounding before parseMoney truncates to kopecks.
function excelNumber(raw) {
  const match = /^([+-]?)(\d*)(?:[.,](\d*))?(?:e([+-]?\d{1,3}))?$/i.exec(raw?.trim() || "");
  if (!match || !(match[2] || match[3])) return null;
  const [, sign, whole, fraction = "", exponent = "0"] = match;
  const digits = whole + fraction;
  const point = whole.length + Number(exponent);
  if (point <= 0) return sign + "0," + "0".repeat(-point) + digits;
  if (point >= digits.length) return sign + digits.padEnd(point, "0");
  return sign + digits.slice(0, point) + "," + digits.slice(point);
}

function excelClipboardRows(text, html) {
  // Keep clipboard markup inert and use only values, never Excel formulas or styles.
  const template = document.createElement("template");
  template.innerHTML = html;
  const cells = Array.from(template.content.querySelectorAll("tr"), tr => Array.from(tr.cells));
  if (!cells.length) cells.push(Array.from(template.content.querySelectorAll("td")));
  const plain = text ? excelRange(text) : null;
  if (!cells[0].length || (plain && cells.length !== plain.length) ||
      cells.some(row => row.length !== (plain?.[0].length ?? cells[0].length) ||
        row.some(cell => cell.colSpan !== 1 || cell.rowSpan !== 1))) {
    return plain || excelRange(text);
  }
  return cells.map((row, y) => row.map((cell, x) =>
    excelNumber(cell.getAttribute("x:num")) ?? plain?.[y][x] ?? cell.textContent.trim()));
}

function pasteRange(input, rows, internal, pendingEdit) {
  if (!Array.isArray(rows) || !rows.length || rows.some(row =>
    !Array.isArray(row) || !row.length || row.some(value => typeof value !== "string"))) {
    throw new Error("Скопируйте диапазон заново.");
  }
  const start = input.closest("td");
  const body = start.closest("tbody");
  const changes = [];
  const range = selection?.rows;
  const single = rows.length === 1 && rows[0].length === 1;
  if (range && !single && (range.length !== rows.length || range.some((row, i) => row.length !== rows[i].length))) {
    throw new Error("Размер скопированного блока не совпадает с выделением. Выделите одну ячейку или диапазон того же размера.");
  }
  // BDDS selections omit totals; external Excel blocks retain visible grid offsets.
  const targets = internal && !range ? Array.from(body.rows).slice(start.parentElement.sectionRowIndex)
    .filter(tr => !tr.classList.contains("annual"))
    .map(tr => Array.from(tr.cells).slice(start.cellIndex).filter(cell => cell.classList.contains("amount"))) : null;
  for (const [dy, row] of (range || rows).entries()) {
    for (let dx = 0; dx < row.length; dx++) {
      const cell = targets ? targets[dy]?.[dx] : body.rows[start.parentElement.sectionRowIndex + dy]?.cells[start.cellIndex + dx];
      const target = range ? range[dy][dx] : cell?.querySelector("textarea");
      if (!target) {
        throw new Error("Диапазон выходит за пределы редактируемых ячеек. Проверьте строки и столбцы итогов.");
      }
      try {
        changes.push({target, value: parseCell(single ? rows[0][0] : rows[dy][dx])});
      } catch (error) {
        throw new Error(target.getAttribute("aria-label") + ". " + error.message);
      }
    }
  }
  const before = captureCells(changes.map(change => change.target));
  if (pendingEdit) {
    // Pasting a block over an open editor finishes that edit before the paste.
    recordUndo(pendingEdit);
    input.readOnly = true;
  }
  for (const {target, value} of changes) applyCell(target, value);
  recordUndo(before);
  updateTotals();
  updateDirty("Заполнено ячеек: " + changes.length + ". Нажмите «Сохранить».");
  return changes.length;
}

function offerExpenseFill(key, period) {
  const {year, columns, plan} = report;
  if (!(key in columns.expenses) || period < 1 || period >= 12) return;
  const values = plan.values[key];
  const amount = values[period];
  const formula = plan.formulas[key + "-" + period];
  if (amount === null) return;
  const targets = [];
  for (let m = period + 1; m <= 12; m++) {
    if (!$("amount-" + key + "-" + m).validity.valid) return;
    if (values[m] !== amount || plan.formulas[key + "-" + m] !== formula) targets.push(m);
  }
  if (!targets.length) return;
  const replaced = targets.filter(m => values[m] !== null);
  const names = periods => periods.map(m => months[m - 1].toLowerCase()).join(", ");
  const warning = replaced.length ? "\nБудут заменены введённые суммы: " + names(replaced) + "." : "";
  if (!confirm("Заполнить расходы «" + columns.expenses[key] + "» на следующие месяцы до декабря " + year +
      " года включительно?\n\nПо " + editAmount(amount, true) + " млн ₽ в месяц.\nИзменятся: " + names(targets) + "." + warning)) return;
  const before = captureCells(targets.map(m => $("amount-" + key + "-" + m)));
  for (const m of targets) {
    const id = key + "-" + m;
    applyCell($("amount-" + id), {amount, formula, comment: plan.comments[id] || ""});
  }
  recordUndo(before);
  updateTotals();
  updateDirty("Расходы заполнены до декабря. Нажмите «Сохранить».");
}

const directions = {ArrowUp: [-1, 0], ArrowDown: [1, 0], Enter: [1, 0], ArrowLeft: [0, -1], ArrowRight: [0, 1]};

function navigateCell(event, cell) {
  const [dy, dx] = directions[event.key];
  if (!event.shiftKey) clearSelection();
  const rows = cell.closest("tbody").rows;
  let r = cell.parentElement.sectionRowIndex + dy, c = cell.cellIndex + dx;
  while (rows[r]?.cells[c]) {
    const next = rows[r].cells[c].querySelector("textarea");
    if (next) {
      focusCell(next, event.shiftKey);
      return;
    }
    r += dy;
    c += dx;
  }
}

function manualCell(key, period, label, end) {
  if (period === "year") {
    const cell = el("td", "", end ? "block-end" : "");
    cell.id = "annual-" + key;
    return cell;
  }
  const values = report.plan.values[key];
  const cell = el("td", "", end ? "block-end" : "");
  if (period >= values.length) {
    cell.textContent = "—";
    return cell;
  }
  if (!report.current) {
    if (values[period] !== null) setAmount(cell, values[period]);
    const comment = report.plan.comments[key + "-" + period];
    if (comment) {
      cell.classList.add("commented");
      setNote(cell, comment, cell.title);
    }
    return cell;
  }
  cell.classList.add("amount");
  const input = el("textarea");
  input.rows = 1;
  input.readOnly = true;
  input.id = "amount-" + key + "-" + period;
  input.dataset.key = key;
  input.dataset.period = period;
  input.setAttribute("aria-label", label);
  input.onscroll = () => {
    const preview = cell.querySelector(".note-preview");
    if (preview) preview.scrollTop = input.scrollTop;
  };
  cell.append(input);
  updateCell(input);
  let pendingEdit, typingNumber;
  function startEdit(replaceNumber = false) {
    if (!input.readOnly) return;
    hideNote();
    clearSelection();
    typingNumber = replaceNumber;
    pendingEdit = captureCells([input]);
    input.readOnly = false;
    input.value = editText(input);
    showEditNote(input);
    if (replaceNumber && pendingEdit.cells[0].comment) input.setSelectionRange(0, input.value.indexOf(" //"));
    else input.select();
    input.scrollIntoView({block: "nearest", inline: "nearest"});
  }
  function finishEdit() {
    if (input.readOnly || !input.validity.valid) return;
    input.readOnly = true;
    updateCell(input);
    const previous = pendingEdit.cells[0];
    const changedAmount = values[period] !== previous.amount ||
      (report.plan.formulas[key + "-" + period] || "") !== previous.formula;
    recordUndo(pendingEdit);
    pendingEdit = null;
    if (changedAmount) offerExpenseFill(key, period);
  }
  input.onmousedown = event => {
    if (event.button !== 0 || !input.readOnly) return;
    if (event.shiftKey && document.activeElement.matches("#budget textarea[readonly]")) {
      event.preventDefault();
      focusCell(input, true);
    } else {
      clearSelection();
    }
  };
  input.ondblclick = () => startEdit();
  input.onblur = event => {
    // Keep the range when switching to another window to copy from Excel.
    if (event.relatedTarget || document.hasFocus()) clearSelection();
    finishEdit();
  };
  input.oncopy = event => {
    if (!input.readOnly || !event.clipboardData) return;
    event.preventDefault();
    $("error").textContent = "";
    try {
      copySelection(input, event.clipboardData);
    } catch (error) {
      $("error").textContent = error.message;
    }
  };
  input.onpaste = event => {
    const clipboard = event.clipboardData;
    const text = clipboard.getData("text/plain");
    const internal = clipboard.getData(budgetClipboard);
    const html = internal ? "" : clipboard.getData("text/html");
    const hasNumbers = /x:num\s*=/i.test(html);
    if (!input.readOnly && !hasNumbers && !/[\t\r\n]/.test(text)) return;
    event.preventDefault();
    if (busy) return;
    $("error").textContent = "";
    try {
      const rows = internal ? JSON.parse(internal) : hasNumbers ? excelClipboardRows(text, html) : excelRange(text);
      if (!input.readOnly && hasNumbers && rows.length === 1 && rows[0].length === 1) {
        input.setRangeText(rows[0][0], input.selectionStart, input.selectionEnd, "end");
        input.dispatchEvent(new Event("input", {bubbles: true}));
        return;
      }
      const before = values[period];
      const beforeFormula = report.plan.formulas[key + "-" + period];
      const count = pasteRange(input, rows, internal, pendingEdit);
      pendingEdit = null;
      if (count === 1 && (values[period] !== before || report.plan.formulas[key + "-" + period] !== beforeFormula)) {
        offerExpenseFill(key, period);
      }
    } catch (error) {
      $("error").textContent = "Ничего не вставлено. " + error.message;
      $("error").scrollIntoView({block: "nearest"});
    }
  };
  input.oninput = () => {
    try {
      applyCell(input, parseCell(input.value));
      updateTotals();
    } catch (error) {
      input.setCustomValidity(error.message);
      updateCell(input, false);
    }
    updateDirty();
  };
  input.onkeydown = event => {
    if (event.isComposing) return;
    const direction = historyShortcut(event);
    if (!input.readOnly && (event.key === "Escape" || direction)) {
      event.preventDefault();
      const changed = cellChanged(pendingEdit.cells[0]);
      if (direction === "redo" && (changed || !input.validity.valid || !redoStack.length)) return;
      if (!direction || !input.validity.valid) {
        restoreCells(pendingEdit);
        updateDirty();
      } else {
        if (changed) recordUndo(pendingEdit);
        else restoreCells(pendingEdit);
        replayChange(direction);
      }
      pendingEdit = null;
      return;
    }
    if (event.key === "Enter") event.preventDefault();
    if (event.ctrlKey || event.altKey || event.metaKey) return;
    if (input.readOnly && /^[0-9.,+=(−-]$/.test(event.key)) {
      startEdit(true);
      return;
    }
    if (input.readOnly && event.key === "Delete") {
      event.preventDefault();
      deleteSelection(input);
      return;
    }
    if (event.key === "Escape") {
      event.preventDefault();
      clearSelection();
      return;
    }
    if (!Object.hasOwn(directions, event.key)) return;
    if (event.key === "Enter") {
      if (event.shiftKey) return;
      if (input.readOnly) return startEdit();
    } else if (!input.readOnly && !typingNumber) {
      // Enter and double-click open the full text editor, including comments.
      return;
    }
    event.preventDefault();
    if (!input.reportValidity()) return;
    finishEdit();
    navigateCell(event, cell);
  };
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
  hideNote();
  clearSelection();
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
    for (const [key, name] of Object.entries(fields)) {
      const th = el("th", name, cls);
      if (key === "interest" || key === "deposit_interest") {
        th.classList.add("interest");
        th.textContent = name.replace(/ и (\S+) /, "\nи $1\n");
      }
      labels.append(th);
    }
    labels.lastElementChild.classList.add("block-end");
  }
  group("Период, млн ₽", 0, "period");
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
    th.classList.toggle("unsaved", JSON.stringify(category) !== JSON.stringify(saved.categories[i]));
    const button = el("button", category.name, "edit");
    button.title = "Изменить категорию: " + category.name;
    button.onclick = () => edit(i);
    th.append(button);
    labels.append(th);
  });
  labels.lastElementChild.classList.add("block-end");
  manualHeaders("Финансы", columns.finance, "finance");
  group(Object.values(columns.fund)[0], 0, "fund");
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
    if (!categories.length) tr.append(el("td", "", "empty"));
    categories.forEach((category, i) => {
      const cell = el("td", "", category.border ? "income thick" : "income");
      tr.append(cell);
      const amount = periodAmount(allocation.income[i], p);
      if (!amount) return;
      const button = el("button", compact(amount), "income-link");
      button.title = fmt(amount) + " ₽. Показать сделки и счета";
      button.setAttribute("aria-haspopup", "dialog");
      button.setAttribute("aria-label", label + ": " + category.name + ", " + fmt(amount) + " ₽");
      button.onclick = () => showIncome(i, p, label);
      cell.append(button);
    });
    function manual(fields) {
      const keys = Object.keys(fields);
      keys.forEach((key, index) => {
        const name = fields[key];
        const caption = fields === columns.expenses && Object.values(columns.fund).includes(name)
          ? "Расходы: " + name : name;
        tr.append(manualCell(key, p, label + ": " + caption, index === keys.length - 1));
      });
    }
    tr.lastElementChild.classList.add("block-end");
    manual(columns.finance);
    manual(columns.fund);
    manual(columns.expenses);
    const total = el("td", "", "total block-end"), check = el("td");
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
  const others = report.plan.categories.filter((_, i) => i !== index);
  $("position").replaceChildren(...others.map((c, i) => new Option((i + 1) + ". Перед «" + c.name + "»", i)),
    new Option((others.length + 1) + ". В конец", others.length));
  $("position").selectedIndex = category ? index : others.length;
  $("restorePrompt").hidden = !skipPrompt;
  $("askAgain").checked = false;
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

function applyCategory(previousCategories) {
  recordUndo({categories: previousCategories});
  $("category").close();
  draw();
  updateDirty();
  if ($("askAgain").checked) setSkipPrompt(false);
  if (!skipPrompt) {
    $("saveMessage").textContent = "Будут сохранены все изменения категорий за " + report.year + " год" +
      (editedOn ? " и введённые вручную суммы." : ".");
    $("skipPrompt").checked = false;
    $("savePrompt").returnValue = "";
    $("savePrompt").showModal();
  }
}

$("savePrompt").onclose = () => {
  const action = $("savePrompt").returnValue;
  if (!action) return;
  setSkipPrompt($("skipPrompt").checked);
  if (action === "save") save();
};

$("editor").onsubmit = event => {
  event.preventDefault();
  const name = $("name").value.trim();
  const note = $("note").value.trim();
  const categories = report.plan.categories;
  const previousCategories = categories.slice();
  try {
    parseRules(note);
    if (!name) throw new Error("Укажите название.");
    if (categories.some((c, i) => i !== editingIndex && c.name.toLowerCase() === name.toLowerCase())) {
      throw new Error("Категория с таким названием уже есть.");
    }
    if (editingIndex < 0 && categories.length >= 300) throw new Error("Можно добавить не более 300 категорий.");
    if (editingIndex >= 0) categories.splice(editingIndex, 1);
    categories.splice(Number($("position").value), 0, {name, note, border: $("border").checked});
  } catch (error) {
    $("editorError").textContent = error.message;
    return;
  }
  applyCategory(previousCategories);
};

$("remove").onclick = () => {
  const categories = report.plan.categories;
  if (!confirm("Удалить категорию «" + categories[editingIndex].name + "» для всех срезов " + report.year + " года?")) return;
  const previousCategories = categories.slice();
  categories.splice(editingIndex, 1);
  applyCategory(previousCategories);
};

$("note").oninput = preview;
$("copy").onclick = () => {
  const names = [...new Set(parseRules($("note").value).map(rule => rule.value))];
  $("name").value = names.join("; ").slice(0, 250);
  $("name").focus();
};

document.querySelector(".format").onclick = () => {
  const taken = new Set();
  function markTaken(rows) {
    for (const row of rows) {
      taken.add(row.product.toLowerCase());
      taken.add(row.deal.toLowerCase());
    }
  }
  allocation.sources.forEach((rows, i) => {
    if (i !== editingIndex) markTaken(rows);
  });
  try {
    markTaken(distribute(report.rows, [{note: $("note").value}]).sources[0]);
  } catch (error) {
    $("editorError").textContent = error.message;
    return;
  }
  const options = $("options");
  options.replaceChildren();
  $("search").value = "";
  $("onlyProducts").checked = $("onlyFree").checked = true;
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
    label.classList.toggle("product", kinds.has("Продукт"));
    label.classList.toggle("free", !taken.has(value.toLowerCase()));
    if (label.matches(".product.free")) label.classList.add("free-product");
    const box = el("input");
    box.type = "checkbox";
    box.value = value;
    label.append(box, el("span", [...kinds].join(" / ") + ": " + value));
    options.append(label);
  }
  filterOptions();
  $("picker").showModal();
};
function filterOptions() {
  const query = $("search").value.toLowerCase().trim();
  const options = $("options");
  let visible = 0;
  for (const label of options.children) {
    label.hidden = ($("onlyProducts").checked && !label.classList.contains("product")) ||
      ($("onlyFree").checked && !label.classList.contains("free")) ||
      !label.textContent.toLowerCase().includes(query);
    if (!label.hidden) visible++;
  }
  $("noOptions").hidden = !options.childElementCount || visible > 0;
}
$("search").oninput = filterOptions;
$("onlyProducts").onchange = $("onlyFree").onchange = filterOptions;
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
$("export").onclick = exportExcel;
window.addEventListener("beforeunload", event => {
  if (!dirty) return;
  event.preventDefault();
  event.returnValue = "";
});
load("today");
