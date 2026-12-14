import {MONTHS, calculate, decimal, prepareImport} from "./payroll-model.js";
import {newKeyFile, readKeyFile, protect, reveal} from "./payroll-crypto.js";
import {readWorkbook} from "./payroll-xlsx.js";
import {overview, employees, jumpTo} from "./payroll-tables.js";

const $ = id => document.getElementById(id);
const year = Number($("year").defaultValue);
const endpoint = "/api/salaries/years/" + year;
let month = Number($("month").dataset.month);
let snapshot, master, slots = {}, model;
let dirty = false, editing = false, busy = false, generation = 0;
const TIMEOUT = 15 * 60 * 1000;
let lastAction = Date.now();

function message(text, error = false) {
  $("message").textContent = text;
  $("message").className = error ? "error" : "";
}

function controls() {
  const saved = !!snapshot && Object.keys(snapshot.months).length > 0;
  $("state").hidden = $("lock").hidden = !master;
  $("state").className = dirty ? "dirty" : "";
  $("state").textContent = dirty ? "Есть несохранённые изменения" : saved ? "Сохранено" : "Нет сохранённых данных";
  $("save").disabled = $("cancel").disabled = busy || !dirty;
  $("remove").disabled = busy || !(saved || dirty);
  $("create").hidden = $("keyHint").hidden = !snapshot || !!snapshot.keyId;
  $("openKey").disabled = busy || !snapshot;
  for (const id of ["year","create","upload","month","hours","overhead","file","key"]) $(id).disabled = busy;
}

function clearPrivate() {
  generation++;
  master = model = snapshot = null;
  slots = {};
  dirty = editing = busy = false;
  $("workspace").hidden = true;
  $("gate").hidden = false;
  for (const id of ["key","file","overhead","hours","search"]) $(id).value = "";
  for (const id of ["employees","overview","count"]) $(id).replaceChildren();
  message("");
  controls();
}

function lock() {
  clearPrivate();
  location.reload();
}

async function request(url, options = {}) {
  const response = await fetch(url, {cache:"no-store", redirect:"error", ...options});
  if (response.status === 401 || response.status === 403) {
    lock();
    throw Error();
  }
  if (response.status === 409) throw new Error("Данные изменились в другой вкладке. Откройте год заново перед сохранением.");
  if ([413,422].includes(response.status)) throw new Error("Не удалось сохранить данные. Проверьте объём загрузки.");
  if (!response.ok) throw Error();
  return response.json();
}

async function checkSession() {
  const ticket = generation;
  try {
    if (master && Date.now() - lastAction >= TIMEOUT) return lock();
    if (snapshot) {
      const current = await request("/api/salaries/access");
      if (ticket !== generation) return;
      if (current.owner !== snapshot.owner) return lock();
    }
    if (!document.hidden) document.body.hidden = false;
  } catch {
    if (ticket === generation && master) lock();
  }
}

function render(focus = false) {
  model = calculate(year, slots);
  const p = model.periods[month];
  $("month").value = month;
  $("hours").value = String(p.hours).replace(".", ",");
  $("overhead").value = String(p.overhead ?? "").replace(".", ",");
  $("jump").textContent = "К месяцу · " + MONTHS[month-1];
  overview(model.periods, month);
  employees(model.people, year, month);
  if (focus) jumpTo(month);
  controls();
}

function commitSettings() {
  if (!editing) return true;
  const hours = decimal($("hours").value), overhead = decimal($("overhead").value);
  if (!Number.isFinite(hours) || hours <= 0 || hours > 744) {
    message("Укажите положительное число рабочих часов до 744.", true);
    return false;
  }
  if (Number.isNaN(overhead)) {
    message("Введите сумму накладных в рублях или оставьте поле пустым.", true);
    return false;
  }
  slots[month] = {...slots[month], hours, overhead};
  editing = false;
  message("Изменения видны в таблице. Нажмите «Сохранить», чтобы записать их за год.");
  render();
  return true;
}

function chooseMonth(value) {
  if (!master || busy || !value) return;
  if (!commitSettings()) {
    $("month").value = month;
    return;
  }
  month = value;
  render(true);
}

function askTransfer(kind, count) {
  const previous = kind === "previous";
  const label = previous ? "за предыдущий год (" + (year - 1) + ")" : "на следующий год (" + (year + 1) + ")";
  const formula = previous ? "Факт − выплаты" : "Факт − затраты за предыдущий год − выплаты";
  return confirm(`${MONTHS[month-1]} ${year}. Заполнить затраты ${label}?\n\nПодходящих строк: ${count}.\n${formula} с начала года.\n\n«ОК» — заполнить для этих строк. «Отмена» — пропустить перенос.`);
}

function generateKey() {
  if (busy || master || !snapshot || snapshot.keyId) return;
  const link = document.createElement("a");
  link.download = "SMS-CFO.key";
  link.href = URL.createObjectURL(new Blob([newKeyFile()], {type:"application/octet-stream"}));
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 5000);
  message("Сохраните файл-ключ и его резервную копию. Затем нажмите «Выбрать файл-ключ».");
}

async function unlock() {
  const file = $("key").files[0];
  $("key").value = "";
  if (busy || !file || master || !snapshot) return;
  const ticket = generation;
  busy = true;
  controls();
  try {
    if (file.size > 4096) throw Error();
    const key = await readKeyFile(await file.text());
    const opened = await reveal(snapshot, key);
    const current = await request("/api/salaries/access");
    if (ticket !== generation) return;
    if (current.owner !== snapshot.owner) return lock();
    lastAction = Date.now();
    master = key;
    slots = opened;
    $("workspace").hidden = false;
    $("gate").hidden = true;
    const loaded = Object.keys(slots).filter(k => slots[k].rows);
    if (loaded.length) month = Number(loaded.at(-1));
    render();
    message(loaded.length ? "Загружено месяцев из Excel — " + loaded.length + "." : "Выберите месяц для загрузки Excel.");
  } catch {
    if (ticket !== generation) return;
    if (master) return lock();
    message("Не удалось открыть данные. Проверьте файл-ключ и подключение. Запись не изменена.", true);
  } finally {
    busy = false;
    controls();
  }
}

async function loadExcel() {
  const file = $("file").files[0];
  $("file").value = "";
  if (!master || busy || !file || !commitSettings()) return;
  const ticket = generation;
  busy = true;
  controls();
  message("Читаем Excel в браузере…");
  try {
    const rows = await readWorkbook(file);
    if (ticket !== generation) return;
    if (slots[month]?.rows && !confirm(`Заменить загрузку за ${MONTHS[month-1].toLowerCase()} ${year}? Последующие месяцы будут пересчитаны.`)) {
      message("Загрузка отменена.");
      return;
    }
    const draft = prepareImport(year, slots, month, rows, askTransfer);
    if (ticket !== generation || Date.now() - lastAction >= TIMEOUT) return lock();
    slots = draft;
    dirty = true;
    $("search").value = "";
    render(true);
    $("grid").scrollTop = 0;
    message(`${MONTHS[month-1]} ${year} · строк из Excel — ${rows.length}. Проверьте расчёт и нажмите «Сохранить».`);
  } catch (error) {
    if (ticket === generation) message(error.message || "Не удалось прочитать файл.", true);
  } finally {
    busy = false;
    controls();
  }
}

async function persist(remove = false) {
  if (busy || !master || (!remove && (!dirty || !commitSettings()))) return;
  if (remove && !confirm(`Удалить все данные за ${year} год?\n\nБудут удалены все загрузки сотрудников, накладные, правки часов и несохранённые изменения за этот год. Отменить удаление нельзя.`)) return;
  const ticket = generation;
  busy = true;
  controls();
  const {revision,owner} = snapshot;
  message(remove ? "Удаляем данные за год…" : "Шифруем и сохраняем…");
  try {
    const months = remove ? {} : await protect(slots, master, owner, year, revision + 1);
    if (ticket !== generation) return;
    if (!remove || Object.keys(snapshot.months).length) {
      const body = JSON.stringify({owner, revision, keyId:master.id, months, action:remove ? "delete_year" : "save"});
      const result = await request(endpoint, {method:"PUT", headers:{"Content-Type":"application/json"}, body});
      if (ticket !== generation) return;
      snapshot = {owner, year, revision:result.revision, keyId:master.id, months};
    }
    if (remove) {
      slots = {};
      $("search").value = "";
    }
    dirty = editing = false;
    render();
    message(remove ? `Данные за ${year} год удалены.` : `Данные за ${year} год зашифрованы и сохранены.`);
  } catch (error) {
    if (ticket === generation) message(error.message?.startsWith("Данные изменились") || error.message?.startsWith("Не удалось сохранить")
      ? error.message : "Не удалось подтвердить запись. Проверьте подключение и сохранённые данные.", true);
  } finally {
    busy = false;
    controls();
  }
}

async function cancel() {
  if (busy || !master || !dirty || !confirm("Отменить все несохранённые изменения за год?")) return;
  const ticket = generation;
  busy = true;
  controls();
  try {
    const original = await reveal(snapshot, master);
    if (ticket !== generation) return;
    slots = original;
    dirty = editing = false;
    render();
    message("Изменения отменены.");
  } catch {
    lock();
  } finally {
    busy = false;
    controls();
  }
}

async function init() {
  if (!globalThis.crypto?.subtle || !globalThis.DecompressionStream) {
    message("Для работы с зарплатами нужен современный браузер с поддержкой Web Crypto и HTTPS.", true);
    return;
  }
  MONTHS.forEach((name, i) => $("month").add(new Option(name, i + 1)));
  $("last").textContent = "К " + (year + 1);
  $("year").value = year;
  try {
    snapshot = await request(endpoint);
    if (snapshot.year !== year || !Number.isInteger(snapshot.owner)) throw Error();
    message("Для открытия данных требуется файл-ключ.");
    controls();
  } catch {
    snapshot = null;
    message("Хранилище недоступно. Проверьте подключение и обновите страницу.", true);
  }
}

$("year").onchange = () => {
  const value = Number($("year").value);
  if (busy || value === year || !Number.isInteger(value) || value < 2000 || value > 2100 ||
      (dirty && !confirm("Перейти к другому году и потерять несохранённые изменения?"))) {
    $("year").value = year;
    return;
  }
  clearPrivate();
  location.assign("/salaries?year=" + value);
};
$("create").onclick = generateKey;
$("openKey").onclick = () => $("key").click();
$("key").onchange = unlock;
$("lock").onclick = lock;
$("upload").onclick = () => { if (commitSettings()) $("file").click(); };
$("file").onchange = loadExcel;
$("month").onchange = () => chooseMonth(Number($("month").value));
for (const id of ["overview", "employees"]) $(id).onclick = event => {
  const button = event.target.closest("button[data-month]");
  if (button) chooseMonth(Number(button.dataset.month));
};
for (const id of ["hours","overhead"]) {
  $(id).oninput = () => { editing = dirty = true; controls(); };
  $(id).onchange = commitSettings;
}
$("search").oninput = () => { if (model) employees(model.people, year, month); };
$("expand").onchange = () => {
  if (model) {
    employees(model.people, year, month);
    jumpTo(month);
  }
};
$("first").onclick = () => jumpTo(0);
$("jump").onclick = () => jumpTo(month);
$("last").onclick = () => jumpTo(13);
$("save").onclick = () => persist();
$("remove").onclick = () => persist(true);
$("cancel").onclick = cancel;

for (const event of ["pointerdown","keydown","input","wheel","touchstart"]) {
  window.addEventListener(event, () => {
    if (master && Date.now() - lastAction >= TIMEOUT) return lock();
    lastAction = Date.now();
  }, {capture:true, passive:true});
}
document.addEventListener("visibilitychange", () => {
  if (document.hidden) document.body.hidden = true;
  else checkSession();
});
window.addEventListener("beforeunload", event => {
  if (dirty) { event.preventDefault(); event.returnValue = true; }
});
window.addEventListener("pagehide", clearPrivate);
window.addEventListener("pageshow", event => { if (event.persisted) lock(); });
setInterval(() => { if (master && Date.now() - lastAction >= TIMEOUT) lock(); }, 5000);
setInterval(() => { if (master && !document.hidden) checkSession(); }, 60000);
init();
