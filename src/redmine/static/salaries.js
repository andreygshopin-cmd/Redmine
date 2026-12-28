import {MONTHS, SOURCE, SUPPLEMENTS, calculate, chooseTransfers, decimal, prepareImport, setRate} from "./payroll-model.js";
import {newKeyFile, readKeyFile, protect, reveal} from "./payroll-crypto.js";
import {payrollImportFiles, readWorkbook} from "./payroll-xlsx.js";
import {overview, centers, employees, jumpTo, jumpToCenterColumn, installGrid} from "./payroll-tables.js";
import {overheadField, overheadPeriods} from "./payroll-report.js";
import {centersWorkbook, payrollTemplate, payrollWorkbook} from "./payroll-export.js";
import {planTeamCosts, showTeamPlan, teamCostPayload} from "./payroll-teams.js";

const $ = id => document.getElementById(id);
const year = Number($("year").defaultValue);
const endpoint = "/api/salaries/years/" + year;
const teamEndpoint = "/api/year-model/team-costs?with_transfers=true&year=" + year;
let teamPlan = null, pendingExit = null;
let month = Number($("month").dataset.month);
let snapshot, master, slots = {}, model;
const deletedMonths = new Set();
let dirty = false, busy = false, generation = 0;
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
  $("removeMonth").disabled = busy || !master || !hasMonthData(slots[month]);
  $("create").hidden = $("keyHint").hidden = !snapshot || !!snapshot.keyId;
  $("openKey").disabled = busy || !snapshot;
  for (const id of ["year","create","upload","month","file","key"]) $(id).disabled = busy;
  for (const input of $("overview").querySelectorAll("input")) input.disabled = busy;
  $("export").disabled = busy || !master || !(saved || dirty);
  $("downloadTemplate").disabled = busy || !master;
  $("exportCenters").disabled = $("export").disabled || $("centersPanel").hidden;
  $("fillTeams").disabled = $("exportCenters").disabled;
  $("fillOverhead").hidden = !$("centersPanel").hidden || !model || !overheadPeriods(model.periods).some(v => v != null);
  $("fillOverhead").disabled = busy || !master;
  $("teamSkip").disabled = $("teamPublish").disabled = busy;
  $("transfers").disabled = busy;
}

function clearPrivate() {
  generation++;
  master = model = snapshot = null;
  slots = {};
  deletedMonths.clear();
  dirty = busy = false;
  $("workspace").hidden = true;
  $("gate").hidden = false;
  for (const id of ["key","file","search"]) $(id).value = "";
  if ($("importMonthDialog").open) $("importMonthDialog").close("");
  closeRate();
  closeTeamPlan();
  closeSavePrompt();
  for (const id of ["employees","overview","count","centers","centerJump","centerCount","allocationWarning"]) $(id).replaceChildren();
  message("");
  controls();
}

function lock() {
  clearPrivate();
  location.reload();
}

function closeSavePrompt() {
  const leave = pendingExit;
  pendingExit = null;
  if ($("saveDialog").open) $("saveDialog").close();
  $("saveContext").textContent = "";
  return leave;
}

function offerSave({context = "", leave = null} = {}) {
  if (!master || busy || !dirty || $("saveDialog").open || $("teamDialog").open || $("rateDialog").open) return;
  if (!leave && $("overview").querySelector("[aria-invalid=true]")) return;
  pendingExit = leave;
  $("saveLater").textContent = leave ? "Остаться" : "Позже";
  $("leaveWithoutSave").hidden = !leave;
  $("saveContext").hidden = !context;
  $("saveContext").textContent = context;
  $("saveContext").className = $("message").className;
  $("saveHint").textContent = leave
    ? "При выходе без сохранения изменения за год будут потеряны."
    : "Изменения за год будут зашифрованы и сохранены. Если выбрать «Позже», они останутся только в этой вкладке до блокировки.";
  $("saveDialog").showModal();
}

function leavePage(leave) {
  if (dirty) offerSave({leave});
  else leave();
}

function goTo(url) {
  clearPrivate();
  location.assign(url);
}

async function request(url, options = {}) {
  const response = await fetch(url, {cache:"no-store", redirect:"error", ...options});
  if (response.status === 401 || response.status === 403) {
    if (snapshot || master) lock();
    throw Object.assign(new Error(), {status:response.status});
  }
  if (url === teamEndpoint && !response.ok) throw Object.assign(new Error(),{status:response.status});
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
  $("jump").textContent = "К месяцу · " + MONTHS[month-1];
  const canTransfer = SUPPLEMENTS.some(({key}) => {
    const {previous,next} = p.eligible[key];
    return previous || next;
  });
  $("transfers").hidden = !canTransfer;
  $("transfers").textContent = slots[month]?.transfers ? "Изменить переносы выплат" : "Проверить переносы выплат";
  overview(model, year, month);
  centers(model, year);
  employees(model.people, year, month);
  if (focus) jumpTo(month);
  controls();
}

const hoursError = "Укажите положительное число рабочих часов до 744.";

function commitSettings() {
  const invalid = $("overview").querySelector("[aria-invalid=true]");
  if (invalid) {
    message(invalid.dataset.hoursMonth ? hoursError : "Исправьте выделенные накладные. Введите сумму в рублях или оставьте поле пустым.", true);
    invalid.focus();
    return false;
  }
  return true;
}

let rateEdit = null;
function openRate(button) {
  if (!master || busy || !commitSettings()) return;
  const period = Number(button.dataset.rateMonth);
  const person = model.people.find(p=>p.id === button.dataset.id);
  if (!person) return;
  const {rate,rateMonth,source,override} = person.calendar[period];
  rateEdit = {period,id:person.id};
  $("rateTitle").textContent = `Ставка · ${MONTHS[period-1]} ${year}`;
  $("rateName").textContent = source.name;
  $("rateInput").value = String(rate ?? "").replace(".",",");
  $("rateInput").setCustomValidity("");
  $("rateReset").disabled = !override;
  const origin = override ? "Ставка задана вручную." : !rateMonth ? "Ставка не задана." :
    rateMonth === period ? "Ставка из Excel." : `Использована ставка за ${MONTHS[rateMonth-1].toLowerCase()}.`;
  $("rateHint").textContent = origin + " Ставка влияет на среднюю численность. Зарплата из файла уже учитывает ставку.";
  $("rateDialog").showModal();
  $("rateInput").select();
}

function closeRate() {
  rateEdit = null;
  if ($("rateDialog").open) $("rateDialog").close();
  $("rateInput").value = "";
  for (const id of ["rateTitle","rateName","rateHint"]) $(id).textContent = "";
}

function changeRate(value) {
  if (!master || busy || !rateEdit) return;
  const {period,id} = rateEdit;
  slots = setRate(slots,period,id,value);
  closeRate();
  dirty = true;
  render();
  message("Ставка изменена. Проверьте среднюю численность и нажмите «Сохранить».");
  offerSave();
}

function editOverview(input) {
  if (busy || !master || !input.matches("input[data-period],input[data-hours-month]")) return;
  const amount = decimal(input.value);
  const hoursMonth = Number(input.dataset.hoursMonth);
  dirty = true;
  if (hoursMonth ? !(amount > 0 && amount <= 744) : Number.isNaN(amount)) {
    controls();
    input.setAttribute("aria-invalid","true");
    message(hoursMonth ? hoursError : "Введите сумму накладных в рублях или оставьте поле пустым.", true);
    return;
  }
  input.removeAttribute("aria-invalid");
  if (hoursMonth) {
    slots[hoursMonth] = {...slots[hoursMonth], hours:amount};
    controls();
    message("Рабочие часы изменены. Нажмите «Сохранить», чтобы записать изменения.");
    return;
  }
  const [period,field] = overheadField(Number(input.dataset.period));
  slots[period] = {...slots[period], [field]:amount};
  model.periods[period][field] = amount;
  controls();
  overview(model,year,month);
  if (field === "overhead") centers(model,year,{overheadOnly:true});
  message("Накладные пересчитаны. Нажмите «Сохранить», чтобы записать изменения.");
}

function offerOverheadFill(input) {
  const from = Number(input.dataset.period);
  if (!master || busy || !(from >= 1 && from < 12) || $("overview").querySelector("[aria-invalid=true]")) return;
  const amount = slots[from]?.overhead;
  if (!Number.isFinite(amount)) return;
  const targets = MONTHS.map((_,i)=>i+1).filter(m=>m>from && slots[m]?.overhead !== amount);
  if (!targets.length) return;
  const labels = periods=>periods.map(m=>MONTHS[m-1].toLowerCase()).join(", ");
  const replaced = targets.filter(m=>slots[m]?.overhead != null);
  const value = amount.toLocaleString("ru-RU",{maximumFractionDigits:20});
  const warning = replaced.length ? "\nБудут заменены введённые суммы: "+labels(replaced)+"." : "";
  if (!confirm(`Скопировать накладные за ${MONTHS[from-1].toLowerCase()} во все следующие месяцы до декабря включительно?\n\n${year} год, по ${value} ₽ в месяц.\nИзменятся: ${labels(targets)}.${warning}`)) return;
  if (Date.now() - lastAction >= TIMEOUT) return lock();
  for (const m of targets) {
    slots[m] = {...slots[m],overhead:amount};
    model.periods[m].overhead = amount;
  }
  overview(model,year,month);
  centers(model,year,{overheadOnly:true});
  controls();
  message("Накладные заполнены: "+labels(targets)+". Нажмите «Сохранить», чтобы записать изменения.");
}

function downloadFile(name,blob) {
  const link = document.createElement("a");
  link.download = name;
  link.href = URL.createObjectURL(blob);
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 5000);
}

function downloadTemplate() {
  if (busy || !master) return;
  downloadFile(`Шаблон_YearModel_${month}_${year}.xlsx`,payrollTemplate());
  offerSave();
}

async function downloadExcel(centersOnly) {
  if (busy || !master || !commitSettings()) return;
  const contents = centersOnly ? "только центры затрат и показатели по ролям" : "сводку, всех сотрудников и центры затрат";
  if (!confirm(`Выгрузить ${contents} за ${year} год с текущими правками?\n\nФайл Excel содержит сведения о зарплатах без шифрования. Сохраните его в защищённом месте.`)) return;
  const ticket = generation;
  busy = true;
  controls();
  try {
    const current = await request("/api/salaries/access");
    if (ticket !== generation || !master) return;
    if (current.owner !== snapshot.owner || Date.now() - lastAction >= TIMEOUT) return lock();
    if (centersOnly) downloadFile(`Центры затрат-${year}.xlsx`,centersWorkbook(model,year));
    else downloadFile(`Зарплаты-${year}.xlsx`,payrollWorkbook(model,year,month));
    message("Выгрузка подготовлена в браузере. Файл Excel не зашифрован.");
  } catch {
    if (ticket === generation) message("Не удалось выгрузить Excel. Проверьте подключение и доступ.", true);
  } finally {
    busy = false;
    controls();
  }
  if (ticket === generation) offerSave({context:$("message").textContent});
}

function chooseMonth(value) {
  if (!master || busy || !value) return;
  if (!commitSettings()) {
    $("month").value = month;
    return;
  }
  month = value;
  render(true);
  offerSave();
}

function askTransfer(kind, count, component, period = month) {
  const previous = kind === "previous";
  const label = previous ? "за предыдущий год (" + (year - 1) + ")" : "на следующий год (" + (year + 1) + ")";
  const title = key => "«" + SOURCE.find(([field])=>field === key)[1] + "»";
  const formula = title(component.actual) + (previous ? " − " : " − перенос за предыдущий год − ") + title(component.paid);
  return confirm(`${MONTHS[period-1]} ${year} · ${component.label}\nЗаполнить затраты ${label}?\n\nПодходящих строк: ${count}.\n${formula}\n\n«ОК» — заполнить для этих строк. «Отмена» — пропустить перенос.`);
}

function reviewTransfers() {
  if (!master || busy || !slots[month]?.rows || !commitSettings()) return;
  const updated = chooseTransfers(year,slots,month,askTransfer);
  if (Date.now() - lastAction >= TIMEOUT) return lock();
  slots = updated;
  dirty = true;
  render();
  message("Переносы дежурств, бонусов и премий пересчитаны. Проверьте суммы и нажмите «Сохранить».");
  offerSave();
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
    message(loaded.length ? "Загружено месяцев из Excel — " + loaded.length + "." : "Для импорта выберите один или несколько файлов Excel.");
  } catch {
    if (ticket !== generation) return;
    if (master) return lock();
    message("Не удалось открыть данные. Проверьте файл-ключ и подключение. Запись не изменена.", true);
  } finally {
    busy = false;
    controls();
  }
}

function closeTeamPlan() {
  teamPlan = null;
  if ($("teamDialog").open) $("teamDialog").close();
  for (const id of ["teamPreview","teamSkipped","teamTitle","teamSummary","transferSummary","companyCostSummary"]) $(id).replaceChildren();
}

function finishTeamPlan(context = "") {
  closeTeamPlan();
  offerSave({context});
}

async function offerTeamUpdate() {
  if (busy || !master || !commitSettings()) return;
  const ticket = generation;
  busy = true;
  controls();
  try {
    const data = await request(teamEndpoint,{signal:AbortSignal.timeout(20000)});
    if (ticket !== generation || !master) return;
    if (data.owner !== snapshot.owner || data.year !== year || Date.now() - lastAction >= TIMEOUT) return lock();
    teamPlan = planTeamCosts(model,year,data.teams,data.overhead_team,data.transfers,data.company_costs);
  } catch {
    if (ticket !== generation) return;
    message("Не удалось получить команды. Данные остались в форме. Повторите перенос.",true);
  } finally {
    if (ticket === generation) { busy = false; controls(); }
  }
  if (ticket !== generation) return;
  if (teamPlan) showTeamPlan(teamPlan,year);
  else finishTeamPlan($("message").textContent);
}

async function publishTeams() {
  if (!master || busy || !teamPlan || (!teamPlan.changes.length && !teamPlan.transfers && !teamPlan.companyCosts)) return;
  if (Date.now() - lastAction >= TIMEOUT) return lock();
  const ticket = generation, body = JSON.stringify(teamCostPayload(snapshot.owner,teamPlan));
  busy = true;
  controls();
  try {
    const result = await request(teamEndpoint,{
      method:"PUT", headers:{"Content-Type":"application/json"}, body, signal:AbortSignal.timeout(30000),
    });
    if (ticket !== generation) return;
    message(`Модель ${year} года обновлена. Команд — ${result.updated}.`+
      (teamPlan.companyCosts ? " Итоги по выплатам для решений обновлены." : ""));
  } catch (error) {
    if (ticket !== generation) return;
    const reason = error.status === 409 ? "Команды, срез Redmine или привязки изменились после проверки. Затраты не записаны."
      : error.status === 422 ? "Затраты не записаны. Проверьте суммы."
      : "Не удалось подтвердить запись в модель.";
    message(reason + " Повторите перенос и проверьте суммы перед подтверждением.",true);
  } finally {
    if (ticket === generation) {
      busy = false;
      controls();
      finishTeamPlan($("message").textContent);
    }
  }
}

function chooseImportMonth(fileMonth) {
  const dialog = $("importMonthDialog");
  $("useFormMonth").textContent = "На форме: " + MONTHS[month-1];
  $("useFormMonth").value = month;
  $("useFileMonth").textContent = "В файле: " + MONTHS[fileMonth-1];
  $("useFileMonth").value = fileMonth;
  dialog.returnValue = "";
  return new Promise(resolve => {
    dialog.addEventListener("close", () => resolve(Number(dialog.returnValue)), {once:true});
    dialog.showModal();
  });
}

async function loadExcel() {
  const files = Array.from($("file").files);
  $("file").value = "";
  if (!master || busy || !files.length || !commitSettings()) return;
  const ticket = generation;
  busy = true;
  controls();
  let reading = "";
  try {
    const batch = payrollImportFiles(files, year);
    if (batch.length === 1 && batch[0].month !== month) {
      batch[0].month = await chooseImportMonth(batch[0].month);
      if (ticket !== generation) return;
      if (!batch[0].month) return message("Загрузка отменена.");
    }
    const replacements = batch.filter(item => slots[item.month]?.rows).map(item => MONTHS[item.month-1].toLowerCase());
    if (replacements.length && !confirm(`Заменить данные Excel за ${year} год: ${replacements.join(", ")}? Последующие месяцы будут пересчитаны.`)) {
      message("Загрузка отменена.");
      return;
    }
    // Each legacy import depends on earlier months. Commit the whole batch only after the last file succeeds.
    let draft = slots, totalRows = 0;
    for (const [index, {month:period, file}] of batch.entries()) {
      reading = file.name;
      message(`Читаем Excel: ${MONTHS[period-1]} ${year} · файл ${index+1} из ${batch.length}…`);
      const rows = await readWorkbook(file);
      if (ticket !== generation) return;
      if (Date.now() - lastAction >= TIMEOUT) return lock();
      draft = prepareImport(year, draft, period, rows, (kind,count,component) => askTransfer(kind,count,component,period));
      totalRows += rows.length;
    }
    if (Date.now() - lastAction >= TIMEOUT) return lock();
    reading = "";
    slots = draft;
    month = batch.at(-1).month;
    dirty = true;
    $("search").value = "";
    render(true);
    if ($("grid").getBoundingClientRect().top < 0) $("grid").scrollIntoView();
    const summary = batch.length === 1 ? `${MONTHS[month-1]} ${year}` : `${year} год · загружено месяцев: ${batch.length}`;
    message(`${summary} · строк из Excel: ${totalRows}.`);
  } catch (error) {
    if (ticket === generation) {
      message("Импорт не выполнен. " + (reading ? "«" + reading + "»: " : "") + (error.message || "Не удалось прочитать файл."), true);
      $("message").scrollIntoView({block:"nearest"});
    }
    return;
  } finally {
    if (ticket === generation) { busy = false; controls(); }
  }
  if (ticket === generation) await offerTeamUpdate();
}

function hasMonthData(slot) {
  return !!slot && (slot.rows != null || slot.hours != null || slot.overhead != null || slot.rates != null);
}

function removeMonth() {
  if (!master || busy || !commitSettings() || !hasMonthData(slots[month])) return;
  const period = `${MONTHS[month-1]} ${year}`;
  if (!confirm(`Удалить данные за месяц «${period}»?\n\nУдалятся загрузка Excel, ручные ставки, часы и накладные этого месяца. Остальные загрузки сохранятся. Затраты и прогноз пересчитаются. «Модель года» не изменится.\n\nДо сохранения удаление можно отменить.`)) return;
  // January and December also store independent adjustments for adjacent years.
  const slot = slots[month];
  if (month === 1 && slot.previousOverhead != null) slots[month] = {previousOverhead:slot.previousOverhead};
  else if (month === 12 && slot.nextOverhead != null) slots[month] = {nextOverhead:slot.nextOverhead};
  else delete slots[month];
  deletedMonths.add(String(month));
  dirty = true;
  $("overview").replaceChildren();
  render();
  message(`${period}: данные удалены из формы. Затраты и прогноз пересчитаны.`);
  offerSave({context:$("message").textContent});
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
    if (Object.keys(months).length || Object.keys(snapshot.months).length) {
      const payload = {owner, revision, keyId:master.id, months, action:remove ? "delete_year" : "save"};
      if (!remove) {
        const deleted = [...deletedMonths].filter(m => snapshot.months[m] && !months[m]);
        if (deleted.length) Object.assign(payload, {action:"delete_months", deleted});
      }
      const body = JSON.stringify(payload);
      const result = await request(endpoint, {method:"PUT", headers:{"Content-Type":"application/json"}, body});
      if (ticket !== generation) return;
      snapshot = {owner, year, revision:result.revision, keyId:master.id, months};
    }
    if (remove) {
      slots = {};
      $("search").value = "";
      $("overview").replaceChildren();
    }
    deletedMonths.clear();
    dirty = false;
    render();
    message(remove ? `Данные за ${year} год удалены.` : `Данные за ${year} год зашифрованы и сохранены.`);
    return true;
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
    deletedMonths.clear();
    $("overview").replaceChildren();
    dirty = false;
    render();
    message("Изменения отменены.");
  } catch {
    lock();
  } finally {
    busy = false;
    controls();
  }
}

export async function init() {
  if (!globalThis.crypto?.subtle || !globalThis.DecompressionStream) {
    message("Для работы с зарплатами нужен современный браузер с поддержкой Web Crypto и HTTPS.", true);
    $("retry").hidden = false;
    return;
  }
  MONTHS.forEach((name, i) => $("month").add(new Option(name, i + 1)));
  installGrid();
  $("last").textContent = "К итогу за год";
  $("year").value = year;
  message("Проверяем доступ…");
  const ticket = generation;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 20000);
  try {
    const data = await request(endpoint, {signal:controller.signal});
    if (ticket !== generation) return;
    if (data.year !== year || !Number.isInteger(data.owner) || !data.months || typeof data.months !== "object") throw Error();
    snapshot = data;
    message("Для открытия данных требуется файл-ключ.");
    controls();
  } catch (error) {
    if (ticket !== generation) return;
    snapshot = null;
    controls();
    $("retry").hidden = false;
    if (controller.signal.aborted) message("Сервер не ответил за 20 секунд. Повторите загрузку.", true);
    else if (error.status === 401) message("Сеанс завершён. Повторите загрузку и войдите на сайт.", true);
    else if (error.status === 403) message("Не удалось подтвердить доступ CFO. Проверьте права учётной записи.", true);
    else message("Хранилище недоступно. Проверьте подключение и повторите загрузку.", true);
  } finally {
    clearTimeout(timer);
  }
}

$("year").onchange = () => {
  const value = Number($("year").value);
  $("year").value = year;
  if (busy || value === year || !Number.isInteger(value) || value < 2000 || value > 2100) return;
  leavePage(() => goTo("/salaries?year=" + value));
};
$("backToModel").onclick = event => {
  if (!dirty || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
  event.preventDefault();
  leavePage(() => goTo($("backToModel").href));
};
$("create").onclick = generateKey;
$("openKey").onclick = () => $("key").click();
$("key").onchange = unlock;
$("lock").onclick = () => busy ? lock() : leavePage(lock);
$("upload").onclick = () => { if (commitSettings()) $("file").click(); };
$("file").onchange = loadExcel;
$("month").onchange = () => chooseMonth(Number($("month").value));
$("centerJump").onchange = event => {
  jumpToCenterColumn(event.target.value);
  offerSave();
};
$("centerMonths").onclick = () => {
  $("centerJump").value = "";
  jumpToCenterColumn("");
  offerSave();
};
$("centerTotals").onclick = () => {
  $("centerJump").value = "";
  jumpToCenterColumn("center-annual");
  offerSave();
};
$("rateDialog").oncancel = closeRate;
$("rateCancel").onclick = closeRate;
$("rateReset").onclick = () => changeRate(null);
$("rateInput").oninput = event => event.target.setCustomValidity("");
$("rateForm").onsubmit = event => {
  event.preventDefault();
  const input = $("rateInput"), value = decimal(input.value);
  if (!Number.isFinite(value) || value < 0) {
    input.setCustomValidity("Введите ставку не меньше нуля.");
    input.reportValidity();
    return;
  }
  changeRate(value);
};
for (const id of ["overview", "employees"]) $(id).onclick = event => {
  const rate = event.target.closest("button[data-rate-month]");
  if (rate) return openRate(rate);
  const button = event.target.closest("button[data-month]");
  if (button) chooseMonth(Number(button.dataset.month));
};
$("overview").oninput = event => editOverview(event.target);
$("overview").addEventListener("focusin", event => {
  const input = event.target;
  if (!model) return;
  input.scrollIntoView({block:"nearest",inline:"nearest"});
  if (!input.matches("input[data-period],input[data-hours-month]") || input.hasAttribute("aria-invalid")) return;
  const [period,field] = input.dataset.hoursMonth ? [Number(input.dataset.hoursMonth),"hours"] : overheadField(Number(input.dataset.period));
  input.value = String(model.periods[period][field] ?? "").replace(".",",");
  input.select();
});
$("overview").addEventListener("focusout", () => { if (model) overview(model,year,month); });
for (const id of ["overview","search"]) {
  $(id).onkeydown = event => {
    if (event.key !== "Enter" || !event.target.matches("input")) return;
    event.preventDefault(); // Do not activate the newly focused dialog button with the same Enter.
    event.target.blur();
  };
  $(id).addEventListener("change", event => {
    if (!event.target.matches("input")) return;
    if (event.target.hasAttribute("data-period")) offerOverheadFill(event.target);
    if (model && event.target.dataset.hoursMonth && !event.target.hasAttribute("aria-invalid")) render();
    // Let a clicked command handle its own save prompt rather than interrupting the click on blur.
    if (!pointerCommand) offerSave();
  });
}
$("search").oninput = () => { if (model) employees(model.people, year, month); };
$("expand").onchange = () => {
  if (model) {
    employees(model.people, year, month);
    jumpTo(month);
    offerSave();
  }
};
for (const id of ["first","jump","last"]) {
  $(id).onclick = () => {
    jumpTo(id === "first" ? 0 : id === "last" ? 13 : month);
    offerSave();
  };
}
$("save").onclick = () => persist();
$("saveLater").onclick = closeSavePrompt;
$("saveDialog").oncancel = event => { event.preventDefault(); closeSavePrompt(); };
$("leaveWithoutSave").onclick = () => {
  const leave = closeSavePrompt();
  if (leave) leave();
};
$("saveNow").onclick = async () => {
  const leave = closeSavePrompt();
  if (await persist() && leave) leave();
};
$("export").onclick = () => downloadExcel(false);
$("downloadTemplate").onclick = downloadTemplate;
$("exportCenters").onclick = () => downloadExcel(true);
$("fillTeams").onclick = $("fillOverhead").onclick = offerTeamUpdate;
$("teamSkip").onclick = () => finishTeamPlan();
$("teamPublish").onclick = publishTeams;
$("teamDialog").oncancel = event => {
  event.preventDefault();
  if (!busy) finishTeamPlan();
};
$("transfers").onclick = reviewTransfers;
$("removeMonth").onclick = removeMonth;
$("remove").onclick = () => persist(true);
$("cancel").onclick = cancel;

let pointerCommand = false;
for (const event of ["pointerdown","keydown","input","wheel","touchstart"]) {
  window.addEventListener(event, e => {
    pointerCommand = (event === "pointerdown" || event === "touchstart") &&
      !!e.target.closest?.("button,a,select,input[type=checkbox],label:has(#expand)");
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
