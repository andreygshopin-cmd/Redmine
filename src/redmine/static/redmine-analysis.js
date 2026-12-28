import {readKeyFile,reveal} from "./payroll-crypto.js";
import {normalize} from "./payroll-model.js";
import {spendingLeaders} from "./redmine-leaders.js?v=1";

const $ = id=>document.getElementById(id);
const dateLabel = day=>day.split("-").reverse().join(".");
const number = new Intl.NumberFormat("ru-RU",{maximumFractionDigits:4});
const percent = new Intl.NumberFormat("ru-RU",{style:"percent",maximumFractionDigits:1});
let report, result, timer, requestId = 0;

async function get(url) {
  const response = await fetch(url,{cache:"no-store"});
  const data = await response.json().catch(()=>null);
  if (!response.ok || !data) throw Error(typeof data?.detail === "string" ? data.detail : "Не удалось получить данные. Проверьте доступ CFO.");
  return data;
}

function choices(id, names) {
  const container = $(id).querySelector(".direction-options");
  container.replaceChildren();
  function option(name, checked) {
    const label = document.createElement("label");
    const box = document.createElement("input");
    box.type = "checkbox";
    box.value = name;
    box.checked = checked;
    label.append(box,name);
    container.append(label);
    return box;
  }
  const all = option("Выбрать все",false);
  const boxes = names.map(name=>option(name,id !== "origin" || normalize(name) !== "скамейка"));
  function update() {
    const checked = boxes.filter(box=>box.checked);
    all.checked = checked.length === boxes.length;
    all.indeterminate = !all.checked && checked.length > 0;
    $(id).querySelector("summary").textContent = all.checked ? "Все направления"
      : checked.length === 1 ? checked[0].value
      : checked.length ? "Выбрано: "+checked.length+" из "+boxes.length : "Не выбрано";
  }
  container.onchange = event=>{
    if (event.target === all) for (const box of boxes) box.checked = all.checked;
    update();
    render();
  };
  update();
}

const filters = [...document.querySelectorAll(".direction-choice")];
document.addEventListener("click",event=>{
  for (const filter of filters) if (!filter.contains(event.target)) filter.open = false;
});
document.addEventListener("keydown",event=>{
  if (event.key === "Escape") for (const filter of filters) filter.open = false;
});

function render() {
  if (!result) return;
  const selected = id=>new Set([...$(id).querySelectorAll("label:not(:first-child) input:checked")].map(b=>b.value));
  const origins = selected("origin"), targets = selected("target");
  const rows = result.rows.filter(row=>origins.has(row.origin) && targets.has(row.target));
  $("rows").replaceChildren();
  for (const row of rows) {
    const tr = $("rows").insertRow();
    const cells = [row.user,row.origin,row.target,number.format(row.hours),number.format(row.total),percent.format(row.share)];
    cells.forEach((value,i)=>{
      const cell = tr.insertCell();
      cell.textContent = value;
      if (i>=3) cell.className = "number";
    });
  }
  $("analysisResults").hidden = !rows.length;
  $("analysisResults").scrollTop = 0;
  $("status").textContent = (rows.length ? "Показано сотрудников: "+rows.length+" из "+result.rows.length+"."
    : "По выбранным условиям сотрудников нет.")+" Всего сотрудников в списаниях: "+report.people.length+".";
}

function clearResults() {
  clearTimeout(timer);
  result = null;
  $("rows").replaceChildren();
  $("unresolved").querySelector("ul").replaceChildren();
  $("unresolved").hidden = $("analysisResults").hidden = true;
  $("analysisKey").value = "";
  $("status").textContent = "";
}

function error(message) {
  $("notice").textContent = message;
  $("notice").hidden = !message;
}

async function loadPeriod() {
  const id = ++requestId;
  report = null;
  clearResults();
  error("");
  $("coverage").textContent = "";
  $("show").disabled = true;
  for (const filter of filters) {
    filter.open = false;
    filter.inert = true;
    filter.querySelector("summary").textContent = "Нет данных";
  }
  if (!$("period").checkValidity()) return error("Проверьте даты периода.");
  const start = $("start").value, end = $("end").value;
  if (start > end) return error("Начало периода не может быть позже его окончания.");
  $("status").textContent = "Проверяю сохранённые срезы…";
  try {
    const data = await get("/api/year-model/redmine/analysis?"+new URLSearchParams({start,end}));
    if (id !== requestId) return;
    $("status").textContent = "";
    $("coverage").textContent = "Данные с "+dateLabel(start)+" по "+dateLabel(data.through)+
      ". Срезы Redmine: "+data.snapshots.map(dateLabel).join(", ")+".";
    if (!data.employee_directions.length) return error("Нет направлений в плане на "+end.slice(0,4)+" год.");
    if (!data.people.length) return error("В выбранном периоде нет списаний.");
    report = data;
    choices("origin",data.employee_directions);
    choices("target",data.project_directions);
    for (const filter of filters) filter.inert = false;
    $("show").disabled = false;
    $("status").textContent = "Нажмите «Показать» и выберите файл-ключ CFO. Ключ остаётся в браузере.";
  } catch (e) {
    if (id !== requestId) return;
    $("status").textContent = "";
    error(e.message);
  }
}

async function analyze() {
  const file = $("analysisKey").files[0];
  if (!file || !report) return;
  clearResults();
  error("");
  const id = ++requestId;
  const year = Number(report.end.slice(0,4)), month = Number(report.end.slice(5,7));
  $("show").disabled = true;
  $("status").textContent = "Сопоставляю сотрудников с направлениями…";
  try {
    if (file.size > 4096) throw Error();
    const key = await readKeyFile(await file.text());
    const snapshot = await get("/api/salaries/years/"+year);
    const slots = await reveal(snapshot,key);
    const access = await get("/api/salaries/access");
    if (id !== requestId || document.hidden) return;
    if (snapshot.year !== year || access.owner !== snapshot.owner) throw Error();
    const roster = slots[month]?.rows;
    if (!roster?.length) {
      $("status").textContent = "";
      return error("Нет сохранённых зарплат за "+String(month).padStart(2,"0")+"."+year+". Выберите другой конец периода или загрузите зарплаты.");
    }
    result = spendingLeaders(report,roster);
    const details = $("unresolved");
    details.hidden = !result.issues.length;
    details.querySelector("summary").textContent = "Не удалось сопоставить сотрудников: "+result.issues.length;
    for (const {user,reason} of result.issues) {
      const li = document.createElement("li");
      li.textContent = user+": "+reason;
      details.querySelector("ul").append(li);
    }
    render();
    timer = setTimeout(hide,15*60*1000);
  } catch {
    if (id !== requestId) return;
    $("status").textContent = "";
    error("Проверьте файл-ключ CFO и доступ к зарплатам.");
  } finally {
    if (id === requestId) $("show").disabled = false;
  }
}

function hide() {
  if (!report) return;
  ++requestId;
  clearResults();
  $("show").disabled = false;
  $("status").textContent = "Для просмотра снова нажмите «Показать» и выберите ключ CFO.";
}
$("start").onchange = $("end").onchange = loadPeriod;
$("period").onsubmit = event=>{
  event.preventDefault();
  if (report && !$("show").disabled) $("analysisKey").click();
};
$("analysisKey").onchange = analyze;
window.addEventListener("pagehide",hide);
document.addEventListener("visibilitychange",()=>{ if (document.hidden) hide(); });
loadPeriod();
