import {readProjectCenters} from "./payroll-xlsx.js?v=2";
import {normalize} from "./payroll-model.js";

const $ = id => document.getElementById(id);
const editing = document.body.dataset.mode === "centers";
const centersApi = "/api/year-model/redmine/centers";
const api = editing ? centersApi : "/api/year-model/redmine";
const fmt = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:4});
const collator = new Intl.Collator("ru", {numeric:true, sensitivity:"base"});
const size = 500;
let data, page = 0;

async function request(path, options = {}) {
  const response = await fetch(path, {cache:"no-store", ...options});
  if (response.status === 401) throw Error("Войдите на сайт заново.");
  if (response.status === 403) throw Error("Нет доступа к данным модели.");
  const result = await response.json().catch(()=>null);
  if (!response.ok || !result) throw Error(typeof result?.detail === "string" ? result.detail : "Ошибка запроса. Обновите страницу и повторите попытку.");
  return result;
}

function notify(text, success = false) {
  $("notice").hidden = !text;
  $("notice").classList.toggle("success",success);
  $("notice").textContent = text;
}

function busy(working) {
  for (const id of ["dates","add","import","search","missing","back","next"]) $(id).disabled = working;
  $("rows").inert = working;
  for (const el of $("edit").elements) el.disabled = working;
  if (!working && data) {
    $("back").disabled = page === 0;
    $("next").disabled = (page+1)*size >= filteredItems().length;
  }
}

function cell(row,text,style="") {
  const td = row.insertCell();
  td.textContent = text;
  td.className = style;
  return td;
}

function displayDate(value) {
  return value.split("-").reverse().join(".");
}

function filteredItems() {
  const search = normalize($("search").value);
  return data.items.filter(item => (!search || item.search.includes(search))
    && (editing || !$("missing").checked || !item.center));
}

function render(scrollTop=0) {
  const filtered = filteredItems();
  page = Math.min(page,Math.max(0,Math.ceil(filtered.length/size)-1));
  const start = page*size, end = Math.min(start+size,filtered.length);
  $("rows").replaceChildren();
  for (const item of filtered.slice(start,end)) {
    const row = $("rows").insertRow();
    cell(row,item.project);
    if (!editing) cell(row,item.user);
    const center = cell(row,item.center || "Не назначен",item.center ? "" : "missing");
    if (editing || !item.center) {
      const button = document.createElement("button");
      button.className = "button";
      button.textContent = editing ? "Изменить" : "Назначить";
      button.setAttribute("aria-label",button.textContent+" центр затрат: "+item.project);
      button.onclick = () => edit(item);
      (editing ? cell(row,"") : center).append(button);
    }
    if (!editing) cell(row,fmt.format(item.hours),"number");
  }
  $("status").textContent = editing
    ? `Проектов: ${filtered.length} из ${data.items.length}. Центров затрат: ${new Set(filtered.map(i=>i.center)).size}.`
    : data.day ? `01.01.${data.day.slice(0,4)} – ${displayDate(data.day)} · Проектов: ${new Set(filtered.map(i=>i.project_id)).size} · Пользователей: ${new Set(filtered.map(i=>i.user_id)).size} · Строк: ${filtered.length} из ${data.items.length}` : "";
  $("total").textContent = editing ? "" : fmt.format(filtered.reduce((sum,i)=>sum+Number(i.hours),0));
  $("empty").hidden = filtered.length > 0;
  $("empty").textContent = data.items.length ? "Нет строк по выбранным условиям."
    : editing ? "Добавьте привязку вручную или импортируйте таблицу из Excel."
    : data.day ? "В этом срезе нет записей времени." : "Срезов пока нет. Они загружаются по расписанию вместе с Bitrix.";
  document.querySelector(".results").hidden = !filtered.length;
  document.querySelector(".results").scrollTop = scrollTop;
  $("pager").hidden = filtered.length <= size;
  $("range").textContent = `${start+1}–${end} из ${filtered.length}`;
  $("back").disabled = page === 0;
  $("next").disabled = end === filtered.length;
}

function resetPage() {
  page = 0;
  render();
}

function options(id, names) {
  $(id).replaceChildren(...[...new Set(names)].sort(collator.compare).map(s=>new Option(s,s)));
}

async function load(day = "", preservePosition=false) {
  const scrollTop = document.querySelector(".results").scrollTop;
  busy(true);
  notify("");
  try {
    data = await request(api + (day ? "?day="+encodeURIComponent(day) : ""));
    data.items.sort((a,b)=>collator.compare(a.project,b.project) || collator.compare(a.user,b.user));
    for (const item of data.items) item.search = normalize([item.project,item.user,item.center].join(" "));
    if (editing) {
      options("projectOptions",data.projects);
      options("centerOptions",data.items.map(i=>i.center));
    } else {
      $("dates").replaceChildren(...data.dates.map(d=>new Option(displayDate(d),d)));
      $("dates").value = data.day || "";
    }
  } catch (error) {
    if (data) $("dates").value = data.day || "";
    else $("status").textContent = "";
    notify(error.message);
  } finally {
    busy(!data);
    if (data) {
      $("dates").disabled = !data.day;
      if (preservePosition) render(scrollTop);
      else resetPage();
    }
  }
}

let directoryRequest;
async function edit(item) {
  directoryRequest?.abort();
  $("editError").textContent = "";
  $("project").readOnly = !!item;
  $("project").value = item?.project || "";
  const center = $("center");
  if (editing) center.value = item?.center || "";
  else center.replaceChildren(new Option("Загружаем центры затрат…",""));
  $("editor").showModal();
  $(item ? "center" : "project").focus();
  if (!editing) {
    const active = new AbortController();
    directoryRequest = active;
    try {
      const directory = await request(centersApi,{signal:active.signal});
      if (active.signal.aborted) return;
      options("center",directory.items.map(i=>i.center).filter(Boolean));
      if (!center.options.length) {
        $("editError").textContent = "Сначала добавьте привязку в справочнике «Центры затрат».";
      }
      const prompt = new Option(center.options.length ? "Выберите центр затрат" : "Нет центров затрат","",true,true);
      prompt.disabled = true;
      center.prepend(prompt);
      center.value = "";
    } catch (error) {
      if (active.signal.aborted) return;
      center.replaceChildren(new Option("Список недоступен",""));
      $("editError").textContent = "Не удалось загрузить справочник. "+error.message;
    }
  }
}

async function save(items, manual) {
  const existing = new Map(data.items.map(row=>[normalize(row.project),row.center]));
  const changed = items.filter(i=>existing.get(normalize(i.project)) !== i.center);
  const added = changed.filter(i=>!existing.has(normalize(i.project))).length;
  if (!changed.length) {
    $("editor").close();
    notify("Все привязки уже сохранены.",true);
    return;
  }
  if ((!manual || (!$("project").readOnly && !added)) &&
      !confirm(`Добавить привязок: ${added}. Изменить: ${changed.length-added}. Остальные проекты сохранятся. Продолжить?`)) return;
  busy(true);
  let result;
  try {
    result = await request(centersApi, {method:"PUT", headers:{"Content-Type":"application/json"},
      body:JSON.stringify({items:changed,only_unassigned:!editing})});
  } finally {
    busy(false);
  }
  $("editor").close();
  if (editing) $("search").value = "";
  await load(editing ? "" : data.day,!editing);
  if ($("notice").hidden) notify(editing ? `Сохранено привязок: ${result.saved}.` :
    `Проект «${items[0].project}»: назначен центр затрат «${items[0].center}».`,true);
}

$("dates").onchange = () => load($("dates").value);
$("search").oninput = $("missing").onchange = resetPage;
$("back").onclick = () => { page--; render(); };
$("next").onclick = () => { page++; render(); };
$("add").onclick = () => edit(null);
$("cancel").onclick = () => $("editor").close();
$("editor").onclose = () => directoryRequest?.abort();
$("edit").onsubmit = async event => {
  event.preventDefault();
  const project = $("project").value.trim(), center = $("center").value.trim();
  if (!project || !center) {
    $("editError").textContent = "Укажите проект и центр затрат.";
    return;
  }
  try { await save([{project,center}],true); }
  catch (error) { $("editError").textContent = error.message; }
};
$("import").onclick = () => $("file").click();
$("file").onchange = async () => {
  const file = $("file").files[0];
  if (!file) return;
  $("file").value = "";
  try { await save(await readProjectCenters(file),false); }
  catch (error) { notify(error.message); }
};
async function capture(start = false) {
  const button = $("capture"), progress = $("progress");
  button.disabled = true;
  try {
    const status = await request(api+"/capture",start ? {method:"POST"} : {});
    if (status.state === "running") {
      progress.hidden = false;
      progress.textContent = status.message;
      setTimeout(()=>capture(),3000);
      return;
    }
    progress.hidden = true;
    if (status.state === "error") notify(status.message);
    if (status.state === "done") {
      const result = status.result;
      if (start || progress.textContent) await load(result.captured_for_date);
      progress.hidden = false;
      progress.textContent = `Последний ручной срез: ${displayDate(result.captured_for_date)}. Записей времени: ${result.time_entries}. Всего часов: ${fmt.format(result.total_hours)}.`;
    }
  } catch (error) {
    progress.hidden = true;
    notify(error.message);
  }
  button.disabled = false;
}

load().then(()=>{
  if (!$("capture")) return;
  $("capture").onclick = ()=>{
    if (!confirm("Получить срез времени Redmine за текущий год? Срез за сегодня будет заменён после успешной загрузки. Подписчики получат итоговое письмо.")) return;
    notify("");
    capture(true);
  };
  capture();
});
