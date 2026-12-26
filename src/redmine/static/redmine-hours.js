import {projectPair, readProjectCenters} from "./payroll-xlsx.js?v=3";
import {normalize} from "./payroll-model.js";
import {directoryApi, fillCenters} from "./center-select.js?v=1";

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
    cell(row,item.product || (editing ? "Не указан" : "Нет в срезе"),item.product ? "" : "missing");
    cell(row,item.project);
    if (!editing) cell(row,item.user);
    const center = cell(row,item.center || "Не назначен",item.center ? "" : "missing");
    if (editing && item.center_id) {
      const link = document.createElement("a");
      link.href = "/year-model/cost-centers#"+encodeURIComponent(item.center_id);
      link.textContent = item.center;
      center.replaceChildren(link);
    }
    if (!editing && item.ambiguous) {
      center.textContent = "Несколько центров. Получите срез с продуктами.";
    } else if (editing || !item.center) {
      const button = document.createElement("button");
      button.className = "button";
      button.textContent = editing ? "Изменить" : "Назначить";
      button.setAttribute("aria-label",[button.textContent+" центр затрат:",item.product,item.project].filter(Boolean).join(" "));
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
    data.items.sort((a,b)=>collator.compare(a.product||"",b.product||"") || collator.compare(a.project,b.project) || collator.compare(a.user,b.user));
    for (const item of data.items) item.search = normalize([item.product,item.project,item.user,item.center].join(" "));
    options("productOptions",["[отсутствует]",...(data.products || []),...data.items.map(i=>i.product).filter(Boolean)]);
    if (editing) {
      options("projectOptions",data.projects);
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

function edit(item) {
  $("editError").textContent = "";
  $("product").readOnly = !!item?.product;
  $("product").value = item?.product || "";
  $("project").readOnly = !!item;
  $("project").value = item?.project || "";
  const center = $("center").cloneNode(false);
  $("center").replaceWith(center);
  fillCenters(center, item?.center_id, $("editError"));
  $("editor").showModal();
  $(item?.product ? "center" : "product").focus();
}

async function save(items, manual) {
  const existing = new Map(data.items.map(row=>[projectPair(row),row]));
  const changed = items.filter(i=>{
    const old = existing.get(projectPair(i));
    return manual ? old?.center_id !== i.center_id : normalize(old?.center) !== normalize(i.center);
  });
  const added = changed.filter(i=>!existing.has(projectPair(i))).length;
  if (!changed.length) {
    $("editor").close();
    notify("Все привязки уже сохранены.",true);
    return;
  }
  const missing = new Map();
  let preserved = 0;
  if (!manual) {
    const directory = await request(directoryApi);
    const known = new Map(directory.items.map(i=>[normalize(i.name),i.id]));
    for (const item of changed) {
      const legacy = item.product && existing.get(projectPair({project:item.project}));
      if (legacy && normalize(legacy.center) !== normalize(item.center)) {
        item.center_id = legacy.center_id;
        delete item.center;
        preserved++;
        continue;
      }
      const key = normalize(item.center);
      if (known.has(key)) {
        item.center_id = known.get(key);
        delete item.center;
      } else missing.set(key,item.center);
    }
  }
  const extra = (preserved ? `\nДля ${preserved} строк сохранятся ранее назначенные центры вместо отличающихся значений Excel.\n` : "")
    + (missing.size ? `\nВ справочник будут добавлены новые центры затрат (${missing.size}):\n${[...missing.values()].join("\n")}\n` : "");
  if ((!manual || (!$("project").readOnly && !added)) &&
      !confirm(`Добавить привязок: ${added}. Изменить: ${changed.length-added}. Остальные проекты сохранятся.${extra} Продолжить?`)) return;
  busy(true);
  let result;
  try {
    result = await request(centersApi, {method:"PUT", headers:{"Content-Type":"application/json"},
      body:JSON.stringify({items:changed,only_unassigned:!editing,create_missing:missing.size>0})});
  } finally {
    busy(false);
  }
  $("editor").close();
  if (editing) $("search").value = "";
  await load(editing ? "" : data.day,!editing);
  if ($("notice").hidden) notify(editing ? `Сохранено привязок: ${result.saved}.` :
    `Проект «${items[0].project}»: назначен центр затрат «${$("center").selectedOptions[0].text}».`,true);
}

$("dates").onchange = () => load($("dates").value);
$("search").oninput = $("missing").onchange = resetPage;
$("back").onclick = () => { page--; render(); };
$("next").onclick = () => { page++; render(); };
$("add").onclick = () => edit(null);
$("cancel").onclick = () => $("editor").close();
$("edit").onsubmit = async event => {
  event.preventDefault();
  const product = $("product").value.trim(), project = $("project").value.trim(), center = $("center").value.trim();
  if (!product || !project || !center) {
    $("editError").textContent = "Укажите продукт, проект и центр затрат.";
    return;
  }
  try { await save([{product,project,center_id:center}],true); }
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
    const full = start && $("fullCapture").checked;
    const status = await request(api+"/capture"+(full ? "?full=true" : ""),start ? {method:"POST"} : {});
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
      if (result.downloaded != null) {
        progress.textContent += ` Получено из Redmine с проверками: ${fmt.format(result.downloaded)}. Из сохранённых данных: ${fmt.format(result.reused)}. Полная загрузка: ${result.full_months} мес. По изменениям: ${result.incremental_months} мес. Сохранено для повторной проверки: ${result.cached_months} мес. Время: ${fmt.format(result.duration_seconds)} с.`;
      }
      if (result.sampled_months) {
        progress.textContent += ` Сверка количества и первой страницы: ${result.sampled_months} мес. Для старых исправлений без изменения числа записей выберите «Полная сверка».`;
      }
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
