import {directoryApi} from "./center-select.js?v=1";

const $ = id => document.getElementById(id);
let items = [], editing = null;

async function request(method, path = "", payload) {
  const response = await fetch(directoryApi+path, {
    method, cache:"no-store", headers:{"Content-Type":"application/json"}, body:JSON.stringify(payload)
  });
  const data = await response.json().catch(()=>null);
  if (!response.ok || !data) throw Error(typeof data?.detail === "string" ? data.detail : "Не удалось выполнить запрос. Обновите страницу.");
  return data;
}

function action(label, item, callback) {
  const button = document.createElement("button");
  button.className = "button";
  button.textContent = label;
  button.setAttribute("aria-label",label+": "+item.name);
  button.onclick = () => callback(item);
  return button;
}

function render() {
  $("rows").replaceChildren();
  const search = $("search").value.trim().toLocaleLowerCase("ru");
  const visible = items.filter(i => i.name.toLocaleLowerCase("ru").includes(search));
  $("status").textContent = items.length ? `Центров затрат: ${visible.length} из ${items.length}` : "Добавьте первый центр затрат.";
  document.querySelector(".results").hidden = !visible.length;
  for (const item of visible) {
    const row = $("rows").insertRow();
    row.id = item.id;
    row.insertCell().textContent = item.name;
    for (const count of [item.projects, item.teams]) {
      const cell = row.insertCell();
      cell.className = "number";
      cell.textContent = count;
    }
    const remove = action("Удалить",item,deleteCenter);
    remove.disabled = !!(item.projects || item.teams);
    remove.classList.add("danger");
    row.insertCell().append(action("Переименовать",item,edit)," ",remove);
  }
}

async function load() {
  $("notice").hidden = true;
  try {
    items = (await request("GET")).items;
    render();
    if (location.hash) $(location.hash.slice(1))?.scrollIntoView({block:"center"});
    $("add").disabled = false;
  } catch (error) {
    $("status").textContent = "";
    $("notice").textContent = error.message;
    $("notice").hidden = false;
  }
}

function edit(item) {
  editing = item;
  $("title").textContent = item ? "Переименовать центр затрат" : "Новый центр затрат";
  $("name").value = item?.name || "";
  $("usage").hidden = !item || !(item.projects || item.teams);
  if (item) $("usage").textContent = `Название изменится во всех связанных проектах (${item.projects}) и командах (${item.teams}). Прежние версии планов сохранятся.`;
  $("editError").textContent = "";
  $("editor").showModal();
}

async function deleteCenter(item) {
  if (!confirm(`Удалить центр затрат «${item.name}»?`)) return;
  $("rows").inert = true;
  try {
    await request("DELETE","/"+item.id+"?expected_name="+encodeURIComponent(item.name));
    await load();
  } catch (error) {
    $("notice").textContent = error.message;
    $("notice").hidden = false;
  } finally { $("rows").inert = false; }
}

$("edit").onsubmit = async event => {
  event.preventDefault();
  const name = $("name").value.trim();
  if (!name) { $("editError").textContent = "Введите название."; return; }
  $("save").disabled = $("cancel").disabled = true;
  try {
    const result = editing
      ? await request("PUT","/"+editing.id,{name,expected_name:editing.name})
      : await request("POST","",{name});
    $("editor").close();
    $("search").value = "";
    history.replaceState(null,"","#"+result.id);
    await load();
  } catch (error) { $("editError").textContent = error.message; }
  finally { $("save").disabled = $("cancel").disabled = false; }
};
$("editor").oncancel = event => { if ($("save").disabled) event.preventDefault(); };
$("search").oninput = render;
$("add").onclick = () => edit(null);
$("cancel").onclick = () => $("editor").close();
load();
