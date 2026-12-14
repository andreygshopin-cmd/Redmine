(() => {
  "use strict";
  const $ = id => document.getElementById(id);
  const table = document.querySelector("#preview table");
  const grid = table.parentElement;
  const file = $("file");
  let active = null;
  function message(text, error = false) {
    $("message").textContent = text;
    $("message").className = error ? "error" : "";
  }
  function reset(clearFile = true) {
    active?.abort();
    active = null;
    if (clearFile) file.value = "";
    table.replaceChildren();
    grid.hidden = true;
    $("empty").hidden = false;
    $("sheet").textContent = "";
    $("caption").textContent = "Данные файла";
    $("clear").disabled = $("show").disabled = !file.files.length;
    message("");
  }
  function display({sheet, rows, columns}) {
    function cell(row, tag, value) {
      const node = document.createElement(tag);
      node.textContent = value;
      row.append(node);
    }
    const header = table.createTHead().insertRow();
    for (const label of ["№", ...columns]) cell(header, "th", label);
    const body = table.createTBody();
    rows.forEach((values, i) => {
      const row = body.insertRow();
      cell(row, "th", i + 1);
      columns.forEach((_, j) => cell(row, "td", values[j] ?? ""));
    });
    $("sheet").textContent = `Лист «${sheet}»`;
    $("caption").textContent = `Данные файла · ${$("month").value || "Весь год"} ${$("year").value}`;
    $("empty").hidden = true;
    grid.hidden = false;
    message("Предпросмотр готов. Данные не сохранены.");
  }
  async function checkAccess() {
    try {
      const response = await fetch("/api/salaries/access", {cache:"no-store", redirect:"error"});
      if (!response.ok) throw new Error();
      document.body.hidden = false;
    } catch {
      reset();
      location.replace(location.href);
    }
  }
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) document.body.hidden = true;
    else checkAccess();
  });
  window.addEventListener("pagehide", () => reset());
  window.addEventListener("pageshow", event => { if (event.persisted) location.reload(); });
  $("clear").addEventListener("click", () => reset());
  for (const field of [file, $("month"), $("year")]) {
    field.addEventListener("input", () => reset(false));
  }
  $("upload").addEventListener("submit", async event => {
    event.preventDefault();
    const selected = file.files[0];
    if (!selected || active) return;
    reset(false);
    if (!selected.name.toLowerCase().endsWith(".xlsx") || selected.size > 5 * 1024 * 1024) {
      message("Выберите файл .xlsx размером до 5 МБ.", true);
      return;
    }
    const controller = new AbortController();
    active = controller;
    $("show").disabled = true;
    message("Готовим предварительный просмотр…");
    try {
      const response = await fetch("/api/salaries/preview", {
        method:"POST", cache:"no-store", signal:controller.signal, redirect:"error",
        headers:{"Content-Type":"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
        body:selected,
      });
      if (response.status === 401 || response.status === 403) {
        reset();
        location.replace(location.href);
        return;
      }
      const result = await response.json();
      if (active !== controller) return;
      if (response.ok) display(result);
      else message(result.detail || "Не удалось открыть файл.", true);
    } catch (error) {
      if (error.name !== "AbortError") message("Не удалось загрузить файл. Проверьте соединение и повторите попытку.", true);
    } finally {
      if (active === controller) {
        active = null;
        $("show").disabled = false;
      }
    }
  });
})();
