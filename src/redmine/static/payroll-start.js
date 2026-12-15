// This entry point has no static imports. It can report module loading and
// linking failures even when the payroll application itself cannot start.
const status = document.getElementById("message");
const retry = document.getElementById("retry");

function failed(text) {
  status.textContent = text;
  status.className = "error";
  retry.hidden = false;
}

async function start() {
  retry.hidden = true;
  const timer = setTimeout(() => failed("Загрузка формы занимает слишком много времени."), 15000);
  try {
    const {init} = await import("./salaries.js");
    clearTimeout(timer);
    retry.hidden = true;
    await init();
  } catch {
    clearTimeout(timer);
    failed("Не удалось загрузить форму. Повторите загрузку страницы.");
  }
}

start();
