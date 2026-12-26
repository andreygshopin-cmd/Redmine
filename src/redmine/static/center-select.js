export const directoryApi = "/api/year-model/cost-centers";

export async function fillCenters(select, selected, errorBox) {
  select.replaceChildren(new Option("Загружаем центры затрат…", ""));
  try {
    const response = await fetch(directoryApi, {cache:"no-store"});
    if (!response.ok) throw Error();
    const {items} = await response.json();
    if (!select.isConnected) return;
    const prompt = new Option(items.length ? "Выберите центр затрат" : "Нет центров затрат", "");
    prompt.disabled = true;
    select.replaceChildren(prompt, ...items.map(item => new Option(item.name, item.id)));
    select.value = selected || "";
    if (!items.length) errorBox.textContent = "Сначала добавьте центр затрат в справочник.";
    else if (selected && !select.value) errorBox.textContent = "Центр затрат не найден. Обновите страницу.";
  } catch {
    if (!select.isConnected) return;
    select.replaceChildren(new Option("Список недоступен", ""));
    errorBox.textContent = "Не удалось загрузить центры затрат. Обновите страницу.";
  }
}
