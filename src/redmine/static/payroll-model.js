export const MONTHS = ["Январь", "Февраль", "Март", "Апрель", "Май", "Июнь",
  "Июль", "Август", "Сентябрь", "Октябрь", "Ноябрь", "Декабрь"];

export const INFO = [
  ["name", "ФИО"], ["redmine", "ФИО в Redmine"], ["start", "Старт работы"],
  ["end", "Завершение работы"], ["position", "Должности"], ["rate", "Ставка"],
];
export const METRICS = [
  ["monthly", "Затраты в месяц на зарплату"],
  ["paid", "Выплаченная зарплата с начала года"],
  ["actual", "Факт затраты в текущем году на зарплату"],
  ["cost", "Затраты на зарплату"], ["hourly", "Затраты на зарплату в час"],
  ["office", "Относим к АХЧ"], ["center", "Центр затрат"], ["role", "Роль на проекте"],
  ["extra", "Дежур/Перер ЕСН"], ["extraYtd", "Дежур/Перер ЕСН_год"],
  ["bonus", "Бонусы ЕСН"], ["bonusYtd", "Бонусы ЕСН26_год"],
  ["premium", "Премия ЕСН"], ["premiumYtd", "Премия ЕСН_год"],
];
export const SOURCE = [...INFO, ...METRICS.filter(([field]) => !["cost", "hourly"].includes(field))];
export const TEXT_FIELDS = new Set(["name", "redmine", "start", "end", "position", "office", "center", "role"]);

export function normalize(value) {
  return String(value ?? "").trim().replace(/\s+/g, " ").toLocaleLowerCase("ru");
}

export function decimal(value) {
  if (value == null || String(value).trim() === "") return null;
  const text = String(value).replace(/\s/g, "").replace(",", ".").replace("−", "-");
  if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(text)) return NaN;
  const number = Number(text);
  return Number.isFinite(number) ? number : NaN;
}

export function workingHours(year, month) {
  let total = 0;
  for (let d = 1; d <= new Date(Date.UTC(year, month, 0)).getUTCDate(); ++d) {
    const weekday = new Date(Date.UTC(year, month - 1, d)).getUTCDay();
    if (weekday !== 0 && weekday !== 6) total += 8;
  }
  return total;
}

function exceeds(a, b) {
  return Math.abs(a) - Math.abs(b) > Number.EPSILON * 8 * Math.max(1, Math.abs(a), Math.abs(b));
}

// Replay only source months. Forecasts are derived, never treated as another import.
export function calculate(year, slots, through = 12) {
  const people = new Map(), periods = [];
  for (let m = 1; m <= through; m++) {
    const slot = slots[m] ?? {};
    const hours = slot.hours ?? workingHours(year, m);
    const period = { hours, overhead: slot.overhead ?? null, imported: !!slot.rows,
      previousCount: 0, nextCount: 0, cost: null, count: 0 };
    if (m === 1) period.previousOverhead = slot.previousOverhead ?? null;
    if (m === 12) period.nextOverhead = slot.nextOverhead ?? null;
    periods[m] = period;
    if (slot.rows) {
      // The next full roster supersedes forecasts. Earlier months remain intact.
      for (const person of people.values()) person.forecast = null;
      for (const row of slot.rows) {
        const id = normalize(row.name);
        let person = people.get(id);
        if (!person) {
          person = { months: [], previous: null, next: null, sum: 0 };
          people.set(id, person);
        }
        person.info = row;
        person.forecast = row.monthly;
        const { actual, paid } = row;
        if (actual != null && paid != null) {
          if (exceeds(paid, actual)) {
            period.previousCount++;
            if (slot.takePrevious) person.previous = actual - paid;
          }
          if (exceeds(actual - (person.previous ?? 0), paid)) {
            period.nextCount++;
            if (slot.takeNext) person.next = actual - (person.previous ?? 0) - paid;
          }
        }
        const cost = actual == null ? null :
          actual - (person.previous ?? 0) - person.sum - (person.next ?? 0);
        person.months[m] = { ...row, cost };
      }
    }
    for (const person of people.values()) {
      if (!slot.rows && person.forecast != null) {
        person.months[m] = { monthly: person.forecast, cost: person.forecast };
      }
      const entry = person.months[m];
      if (!entry) continue;
      entry.hourly = entry.monthly == null ? null : entry.monthly / hours;
      period.count++;
      if (entry.cost != null) {
        person.sum += entry.cost;
        period.cost = (period.cost ?? 0) + entry.cost;
      }
    }
  }
  return { people: [...people.values()], periods };
}

export function prepareImport(year, slots, month, rows, ask) {
  const slot = { ...slots[month], rows, takePrevious: false, takeNext: false };
  const draft = { ...slots, [month]: slot };
  const inspect = () => calculate(year, draft, month).periods[month];
  const previous = inspect().previousCount;
  if (previous) slot.takePrevious = ask("previous", previous);
  const next = inspect().nextCount;
  if (next) slot.takeNext = ask("next", next);
  return draft;
}
