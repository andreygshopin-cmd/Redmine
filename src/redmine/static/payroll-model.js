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
export const SUPPLEMENTS = [
  {key:"extraCost", label:"Дежур/Перер.", paid:"extra", actual:"extraYtd"},
  {key:"bonusCost", label:"Бонусы", paid:"bonus", actual:"bonusYtd"},
  {key:"premiumCost", label:"Премия", paid:"premium", actual:"premiumYtd"},
];
const salary = {key:"cost", label:"Зарплата", paid:"paid", actual:"actual"};
const components = [salary,...SUPPLEMENTS];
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

function balance() {
  return {previous:null, next:null, sum:0};
}

// Each type of payment has its own running sum and signed year transfers.
function currentCost(actual, paid, state, choices, counts) {
  if (actual == null) return null;
  if (paid != null) {
    if (exceeds(paid, actual)) {
      counts.previous++;
      if (choices?.takePrevious) state.previous = actual - paid;
    }
    const adjusted = actual - (state.previous ?? 0);
    if (exceeds(adjusted, paid)) {
      counts.next++;
      if (choices?.takeNext) state.next = adjusted - paid;
    }
  }
  return actual - (state.previous ?? 0) - state.sum - (state.next ?? 0);
}

// Replay only source months. Forecasts are derived, never treated as another import.
export function calculate(year, slots, through = 12) {
  const people = new Map(), periods = [];
  for (let m = 1; m <= through; m++) {
    const slot = slots[m] ?? {};
    const hours = slot.hours ?? workingHours(year, m);
    const period = { hours, overhead:slot.overhead ?? null, imported:!!slot.rows, count:0, eligible:{} };
    for (const {key} of components) {
      period[key] = null;
      period.eligible[key] = {previous:0, next:0};
    }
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
          person = {months:[], ...balance(), supplements:{}};
          for (const {key} of SUPPLEMENTS) person.supplements[key] = balance();
          people.set(id, person);
        }
        person.info = row;
        person.forecast = row.monthly;
        const entry = {...row};
        for (const {key,actual,paid} of components) {
          const state = key === "cost" ? person : person.supplements[key];
          const choices = key === "cost" ? slot : slot.transfers?.[key];
          entry[key] = currentCost(row[actual],row[paid],state,choices,period.eligible[key]);
        }
        person.months[m] = entry;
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
      for (const {key} of components) {
        if (entry[key] == null) continue;
        const state = key === "cost" ? person : person.supplements[key];
        state.sum += entry[key];
        period[key] = (period[key] ?? 0) + entry[key];
      }
    }
  }
  return { people: [...people.values()], periods };
}

export function prepareImport(year, slots, month, rows, ask) {
  const slot = {...slots[month], rows, takePrevious:false, takeNext:false};
  return chooseTransfers(year,{...slots,[month]:slot},month,ask,true);
}

export function chooseTransfers(year, slots, month, ask, includeSalary = false) {
  const slot = {...slots[month],transfers:{}};
  const draft = { ...slots, [month]: slot };
  const inspect = () => calculate(year,draft,month).periods[month].eligible;
  const initial = inspect();
  for (const component of includeSalary ? components : SUPPLEMENTS) {
    const {key} = component;
    const decisions = key === "cost" ? slot : (slot.transfers[key] = {});
    const {previous} = initial[key];
    decisions.takePrevious = previous > 0 && ask("previous",previous,component);
    // Applying a previous-year transfer can change eligibility for the next year.
    const {next} = decisions.takePrevious ? inspect()[key] : initial[key];
    decisions.takeNext = next > 0 && ask("next",next,component);
  }
  return draft;
}
