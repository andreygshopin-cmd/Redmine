import {employeeCalendar, workdays} from "./payroll-calendar.js";

export const MONTHS = ["Январь", "Февраль", "Март", "Апрель", "Май", "Июнь",
  "Июль", "Август", "Сентябрь", "Октябрь", "Ноябрь", "Декабрь"];

export const INFO = [
  ["name", "ФИО"], ["redmine", "ФИО в Redmine"], ["start", "Старт работы"],
  ["end", "Завершение работы"], ["position", "Должности"],
];
export const METRICS = [
  ["rate", "Ставка"],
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
  return workdays(year,month).length * 8;
}

// Keep manual rates separate from the imported rows so resetting a rate
// also works after reloading Excel or opening an encrypted year again.
export function setRate(slots,month,id,rate) {
  const updated = {...slots}, slot = {...slots[month]};
  const rates = {...slot.rates,[id]:rate};
  if (rate === null) delete rates[id];
  else if (!Number.isFinite(rate) || rate < 0) throw new RangeError("Некорректная ставка");
  if (Object.keys(rates).length) slot.rates = rates;
  else delete slot.rates;
  if (Object.keys(slot).length) updated[month] = slot;
  else delete updated[month];
  return updated;
}

function exceeds(a, b) {
  return Math.abs(a) - Math.abs(b) > Number.EPSILON * 8 * Math.max(1, Math.abs(a), Math.abs(b));
}

function balance() {
  return {previous:null, next:null, sum:0};
}

// Each type of payment has its own running sum and signed year transfers.
function currentCost(actual, paid, state, choices, counts, month) {
  if (actual == null) return null;
  if (paid != null) {
    if (exceeds(paid, actual)) {
      counts.previous++;
      if (choices?.takePrevious) {
        state.previous = actual - paid;
        state.previousMonth = month;
      }
    }
    const adjusted = actual - (state.previous ?? 0);
    if (exceeds(adjusted, paid)) {
      counts.next++;
      if (choices?.takeNext) {
        state.next = adjusted - paid;
        state.nextMonth = month;
      }
    }
  }
  return actual - (state.previous ?? 0) - state.sum - (state.next ?? 0);
}

// Replay only source months. Forecasts are derived, never treated as another import.
export function calculate(year, slots, through = 12) {
  const people = new Map(), periods = [], calendar = [];
  for (let m=1; m<=through; m++) {
    calendar[m] = workdays(year,m);
    for (const row of slots[m]?.rows ?? []) {
      const id = normalize(row.name);
      if (!people.has(id)) {
        const person = {id,months:[],history:[], ...balance(), supplements:{}};
        for (const {key} of SUPPLEMENTS) person.supplements[key] = balance();
        people.set(id,person);
      }
      people.get(id).history[m] = row;
    }
  }
  for (const person of people.values()) {
    person.calendar = employeeCalendar(person.history,calendar,slots,person.id);
  }
  for (let m = 1; m <= through; m++) {
    const slot = slots[m] ?? {};
    const hours = slot.hours ?? calendar[m].length * 8;
    const period = { hours, overhead:slot.overhead ?? null, imported:!!slot.rows, count:0, eligible:{} };
    for (const {key} of components) {
      period[key] = null;
      period.eligible[key] = {previous:0, next:0};
    }
    if (m === 1) period.previousOverhead = slot.previousOverhead ?? null;
    if (m === 12) period.nextOverhead = slot.nextOverhead ?? null;
    periods[m] = period;
    for (const person of people.values()) {
      const assignment = person.calendar[m];
      const row = person.history[m];
      // The next full roster supersedes forecasts. Earlier months remain intact.
      if (slot.rows) person.forecast = row?.monthly ?? null;
      if (row) {
        const entry = {...row,rate:assignment.rate};
        for (const {key,actual,paid} of components) {
          const state = key === "cost" ? person : person.supplements[key];
          const choices = key === "cost" ? slot : slot.transfers?.[key];
          entry[key] = currentCost(row[actual],row[paid],state,choices,period.eligible[key],m);
        }
        person.months[m] = entry;
      } else if (!slot.rows && person.forecast != null) {
        const {rate,center,role,fraction} = assignment;
        // The imported monthly amount already reflects the employment rate.
        person.months[m] = {monthly:person.forecast,rate,center,role,office:assignment.source.office,
          cost:fraction === 0 ? 0 : person.forecast * fraction};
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
