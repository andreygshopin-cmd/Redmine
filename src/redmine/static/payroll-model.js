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
  ["bonus", "Бонусы ЕСН"], ["bonusYtd", "Бонусы ЕСН_год"],
  ["premium", "Премия ЕСН"], ["premiumYtd", "Премия ЕСН_год"],
];
export const SOURCE = [...INFO, ...METRICS.filter(([field]) => !["cost", "hourly"].includes(field))];
export const SUPPLEMENTS = [
  {key:"extraCost", label:"Дежур/Перер.", paid:"extra", actual:"extraYtd", deferred:"extraNext"},
  {key:"bonusCost", label:"Бонусы", paid:"bonus", actual:"bonusYtd", deferred:"bonusNext"},
  {key:"premiumCost", label:"Премия", paid:"premium", actual:"premiumYtd", deferred:"premiumNext"},
];
const salary = {key:"cost", label:"Зарплата", paid:"paid", actual:"actual", deferred:"salaryNext"};
export const components = [salary,...SUPPLEMENTS];

// Keep the stored keys for cumulative and accrued amounts. The third field
// distinguishes the new layout even when every deferred cell is blank.
export const hasBreakdown = row => row != null && Object.hasOwn(row, salary.deferred);
export const BREAKDOWN_METRICS = METRICS.flatMap(field => {
  const component = components.find(c => field[0] === c.paid || field[0] === c.actual);
  if (!component) return [field];
  if (field[0] === component.actual) return [];
  const prefix = {cost:"",extraCost:"Дежур/Перер ",bonusCost:"Бонусы ",premiumCost:"Премии "}[component.key];
  return [
    [component.paid, (prefix || "Затраты ") + "с начала года"],
    [component.actual, "В т. ч. " + prefix + "начислено в текущем году"],
    [component.deferred, "В т.ч. " + prefix + "для выплаты в следующем году"],
  ];
});
export const BREAKDOWN_SOURCE = [...INFO, ...BREAKDOWN_METRICS.filter(([field]) => !["cost", "hourly"].includes(field))];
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

function breakdownCost(row, {paid, actual, deferred}, state, month) {
  const ytd = row[paid];
  if (ytd == null) return null;
  const previous = row[actual] - ytd;
  const next = row[deferred] ?? 0;
  if (state.previous !== previous) state.previousMonth = month;
  if (state.next !== next) state.nextMonth = month;
  state.previous = previous;
  state.next = next;
  return ytd - next - state.sum;
}

// Older imports store the user's choices instead of explicit deferred amounts.
function legacyCost(actual, paid, state, choices, counts, month) {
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

// Only forecast after the last roster: later cumulative imports already cover gaps.
function averageOvertime(person, lastImport) {
  if (!person.history[lastImport]) return null;
  let sum = null, count = 0;
  for (let m = 1; m <= lastImport; m++) {
    if (!person.history[m]) continue;
    count++;
    const amount = person.months[m].extraCost;
    if (amount != null) sum = (sum ?? 0) + amount;
  }
  return sum == null ? null : sum / count;
}

// Replay only source months. Forecasts are derived, never treated as another import.
export function calculate(year, slots, through = 12) {
  const people = new Map(), periods = [], calendar = [];
  let lastImport = 0;
  for (let m=1; m<=through; m++) {
    calendar[m] = workdays(year,m);
    if (slots[m]?.rows) lastImport = m;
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
        for (const component of components) {
          const {key,actual,paid} = component;
          const state = key === "cost" ? person : person.supplements[key];
          const choices = key === "cost" ? slot : slot.transfers?.[key];
          entry[key] = hasBreakdown(row) ? breakdownCost(row,component,state,m)
            : legacyCost(row[actual],row[paid],state,choices,period.eligible[key],m);
        }
        person.months[m] = entry;
      } else if (!slot.rows) {
        if (m === lastImport + 1) person.overtimeForecast = averageOvertime(person,lastImport);
        const {rate,center,role,fraction} = assignment;
        const extraCost = fraction > 0 ? person.overtimeForecast : null;
        if (person.forecast == null && extraCost == null) continue;
        // The imported monthly amount already reflects the employment rate.
        const cost = person.forecast == null ? null : fraction === 0 ? 0 : person.forecast * fraction;
        person.months[m] = {monthly:person.forecast,rate,center,role,office:assignment.source.office,cost,extraCost};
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
  if (hasBreakdown(rows[0])) {
    delete slot.transfers;
    return {...slots,[month]:slot};
  }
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
