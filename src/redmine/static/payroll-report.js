import {MONTHS, INFO, METRICS, BREAKDOWN_METRICS, SUPPLEMENTS, hasBreakdown, decimal, normalize} from "./payroll-model.js";

function total(values) {
  let sum = null;
  for (const value of values) {
    if (Number.isFinite(value)) sum = (sum ?? 0) + value;
  }
  return sum;
}

export function overheadPeriods(periods) {
  return [periods[1].previousOverhead, ...MONTHS.map((_, i) => periods[i+1].overhead),
    periods[12].nextOverhead];
}

export function overviewReport({people, periods}, year) {
  const costs = [total(people.map(person => person.previous)),
    ...MONTHS.map((_, i) => periods[i+1].cost), total(people.map(person => person.next))];
  const hours = [null, ...MONTHS.map((_, i) => periods[i+1].hours), null];
  const source = [null, ...MONTHS.map((_, i) => {
    const p = periods[i+1];
    return p.imported ? "Excel" : p.count ? "Прогноз" : null;
  }), null];
  function line(key, label, values) {
    return {key, label, values:[...values, key === "source" ? null : total(values)]};
  }
  const expenses = [
    line("cost", "Зарплаты, ₽", costs),
    line("overhead", "Накладные, ₽", overheadPeriods(periods)),
    ...SUPPLEMENTS.map(({key,label}) => line(key, label, [
      total(people.map(person => person.supplements[key].previous)),
      ...MONTHS.map((_,i) => periods[i+1][key]),
      total(people.map(person => person.supplements[key].next)),
    ])),
  ];
  const combined = costs.map((_,i) => total(expenses.map(row => row.values[i])));
  return {
    zeroSalary:source.map((value,i) => value === "Excel" && costs[i] != null && Math.abs(costs[i]) < 0.005),
    titles:[year - 1, ...MONTHS, year + 1, "Итого по году"],
    rows:[
      line("hours", "Рабочие часы", hours),
      line("source", "Источник", source),
      ...expenses,
      line("combined", "Всего затрат, ₽", combined),
    ],
  };
}

// Periods 0 and 13 are entered independently of the twelve monthly amounts.
// Store them with January and December of the same encrypted report year.
export function overheadField(index) {
  if (index === 0) return [1,"previousOverhead"];
  if (index === 13) return [12,"nextOverhead"];
  return [index,"overhead"];
}

export function staffReport(people, year, selected, expanded, search = "") {
  const query = normalize(search);
  const monthlyFields = month => {
    if (!expanded && selected !== month) return METRICS.filter(([key])=>key==="cost");
    const breakdown = people.some(person => hasBreakdown(person.history[month]));
    const fields = breakdown ? BREAKDOWN_METRICS : METRICS;
    if (!expanded) return fields;
    return fields.flatMap(field => {
      const item = SUPPLEMENTS.find(s => (breakdown ? s.deferred : s.actual) === field[0]);
      return item ? [field,[item.key,item.label + " за месяц"]] : [field];
    });
  };
  const periodFields = (key,label) => [
    [key,label],
    ...(expanded ? SUPPLEMENTS.map(item => [key,item.label,item.key]) : []),
  ];
  const groups = [
    {title:"Информация о сотруднике", fields:INFO},
    {title:year-1, fields:periodFields("previous","Затраты за предыдущий год")},
    ...MONTHS.map((title,i) => ({
      title, month:i+1, fields:monthlyFields(i+1),
    })),
    {title:year+1, fields:periodFields("next","Затраты на следующий год")},
    {title:"Итого по году", fields:periodFields("annual","Затраты на зарплату")},
  ];
  const columns = groups.flatMap(({fields,month}) =>
    fields.map(([key,label,component],i) => ({
      key,label,month,component:component ?? (month ? key : "cost"),boundary:i===0,
    })));
  const rows = [], employees = [], departments = [];
  for (const person of people) {
    const info = person.calendar[selected].source;
    if (query && ![info.name, info.redmine, info.center, info.role, info.position].some(x => normalize(x).includes(query))) continue;
    employees.push(person);
    departments.push(!normalize(info.redmine));
    rows.push(columns.map(({key,month,component}) => {
      if (key === "rate") return person.calendar[month].rate;
      if (month) return person.months[month]?.[key];
      const state = component === "cost" ? person : person.supplements[component];
      if (key === "annual") return total([state.previous,...person.months.map(p=>p?.[component]),state.next]);
      if (key === "previous" || key === "next") return state[key];
      return info[key];
    }));
  }
  const totals = columns.map((_,i) => total(rows.map(row => row[i])));
  totals[0] = query ? "Итого по выборке" : "Итого";
  return {groups,columns,rows,totals,employees,departments};
}

export const ROLE_LABELS = ["Затраты за год, ₽","Медиана за месяц, ₽","Средняя численность"];
export const CENTER_COLUMNS = {annual:14, allocated:15, extra:16, bonus:17, premium:18, next:19, salary:20};

function median(samples) {
  if (!samples.length) return null;
  samples.sort((a,b)=>a-b);
  const mid = Math.floor(samples.length/2);
  return samples.length % 2 ? samples[mid] : (samples[mid-1]+samples[mid])/2;
}

function bucket(name) {
  return {name, previous:null, next:null, months:Array(12).fill(null), directSalary:0, paid:{}, roles:new Map()};
}

function addMonth(group, month, role, amount, assignment) {
  if (!group.roles.has(role)) group.roles.set(role,{cost:null, fte:0, samples:[]});
  const metrics = group.roles.get(role);
  metrics.fte += assignment.fte;
  if (amount == null) return;
  group.months[month-1] = (group.months[month-1] ?? 0) + amount;
  metrics.cost = (metrics.cost ?? 0) + amount;
  // Do not turn time before hiring or after departure into zero observations.
  if (assignment.worked > 0 && assignment.rate !== 0) metrics.samples.push(amount);
}

// Role metrics use salary alone. The overall median is computed from all
// worked employee-months, never from a median of individual center medians.
export function centerReport({people,periods},year,{exactNames=false} = {}) {
  const groups = new Map(), roles = new Map(), overall = bucket("Итого");
  let officeSalary = 0;
  const order = new Intl.Collator("ru",{numeric:true,sensitivity:"base"});
  function centerOf(assignment) {
    const name = assignment.center.trim();
    const key = exactNames ? name : normalize(name);
    if (!groups.has(key)) {
      groups.set(key,{...bucket(name || "Без центра"),centerName:name});
    }
    return groups.get(key);
  }
  for (const person of people) {
    // The three paid fields are independent year-to-date snapshots. A later
    // blank does not supersede an earlier payment, but an explicit zero does.
    for (const {paid} of SUPPLEMENTS) {
      const month = person.history.findLastIndex(row => Number.isFinite(row?.[paid]));
      if (month < 0) continue;
      const group = centerOf(person.calendar[month]);
      for (const row of [group,overall]) row.paid[paid] = (row.paid[paid] ?? 0) + person.history[month][paid];
    }
    for (const side of ["previous","next"]) {
      const transfer = person[side];
      if (transfer == null) continue;
      const group = centerOf(person.calendar[person[side+"Month"]]);
      for (const row of [group,overall]) row[side] = (row[side] ?? 0) + transfer;
    }
    for (let m=1; m<=12; m++) {
      const assignment = person.calendar[m];
      const entry = person.months[m];
      const amount = entry?.cost;
      const extraForecast = !person.history[m] ? entry?.extraCost : null;
      if (!assignment.center && !assignment.role && !assignment.fte && !amount && extraForecast == null) continue;
      const group = centerOf(assignment);
      if (extraForecast != null) {
        for (const row of [group,overall]) row.paid.extra = (row.paid.extra ?? 0) + extraForecast;
      }
      // The flag belongs to the employee-month, even within a mixed center.
      // The import preserves it as text. Empty and non-unit values are direct.
      if (amount != null) {
        if (decimal(entry.office) === 1) officeSalary += amount;
        else group.directSalary += amount;
      }
      const role = normalize(assignment.role);
      if (!roles.has(role)) roles.set(role,assignment.role.trim() || "Без роли");
      addMonth(group,m,role,amount,assignment);
      addMonth(overall,m,role,amount,assignment);
    }
  }
  const sortedRoles = [...roles].sort((a,b)=>order.compare(a[1],b[1]));
  // Only the 12 calendar months participate, including for overhead and АХЧ.
  // Keep the original salary, transfers and role metrics intact.
  const ordered = [...groups.values()].sort((a,b)=>order.compare(a.name,b.name));
  const overhead = total(MONTHS.map((_,i)=>periods[i+1].overhead)) ?? 0;
  const shared = officeSalary + overhead;
  const base = total(ordered.map(group=>group.directSalary)) ?? 0;
  const unallocated = base === 0 ? shared : 0;
  const shares = ordered.map(group=>base === 0 ? null : group.directSalary / base);
  function finish(group,withOverhead) {
    const annual = total(group.months);
    const all = total([group.previous,annual,group.next]);
    const metrics = sortedRoles.flatMap(([key]) => {
      const metric = group.roles.get(key);
      return metric ? [metric.cost,median(metric.samples),metric.fte/12] : [null,null,null];
    });
    const paid = SUPPLEMENTS.map(item => group.paid[item.paid] ?? null);
    return [group.name,group.previous,...group.months,annual,withOverhead,...paid,group.next,all,...metrics];
  }
  return {
    annualTitle:`Итого за ${year} год, ₽`, transferTitle:"С учётом переносов",
    titles:["Центр затрат",String(year-1),...MONTHS,"Итого на зарплату","Итого с накладными",
      "Дежурства и переработки","Бонусы","Премии",String(year+1),"Итого на зарплату"],
    roles:sortedRoles.map(([,label])=>label),
    centerNames:ordered.map(group=>group.centerName),
    rows:ordered.map((group,i)=>finish(group,group.directSalary + shared * (shares[i] ?? 0))),
    totals:finish(overall,base + shared - unallocated), unallocated, overhead, shares,
  };
}
