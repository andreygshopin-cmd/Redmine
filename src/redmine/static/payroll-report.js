import {MONTHS, INFO, METRICS, SUPPLEMENTS, normalize} from "./payroll-model.js";

function total(values) {
  let sum = null;
  for (const value of values) {
    if (Number.isFinite(value)) sum = (sum ?? 0) + value;
  }
  return sum;
}

export function overviewReport({people, periods}, year) {
  const costs = [total(people.map(person => person.previous)),
    ...MONTHS.map((_, i) => periods[i+1].cost), total(people.map(person => person.next))];
  const overhead = [periods[1].previousOverhead, ...MONTHS.map((_, i) => periods[i+1].overhead),
    periods[12].nextOverhead];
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
    line("overhead", "Накладные, ₽", overhead),
    ...SUPPLEMENTS.map(({key,label}) => line(key, label, [
      total(people.map(person => person.supplements[key].previous)),
      ...MONTHS.map((_,i) => periods[i+1][key]),
      total(people.map(person => person.supplements[key].next)),
    ])),
  ];
  const combined = costs.map((_,i) => total(expenses.map(row => row.values[i])));
  return {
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
  const monthly = expanded ? METRICS.flatMap(field => {
    const item = SUPPLEMENTS.find(s => s.actual === field[0]);
    return item ? [field,[item.key,item.label + " за месяц"]] : [field];
  }) : METRICS;
  const periodFields = (key,label) => [
    [key,label],
    ...(expanded ? SUPPLEMENTS.map(item => [key,item.label,item.key]) : []),
  ];
  const groups = [
    {title:"Информация о сотруднике", fields:INFO},
    {title:year-1, fields:periodFields("previous","Затраты за предыдущий год")},
    ...MONTHS.map((title,i) => ({
      title, month:i+1, fields:expanded || selected === i+1 ? monthly : [METRICS[3]],
    })),
    {title:year+1, fields:periodFields("next","Затраты на следующий год")},
    {title:"Итого по году", fields:periodFields("annual","Затраты на зарплату")},
  ];
  const columns = groups.flatMap(({fields,month}) =>
    fields.map(([key,label,component],i) => ({
      key,label,month,component:component ?? (month ? key : "cost"),boundary:i===0,
    })));
  const rows = [];
  for (const person of people) {
    const info = person.months[selected]?.name ? person.months[selected] : person.info;
    if (query && ![info.name, info.redmine, info.center, info.role, info.position].some(x => normalize(x).includes(query))) continue;
    rows.push(columns.map(({key,month,component}) => {
      if (month) return person.months[month]?.[key];
      const state = component === "cost" ? person : person.supplements[component];
      if (key === "annual") return total([state.previous,...person.months.map(p=>p?.[component]),state.next]);
      if (key === "previous" || key === "next") return state[key];
      return info[key];
    }));
  }
  const totals = columns.map((_,i) => total(rows.map(row => row[i])));
  totals[0] = query ? "Итого по выборке" : "Итого";
  return {groups,columns,rows,totals};
}
