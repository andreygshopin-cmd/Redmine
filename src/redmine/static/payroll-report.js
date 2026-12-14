import {MONTHS, INFO, METRICS, normalize} from "./payroll-model.js";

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
  const combined = costs.map((value,i) => total([value, overhead[i]]));
  function line(key, label, values) {
    return {key, label, values:[...values, key === "source" ? null : total(values)]};
  }
  return {
    titles:[year - 1, ...MONTHS, year + 1, "Итого по году"],
    rows:[
      line("hours", "Рабочие часы", hours),
      line("source", "Источник", source),
      line("cost", "Зарплаты, ₽", costs),
      line("overhead", "Накладные, ₽", overhead),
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
  const groups = [
    {title:"Информация о сотруднике", fields:INFO},
    {title:year-1, fields:[["previous","Затраты за предыдущий год"]]},
    ...MONTHS.map((title,i) => ({
      title, month:i+1, fields:expanded || selected === i+1 ? METRICS : [METRICS[3]],
    })),
    {title:year+1, fields:[["next","Затраты на следующий год"]]},
    {title:"Итого по году", fields:[["annual","Затраты на зарплату"]]},
  ];
  const columns = groups.flatMap(({fields,month}) =>
    fields.map(([key,label],i) => ({key,label,month,boundary:i===0})));
  const rows = [];
  for (const person of people) {
    const info = person.months[selected]?.name ? person.months[selected] : person.info;
    if (query && ![info.name, info.redmine, info.center, info.role, info.position].some(x => normalize(x).includes(query))) continue;
    const annual = total([person.previous, ...person.months.map(p => p?.cost), person.next]);
    rows.push(columns.map(({key,month}) => {
      if (month) return person.months[month]?.[key];
      if (key === "annual") return annual;
      if (key === "previous" || key === "next") return person[key];
      return info[key];
    }));
  }
  const totals = columns.map((_,i) => total(rows.map(row => row[i])));
  totals[0] = query ? "Итого по выборке" : "Итого";
  return {groups,columns,rows,totals};
}
