// All dates are calendar dates. UTC avoids any dependence on the viewer's time zone.
export function calendarDate(input) {
  const text = String(input ?? "").trim();
  if (!text) return null;
  const ru = /^(\d{1,2})[./-](\d{1,2})[./-](\d{4})$/.exec(text);
  const iso = /^(\d{4})-(\d{1,2})-(\d{1,2})$/.exec(text);
  if (!ru && !iso) return NaN;
  const [year,month,day] = (ru ? [ru[3],ru[2],ru[1]] : iso.slice(1)).map(Number);
  const date = new Date(Date.UTC(year,month-1,day));
  return date.getUTCFullYear() === year && date.getUTCMonth() === month-1 && date.getUTCDate() === day
    ? date.getTime() : NaN;
}

export function workdays(year, month) {
  const result = [];
  const last = new Date(Date.UTC(year,month,0)).getUTCDate();
  for (let d=1; d<=last; d++) {
    const date = new Date(Date.UTC(year,month-1,d));
    const weekday = date.getUTCDay();
    if (weekday !== 0 && weekday !== 6) result.push(date.getTime());
  }
  return result;
}

function employment(days, row) {
  const start = calendarDate(row.start) ?? -Infinity;
  const end = calendarDate(row.end) ?? Infinity;
  const worked = days.filter(d=>d >= start && d <= end).length;
  return {worked, days:days.length, fraction:worked / days.length};
}

// Start and end are inclusive. Before the first payroll file the earliest
// assignment is used for staffing only; it never creates retrospective costs.
export function employeeCalendar(history, calendar, slots, id) {
  const assignments = [];
  const first = history.find(Boolean);
  let current = first;
  let previousRate = null;
  for (let m=1; m<calendar.length; m++) {
    current = history[m] ?? current;
    const overrides = slots[m]?.rates;
    const override = overrides != null && Object.hasOwn(overrides,id);
    const entered = override ? overrides[id] : history[m]?.rate;
    if (Number.isFinite(entered)) previousRate = {value:entered, month:m};
    assignments[m] = {
      ...employment(calendar[m],current),
      center:current.center ?? "", role:current.role ?? "",
      source:current, override, rateSource:previousRate,
    };
  }
  // Prefer the last filled month, including an explicit zero. A later rate
  // is only used for the initial gap before the first filled value.
  const firstRate = assignments.find(a=>a?.rateSource)?.rateSource;
  for (let m=1; m<calendar.length; m++) {
    const assignment = assignments[m];
    const rate = assignment.rateSource ?? firstRate;
    assignment.rate = rate?.value ?? null;
    assignment.rateMonth = rate?.month ?? null;
    assignment.fte = (assignment.rate ?? 0) * assignment.fraction;
    delete assignment.rateSource;
  }
  return assignments;
}
