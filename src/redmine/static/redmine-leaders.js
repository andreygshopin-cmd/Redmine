import {normalize} from "./payroll-model.js";

export function spendingLeaders(report, roster) {
  const staff = new Map(), duplicates = new Set(), users = new Map();
  for (const employee of roster) {
    const key = normalize(employee.redmine);
    if (!key) continue;
    if (staff.has(key)) duplicates.add(key);
    staff.set(key, normalize(employee.center));
  }
  for (const person of report.people) {
    const key = normalize(person.user);
    if (users.has(key) && users.get(key) !== person.user_id) duplicates.add(key);
    users.set(key,person.user_id);
  }
  const centers = new Map(Object.entries(report.centers));
  const rows = [], issues = [];
  for (const person of report.people) {
    const {user} = person;
    const key = normalize(user);
    const origin = centers.get(staff.get(key));
    let reason;
    if (duplicates.has(key)) reason = "Неоднозначное ФИО в Redmine или зарплатах.";
    else if (!staff.has(key)) reason = "Нет сотрудника в зарплатах за последний месяц периода.";
    else if (!origin) reason = "Не определено направление сотрудника.";
    else if (Number(person.unassigned)) reason = "Не определено направление одного или нескольких проектов.";
    if (reason) {
      issues.push({user,reason});
      continue;
    }
    // Compare before filtering. Keep equal totals equal when adding fractional hours.
    const hours = new Map();
    const add = (name,amount) => {
      const direction = normalize(name);
      if (!hours.has(direction)) hours.set(direction,{name,amount:0});
      hours.get(direction).amount += Number(amount);
    };
    add(origin,person.own);
    for (const [direction,amount] of Object.entries(person.hours)) add(direction,amount);
    const ranked = [...hours.values()].sort((a,b)=>b.amount-a.amount);
    const [leader,second] = ranked;
    if (leader.name === origin || leader.amount <= 0 || leader.amount-second.amount < 1e-8) continue;
    const total = ranked.reduce((sum,d)=>sum+d.amount,0);
    if (total > 0) rows.push({user,origin,target:leader.name,hours:leader.amount,total,share:leader.amount/total});
  }
  rows.sort((a,b)=>b.share-a.share || b.hours-a.hours || a.user.localeCompare(b.user,"ru"));
  issues.sort((a,b)=>a.user.localeCompare(b.user,"ru"));
  return {rows,issues};
}
