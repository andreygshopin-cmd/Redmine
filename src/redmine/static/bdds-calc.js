export function parseMoney(input) {
  const clean = input.replace(/\s/g, "").replace(",", ".").replace("−", "-");
  if (!clean) return null;
  const match = /^([+-]?)(\d{1,12})(?:\.(\d{0,2}))?$/.exec(clean);
  if (!match) throw new Error("Введите сумму в рублях: до 12 цифр и не более двух знаков после запятой.");
  return (match[1] === "-" ? -1 : 1) * (Number(match[2]) * 100 + Number((match[3] || "").padEnd(2, "0")));
}

// Only * is special. Literal substrings avoid interpreting CRM names as regular expressions.
function mask(pattern) {
  const parts = pattern.toLowerCase().split("*");
  if (parts.length === 1) return text => text === parts[0];
  const first = parts.shift(), last = parts.pop();
  return text => {
    if (!text.startsWith(first) || !text.endsWith(last)) return false;
    let offset = first.length;
    for (const part of parts) {
      const index = text.indexOf(part, offset);
      if (index < 0) return false;
      offset = index + part.length;
    }
    return offset <= text.length - last.length;
  };
}

export function parseRules(note) {
  const rules = [];
  for (const [index, raw] of note.split(/\r?\n/).entries()) {
    const line = raw.trim();
    if (!/^CRM\b/i.test(line)) continue;
    const match = /^CRM\s*:\s*Продукт\s*=\s*(.+)$/i.exec(line);
    if (!match) throw new Error("Проверьте формат CRM в строке " + (index + 1) + ".");
    const value = match[1].trim();
    rules.push({value, matches: mask(value)});
  }
  return rules;
}

export const sum = amounts => amounts.reduce((total, value) => total + (value ?? 0), 0);
export const yearSum = amounts => sum(amounts.slice(1, 13));
export const periodAmount = (amounts, period) => period === "year" ? yearSum(amounts) : amounts[period];

export function distribute(rows, categories) {
  const rules = categories.map(category => parseRules(category.note));
  const income = categories.map(() => Array(14).fill(0));
  const sources = categories.map(() => []);
  const missing = [], overlaps = [];
  for (const row of rows) {
    const names = {product: row.product.toLowerCase(), deal: row.deal.toLowerCase()};
    const matched = [];
    rules.forEach((list, i) => {
      if (!list.some(rule => rule.matches(names.product) || rule.matches(names.deal))) return;
      matched.push(categories[i].name);
      sources[i].push(row);
      row.amounts.forEach((amount, p) => { income[i][p] += amount; });
    });
    if (matched.length === 1 || !row.amounts.slice(1, 13).some(Boolean)) continue;
    const issue = {...row, total: yearSum(row.amounts), matched};
    (matched.length ? overlaps : missing).push(issue);
  }
  const total = Array.from({length: 14}, (_, p) => sum(income.map(column => column[p])));
  return {income, total, missing, overlaps, sources};
}

export function incomeDetails(sources, period) {
  const deals = new Map();
  for (const row of sources) {
    const invoices = row.invoices.filter(invoice => period === "year"
      ? invoice.period >= 1 && invoice.period <= 12
      : invoice.period === period);
    if (!invoices.length) continue;
    const id = row.deal_id || null;
    if (!deals.has(id)) {
      deals.set(id, {id, title: id ? row.deal : "Без привязки к сделке", total: 0, invoices: []});
    }
    const group = deals.get(id);
    group.total += periodAmount(row.amounts, period);
    for (const invoice of invoices) group.invoices.push({...invoice, product: row.product});
  }
  for (const group of deals.values()) {
    group.invoices.sort((a, b) => a.due.localeCompare(b.due) || a.id - b.id);
  }
  return [...deals.values()].sort((a, b) => Number(!a.id) - Number(!b.id) || a.title.localeCompare(b.title, "ru"));
}

export function calculatePeriods(income, values, columns) {
  const group = (keys, period) => sum(Object.keys(keys).map(key => values[key][period]));
  return income.map((amount, p) => {
    const total = amount + group(columns.finance, p) + group(columns.expenses, p);
    const check = p > 0 && p <= 12
      ? group(columns.balances, p - 1) + total - group(columns.balances, p)
      : null;
    return {total, check};
  });
}

export function annualTotals(periods, values, columns) {
  const amounts = {};
  for (const [key, entries] of Object.entries(values)) {
    // Balances are stocks at year end, not a sum of monthly flows.
    amounts[key] = key in columns.balances ? entries[12] : yearSum(entries);
  }
  return {amounts, total: yearSum(periods.map(p => p.total)), check: yearSum(periods.map(p => p.check))};
}
