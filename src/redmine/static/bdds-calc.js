export function parseMoney(input, inMillions = false) {
  const clean = input.replace(/\s/g, "").replace(",", ".").replace("−", "-");
  if (!clean) return null;
  const places = inMillions ? 8 : 2;
  const match = /^([+-]?)(\d*)(?:\.(\d*))?$/.exec(clean);
  const digits = match?.[3] || "";
  // Excel can supply fractions of a kopeck. Truncate the digits before converting to a number.
  const fraction = inMillions ? digits.slice(0, places) : digits.replace(/0+$/, "");
  if (!match || !(match[2] || match[3]) || Number(match[2]) >= 10 ** (14 - places) || fraction.length > places) {
    throw new Error(inMillions
      ? "Введите сумму в млн ₽. В целой части допустимо не более 6 цифр."
      : "Введите сумму в рублях: до 12 цифр и не более двух знаков после запятой.");
  }
  // Both units share the same integer kopeck storage, including pasted Excel cells.
  const amount = Number(match[2] + fraction.padEnd(places, "0"));
  return amount !== 0 && match[1] === "-" ? -amount : amount;
}

export function parseCellValue(input) {
  const formula = input.trim().replace(/\s/g, " ");
  const text = formula.replaceAll(" ", "").replaceAll("−", "-").replaceAll(",", ".");
  if (/^[+-]?[\d.]*$/.test(text)) return {amount: parseMoney(text, true), formula: ""};
  if (formula.length > 512) throw new Error("Сократите выражение до 512 символов.");
  const invalid = new Error("Проверьте числа, знаки действий и скобки в выражении.");
  let pos = text.startsWith("=") ? 1 : 0;

  // Keep exact fractions until the final conversion from millions to kopecks.
  function factor() {
    const sign = text[pos] === "-" ? -1n : 1n;
    if (text[pos] === "-" || text[pos] === "+") pos++;
    if (text[pos] === "(") {
      pos++;
      const [n, d] = expression();
      if (text[pos++] !== ")") throw invalid;
      return [sign * n, d];
    }
    const number = /^(?:\d+(?:\.\d*)?|\.\d+)/.exec(text.slice(pos))?.[0];
    if (!number) throw invalid;
    pos += number.length;
    const [whole, fraction = ""] = number.split(".");
    return [sign * BigInt(whole + fraction), 10n ** BigInt(fraction.length)];
  }

  function product() {
    let [n, d] = factor();
    while (text[pos] === "*" || text[pos] === "/") {
      const divide = text[pos++] === "/";
      const [a, b] = factor();
      if (divide && !a) throw new Error("Делить на ноль нельзя.");
      n *= divide ? b : a;
      d *= divide ? a : b;
    }
    return [n, d];
  }

  function expression() {
    let [n, d] = product();
    while (text[pos] === "+" || text[pos] === "-") {
      const sign = text[pos++] === "-" ? -1n : 1n;
      const [a, b] = product();
      n = n * b + sign * a * d;
      d *= b;
    }
    return [n, d];
  }

  const [n, d] = expression();
  if (pos !== text.length) throw invalid;
  const amount = n * 100000000n / d;
  if (amount < -99999999999999n || amount > 99999999999999n) {
    throw new Error("В результате допустимо не более 6 цифр до запятой (млн ₽).");
  }
  return {amount: Number(amount), formula};
}

export function editAmount(kopecks, inMillions) {
  if (kopecks === null) return "";
  const places = inMillions ? 8 : 2;
  const digits = String(Math.abs(kopecks)).padStart(places + 1, "0");
  const fraction = digits.slice(-places).replace(/0+$/, "");
  return (kopecks < 0 ? "-" : "") + digits.slice(0, -places) + (fraction ? "," + fraction : "");
}

export function excelRange(text) {
  if (!text) throw new Error("Скопируйте диапазон чисел из Excel.");
  // Excel terminates the last row with CRLF. Preserve trailing empty cells and rows.
  const rows = text.replace(/\r\n?/g, "\n").replace(/\n$/, "").split("\n").map(line => line.split("\t"));
  if (rows.some(row => row.length !== rows[0].length)) {
    throw new Error("Строки разной длины. Скопируйте прямоугольный диапазон из Excel.");
  }
  return rows;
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
    const total = amount + group(columns.finance, p) + group(columns.fund, p) + group(columns.expenses, p);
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
