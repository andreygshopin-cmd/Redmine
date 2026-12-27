// Compare the saved decimal strings, not rounded card values or JS floats.
function amountKey(value) {
  const [whole, fraction = ""] = String(value).split(".");
  return whole + "." + fraction.replace(/0+$/, "");
}

const noteText = topic => (topic.note || "").replace(/\r\n?/g, "\n");

export function checkedDeals(report, source, item, {year, as_of, note, name, direction_id}) {
  if (!item || report?.year !== year || report.as_of !== as_of || noteText(item) !== note) return;
  if ((name != null && item.name !== name) || (direction_id != null && item.direction_id !== direction_id)) return;
  const row = report.rows.find(entry => entry.id === item.id);
  if (!row?.deals || row.problems.length) return;
  if (row.revision === item.revision) return row;
  // The pending edits may have changed a note while the previous report is still displayed.
  const old = source?.items.find(entry => entry.id === item.id && entry.revision === row.revision);
  if (old && noteText(old) === note) return row;
}

export function copyAmount(result) {
  if (result.problems.length) throw new Error(result.problems.join("; "));
  if (!result.deals.length && !result.unlinked_invoice_count) throw new Error("По текущему примечанию нет сделок или счетов.");
  if (result.copy_amount == null || Number(result.copy_amount) < 0) throw new Error("Не удалось получить неотрицательную сумму CRM.");
  return result.copy_amount.replace(".", ",");
}

export function sameCrmInputs(source, model) {
  if (!source || source.year !== model.year || source.as_of !== model.as_of) return false;
  const byName = source.items.some(item => item.kind === "topic" && /^\s*-\s*Deal\b/im.test(activeNote(noteText(item))));
  if (byName) {
    const directions = new Map(source.items.filter(item => item.kind === "direction").map(item => [item.id, item.name]));
    if (model.items.some(item => item.kind === "direction" && directions.get(item.id) !== item.name)) return false;
  }
  const topics = new Map(source.items.filter(item => item.kind === "topic").map(item => [item.id, item]));
  for (const item of model.items) {
    if (item.kind !== "topic") continue;
    const old = topics.get(item.id);
    if (!old || amountKey(old.amount) !== amountKey(item.amount) || noteText(old) !== noteText(item)) return false;
    if (byName && (old.name !== item.name || old.direction_id !== item.direction_id)) return false;
    topics.delete(item.id);
  }
  return topics.size === 0;
}

// The CRM check covers the entire year. Visibility and labels belong to the current plan.
export function visibleCrmReport(report, model) {
  const visible = new Map();
  for (const direction of model.directions) {
    for (const event of direction.events) {
      if (event.kind === "topic") visible.set(event.id, event);
    }
  }
  const rows = report.rows.filter(row => visible.has(row.id)).map(row => {
    const {name, direction_id} = visible.get(row.id);
    return {...row, name, direction_id};
  });
  const pairs = (report.duplicate_pairs || [])
    .filter(pair => pair.topics.every(topic => visible.has(topic.id)))
    .map(pair => ({...pair, topics:pair.topics.map(topic => visible.get(topic.id))}));
  return {rows, pairs, skipped:visible.size - rows.length};
}

export function matchesDealChanges(row, fields) {
  return fields.some(field => field === "invoices"
    ? Boolean(row.invoices?.length)
    : !row.before || !row.after || (row.before[field] ?? "") !== (row.after[field] ?? ""));
}

export function dealActionScope(dealId, selected) {
  if (selected.length < 2) return "single";
  return String(selected[0].id) === dealId ? "group" : "disabled";
}

// topic_amount is in millions of rubles. Sum integer kopecks, including partial deals.
export function selectionAmount(deals) {
  let total = 0n;
  for (const {topic_amount} of deals) {
    const [whole, fraction = ""] = topic_amount.split(".");
    total += BigInt(whole + fraction.padEnd(8, "0"));
  }
  const digits = (total < 0n ? -total : total).toString();
  const sign = total < 0n ? "-" : "";
  const decimal = places => sign + (digits.slice(0, -places) || "0") + "." + digits.slice(-places).padStart(places, "0");
  return {millions:decimal(8).replace(/\.?0+$/, ""), rubles:decimal(2)};
}

const linkKey = line => line.trim().replace(/\/$/, "");

// Mirrors NOTE_COMMENTS on the server. An unfinished block runs to the end of the note.
export function noteParts(note) {
  const comments = /^[^\S\n]*(?:\/\/|TODO[^\S\n]*:)[^\n]*|\/\*[\s\S]*?(\*\/|(?![\s\S]))/gim;
  const parts = [];
  let start = 0;
  for (const match of note.matchAll(comments)) {
    if (match.index > start) parts.push({text:note.slice(start, match.index)});
    parts.push({text:match[0], comment:true, unclosed:match[1] === ""});
    start = match.index + match[0].length;
  }
  if (start < note.length) parts.push({text:note.slice(start)});
  return parts;
}

function activeNote(note, appending=false) {
  const parts = noteParts(note.replace(/\r\n?/g, "\n"));
  if (appending && parts.some(part => part.unclosed)) {
    throw new Error("Сначала закройте комментарий в примечании символами */, иначе новые ссылки не будут учтены.");
  }
  return parts.map(({text, comment}) => comment ? text.replace(/[^\n]/g, "") : text).join("");
}

export function crmTemplate(template, group, invoices) {
  if (!/^-?\s*CRM:/.test(template)) return template;
  const parts = [];
  if (group !== "Сделка в работе" || template === "CRM:") parts.push("Группа стадий = " + group);
  if (invoices !== "Любые") parts.push("Сделки с счетами = " + invoices);
  if (!parts.length) return template;
  return template + (template === "CRM:" ? " " : "; ") + parts.join("; ");
}

export function appendNoteRule(note, rule, maxLength) {
  activeNote(note, true);
  const updated = note + (note && !note.endsWith("\n") ? "\n" : "") + rule;
  if (updated.length > maxLength) {
    throw new Error("В примечании допустимо не более " + maxLength + " символов. Освободите место для новой строки.");
  }
  return updated;
}

export function styledNoteParts(note, lines) {
  const styles = new Map(lines.map(({line, error}) => [line, error ? "crm-invalid" : "crm-valid"]));
  let number = 1;
  const parts = [];
  for (const {text, comment} of noteParts(note)) {
    for (const chunk of text.split(/(?<=\n)/)) {
      parts.push({text:chunk, style:comment ? "crm-comment" : styles.get(number)});
      if (chunk.endsWith("\n")) number++;
    }
  }
  return parts;
}

export function referenceChoices(items, currentId, kind = "topic") {
  const targets = items.filter(item => item.kind === kind && item.id !== currentId);
  const byName = (a,b) => a.name.localeCompare(b.name, "ru");
  return items.filter(item => item.kind === "direction").map(direction => ({
    id:direction.id, name:direction.name,
    targets:targets.filter(item => item.direction_id === direction.id).sort(byName),
  })).filter(direction => direction.targets.length).sort(byName);
}

export function decisionReference(note, items, currentId) {
  const active = activeNote(note).split("\n");
  const lines = active.filter(line => /^\s*Minus\s+decision\s*:/i.test(line));
  const costs = active.flatMap(line=>{
    const match = line.match(/^\s*[CС]ost\s*:\s*(.*?)\s*$/i);
    return match ? [match[1].toLowerCase()] : [];
  });
  if (costs.length) {
    if (lines.length) return {error:"Нельзя совмещать Cost и Minus decision в одном решении."};
    const totals = items.find(item=>item.company)?.cost_totals;
    let rubles = 0;
    for (const [i,key] of costs.entries()) {
      if (!["duty","bonuses","premium"].includes(key)) return {error:"После Cost: укажите duty, bonuses или premium."};
      if (costs.indexOf(key) !== i) return {error:"Повторяется Cost: "+key+"."};
      if (totals?.[key] == null) return {error:"Нет годового итога Cost: "+key+". Заполните модель из зарплат."};
      rubles += totals[key];
    }
    return {amount:(rubles/1e6).toFixed(6),cost:true};
  }
  if (!lines.length) return {};
  if (lines.length > 1) return {error:"Для копирования оставьте одну ссылку Minus decision."};
  const name = lines[0].split(":").slice(1).join(":").trim();
  if (!name.includes(".")) return {error:"Укажите ссылку в формате Minus decision: Направление.Решение"};
  const key = text => text.trim().replace(/\s*\.\s*/g, ".").replace(/\s+/g, " ").toLowerCase();
  const directions = new Map(items.filter(i => i.kind === "direction").map(d => [d.id, d.name]));
  // Match the whole name: both the direction and the decision may contain dots.
  const matches = items.filter(i => i.kind === "decision" && directions.has(i.direction_id) &&
    key(`${directions.get(i.direction_id)}.${i.name}`) === key(name));
  if (!matches.length) return {error:`Не найдено решение «${name}» в выбранном плане.`};
  if (matches.length > 1) return {error:`Найдено несколько решений «${name}». Уточните названия.`};
  const source = matches[0];
  if (source.id === currentId) return {error:"Нельзя ссылаться на текущее решение."};
  const amount = String(source.amount);
  if (!/^-?\d+(\.\d+)?$/.test(amount)) return {error:"В исходном решении нет корректной суммы."};
  // Preserve all saved decimal places; the card only displays the rounded value.
  const opposite = /^-?0+(\.0+)?$/.test(amount) ? "0" : amount.startsWith("-") ? amount.slice(1) : "-" + amount;
  return {amount:opposite};
}

function activeLinks(note, appending=false) {
  return new Set(activeNote(note, appending).split("\n").map(linkKey));
}

export function linkedDeals(deals, note) {
  const lines = activeLinks(note);
  return deals.filter(deal => lines.has(linkKey(deal.url)));
}

function appendLinks(note, deals) {
  const lines = activeLinks(note, true);
  const links = [];
  for (const {url} of deals) {
    const key = linkKey(url);
    if (lines.has(key)) continue;
    lines.add(key);
    links.push(url);
  }
  if (!links.length) {
    throw new Error(deals.length === 1 ? "Ссылка на эту сделку уже есть в примечании. Выберите другое дело."
      : "Все выбранные ссылки уже есть в примечании. Выберите другое дело.");
  }
  const result = [note, ...links].filter(Boolean).join("\n");
  if (Array.from(result).length > 12001) {
    throw new Error("Ссылки не помещаются в примечание (до 12 001 символа). Уменьшите число сделок или сократите примечание.");
  }
  return result;
}

export function dealTopicName(deals, currentName="") {
  if (currentName.trim() || !deals.length) return currentName;
  const titles = deals.map(deal => deal.title.trim()).filter(Boolean);
  const names = titles.join("; ");
  if (names.length <= 250) return names;
  const suffix = titles.length > 1 ? ` и ещё ${titles.length - 1}` : "";
  return titles[0].slice(0, 250 - suffix.length).trimEnd() + suffix;
}

export function newDealTopic(deals) {
  const note = appendLinks("", deals);
  const name = dealTopicName(deals);
  const dates = deals.map(deal => deal.invoices[0].date.slice(0,10));
  return {name, amount:selectionAmount(deals).millions, note, expected_date:dates.sort()[0], date_precision:"day"};
}

export function withDealLinks(topic, deals) {
  const {name, direction_id, amount, confidence, expected_date, date_precision, attention} = topic;
  return {name, direction_id, amount, confidence, expected_date, date_precision, attention,
    note:appendLinks(noteText(topic), deals)};
}
