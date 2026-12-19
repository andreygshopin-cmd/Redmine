// Compare the saved decimal strings, not rounded card values or JS floats.
function amountKey(value) {
  const [whole, fraction = ""] = String(value).split(".");
  return whole + "." + fraction.replace(/0+$/, "");
}

const noteText = topic => (topic.note || "").replace(/\r\n?/g, "\n");

export function checkedDeals(report, source, item, {year, note}) {
  if (!item || report?.year !== year || noteText(item) !== note) return;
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
  const topics = new Map(source.items.filter(item => item.kind === "topic").map(item => [item.id, item]));
  for (const item of model.items) {
    if (item.kind !== "topic") continue;
    const old = topics.get(item.id);
    if (!old || amountKey(old.amount) !== amountKey(item.amount) || noteText(old) !== noteText(item)) return false;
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

export function withDealLink(topic, url) {
  const note = noteText(topic);
  if (note.split("\n").some(line => line.trim().replace(/\/$/, "") === url.replace(/\/$/, ""))) {
    throw new Error("Ссылка на эту сделку уже есть в примечании. Выберите другое дело.");
  }
  const {name, direction_id, amount, confidence, expected_date, date_precision, attention} = topic;
  return {name, direction_id, amount, confidence, expected_date, date_precision, attention,
    note:note ? note + "\n" + url : url};
}
