// Compare the saved decimal strings, not rounded card values or JS floats.
function amountKey(value) {
  const [whole, fraction = ""] = String(value).split(".");
  return whole + "." + fraction.replace(/0+$/, "");
}

const noteText = topic => (topic.note || "").replace(/\r\n?/g, "\n");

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
