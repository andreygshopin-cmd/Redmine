import {appendNoteRule, checkedDeals, copyAmount, crmTemplate, dealActionScope, dealTopicName, decisionReference, linkedDeals, matchesDealChanges, newDealTopic, referenceChoices, sameCrmInputs, selectionAmount, styledNoteParts, visibleCrmReport, withDealLinks} from "./year-model-crm.js?v=14";

import {fillCenters} from "./center-select.js?v=1";

(() => {
  "use strict";
  const $ = id => document.getElementById(id);
  const esc = value => String(value ?? "").replace(/[&<>"']/g, ch => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[ch]));
  const fmt = value => new Intl.NumberFormat("ru-RU", {maximumFractionDigits:1}).format(Number(value) || 0);
  const transferRubles = new Intl.NumberFormat("ru-RU", {maximumFractionDigits:0});
  const isTransfer = team => team.team_role === "staff_given" || team.team_role === "staff_received";
  function teamAmount(team, value, precise=false) {
    const amount = Number(value) || 0;
    if ((!precise && !isTransfer(team)) || !amount || Math.abs(amount) >= .05) return fmt(amount);
    if (Math.abs(amount) < .0005) return amount < 0 ? ">−0,001" : "<0,001";
    return amount.toLocaleString("ru-RU", {maximumFractionDigits:Math.abs(amount) < .005 ? 3 : 2});
  }
  const eventAmount = value => {
    const amount = Number(value) || 0;
    return new Intl.NumberFormat("ru-RU", {maximumFractionDigits:0}).format(Math.abs(amount) < .5 ? 0 : amount);
  };
  const editAmount = value => String(value ?? "0").replace(".", ",");
  const teamCosts = team => team.monthly_costs || Array(12).fill(team.monthly_cost ?? "0");
  const confidences = {none:"Нет",low:"Низкая",medium:"Средняя",high:"Высокая",fact:"Факт"};
  const kinds = {direction:"Направление",team:"Команда",topic:"Тема",decision:"Решение"};
  const months = ["Январь","Февраль","Март","Апрель","Май","Июнь","Июль","Август","Сентябрь","Октябрь","Ноябрь","Декабрь"];
  const shortMonths = ["янв","фев","мар","апр","май","июн","июл","авг","сен","окт","ноя","дек"];
  const costPeriods = [
    {key:"previous_year_cost",percent:"previous_year_percent",basis:"январь года плана",offset:-1},
    ...months.map((label,index)=>({month:index+1,label})),
    {key:"next_year_cost",percent:"next_year_percent",basis:"12 месяцев года плана",offset:1},
  ];
  const periodLabel = period => period.month ? `${period.label} ${model.year}` : `${model.year + period.offset} год`;
  const periodCost = (team,period) => period.month ? teamCosts(team)[period.month-1] : team[period.key] ?? 0;
  const costFormulas = {
    staff_given:"По часам Redmine для других направлений. Рассчитывается при заполнении модели из зарплат.",
    staff_received:"По часам Redmine сотрудников других направлений. Рассчитывается при заполнении модели из зарплат.",
    direction_overhead: "Распределяем затраты «Компании» пропорционально зарплатным затратам направлений с учётом переводов сотрудников. Для каждого месяца берём затраты этого месяца, для предыдущего года — января года плана, для следующего — сумму за 12 месяцев года плана.",
    overhead_distribution: "Складываем затраты всех остальных команд «Компании», включая «Накладные», «АХЧ» и оба перевода сотрудников. Показываем результат с противоположным знаком.",
  };
  let model = null, editing = null, controller = null, currentQuery = "", busy = false;
  let dateEdited = false, dayTimer = null, nextDayAt = 0;
  let comparisonEdited = false, comparisonDate = "";
  let collapsedDirections = new Set(), preferencesReady = false, savedYear = null;
  let preferenceQueue = Promise.resolve(), preferenceRequest = 0;
  let crmController = null, crmReport = null, crmSource = null, deviationSaveTimer = null;
  let crmDealsController = null, crmCheckPending = null;
  let crmDirty = false;
  function setCrmDirty(value) {
    crmDirty = value;
    $("crmSync").hidden = !value;
  }
  function saveDeviation() {
    clearTimeout(deviationSaveTimer);
    const value=deviationThreshold();
    if(value !== null)saveView({deviation_percent:String(value)});
  }
  function deviationThreshold() {
    const input = $("deviationPercent"), value = input.value.trim().replace(",", ".");
    const valid = /^\d+(?:\.\d{1,6})?$/.test(value) && Number(value) <= 1000000;
    const message = valid ? "" : "Введите процент от 0 до 1 000 000 (до 6 знаков после запятой).";
    input.setCustomValidity(message); $("deviationError").textContent = message;
    return valid ? Number(value) : null;
  }
  function snapshotSource(dates) {
    if (!dates) return "";
    const format = iso => iso.split("-").reverse().join(".");
    return `Срез сделок: ${format(dates.deals)}. Срез счетов: ${format(dates.invoices)}.`;
  }
  const dealColumns = [
    ["title","Название"], ["stage","Стадия"], ["responsible","Ответственный"], ["opportunity","Сумма"],
    ["company","Компания"], ["category","Воронка"], ["products","Продукты"],
  ];
  const comparisonFields = $("dealChangeFields");
  comparisonFields.insertAdjacentHTML("beforeend", [["invoices","Счета"], ...dealColumns]
    .map(([key,label])=>`<label class="chip"><input type="checkbox" value="${key}" checked>${label}</label>`).join(""));
  const shortDate = iso => iso.split("-").reverse().join(".");
  function invoiceDates(changes) {
    return changes.invoice_before ? `Счета: ${shortDate(changes.invoice_before)} → ${shortDate(changes.invoice_after)}.` : "";
  }
  function invoiceChangeCell(row) {
    if (!row.invoices?.length) return "<td></td>";
    const count = row.invoices.filter(invoice=>invoice.changed).length;
    return `<td class="changed-cell"><button type="button" class="topic-link" data-invoice-changes="${esc(row.id)}"
      aria-haspopup="dialog">Изменения: ${count}</button></td>`;
  }
  function dealChangeCell(row, field) {
    const before = row.before?.[field], after = row.after?.[field];
    const amount = field === "opportunity";
    const format = value => {
      if (value == null || value === "") return "—";
      return amount && typeof value === "number" ? `<span>${eventAmount(value)}</span>` : esc(value);
    };
    const changed = (before ?? "") !== (after ?? "");
    const content = changed && row.before && row.after
      ? `<del>${format(before)}</del> → ${format(after)}` : format(row.after ? after : before);
    return `<td class="${amount ? "number " : ""}${changed ? "changed-cell" : ""}">${content}</td>`;
  }
  function clearDealChanges(message) {
    $("dealChangesStatus").textContent = message;
    $("dealChangesWarning").hidden = true;
    $("dealChangesRows").innerHTML = "";
  }
  function renderDealChanges() {
    const changes = crmReport?.deal_changes;
    if (!changes) return;
    const {rows:checked} = visibleCrmReport(crmReport, crmDirty ? crmSource : model);
    const topics = new Map(checked.map(row=>[row.id,row]));
    const directions = new Map((crmDirty ? crmSource : model).items.filter(item=>item.kind==="direction").map(d=>[d.id,d.name]));
    const fields = [...comparisonFields.querySelectorAll("input:checked")].map(input=>input.value);
    const columns = dealColumns.filter(([key])=>fields.includes(key));
    const showInvoices = fields.includes("invoices");
    const rows = changes.rows.filter(row=>row.topic_ids.some(id=>topics.has(id)) && matchesDealChanges(row,fields));
    const count = !fields.length ? "Выберите хотя бы один столбец для сравнения."
      : rows.length ? `Изменившихся сделок: ${rows.length}.` : "Изменений по выбранным столбцам не найдено.";
    clearDealChanges(changes.before
      ? `Было: ${shortDate(changes.before)} → Стало: ${shortDate(changes.after)}. ${showInvoices ? invoiceDates(changes) : ""} ${count}`
      : `Срез сделок: ${shortDate(changes.after)}. Сравнение недоступно.`);
    $("dealChangesWarning").textContent = changes.warnings.join(" ");
    $("dealChangesWarning").hidden = !changes.warnings.length;
    if (!rows.length) return;
    const topicLink = topic => {
      const label = [directions.get(topic.direction_id),topic.name].filter(Boolean).join(" · ");
      return `<button type="button" class="topic-link" data-crm-topic="${esc(topic.id)}">${esc(label)}</button>`;
    };
    $("dealChangesRows").innerHTML = `<table style="--field-count:${fields.length}"><thead><tr><th>ID</th><th>Дело</th>
      ${showInvoices ? '<th class="invoices">Счета</th>' : ""}<th class="type">Тип</th>
      ${columns.map(([key,label])=>`<th class="${key==="opportunity" ? "number" : key}">${label}</th>`).join("")}
      </tr></thead><tbody>${rows.map(row=>`<tr>
        <td>${crmLink(row)}</td>
        <td>${row.topic_ids.map(id=>topics.get(id)).filter(Boolean).map(topicLink).join("")}</td>
        ${showInvoices ? invoiceChangeCell(row) : ""}
        <td>${!row.before ? "Добавлена" : !row.after ? "Удалена" : "Изменена"}</td>
        ${columns.map(([key])=>dealChangeCell(row,key)).join("")}</tr>`).join("")}</tbody></table>`;
  }
  function renderDecisionCheck(check) {
    const panel = $("decisionCheck");
    const errors = check?.errors || [];
    panel.hidden = !errors.length;
    const link = (id, name) => id
      ? `<button type="button" class="topic-link" data-crm-topic="${esc(id)}">${esc(name)}</button>`
      : esc(name);
    const amount = value => value == null ? "—" : esc(editAmount(value));
    panel.innerHTML = errors.length ? `<h3>Расхождения по решениям: ${errors.length}</h3>
      <p>Проверено решений: ${check.checked}. Суммы в млн ₽. Нажмите на название, чтобы открыть решение.</p>
      <table><thead><tr><th>Решение</th><th>Источник суммы</th><th class="number">В плане</th>
        <th class="number">Ожидается</th><th class="number">Разница</th></tr></thead>
      <tbody>${errors.map(row=>`<tr>
        <td>${link(row.id, row.name)}<small>${esc(row.direction)}</small></td>
        <td>${link(row.target_id, row.reference)}<small>Строка ${row.line}: ${esc(row.message)}</small></td>
        <td class="number">${amount(row.amount)}</td><td class="number">${amount(row.expected)}</td>
        <td class="number">${amount(row.difference)}</td></tr>`).join("")}</tbody></table>` : "";
  }
  function renderCrmCheck() {
    if (!crmReport || !model) return;
    if (crmReport.reference_errors?.length) {
      clearDealChanges("Сравнение остановлено. Исправьте ошибки ссылок в контроле изменений CRM.");
      $("crmCoverage").hidden = true;
      $("crmDuplicates").hidden = true;
      $("crmCheckStatus").textContent = "Сверка и расчёт исключений остановлены. Исправьте ссылки в примечаниях и нажмите «Синхронизировать».";
      $("crmCheckRows").innerHTML = `<div class="crm-duplicates" role="alert">
        <h3>Ошибки ссылок Deal: ${crmReport.reference_errors.length}</h3>
        <table><thead><tr><th>Направление.Тема</th><th>Ошибка в примечании</th></tr></thead>
        <tbody>${crmReport.reference_errors.map(error=>`<tr>
          <td><button class="topic-link" data-crm-topic="${esc(error.id)}">${esc(error.topic)}</button></td>
          <td>Строка ${esc(error.line)}: ${esc(error.message)}</td></tr>`).join("")}</tbody></table></div>`;
      return;
    }
    const {rows:checked, pairs, skipped} = visibleCrmReport(crmReport, crmDirty ? crmSource : model);
    $("crmDuplicates").hidden=!pairs.length;
    const duplicateTopic = topic => `<button class="topic-link" data-crm-topic="${esc(topic.id)}">${esc(topic.name)}</button><small>${esc(model.items.find(item=>item.id===topic.direction_id)?.name || "")}</small>`;
    $("crmDuplicates").innerHTML = pairs.length ? `<h3>Одни и те же сделки в разных темах</h3><p>Пар тем: ${pairs.length}. Проверьте привязку сделок, чтобы избежать повторного учета.</p><table><thead><tr><th>Первая тема</th><th>Вторая тема</th><th>Общие сделки</th></tr></thead><tbody>${pairs.map(pair=>`<tr><td>${duplicateTopic(pair.topics[0])}</td><td>${duplicateTopic(pair.topics[1])}</td><td>${pair.deals.map(deal=>`<a href="${esc(deal.url)}" target="_blank" rel="noopener noreferrer">№${esc(deal.id)}</a>`).join(', ')}</td></tr>`).join('')}</tbody></table>` : '';
    const threshold = deviationThreshold();
    if (threshold === null) return;
    const rows = checked.filter(row=>row.problems.length || row.zero_base || row.deviation_percent > threshold);
    const incomplete = rows.filter(row=>row.problems.length).length;
    $("crmCheckStatus").textContent = `${snapshotSource(crmReport.snapshot_dates)}\nПроверено тем с привязкой к CRM: ${checked.length}. Без привязки: ${skipped}. Пар тем с общими сделками: ${pairs.length}. Расхождений свыше ${fmt(threshold)}%: ${rows.length-incomplete}. Неполных сверок: ${incomplete}. Сверка: ${timestamp(crmReport.checked_at)} (Самара).`;
    $("crmCheckRows").innerHTML = rows.length ? `<table><thead><tr><th>Направление</th><th>Тема</th><th class="number">Сумма темы, млн ₽</th><th class="number">Сумма CRM, млн ₽</th><th class="number">Отклонение, %</th></tr></thead><tbody>${rows.map(row=>{
      const total=row.crm_amount === undefined ? row.invoice_amount : row.crm_amount, fallback=row.fallback_deals || [];
      return `<tr><td>${esc(model.items.find(item=>item.id===row.direction_id)?.name || "")}</td><td><button class="topic-link" data-crm-topic="${esc(row.id)}">${esc(row.name)}</button><div>Сделок: ${row.deal_count} · счетов: ${row.invoice_count}</div>${fallback.length ? `<details class="fallback-deals"><summary>Без счетов: ${fallback.length} · ${fmt(row.fallback_deal_amount)} млн ₽ из сумм сделок</summary><ul>${fallback.map(deal=>`<li><a href="${esc(deal.url)}" target="_blank" rel="noopener noreferrer">№${esc(deal.id)} · ${esc(deal.title)}</a> — ${fmt(Number(deal.amount_rub)/1000000)} млн ₽</li>`).join("")}</ul></details>` : ''}${row.problems.length ? `<p class="check-problem">${row.problems.map(esc).join("; ")}</p>` : ''}</td><td class="number">${fmt(row.topic_amount)}</td><td class="number">${total === null ? '—' : fmt(total)}</td><td class="number">${row.problems.length ? '—' : row.zero_base ? '∞' : fmt(row.deviation_percent)}</td></tr>`;
    }).join("")}</tbody></table>` : '';
  }
  function loadCrmCheck() {
    crmCheckPending = fetchCrmCheck();
  }
  async function fetchCrmCheck() {
    if (!model) return;
    crmController?.abort();
    const active = new AbortController(); crmController = active;
    const source = model;
    clearDealChanges("Сравниваем срезы сделок…");
    crmReport = null; $("crmCheckRows").innerHTML="";
    $("crmCoverage").hidden = true;
    $("crmDuplicates").hidden=true; $("crmDuplicates").innerHTML="";
    $("crmCheckStatus").textContent="Проверяем сохранённые срезы сделок и счетов…";
    $("refreshCrm").disabled = $("syncCrm").disabled = true;
    try {
      const query = new URLSearchParams(modelQuery(model.year, model.as_of, Object.keys(confidences), false));
      query.set("compare_deals","true");
      if (comparisonDate) query.set("comparison_date",comparisonDate);
      const result = await (await api(`/api/year-model/crm-check?${query}`,{signal:active.signal})).json();
      if (crmController !== active) return;
      crmSource = source;
      setCrmDirty(false);
      crmReport=result;
      if (!comparisonEdited) $("comparisonDate").value = result.deal_changes?.before || "";
      if (model === source) renderDecisionCheck(result.decision_check);
      renderDealChanges();
      renderCrmCheck(); renderCoverage(result.coverage);
    } catch(error) {
      if (error.name !== "AbortError" && crmController === active) {
        clearDealChanges(`Сравнение не выполнено. ${error.message}`);
        $("crmCheckStatus").textContent=`Сверка не выполнена. ${error.message}`;
      }
    } finally {
      if (crmController === active) $("refreshCrm").disabled = $("syncCrm").disabled = false;
    }
  }
  function saveView(patch) {
    if (!preferencesReady) return;
    const request = ++preferenceRequest;
    $("viewStatus").textContent = "Сохраняем вид…";
    preferenceQueue = preferenceQueue.then(async () => {
      try {
        await api("/api/year-model/view-settings", {
          method:"PUT", headers:{"Content-Type":"application/json"}, body:JSON.stringify(patch), keepalive:true,
        });
        if (patch.selected_year !== undefined) savedYear = patch.selected_year;
        if (request === preferenceRequest) $("viewStatus").textContent = "";
      } catch(error) {
        $("viewStatus").textContent = `Не удалось сохранить вид: ${error.message}`;
      }
    });
  }
  const isHistorical = () => model && model.as_of < model.today;
  const selectedConfidence = () => [...document.querySelectorAll(".confidence-filter input:checked")].map(input => input.value);
  const dayLabel = item => {
    const [year, month, day] = item.expected_date.split("-").map(Number);
    const label = item.date_precision === "month" ? shortMonths[month-1] : `${day} ${shortMonths[month-1]}`;
    return year === model.year ? label : `${label} ${year}`;
  };
  function eventPeriod(event, year) {
    const [eventYear, month] = event.expected_date.split("-").map(Number);
    return eventYear < year ? 0 : eventYear > year ? costPeriods.length - 1 : month;
  }
  const timestamp = value => new Intl.DateTimeFormat("ru-RU", {dateStyle:"short",timeStyle:"medium",timeZone:"Europe/Samara"}).format(new Date(value));
  async function api(url, options = {}) {
    const response = await fetch(url, {credentials:"same-origin",cache:"no-store",...options});
    if (!response.ok) {
      let detail;
      try { detail = (await response.json()).detail; } catch { detail = `Ошибка ${response.status}`; }
      if (response.status === 401) detail = "Сессия завершена. Войдите в приложение и обновите страницу.";
      const error = new Error(typeof detail === "string" ? detail : "Проверьте заполнение полей");
      if (response.status === 409) error.planRevision = response.headers.get("X-Plan-Revision");
      throw error;
    }
    return response;
  }
  function modelQuery(year, asOf, confidence, withoutCrm) {
    const params = new URLSearchParams();
    if (year) params.set("year",year);
    if (asOf) params.set("as_of",asOf);
    params.set("confidence",confidence.join(","));
    if (withoutCrm) params.set("without_crm","true");
    return params.toString();
  }
  function queryFromControls() {
    // The displayed default is a moving date. Let the server resolve it on every
    // reload, especially when a save crosses midnight or a tab is restored.
    const asOf = $("asOf").value;
    const dateFilter = !dateEdited && asOf === model?.today ? "" : asOf;
    return modelQuery($("year").value,dateFilter,selectedConfidence(),$("withoutCrm").checked);
  }
  function refreshOnNewDay() {
    if (!nextDayAt || Date.now() < nextDayAt || crmDirty || document.hidden || $("editor").open || $("linkDealDialog").open || $("invoiceChangesDialog").open ||
        busy || $("savePlanDialog").open || $("rosterDialog").open || $("apply").disabled || queryFromControls() !== currentQuery ||
        (comparisonEdited ? $("comparisonDate").value : "") !== comparisonDate) return;
    load();
  }
  function scheduleNewDay(response) {
    clearTimeout(dayTimer);
    nextDayAt = 0;
    if (model.as_of !== model.today || !model.next_day_at) return;
    // Use the server's business day even when the browser is in another time zone.
    const serverTime = Date.parse(response.headers.get("Date")) || Date.now();
    const delay = Math.max(1000, Date.parse(model.next_day_at) - serverTime + 1000);
    nextDayAt = Date.now() + delay;
    dayTimer = setTimeout(refreshOnNewDay,delay);
  }
  function openToday() {
    $("asOf").value = "";
    load();
  }
  async function load({afterWrite=false, fromCrm=false, sync=false} = {}) {
    if (!afterWrite && deviationThreshold() === null) { $("deviationPercent").reportValidity(); return; }
    if (!afterWrite && !$("comparisonDate").reportValidity()) return;
    if (!afterWrite && (!$('year').checkValidity() || !$('asOf').checkValidity())) {
      $('year').reportValidity(); $('asOf').reportValidity(); return;
    }
    controller?.abort();
    if (fromCrm) setCrmDirty(true);
    if (sync) $("syncCrm").disabled = true;
    if (!afterWrite) {
      comparisonDate = comparisonEdited ? $("comparisonDate").value : "";
      if (!comparisonDate) $("comparisonDate").value = "";
      clearDealChanges("Ожидаем загрузку модели…");
      crmController?.abort(); crmController=null; crmReport=null; crmSource=null; crmCheckPending=null;
      renderDecisionCheck(null);
      $("crmCoverage").hidden=true;
      $("crmDuplicates").hidden=true; $("crmDuplicates").innerHTML="";
      $("crmCheckRows").innerHTML=""; $("crmCheckStatus").textContent="Ожидаем загрузку модели…"; $("refreshCrm").disabled=true;
    }
    const active = new AbortController(); controller = active;
    const query = afterWrite ? currentQuery : queryFromControls();
    $("status").className = ""; $("status").textContent = "Загружаем модель…";
    $("board").classList.add("loading"); $("apply").disabled = $("savePlan").disabled = true;
    if ($("deletePlan")) $("deletePlan").disabled = true;
    try {
      const response = await api(`/api/year-model?${query}`, {signal:active.signal});
      const result = await response.json();
      if (controller !== active) return;
      model = result;
      dateEdited = false;
      $("year").value = model.year; $("asOf").value = model.as_of;
      currentQuery = modelQuery(model.year,model.as_of === model.today ? "" : model.as_of,
        model.confidence,model.without_crm);
      scheduleNewDay(response);
      $("years").innerHTML = model.years.map(year => `<option value="${year}"></option>`).join("");
      const url = new URL(location.href); url.search = currentQuery;
      if (comparisonDate) url.searchParams.set("comparison_date",comparisonDate);
      history.replaceState(null,"",url);
      render(); $("status").textContent = "";
      if (sync || !crmDirty) renderDecisionCheck(model.decision_check);
      // Reuse even an in-flight check when the saved plan still has the same CRM inputs.
      if (sync || !afterWrite) loadCrmCheck();
      else if (!crmDirty) {
        if (sameCrmInputs(crmSource, model)) { renderDealChanges(); renderCrmCheck(); }
        else loadCrmCheck();
      } else {
        const ids = new Set(model.items.map(item => item.id));
        document.querySelectorAll(".crm-check [data-crm-topic]").forEach(button=>{
          if (!ids.has(button.dataset.crmTopic)) {
            button.disabled = true;
            button.title = "Запись удалена из плана";
          }
        });
      }
      if (model.year !== savedYear) saveView({selected_year:model.year});
    } catch (error) {
      if (!afterWrite && controller === active) clearDealChanges("Сравнение не выполнено: модель не загружена.");
      if (error.name !== "AbortError") { $("status").className = "error"; $("status").textContent = `Не удалось загрузить модель. ${error.message}`; $("crmCheckStatus").textContent="Сверка не выполнена: модель не загружена."; $("syncCrm").disabled=false; }
    } finally {
      if (controller === active) { $("board").classList.remove("loading"); $("apply").disabled = false; }
    }
  }
  function summaryTable(summary) {
    const rows = [["target","Цель по выручке"],["costs","Затраты"],["revenue","Выручка"],["revenue_total","Выручка (нар. итог)"]];
    rows.push(["balance","Баланс"],["financial_result","Фин. результат"]);
    return `<table class="summary-table"><tbody>${rows.map(([key,label]) => `<tr class="${key}"><td>${label}</td>${summary[key].map((value,index) => `<td class="${value < 0 ? 'negative' : ''}">${index > 0 && (key === 'target' || key === 'costs' && value === 0) ? '' : fmt(value)}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
  }
  function eventLayout(events, year) {
    const rows = [], placements = [];
    const width = $("monthHeaders").getBoundingClientRect().width || 840;
    const span = Math.min(6/costPeriods.length, Math.max(2/costPeriods.length, 170/width));
    for (const event of events) {
      const [eventYear,month,day] = event.expected_date.split("-").map(Number);
      const period = eventPeriod(event,year);
      const days = new Date(eventYear,month,0).getDate();
      const fraction = eventYear !== year ? .5 : event.date_precision === "month" ? .08 : (day - 1) / days;
      const anchor = (period + fraction) / costPeriods.length;
      const start = Math.min(anchor, 1-span), end = start + span;
      let row = rows.findIndex(value => value <= start);
      if (row < 0) row = rows.length;
      rows[row] = end;
      placements.push({event,start,anchor,row,span});
    }
    return {placements,height:Math.max(268,rows.length*92+20)};
  }
  function periodHeader(period) {
    if (!period.month) {
      const title = period.offset < 0 ? "Затраты, проведённые в прошлом году" : "Затраты следующего года, проведённые в этом году";
      return `<div class="month adjacent-year" title="${title}">${model.year + period.offset}</div>`;
    }
    const index = period.month - 1;
    const short = shortMonths[index];
    return `<div class="month ${index % 3 === 0 ? 'quarter' : ''}" title="${period.label}"><span class="month-full">${period.label}</span><span class="month-short">${short[0].toUpperCase()+short.slice(1)}</span></div>`;
  }
  function transferAmount(team, month, amount, label, cssClass) {
    const hint = `${label} · ${transferRubles.format(Number(amount)*1e6)} ₽`;
    const value = esc(teamAmount(team,amount));
    if (month && /,\d{2}/.test(value)) cssClass += " transfer-precise";
    if (!$("salaryUpload")) return `<span class="${cssClass}" title="${hint}">${value}</span>`;
    return `<button type="button" class="${cssClass}" data-transfer="${esc(team.id)}" data-period="${month}" aria-label="Расшифровка: ${label}" title="${hint} · Показать сотрудников и часы">${value}</button>`;
  }
  function teamRow(team, totalLabel="") {
    const cells = costPeriods.map((period,index) => {
      if (isTransfer(team) && !period.month) return '<span class="team-cost" aria-hidden="true"></span>';
      const amount = periodCost(team,period);
      const label = `${esc(totalLabel || team.name)}, ${periodLabel(period)}`;
      if (isTransfer(team) && !totalLabel) return transferAmount(team,period.month,amount,label,"team-cost");
      const correction = !team.calculated && !totalLabel && period.month && Number(amount) > 0;
      const value = esc(teamAmount(team,amount,correction));
      if (totalLabel) return `<span class="team-cost" title="${label} · ${value} млн ₽">${value}</span>`;
      if (team.calculated) {
        let formula = "Сумма всех остальных команд «Компании» с обратным знаком";
        if (team.team_role === "direction_overhead") {
          const share = period.month ? team.overhead_percent[period.month-1] : team[period.percent];
          formula = `Доля затрат на зарплату за ${period.basis || "месяц"} — ${fmt(share)} %`;
        }
        const detail = `${label} · ${value} млн ₽ · ${formula}`;
        return `<span class="team-cost" aria-label="${detail}" title="${detail}">${value}</span>`;
      }
      const hint = correction ? "+" + transferRubles.format(Number(amount)*1e6) + " ₽ · Уменьшает затраты" : value + " млн ₽";
      return `<button type="button" class="team-cost${correction ? " positive-cost" : ""}" data-team-cost="${esc(team.id)}" data-period="${index}" aria-label="Затраты: ${label}" title="${label} · ${hint}">${value}</button>`;
    });
    return `<div class="team-costs ${totalLabel ? 'lane-total' : team.calculated ? 'calculated-costs' : ''}">${cells.join("")}</div>`;
  }
  const hasRoster = team => !team.team_role || team.team_role === "company_achh";
  function teamLabel(team) {
    const name = `<button class="team-name ${team.attention ? 'needs-attention' : ''}" data-edit="${esc(team.id)}" title="${esc(team.name)} · ${esc(teamAmount(team,team.annual_cost))} млн ₽/год${team.attention ? ' · Обратить внимание' : ''}"><span>${esc(team.name)}</span></button>`;
    if (!$("salaryUpload") || !hasRoster(team)) return name;
    return `<div class="team-with-roster">${name}<button type="button" class="button" data-roster="${esc(team.id)}" aria-label="Состав команды: ${esc(team.name)}" aria-haspopup="dialog">Состав</button></div>`;
  }
  function lane(direction) {
    const layout = eventLayout(direction.events, model.year);
    const title = direction.company ? "Сводка по всем направлениям" : `${direction.teams.length} команд · ${direction.events.length} событий`;
    const actions = isHistorical()
      ? '<button data-today title="Исторический срез доступен только для просмотра">Открыть на сегодня</button>'
      : `<button data-add="topic" data-direction="${direction.id}">+ Тема</button><button data-add="decision" data-direction="${direction.id}">+ Решение</button><button data-add="team" data-direction="${direction.id}">+ Команда</button>`;
    const teamLabels = direction.teams.map(teamLabel).join("");
    const rosterAction = $("salaryUpload") && direction.teams.some(hasRoster)
      ? `<button type="button" class="button" data-direction-roster="${esc(direction.id)}" aria-haspopup="dialog"
          aria-label="Состав всех команд: ${esc(direction.name)}">Состав всех команд</button>` : "";
    const totalLabel = direction.company ? "Затраты всех команд" : "Итого";
    const totalHint = direction.company ? "Сумма итогов всех направлений, кроме «Компании»" : "Сумма затрат всех команд направления с учётом переводов и распределённых расходов";
    const costs = direction.teams.map(team=>teamRow(team)).join("");
    const teamTotal = team => {
      if (team && isTransfer(team)) {
        const label = `${esc(team.name)}, ${model.year} год`;
        return `<div class="team-total-row">${transferAmount(team,0,team.annual_cost,label,"transfer-year")}</div>`;
      }
      const value = team ? teamAmount(team, team.annual_cost) : fmt(direction.team_annual_cost);
      return `<div class="team-total-row${team ? '' : ' lane-total'}" title="${esc(team?.name ?? totalLabel)} · затраты за год с учётом обоих соседних лет, млн ₽"><span>${esc(value)}</span></div>`;
    };
    const teamTotals = direction.teams.map(teamTotal).join("");
    const monthActions = isHistorical() ? '' : `<div class="month-create-grid">${months.map((month,index) => `<button type="button" data-create-topic="${direction.id}" data-month="${index+1}" aria-label="Создать тему: ${esc(direction.name)}, ${month} ${model.year}" title="Двойной щелчок — создать тему · ${month} ${model.year}"></button>`).join('')}</div>`;
    const cards = layout.placements.map(({event,start,anchor,row,span}) => {
      const style = `--left:${start*100}%;--anchor:${anchor*100}%;--top:${20+row*92}px;--width:${span*100}%`;
      const outside = Number(event.expected_date.slice(0,4)) !== model.year;
      const crmBadge = event.has_crm || event.kind !== "decision" ? `<span class="event-crm ${event.has_crm ? '' : 'missing-crm'}">${event.has_crm ? 'CRM' : 'Нет CRM'}</span>` : "";
      return `<span class="event-marker ${event.confidence}" style="${style}" aria-hidden="true"></span><span class="event-stem ${event.confidence}" style="${style}" aria-hidden="true"></span><button class="event ${event.confidence} ${event.kind} ${outside ? 'outside-year' : ''} ${event.attention ? 'needs-attention' : ''}" style="${style}" data-edit="${esc(event.id)}" title="${esc(event.name)} · ${confidences[event.confidence]} · ${dayLabel(event)} · ${eventAmount(event.amount)} млн ₽${event.attention ? ' · Обратить внимание' : ''}">${outside ? `<span class="event-date">${dayLabel(event)}</span>` : ""}<span class="event-title">${event.kind === 'decision' ? '◆ ' : ''}${esc(event.name)}</span><span class="event-foot"><span class="event-meta"><span>${confidences[event.confidence]}</span> ${crmBadge}</span><span class="event-amount">${eventAmount(event.amount)}</span></span></button>`;
    }).join("");
    const collapsed = collapsedDirections.has(direction.id);
    const miniMonths = costPeriods.map((period,index) => {
      const month = period.month ? period.label : period.offset < 0 ? `До ${model.year} года` : `После ${model.year} года`;
      const events = direction.events.filter(event => eventPeriod(event,model.year) === index);
      return `<span class="mini-month">${events.length ? `<span class="month-count" title="${esc(month+': '+events.map(event=>event.name).join('; '))}" aria-label="${esc(month)}: событий ${events.length}">${events.length}</span>` : ''}</span>`;
    }).join("");
    return `<section class="lane ${direction.company ? 'company' : ''} ${collapsed ? 'is-collapsed' : ''}" data-lane="${direction.id}" aria-label="${esc(direction.name)}" style="--event-height:${layout.height}px">
      <div class="lane-label"><div class="direction-label"><div class="direction-heading">
        <button class="lane-toggle" data-toggle="${direction.id}" aria-expanded="${!collapsed}" aria-controls="timeline-${direction.id}" aria-label="${collapsed ? 'Развернуть' : 'Свернуть'} направление ${esc(direction.name)}"><span aria-hidden="true">${collapsed ? '+' : '−'}</span></button>
        <button class="direction-name ${direction.attention ? 'needs-attention' : ''}" data-edit="${esc(direction.id)}" title="${esc(direction.name)}${direction.attention ? ' · Обратить внимание' : ''}">${esc(direction.name)}</button></div>
        <div class="direction-meta">${title}</div><div class="lane-actions">${actions}</div>
        <div class="direction-tools">
          <button type="button" class="button direction-export" data-export-direction="${esc(direction.id)}"
            aria-label="Экспорт в Excel: ${esc(direction.name)}">Экспорт в Excel</button>
          ${rosterAction}
        </div></div>
        ${teamLabels}<div class="team-name lane-total" title="${totalHint}">${totalLabel}</div></div>
      <div class="timeline"><div class="lane-detail" id="timeline-${direction.id}" ${collapsed ? 'hidden' : ''}><div class="events">${monthActions}${cards}</div>${costs}${teamRow(direction,totalLabel)}</div><div class="mini-months" ${collapsed ? '' : 'hidden'}>${miniMonths}</div></div>
      <div class="lane-summary"><div class="direction-summary">${summaryTable(direction.summary)}</div>${teamTotals}${teamTotal()}</div></section>`;
  }
  function renderLanes() {
    if (!model) return;
    $("lanes").innerHTML = model.directions.length ? model.directions.map(lane).join("") : '<div class="empty-board">Добавьте направление, чтобы начать планирование. Направление «Компания» появится автоматически.</div>';
  }

  function render() {
    if ($("salaryUpload")) $("salaryUpload").href = `/salaries?year=${model.year}`;
    $("monthHeaders").innerHTML = costPeriods.map(periodHeader).join("");
    $("modelTitle").textContent = `План на ${model.year} год`;
    $("snapshotLabel").textContent = `Состояние на ${model.as_of.split('-').reverse().join('.')}`;
    const company = model.directions.find(direction=>direction.company);
    $("overview").hidden = !company;
    if (company) {
      const s = company.summary;
      const pair = index => `${fmt(s.balance[index])} / ${fmt(s.financial_result[index])}`;
      const metrics = [
        ["Цель по выручке",fmt(s.target[0]),"Все направления"],
        ["Затраты",fmt(s.costs.reduce((a,b)=>a+b,0)),"Команды и решения"],
        ["Выручка",fmt(s.revenue[0]),"Высокая + факт"],
        ["Потенциал",fmt(s.revenue[1]+s.revenue[2]),"Средняя + низкая"],
        ["Баланс компании / Фин. результат",pair(0),`Со средними: ${pair(1)}`,`С низкими: ${pair(2)}`],
      ];
      $("overview").innerHTML = metrics.map(([label,value,...notes])=>`<div class="metric"><span class="metric-label">${label}</span><span class="metric-value">${value}</span>${notes.map(note=>`<small>${note}</small>`).join("")}</div>`).join("");
    }
    const messages = [];
    if (company?.unallocated_months?.length || company?.unallocated_years?.length) {
      const labels = costPeriods.filter(period => period.month
        ? company.unallocated_months.includes(period.month)
        : company.unallocated_years.includes(model.year + period.offset)).map(periodLabel);
      messages.push(`Нет зарплатной базы для распределения за периоды: ${labels.join(", ")}. Суммы «Компании» учтены в балансе, но не распределены и не вошли в строку «Затраты всех команд».`);
    }
    if (isHistorical()) messages.push('Исторический срез доступен только для просмотра. <button id="openToday" class="button">Открыть на сегодня</button>');
    if (!model.directions.length) messages.push(`На выбранную дату данных за ${model.year} год нет.`);
    $("notice").hidden = !messages.length; $("notice").innerHTML = messages.join("<br>");
    $("openToday")?.addEventListener("click",openToday);
    $("addDirection").disabled = isHistorical();
    $("savePlan").disabled = !model.directions.length;
    if ($("deletePlan")) $("deletePlan").disabled = !model.plan_revision || isHistorical();
    $("importLabel").hidden = !!model.directions.length || isHistorical();
    renderLanes();
  }
  function field(name,label,value="",options={}) {
    const attrs = `${options.required ? 'required' : ''} ${options.readonly ? 'readonly' : ''}`;
    let input;
    if (options.choices) input = `<select name="${name}" ${attrs}>${options.choices.map(([key,text])=>`<option value="${esc(key)}" ${String(value) === String(key) ? 'selected' : ''}>${esc(text)}</option>`).join("")}</select>`;
    else if (options.textarea) input = `<textarea name="${name}" maxlength="10000">${esc(value)}</textarea>`;
    else input = `<input name="${name}" type="${options.type || 'text'}" value="${esc(value)}" ${attrs} ${options.extra || ''}>`;
    return `<label class="${options.full ? 'full' : ''}">${label}${input}${options.note ? `<small>${options.note}</small>` : ''}</label>`;
  }
  const checkbox = (name,label,checked=false) => `<label class="checkbox-field full"><input type="checkbox" name="${name}" ${checked ? 'checked' : ''}>${label}</label>`;
  const todoTemplate = `<div><button type="button" class="crm-note-template" data-add-todo>TODO: уточнить сумму</button>
    <small>Заметка на отдельной строке выделяется синим курсивом и не участвует в сверке. При отметке «Обратить внимание» в Excel красным выделяется сумма плана, а в выгрузке направления также текст в отдельном столбце TODO.</small></div>`;
  const crmNoteTemplates = [
    ["CRM:", "Добавить только выбранные условия без ограничения по воронке."],
    ["CRM: Продукты = АСУРЭО-ТП", "Точное совпадение с одним из продуктов счета, без учета регистра. «АСУРЭО-ТП крупные» не подходит. Счет учитывается один раз."],
    ["CRM: Продукты = АСУРЭО-ТП*", "Подойдут и «АСУРЭО-ТП», и «АСУРЭО-ТП крупные». Звёздочка заменяет любое число символов, в том числе ноль. Работает и в воронке, стадии и исключениях."],
    ["CRM: Воронка = КОТ; Стадия = В бюджете на след. год", "Сделки с указанными воронкой и стадией."],
    ["CRM: Стадия >= В бюджете на след. год", "Эта стадия и следующие по порядку в каждой воронке, где она есть. Можно указать =, >, >=, < или <=. Для сравнения по порядку нужна точная стадия и срез с порядком стадий. При необходимости добавьте «Воронка = КОТ;» перед стадией."],
    ["CRM: Название компании = Магнит", "Сделки компании из среза с учётом выбранных условий. Для поиска по части названия укажите *Магнит*. Для исключения поставьте минус перед CRM."],
    ["https://sms-it.bitrix24.ru/crm/deal/details/ID/", "Отдельная сделка. Замените ID ее номером."],
    ["//CRM: Воронка=КОТ;Стадия=В бюджете на след. год", "Комментарий: вся строка игнорируется, в том числе ссылки."],
    ["/* Комментарий */", "Текст между /* и */ выделен синим курсивом и не участвует в сверке. Можно отключить часть строки или несколько строк сразу."],
    ["-CRM: Продукты = КОТ ПОДДЕРЖКА", "Если совпал хотя бы один продукт сделки, исключить её целиком. Иначе исключить только те счета, где совпал хотя бы один продукт."],
    ["-CRM: Воронка = КОТ; Стадия = В бюджете на след. год", "Исключить сделки указанной воронки и стадии."],
    ["-https://sms-it.bitrix24.ru/crm/deal/details/35355/", "Исключить отдельную сделку. Замените номер на нужный."],
    ["- Deal: Направление.Тема", "Выберите направление и дело или задайте маску. Например, - Deal: КОТ.Джокеры:* исключит сделки всех дел направления «КОТ», названия которых начинаются с «Джокеры:». Петли и неверные ссылки останавливают сверку.", "reference"],
  ];
  function crmNoteLegend() {
    return `<section class="crm-note-help full" aria-label="Форматы примечания CRM"><strong>Привязка темы к CRM</strong>
      <p>Нажмите на формат, чтобы добавить строку в конец примечания. Затем укажите нужные значения.</p>
      ${todoTemplate}
      <p><span class="crm-valid">Зелёный: правило проверено.</span> <span class="crm-invalid">Красный: ошибка в записи или значение не найдено.</span> Используются срезы на выбранную дату.</p>
      <details class="crm-advanced-options">
        <summary>Расширенные настройки</summary>
        <p>При выборе групп сделок и наличия счетов в форматах появятся дополнительные возможности</p>
        <div class="crm-filter-options">
          <label>Группа стадий<select id="crmStageGroup"><option>Сделка в работе</option><option>Сделка успешна</option><option>Сделка провалена</option><option>Все, кроме проваленных</option></select></label>
          <label>Сделки с счетами<select id="crmInvoiceMode"><option>Любые</option><option>С счетами</option><option>Без счетов</option></select></label>
        </div>
        <p>Выбор меняет только новые строки CRM. По умолчанию выбрана «Сделка в работе». «Все, кроме проваленных» включает сделки в работе и успешные. Это правило действует и для исключений.</p>
        <p>По умолчанию подходят сделки со счетами и без них. Наличие счетов проверяем за все годы, суммы счетов берём за год плана.</p>
      </details>
      ${crmNoteTemplates.map(([template,description,kind],index)=>`<div><button type="button" class="crm-note-template" data-crm-template="${index}" title="${kind === "reference" ? "Выбрать направление и дело" : "Добавить в конец примечания"}">${esc(crmTemplate(template, "Сделка в работе", "Любые"))}</button><small>${esc(description)}</small></div>`).join("")}
      <p>Проверяем каждое значение в полях «КОТ ПРОДУКТЫ», «Продукты», «Продукты (энергетика)». Результаты объединяем без повторов. Исключения действуют только в этой теме, независимо от порядка строк.</p></section>`;
  }
  function decisionNoteLegend() {
    return `<section class="crm-note-help full" aria-label="Ссылка на решение"><strong>Ссылка на другое решение</strong>
      <p>Нажмите на формат, выберите направление и решение. Ссылка добавится в конец примечания.</p>
      <button type="button" class="crm-note-template" id="chooseDecision">Minus decision: Направление.Решение</button>
      <p>«Скопировать из Решения» подставит сумму другого решения с противоположным знаком.</p>
      <strong>Итоги по зарплатам компании</strong>
      <div><button type="button" class="crm-note-template" data-cost-rule>Cost: duty</button><small>Дежурства и переработки</small></div>
      <div><button type="button" class="crm-note-template" data-cost-rule>Cost: bonuses</button><small>Бонусы</small></div>
      <div><button type="button" class="crm-note-template" data-cost-rule>Cost: premium</button><small>Премии</small></div>
      <p>Вместо Minus decision выберите один или несколько разных Cost, по одному на строку. «Скопировать из Решения» сложит годовые итоги с исходными знаками. «Контроль изменений CRM» покажет расхождения. Сама сумма решения не меняется.</p>
      ${todoTemplate}</section>`;
  }
  function setupDecisionCopy() {
    const {note, amount} = $("editForm").elements;
    const button = $("copyDecisionAmount"), status = $("decisionStatus");
    function checkReference() {
      const result = decisionReference(note.value, model.items, editing.item?.id);
      button.disabled = result.amount == null;
      status.textContent = result.error || (result.cost ? "Итого по году: "+editAmount(result.amount)+" млн ₽." : "");
      status.classList.toggle("crm-invalid", Boolean(result.error));
      return result;
    }
    note.addEventListener("input", checkReference);
    amount.addEventListener("input", checkReference);
    button.onclick = () => {
      const result = checkReference();
      if (result.amount == null) return;
      amount.value = editAmount(result.amount);
      status.textContent = (result.cost ? "Скопирован итог из зарплат." : "Сумма подставлена с противоположным знаком.")+
        " Чтобы записать её в план, нажмите «Сохранить».";
    };
    checkReference();
  }
  function noteHtml(value, lines=[]) {
    return styledNoteParts((value || "").replace(/\r\n?/g, "\n"), lines).map(({text, style}) =>
      style ? `<span class="${style}">${esc(text)}</span>` : esc(text)
    ).join("");
  }
  async function validateNote(payload, signal) {
    const response = await api("/api/year-model/crm-note-validation", {
      method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(payload), signal,
    });
    return response.json();
  }
  const topicCost = new Intl.NumberFormat("ru-RU", {minimumFractionDigits:2, maximumFractionDigits:2});
  function matchList(row, showLine=false) {
    const names = row.matched_topics;
    const prefix = showLine ? `Строка ${row.line}. ` : "";
    if (!names.length) return `<div>${prefix}Подходящих дел нет</div>`;
    return `<table>
      <thead><tr><th scope="col">${prefix}Подходящих дел: ${names.length}</th><th scope="col">Стоимость, млн ₽</th></tr></thead>
      <tbody>${names.map((name, i) => `<tr><td>${esc(name)}</td><td>${topicCost.format(row.matched_amounts[i])}</td></tr>`).join("")}</tbody>
      <tfoot><tr><th scope="row">Итого</th><td>${topicCost.format(row.total_amount)}</td></tr></tfoot>
    </table>`;
  }
  function highlightNote(note) {
    const preview = note.previousElementSibling, status = $("noteValidation"), fields = $("editForm").elements;
    let timer, request;
    function syncScroll() {
      preview.scrollTop = note.scrollTop;
      preview.scrollLeft = note.scrollLeft;
    }
    function render(lines=[]) {
      preview.innerHTML = noteHtml(note.value, lines) + (note.value.endsWith("\n") ? "\u200b" : "");
      syncScroll();
    }
    note.addEventListener("scroll", syncScroll);
    if (!status) {
      note.addEventListener("input", () => render());
      render();
      return;
    }
    const matches = $("noteMatches");
    function cancel() {
      clearTimeout(timer);
      request?.abort();
    }
    async function check() {
      request = new AbortController();
      const {signal} = request;
      try {
        const {lines, warning} = await validateNote(previewPayload(fields), signal);
        if (signal.aborted) return;
        render(lines);
        matches.innerHTML = lines.filter(row => row.mask).map(row => matchList(row, true)).join("");
        const errors = lines.filter(row => row.error).map(row => `Строка ${row.line}: ${row.error}`);
        status.className = errors.length ? "crm-invalid" : "field-note";
        status.textContent = [...errors, warning].filter(Boolean).join("\n") || (lines.length ? `Проверено правил: ${lines.length}` : "");
      } catch (error) {
        if (!signal.aborted) status.textContent = "Не удалось проверить правила. " + error.message;
      }
    }
    function schedule(delay) {
      cancel();
      render();
      matches.replaceChildren();
      status.className = "field-note";
      status.textContent = "";
      if (!note.value.trim()) return;
      timer = setTimeout(check, delay);
    }
    for (const input of [note, fields.name, fields.direction_id]) {
      input.addEventListener("input", () => schedule(450));
    }
    $("editor").addEventListener("close", cancel, {once:true});
    schedule(0);
  }
  function insertRule(rule) {
    const note = $("editForm").elements.note;
    try {
      note.value = appendNoteRule(note.value, rule, note.maxLength);
    } catch (error) {
      $("editError").textContent = error.message;
      return;
    }
    $("editError").textContent = "";
    note.focus();
    note.setSelectionRange(note.value.length, note.value.length);
    note.dispatchEvent(new Event("input", {bubbles:true}));
    note.scrollTop = note.scrollHeight;
  }
  function chooseReference() {
    const decision = editing.kind === "decision";
    const choices = referenceChoices(model.items, editing.item?.id, editing.kind);
    const direction = $("referenceDirection"), target = $("referenceTarget");
    const useMask = $("referenceUseMask"), mask = $("referenceMask");
    const matches = $("referenceMatches");
    let timer, request;
    function cancelPreview() {
      clearTimeout(timer);
      request?.abort();
      matches.replaceChildren();
    }
    $("referenceDialog").addEventListener("close", cancelPreview, {once:true});
    useMask.parentElement.hidden = decision;
    useMask.checked = false;
    mask.value = "";
    $("referenceTitle").textContent = decision ? "Выбрать решение" : "Исключить сделки других дел";
    $("referenceLabel").textContent = decision ? "Решение" : "Дело";
    const current = $("editForm").elements.direction_id.value;
    direction.replaceChildren(new Option("Выберите направление", ""), ...choices.map(d => new Option(d.name, d.id)));
    direction.disabled = !choices.length;
    if (choices.some(d => d.id === current)) direction.value = current;
    else if (choices.length === 1) direction.value = choices[0].id;
    function reference() {
      const prefix = decision ? "Minus decision:" : "- Deal:";
      const name = useMask.checked ? mask.value.trim() : target.value && target.selectedOptions[0].text;
      return direction.value && name ? `${prefix} ${direction.selectedOptions[0].text}.${name}` : "";
    }
    async function previewMask(rule) {
      request = new AbortController();
      const {signal} = request;
      try {
        const payload = {...previewPayload($("editForm").elements), note:rule};
        const {lines} = await validateNote(payload, signal);
        if (signal.aborted) return;
        const row = lines[0];
        matches.innerHTML = matchList(row) +
          (row.error ? `<div class="crm-invalid">${esc(row.error)}</div>` : "");
      } catch (error) {
        if (!signal.aborted) matches.textContent = "Не удалось проверить маску. " + error.message;
      }
    }
    function updateHint() {
      cancelPreview();
      const rule = reference();
      $("insertReference").disabled = !rule;
      $("referenceHint").textContent = choices.length ? rule :
        `В плане на выбранную дату нет других ${decision ? "решений" : "дел"}.`;
      if (useMask.checked && rule) {
        matches.textContent = "Ищем подходящие дела…";
        timer = setTimeout(() => previewMask(rule), 250);
      }
    }
    function updateMode() {
      useMask.disabled = decision || !direction.value;
      target.parentElement.hidden = useMask.checked;
      target.disabled = !direction.value || useMask.checked;
      mask.parentElement.hidden = !useMask.checked;
      mask.disabled = !direction.value || !useMask.checked;
      updateHint();
    }
    function updateTargets() {
      const selected = choices.find(d => d.id === direction.value);
      const placeholder = decision ? "Выберите решение" : "Выберите дело";
      target.replaceChildren(new Option(placeholder, ""), ...(selected?.targets || []).map(t => new Option(t.name, t.id)));
      updateMode();
    }
    direction.onchange = updateTargets;
    target.onchange = updateHint;
    useMask.onchange = updateMode;
    mask.oninput = updateHint;
    $("referenceForm").onsubmit = event => {
      event.preventDefault();
      if (!reference()) return;
      $("referenceDialog").close();
      insertRule(reference());
    };
    updateTargets();
    $("referenceDialog").showModal();
  }
  function closeCrmDeals() {
    crmDealsController?.abort(); crmDealsController=null;
    $("crmDealsDialog").close();
  }
  const crmAmount = value => value == null ? "—" : fmt(value);
  const invoiceRub = new Intl.NumberFormat("ru-RU", {minimumFractionDigits:2, maximumFractionDigits:2});
  const crmLink = item => `<a href="${esc(item.url)}" target="_blank" rel="noopener noreferrer">${esc(item.id)}</a>`;
  const invoiceColumns = [
    ["title","Название"], ["begin_date","Выставлен","date"], ["close_date","Срок оплаты","date"],
    ["amount_without_vat","Сумма без НДС","amount"], ["opportunity","Сумма","amount"], ["status","Статус"],
  ];
  const extraInvoiceColumns = [
    ["amount_includes_vat","Сумма с НДС?"], ["currency_id","Валюта"], ["assigned_by","Ответственный"],
    ["company","Компания"], ["pipeline_stage_invoice","Воронка/стадия/счет"], ["kot_products","КОТ ПРОДУКТЫ"],
    ["products","Продукты"], ["energy_products","Продукты (энергетика)"],
  ];
  function invoiceValueCell(invoice, [field,,kind]) {
    const format = value => {
      if (value == null || value === "") return "—";
      if (kind === "date") return esc(shortDate(value));
      if (kind === "amount") return `<span>${invoiceRub.format(value)}</span>`;
      return esc(value);
    };
    const before = invoice.before?.[field], after = invoice.after?.[field];
    const changed = invoice.before && invoice.after && before !== after;
    const value = format(invoice.after ? after : before);
    return `<td class="${kind==="amount" ? "number " : ""}${changed ? "changed-cell" : ""}">${value}${changed ? ` <del>${format(before)}</del>` : ""}</td>`;
  }
  function showInvoiceChanges(id) {
    const changes = crmReport?.deal_changes;
    const deal = changes?.rows.find(row=>String(row.id)===id);
    if (!deal?.invoices?.length) return;
    const columns = [...invoiceColumns, ...extraInvoiceColumns.filter(([key])=>deal.invoices.some(
      inv=>inv.before && inv.after && inv.before[key] !== inv.after[key]))];
    $("invoiceChangesTitle").textContent = `Счета сделки №${id} · ${deal.after?.title || deal.before?.title || ""}`;
    $("invoiceChangesDates").textContent = `${invoiceDates(changes)} Год плана: ${crmReport.year}. Включены переносы между годами.`;
    $("invoiceChangesBody").innerHTML = `<table style="--field-count:${columns.length}"><thead>
      <tr><th>ID</th><th>Изменение</th>${columns.map(([,label,kind])=>`<th class="${kind==="amount" ? "number" : ""}">${label}</th>`).join("")}</tr>
      </thead><tbody>${deal.invoices.map(inv=>{
        const type = !inv.before ? "added" : !inv.after ? "removed" : inv.changed ? "changed" : "same";
        const label = {added:"Новый", removed:"Пропал", changed:"Изменён", same:"Без изменений"}[type];
        return `<tr class="${type}"><td>${crmLink(inv)}</td><td>${label}</td>${columns.map(col=>invoiceValueCell(inv,col)).join("")}</tr>`;
      }).join("")}</tbody></table>`;
    $("invoiceChangesDialog").showModal();
  }
  function crmInvoiceTable(invoices) {
    const rows = invoices.map(invoice => {
      const date = String(invoice.date || "").slice(0,10).split("-").reverse().join(".");
      const amount = invoice.amount_without_vat_rub;
      return `<tr><td>${crmLink(invoice)}</td><td>${esc(invoice.title)}
        <small class="crm-deal-amount-source">Выставлен: ${esc(date)}</small></td>
        <td class="number">${amount == null ? "—" : invoiceRub.format(amount)}</td></tr>`;
    }).join("");
    return `<table class="crm-invoices"><thead><tr><th>ID счета</th><th>Название счета</th>
      <th class="number">Без НДС, ₽</th></tr></thead><tbody>${rows}</tbody></table>`;
  }
  function crmDealRows(deal, coverage=false) {
    const invoices = deal.invoices || [];
    const rowId = `crm-${coverage ? "missing" : "invoices"}-${deal.id ?? "unlinked"}`;
    const amount = coverage ? invoiceRub.format(deal.amount_rub) : crmAmount(deal.amount);
    let title = esc(deal.title);
    if (invoices.length) {
      title = `<button type="button" class="crm-invoice-toggle" aria-expanded="false" aria-controls="${rowId}">
        <span>${title}<small class="crm-deal-amount-source">${deal.partial ? "Частично учтена. Осталось счетов" : "Счетов"}: ${invoices.length}</small></span></button>`;
    } else if (deal.uses_deal_amount) {
      title += '<small class="crm-deal-amount-source">Сумма сделки (нет счетов)</small>';
    } else if (deal.amount === 0) {
      title += '<small class="crm-deal-amount-source">Нет счетов за выбранный год</small>';
    }
    let check = "";
    if (coverage && !isHistorical()) {
      check = `<td class="deal-check"><input type="checkbox" data-deal-select="${esc(deal.id)}"
        aria-label="Выбрать сделку №${esc(deal.id)}: ${esc(deal.title)}"></td>`;
      title = `<div class="crm-coverage-deal">${title}
        <div class="crm-deal-actions">
          <span class="deal-group-hint" hidden>Для всей группы</span>
          <button type="button" class="button" data-create-deal-topic="${esc(deal.id)}"
            aria-label="Создать дело: ${esc(deal.title)}">Создать дело</button>
          <button type="button" class="button" data-link-deal-topic="${esc(deal.id)}"
            aria-label="Добавить в существующее дело: ${esc(deal.title)}">Добавить в существующее дело</button>
        </div></div>`;
    }
    return `<tr>${check}<td>${deal.id == null ? "—" : crmLink(deal)}</td><td>${title}</td>
      <td class="number">${amount}</td></tr>` + (invoices.length
      ? `<tr id="${rowId}" hidden><td colspan="${check ? 4 : 3}" class="crm-invoice-detail">${crmInvoiceTable(invoices)}</td></tr>` : "");
  }
  function renderCoverage(coverage) {
    if (!coverage) return;
    const {deals, problems, total_rub} = coverage;
    const total = total_rub == null ? "" : ` · ${invoiceRub.format(total_rub)} ₽`;
    $("crmCoverageTitle").textContent = total_rub == null ? "Неучтенные сделки: проверка не завершена"
      : `Неучтенные сделки: ${deals.length}${total}${problems.length ? " (неполные данные)" : ""}`;
    $("crmCoverageProblems").textContent = problems.join("; ");
    const selectable = deals.length && !isHistorical();
    const check = selectable ? '<th class="deal-check"><input type="checkbox" id="selectAllDeals" aria-label="Выбрать все неучтённые сделки" title="Выбрать все"></th>' : "";
    $("crmCoverageBody").innerHTML = deals.length ? `<table><thead><tr>${check}<th>ID</th><th>Название сделки</th>
      <th class="number">Не учтено, ₽</th></tr></thead><tbody>${deals.map(deal=>crmDealRows(deal,true)).join("")}</tbody>
      <tfoot><tr><td colspan="${selectable ? 3 : 2}">Итого по списку</td><td class="number">${invoiceRub.format(total_rub)}</td></tr></tfoot></table>` : "";
    $("dealSelection").hidden = !selectable;
    updateSelection();
    $("crmCoverage").hidden = false;
  }
  function selectedDeals() {
    const checks = $("crmCoverageBody").querySelectorAll("[data-deal-select]:checked:enabled");
    const ids = new Set(Array.from(checks, input=>input.dataset.dealSelect));
    return crmReport.coverage.deals.filter(deal=>ids.has(String(deal.id)));
  }
  function selectionLabel(deals) {
    return `Выбрано сделок: ${deals.length} · ${invoiceRub.format(selectionAmount(deals).rubles)} ₽`;
  }
  function updateSelection() {
    $("selectionError").textContent = "";
    const all = $("selectAllDeals");
    if (!all) return;
    const available = $("crmCoverageBody").querySelectorAll("[data-deal-select]:enabled").length;
    const deals = selectedDeals();
    all.disabled = !available;
    all.checked = available > 0 && deals.length === available;
    all.indeterminate = deals.length > 0 && deals.length < available;
    $("selectionTotal").textContent = selectionLabel(deals);
    $("clearDeals").disabled = !deals.length;
    for (const actions of $("crmCoverageBody").querySelectorAll(".crm-deal-actions")) {
      const create = actions.querySelector("[data-create-deal-topic]");
      const link = actions.querySelector("[data-link-deal-topic]");
      const scope = dealActionScope(create.dataset.createDealTopic, deals);
      const saved = actions.closest("tr").querySelector("[data-deal-select]").disabled;
      create.disabled = saved || scope === "disabled";
      link.disabled = scope === "disabled";
      actions.querySelector(".deal-group-hint").hidden = scope !== "group";
      for (const button of [create, link]) {
        if (scope === "group") button.setAttribute("aria-describedby", "selectionTotal");
        else button.removeAttribute("aria-describedby");
      }
    }
  }
  function selectAllDeals(checked) {
    $("crmCoverageBody").querySelectorAll("[data-deal-select]:enabled").forEach(input=>input.checked = checked);
    updateSelection();
  }
  function markDealsSaved(deals) {
    const ids = new Set(deals.map(deal=>String(deal.id)));
    for (const input of $("crmCoverageBody").querySelectorAll("[data-deal-select]")) {
      if (!ids.has(input.dataset.dealSelect)) continue;
      input.checked = false;
      input.disabled = true;
      const create = input.closest("tr").querySelector("[data-create-deal-topic]");
      create.disabled = true;
      create.textContent = "Сохранено в плане";
      create.removeAttribute("aria-label");
    }
    updateSelection();
  }
  function previewPayload(fields) {
    return {year:model.year, as_of:model.as_of, topic_id:editing.item?.id,
      direction_id:fields.direction_id.value, name:fields.name.value, note:fields.note.value};
  }
  async function getCrmDeals(payload, active) {
    const item = editing.item;
    if (item && (item.note || "").replace(/\r\n?/g,"\n") === payload.note && !crmReport && crmCheckPending) {
      await crmCheckPending;
      active.signal.throwIfAborted();
    }
    const checked = !crmDirty && checkedDeals(crmReport, crmSource, item, payload);
    if (checked) return {...checked, snapshot_dates:crmReport.snapshot_dates};
    const result = await (await api("/api/year-model/crm-deals", {
      method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(payload), signal:active.signal,
    })).json();
    return result;
  }
  async function copyCrmAmount() {
    if (editing?.kind !== "topic" || isHistorical() || busy || crmDealsController) return;
    const fields = $("editForm").elements;
    const payload = previewPayload(fields), initial = fields.amount.value;
    const active = new AbortController(); crmDealsController = active;
    const status = $("copyStatus");
    status.className = "field-note";
    status.textContent = "Получаем сумму по текущему примечанию…";
    $("copyCrmAmount").disabled = $("showCrmDeals").disabled = $("compareCrmDeals").disabled = true;
    try {
      const result = await getCrmDeals(payload, active);
      if (crmDealsController !== active) return;
      if (fields.note.value !== payload.note || fields.amount.value !== initial ||
          fields.name.value !== payload.name || fields.direction_id.value !== payload.direction_id) {
        throw new Error("Данные дела изменились. Повторите копирование.");
      }
      const amount = copyAmount(result);
      const name = dealTopicName(result.deals, payload.name);
      const fillName = name !== payload.name;
      fields.amount.value = amount;
      if (fillName) {
        fields.name.value = name;
        fields.name.dispatchEvent(new Event("input", {bubbles:true}));
      }
      const message = fillName ? "Сумма и название подставлены." : "Сумма подставлена.";
      status.textContent = `${snapshotSource(result.snapshot_dates)} ${message} Чтобы записать изменения в план, нажмите «Сохранить».`;
    } catch (error) {
      if (crmDealsController !== active) return;
      status.className = "error";
      status.textContent = error.message + " Стоимость не изменена.";
    } finally {
      if (crmDealsController === active) {
        crmDealsController = null;
        $("copyCrmAmount").disabled = $("showCrmDeals").disabled = $("compareCrmDeals").disabled = false;
      }
    }
  }
  function renderTopicComparison(result, year) {
    const {before_date, after_date, before_snapshots, after_snapshots, rows} = result;
    const source = (label,date,dates,count)=>`${label} на ${shortDate(date)}: сделок ${count}. ${snapshotSource(dates)}`;
    $("crmDealsStatus").textContent = [
      source("Было",before_date,before_snapshots,result.before_count),
      source("Стало",after_date,after_snapshots,result.after_count),
      ...(!result.existed ? ["На дату сравнения этого дела ещё не было."] : []),
      `Год плана: ${year}. Показаны только изменения. Итого CRM включает все сделки и счета без сделки.`,
    ].join("\n");
    const amounts = item => {
      const cell = (value,absent=false,sign=false)=>`<td class="number">${absent ? "—" : (sign && Number(value)>0 ? "+" : "")+invoiceRub.format(value)}</td>`;
      return cell(item.before_rub,item.type==="added") + cell(item.after_rub,item.type==="removed") + cell(item.difference_rub,false,true);
    };
    function detail(label, item) {
      if (!item) return "";
      const explanation = item.uses_deal_amount ? "сумма сделки, нет счетов" :
        item.invoices.length ? `счетов: ${item.invoices.length}` : "нет счетов за год плана";
      return `<p><b>${label}:</b> ${esc(item.title)} · ${explanation}</p>` + (item.invoices.length ? crmInvoiceTable(item.invoices) : "");
    }
    const lines = rows.map(row=>{
      const id = `topic-change-${row.id ?? "unlinked"}`;
      const type = {added:"Добавлена",removed:"Выбыла",changed:"Сумма"}[row.type];
      return `<tr class="${row.type}"><td>${row.id == null ? "—" : crmLink(row)}</td>
        <td><button type="button" class="crm-invoice-toggle" aria-expanded="false" aria-controls="${id}"><span>${esc(row.title)}</span></button></td>
        <td>${type}</td>${amounts(row)}</tr>
        <tr id="${id}" hidden><td colspan="6" class="crm-invoice-detail">${detail("Было",row.before)}${detail("Стало",row.after)}</td></tr>`;
    }).join("");
    $("crmDealsBody").innerHTML = `<table class="topic-comparison"><thead><tr><th>ID</th><th>Название сделки</th><th>Изменение</th>
      <th class="number">Было, ₽</th><th class="number">Стало, ₽</th><th class="number">Разница, ₽</th></tr></thead>
      <tbody>${lines || '<tr><td colspan="6">Состав и суммы сделок не изменились.</td></tr>'}</tbody>
      <tfoot><tr><td colspan="3">Итого CRM</td>${amounts(result)}</tr></tfoot></table>`;
  }
  async function showCrmDeals(compare=false) {
    if (!model || editing?.kind !== "topic" || crmDealsController) return;
    const fields = $("editForm").elements;
    const payload = previewPayload(fields);
    const active = new AbortController(); crmDealsController = active;
    const dialog = $("crmDealsDialog");
    dialog.classList.toggle("comparing",compare);
    $("topicComparisonMode").hidden = !compare || !editing.item;
    if (!dialog.open) $("includeNoteChanges").checked = false;
    $("includeNoteChanges").disabled = true;
    $("crmDealsTitle").textContent = `${compare ? "Сравнение сделок" : "Сделки CRM"} · ${fields.name.value || "Новая тема"}`;
    $("crmDealsStatus").textContent = compare ? "Сравниваем состав и суммы сделок…" : "Ищем сделки в сохранённых срезах…";
    $("crmDealsBody").innerHTML = "";
    if (!dialog.open) dialog.showModal();
    try {
      if (compare) {
        const result = await (await api("/api/year-model/crm-deals/compare", {
          method:"POST", headers:{"Content-Type":"application/json"}, signal:active.signal,
          body:JSON.stringify({...payload,comparison_date:comparisonDate || null,current_rules:!$("includeNoteChanges").checked}),
        })).json();
        if (crmDealsController === active) renderTopicComparison(result, payload.year);
        return;
      }
      const result = await getCrmDeals(payload, active);
      if (crmDealsController !== active) return;
      const deals = result.deals || [], problems = result.problems || [];
      $("crmDealsStatus").textContent = `Год: ${payload.year}. Сделок: ${deals.length}. ${snapshotSource(result.snapshot_dates)}` +
        (problems.length ? "\nПроверьте предупреждения; данные могут быть неполными." : "");
      const dealRows = deals.map(deal=>crmDealRows(deal)).join("");
      const unlinked = result.unlinked_invoice_count ? crmDealRows({
        title:"Счета без сделки", amount:result.unlinked_invoice_amount, invoices:result.unlinked_invoices,
      }) : "";
      $("crmDealsBody").innerHTML = `${problems.length ? `<p class="error" role="alert">${problems.map(esc).join("; ")}</p>` : ""}${deals.length || unlinked ? `<table><thead><tr><th>ID</th><th>Название сделки</th><th class="number">Сумма, млн ₽</th></tr></thead><tbody>${dealRows}${unlinked}</tbody><tfoot><tr><td colspan="2">Итого CRM</td><td class="number">${crmAmount(result.crm_amount)}</td></tr></tfoot></table>` : problems.length ? "" : "<p>По текущим условиям сделки не найдены.</p>"}`;
    } catch (error) {
      if (error.name !== "AbortError" && crmDealsController === active) $("crmDealsStatus").textContent = `Не удалось получить сделки. ${error.message}`;
    } finally {
      if (crmDealsController === active) {
        $("includeNoteChanges").disabled = false;
        crmDealsController=null;
      }
    }
  }
  function unassignedDeals(dealId) {
    if (!model || isHistorical() || busy || crmReport?.year !== model.year) return [];
    const deals = selectedDeals();
    const scope = dealActionScope(dealId, deals);
    if (scope === "disabled") return [];
    return scope === "group" ? deals : crmReport.coverage.deals.filter(row=>String(row.id) === dealId);
  }
  function createDealTopic(dealId) {
    const deals = unassignedDeals(dealId);
    if (!deals.length) return;
    let defaults;
    try { defaults = newDealTopic(deals); }
    catch (error) { $("selectionError").textContent = error.message; return; }
    openCrmEditor(null, defaults);
    editing.deals = deals;
    $("editorTitle").textContent = deals.length === 1 ? "Создать дело" : `Создать дело · сделок: ${deals.length}`;
    if (!model.directions.length) $("editError").textContent = "Сначала добавьте направление в модель.";
  }
  let dealsToLink = [];
  function chooseTopic(dealId) {
    const deals = unassignedDeals(dealId);
    if (!deals.length) return;
    const form = $("linkDealForm");
    form.reset();
    dealsToLink = deals;
    const source = deals.length === 1 ? `Сделка №${deals[0].id} · ${deals[0].title}`
      : selectionLabel(deals) + "\n" + deals.map(deal=>`№${deal.id} · ${deal.title}`).join("\n");
    $("linkDealSource").textContent = `План на ${model.year} год · ${source}`;
    $("linkDealSource").scrollTop = 0;
    $("saveLinkDeal").textContent = deals.length === 1 ? "Добавить ссылку" : "Добавить ссылки";
    const directions = new Map(model.directions.map(dir=>[dir.id,dir.name]));
    const topics = model.items.filter(item=>item.kind==="topic").sort((a,b)=>a.name.localeCompare(b.name,"ru"));
    $("linkDealChoices").innerHTML = topics.map(topic=>`
      <label><input type="radio" name="topic" value="${esc(topic.id)}" required>
        <span>${esc(topic.name)}<small>${esc(directions.get(topic.direction_id))} · ${dayLabel(topic)} · ${esc(editAmount(topic.amount))} млн ₽</small></span>
      </label>`).join("");
    filterTopics();
    $("linkDealDialog").showModal();
  }
  function filterTopics() {
    const query = $("linkDealSearch").value.trim().toLowerCase();
    const choices = $("linkDealChoices").children;
    let matches = 0;
    for (const label of choices) {
      label.hidden = !label.textContent.toLowerCase().includes(query);
      if (!label.hidden) matches++;
      else label.querySelector("input").checked = false;
    }
    $("linkDealEmpty").textContent = matches ? "" : choices.length
      ? "Дела не найдены. Измените запрос." : "В этом году пока нет дел. Сначала создайте дело.";
    $("linkDealError").textContent = "";
    $("saveLinkDeal").disabled = !$("linkDealChoices").querySelector("input:checked");
  }
  async function linkDeal(event) {
    event.preventDefault();
    const form = $("linkDealForm");
    const deals = dealsToLink;
    const id = new FormData(form).get("topic");
    const item = model.items.find(row=>row.kind==="topic" && row.id===id);
    if (!deals.length || !item || busy || isHistorical() || crmReport?.year !== model.year) return;
    busy = true;
    for (const field of form.elements) field.disabled = true;
    try {
      await writeItem("topic", item, withDealLinks(item, deals));
      markDealsSaved(deals);
      $("linkDealDialog").close();
      await load({afterWrite:true, fromCrm:true});
    } catch (error) {
      $("linkDealError").textContent = error.message;
    } finally {
      busy = false;
      for (const field of form.elements) field.disabled = false;
    }
  }
  function openCrmEditor(item, defaults={}) {
    openEditor(item?.kind || "topic", item, "", defaults);
    editing.fromCrm = true;
  }
  function openEditor(kind, item=null, directionId="", defaults={}, costPeriod=null) {
    if (!model || costPeriod && costFormulas[item?.team_role]) return;
    const error = $("editError");
    error.textContent = "";
    editing = {kind,item,costPeriod}; $("history").hidden=true; $("history").innerHTML="";
    const d = item || defaults, historical = isHistorical();
    $("editorTitle").textContent = `${item ? '' : 'Новое: '}${kinds[kind]}${historical ? ' · просмотр' : ''}`;
    const chooseCenter = kind === "team" && !d.team_role && !costPeriod && !historical;
    let fields = chooseCenter
      ? field("center_id","Название команды (центр затрат)","",{required:true,full:true,choices:[],
          note:'<a href="/year-model/cost-centers" target="_blank" rel="noopener">Открыть справочник «Центры затрат»</a>'})
      : field("name","Название",d.name,{required:true,full:true,readonly:d.company || Boolean(d.team_role),extra:'maxlength="250"'});
    if (kind === "direction") {
      fields += field("target",d.company ? "Собственная цель компании, млн ₽" : "Целевая выручка, млн ₽", editAmount(d.target), {required:true,full:true,extra:'inputmode="decimal"',note:d.company ? "При консолидации к ней добавляются цели всех направлений." : ""});
    } else {
      const directions = model.directions.filter(dir=>!d.team_role || dir.id === d.direction_id).map(dir=>[dir.id,dir.name]);
      if (!d.direction_id && !directionId && directions.length !== 1) directions.unshift(["","Выберите направление"]);
      fields += field("direction_id","Направление",d.direction_id || directionId,{required:true,full:true,choices:directions});
      if (kind === "team") {
        if (costFormulas[d.team_role]) fields += `<p class="field-note full">${costFormulas[d.team_role]}</p>`;
        else if (item) fields += '<p class="field-note full">Чтобы изменить затраты, щёлкните сумму в столбце нужного месяца или года.</p>';
        else {
          fields += field("cost_month","Начиная с месяца",1,{choices:months.map((month,index)=>[index+1,month])});
          fields += field("monthly_cost","Затраты, млн ₽","0",{required:true,extra:'inputmode="decimal"',note:"Отрицательная сумма. До выбранного месяца затраты равны нулю."});
          fields += checkbox("copy_forward","Скопировать на новые месяцы",true);
        }
      }
      else {
        let amountField = field("amount","Стоимость, млн ₽",editAmount(d.amount),{required:true,extra:'inputmode="decimal"'});
        if (!historical) {
          const copyButton = kind === "decision"
            ? '<button type="button" class="button" id="copyDecisionAmount" aria-describedby="decisionStatus" disabled>Скопировать из Решения</button>'
            : '<button type="button" class="button" id="copyCrmAmount">Скопировать из сделок</button>';
          amountField = `<div class="topic-amount">${amountField}${copyButton}</div>`;
        }
        fields += kind === "decision"
          ? `<div class="decision-amount">${amountField}${checkbox("adjust_revenue","Включить в выручку",d.adjust_revenue === true)}</div>`
          : amountField;
        fields += field("confidence","Уверенность",d.confidence || "high",{required:true,choices:Object.entries(confidences)});
        if (!historical) fields += `<p class="copy-status" id="${kind === "decision" ? "decisionStatus" : "copyStatus"}" role="status"></p>`;
        if (kind === "decision") fields += '<p class="field-note decision-explanation full">Если галочка стоит, сумма добавляется к выручке, иначе — к затратам. Сумма учитывается со знаком; расход указывайте отрицательным.</p>';
        fields += field("expected_date","Ожидаемая дата",d.expected_date || `${model.year}-01-01`,{required:true,type:"date"});
        fields += field("date_precision","Точность даты",d.date_precision || "month",{choices:[["day","Точный день"],["month","Месяц"]]});
      }
    }
    fields += checkbox("attention","Обратить внимание",d.attention === true);
    if (kind === "topic" || kind === "decision") {
      const topic = kind === "topic";
      fields += `<div class="full"><div class="note-heading"><label for="topicNote">Примечание</label>
        ${topic ? '<span class="note-actions"><button type="button" class="crm-deals-link" id="showCrmDeals">Показать сделки</button><button type="button" class="crm-deals-link" id="compareCrmDeals">Сравнить сделки</button></span>' : ""}</div>
        <div class="topic-note-editor"><div class="topic-note-preview" aria-hidden="true"></div><textarea id="topicNote" name="note" maxlength="${topic ? 12001 : 10000}" spellcheck="false" ${topic ? 'aria-describedby="noteValidation"' : ""}>${esc(d.note)}</textarea></div>
        ${topic ? '<div id="noteValidation" role="status"></div><div id="noteMatches" class="deal-matches" aria-live="polite"></div>' : ""}</div>`;
      fields += topic ? crmNoteLegend() : decisionNoteLegend();
    } else fields += field("note",kind === "direction" || kind === "team" ? "Комментарий" : "Примечание",d.note,{textarea:true,full:true});
    if (costPeriod) {
      $("editorTitle").textContent = `Затраты команды · ${periodLabel(costPeriod)}${historical ? ' · просмотр' : ''}`;
      fields = `<p class="full cost-team-title">${esc(d.name)} · план на ${model.year} год</p>`;
      const signed = !costPeriod.month || ["staff_received","staff_given"].includes(d.team_role);
      const note = signed ? "Отрицательная сумма увеличивает затраты, положительная уменьшает." : "Расход укажите со знаком минус.";
      fields += field(costPeriod.key || "monthly_cost","Затраты, млн ₽",editAmount(periodCost(d,costPeriod)),{required:true,full:true,extra:'inputmode="decimal"',note});
      if (costPeriod.month) {
        fields += checkbox("copy_forward","Скопировать на новые месяцы",true);
        fields += '<p class="field-note full">С галочкой сумма применяется до декабря включительно. Без неё меняется только выбранный месяц.</p>';
      } else {
        fields += `<p class="field-note full">Сумма учитывается один раз в плане на ${model.year} год. Значения по месяцам и планы других лет не изменятся.</p>`;
      }
    }
    if (item) fields += `<p class="version-note">Версия ${item.revision} · ${timestamp(item.recorded_at)} (Самара)<br>${esc(item.actor)}</p>`;
    $("editFields").innerHTML=fields;
    const note = $("editForm").elements.note?.closest(".topic-note-editor, label");
    if (note) note.after(error);
    else $("editFields").append(error);
    if (chooseCenter) fillCenters($("editForm").elements.center_id, d.center_id, error);
    $("deleteItem").hidden=!item || d.company || historical || Boolean(d.team_role) || Boolean(costPeriod);
    $("historyButton").hidden=!item;
    $("saveItem").hidden=historical;
    $("editFields").querySelectorAll("input,select,textarea,.crm-note-template").forEach(el=>el.disabled=historical);
    $("editor").classList.toggle("event-editor",kind === "topic" || kind === "decision");
    $("editor").showModal();
    if ($("topicNote")) highlightNote($("topicNote"));
    if ($("copyDecisionAmount")) setupDecisionCopy();
    $("editorBody").scrollTop=0;
  }
  function writeItem(kind, item, data, deleted=false) {
    return api(`/api/year-model/items${item ? '/'+encodeURIComponent(item.id) : ''}`,{
      method:deleted ? "DELETE" : item ? "PUT" : "POST",headers:{"Content-Type":"application/json"},
      body:JSON.stringify({year:model.year,kind,data,revision:item?.revision ?? null}),
    });
  }
  async function save(deleted=false) {
    if (busy || !editing) return;
    const {kind,item,costPeriod,fromCrm,deals} = editing;
    if (deleted && !confirm(`Удалить «${item.name}»? Предыдущие версии сохранятся в исторических срезах.`)) return;
    busy=true;$("saveItem").disabled=true;$("deleteItem").disabled=true;$("editError").textContent="";
    const data = Object.fromEntries(new FormData($("editForm")));
    if (!costPeriod) data.attention=$("editForm").elements.attention.checked;
    if (kind === "decision") data.adjust_revenue=$("editForm").elements.adjust_revenue.checked;
    if ($("editForm").elements.copy_forward) data.copy_forward=$("editForm").elements.copy_forward.checked;
    if (costPeriod) Object.assign(data,{name:item.name,direction_id:item.direction_id});
    if (costPeriod && item.center_id) data.center_id = item.center_id;
    if (costPeriod?.month) data.cost_month=costPeriod.month;
    try {
      await writeItem(kind, item, data, deleted);
      if (deals) markDealsSaved(linkedDeals(deals, data.note));
      $("editor").close(); await load({afterWrite:true, fromCrm});
    } catch(error) { $("editError").textContent=error.message; }
    finally {busy=false;$("saveItem").disabled=false;$("deleteItem").disabled=false;}
  }
  async function showHistory() {
    if (!editing?.item) return;
    const entityId=editing.item.id;
    $("history").hidden=false;$("history").textContent="Загружаем историю…";
    const labels={name:"Название",direction_id:"Направление",target:"Цель",monthly_cost:"Затраты / месяц",monthly_costs:"Затраты по месяцам",amount:"Стоимость",confidence:"Уверенность",expected_date:"Ожидаемая дата",date_precision:"Точность даты",adjust_revenue:"Включить в выручку",attention:"Обратить внимание",url:"CRM",note:editing.kind === "direction" || editing.kind === "team" ? "Комментарий" : "Примечание",deleted:"Удалено"};
    labels.previous_year_cost = `Затраты · ${model.year-1}`;
    labels.next_year_cost = `Затраты · ${model.year+1}`;
    try {
      const data=await (await api(`/api/year-model/items/${encodeURIComponent(entityId)}/history?as_of=${model.as_of}`)).json();
      if (editing?.item?.id !== entityId) return;
      $("history").innerHTML=`<h3>История изменений · время Самары</h3>${data.versions.map(version=>`<article><time>${timestamp(version.recorded_at)}</time> · версия ${version.revision}<br>${esc(version.actor)}<dl>${Object.entries(labels).filter(([key])=>version[key]!==undefined && version[key]!=="" && !(key==="monthly_cost" && version.monthly_costs)).map(([key,label])=>{
        let value=version[key];
        if (["target","monthly_cost","previous_year_cost","next_year_cost","amount"].includes(key)) value=fmt(value)+" млн ₽";
        if (key==="confidence") value=confidences[value];
        if (key==="direction_id") value=model.items.find(item=>item.id===value)?.name || "Направление недоступно в этом срезе";
        if (key==="date_precision") value=value==="month" ? "Месяц" : "Точный день";
        if (key==="deleted") value="Да";
        if (key==="attention" || key==="adjust_revenue") value=value ? "Да" : "Нет";
        if (key==="monthly_costs") value=value.map((amount,index)=>`${months[index]}: ${fmt(amount)}`).join('; ')+" млн ₽";
        const content = key === "note" && ["topic","decision"].includes(editing.kind) ? noteHtml(value) : esc(value);
        return `<dt>${label}</dt><dd>${content}</dd>`;
      }).join("")}</dl></article>`).join("")}`;
    } catch(error) {$("history").textContent=error.message;}
  }
  $("board").addEventListener("click",event=>{
    const download = event.target.closest("[data-export-direction]");
    if (download) { exportExcel(download, download.dataset.exportDirection); return; }
    const group = event.target.closest("[data-direction-roster]");
    if (group && $("salaryUpload")) {
      const direction = model.directions.find(d=>d.id===group.dataset.directionRoster);
      if (direction) showRoster(direction.teams.filter(hasRoster),"Состав всех команд · "+direction.name);
      return;
    }
    if (event.target.closest("[data-today]")) { openToday(); return; }
    const toggle=event.target.closest("[data-toggle]");
    if (toggle) {
      const id=toggle.dataset.toggle;
      const collapsed=!collapsedDirections.has(id);
      collapsed ? collapsedDirections.add(id) : collapsedDirections.delete(id);
      const direction=model.directions.find(item=>item.id===id);
      toggle.closest(".lane").outerHTML=lane(direction);
      $("lanes").querySelector(`[data-toggle="${id}"]`).focus({preventScroll:true});
      saveView({direction_id:id,collapsed});
      return;
    }
    const edit=event.target.closest("[data-edit]");
    if (edit) {const item=model.items.find(item=>item.id===edit.dataset.edit);if(item)openEditor(item.kind,item);return;}
    const add=event.target.closest("[data-add]");
    if (add) {openEditor(add.dataset.add,null,add.dataset.direction);return;}
    const roster = event.target.closest("[data-roster]");
    if (roster && $("salaryUpload")) {
      const team = model.items.find(item=>item.kind === "team" && item.id === roster.dataset.roster);
      if (team && hasRoster(team)) showRoster([team]);
      return;
    }
    const transfer=event.target.closest("[data-transfer]");
    if (transfer) {
      const team=model.items.find(item=>item.id===transfer.dataset.transfer);
      if (team) showTransfer(team,Number(transfer.dataset.period));
      return;
    }
    const cost=event.target.closest("[data-team-cost]");
    if (cost) {
      const team=model.items.find(item=>item.id===cost.dataset.teamCost);
      if (team) openEditor("team",team,"",{},costPeriods[Number(cost.dataset.period)]);
    }
  });
  const rosterDialog = $("rosterDialog");
  const rosterIdleLimit = 15*60*1000;
  let rosterSession = null, rosterTimer, rosterExpires = 0;
  function lockRoster() {
    clearTimeout(rosterTimer);
    rosterSession = null;
    rosterDialog.close();
  }
  function renewRoster() {
    clearTimeout(rosterTimer);
    rosterExpires = Date.now()+rosterIdleLimit;
    rosterTimer = setTimeout(lockRoster,rosterIdleLimit);
  }
  const rosterRate = new Intl.NumberFormat("ru-RU",{maximumFractionDigits:4});
  function renderRoster(teams,groups,duplicates,grouped) {
    const list = $("rosterNames");
    let total = 0, rateTotal = 0, missing = 0;
    const formatRate = value=>value == null ? "—" : rosterRate.format(value);
    const formatTotal = (sum,count,unset)=>formatRate(count > 0 && count === unset ? null : sum);
    const body = teams.map(team=>{
      const members = groups.get(team.name) || [];
      const ambiguous = duplicates.has(team.name);
      const subtotal = members.reduce((sum,member)=>sum+(member.rate ?? 0),0);
      const unset = members.filter(member=>member.rate == null).length;
      total += members.length;
      rateTotal += subtotal;
      missing += unset;
      const count = ambiguous ? "Неоднозначное название" : members.length;
      const heading = grouped ? `<tr><th scope="rowgroup" colspan="2"><div>${esc(team.name)}<span>${count}</span></div></th>
        <th class="roster-rate">${ambiguous ? "—" : formatTotal(subtotal,members.length,unset)}</th></tr>` : "";
      const rows = members.map(({name,role,hue,rate})=>
        `<tr><td>${esc(name)}</td><td>${role ? `<span class="roster-role" style="--role-hue:${hue}">${esc(role)}</span>` : "<em>Без роли</em>"}</td>
          <td class="roster-rate">${formatRate(rate)}</td></tr>`).join("");
      return `<tbody>${heading}${rows}</tbody>`;
    }).join("");
    const label = grouped ? "Итого по направлению" : "Итого по команде";
    list.hidden = false;
    list.innerHTML = `<table><thead><tr><th>Сотрудник</th><th>Роль на проекте</th><th class="roster-rate">Ставка</th></tr></thead>${body}
      <tfoot><tr><th scope="row" colspan="2">${label}${missing ? `<small>Без ставки: ${missing}</small>` : ""}</th>
        <td class="roster-rate">${formatTotal(rateTotal,total,missing)}</td></tr></tfoot></table>`;
    list.scrollTop = 0;
    $("rosterStatus").textContent = grouped ? "Команд: "+teams.length+" · Сотрудников: "+total
      : total ? "Сотрудников: "+total : "За этот месяц в команде нет сотрудников.";
  }
  function showRoster(teams,groupTitle) {
    const year = model.year;
    const input = $("rosterKey"), choose = $("chooseRosterKey"), status = $("rosterStatus");
    const select = $("rosterMonth"), list = $("rosterNames");
    const request = new AbortController();
    if (rosterSession && Date.now() >= rosterExpires) lockRoster();
    $("rosterTitle").textContent = groupTitle || "Состав команды · "+teams[0].name;
    const seen = new Set(), duplicates = new Set();
    for (const team of model.items) {
      if (team.kind !== "team" || !hasRoster(team)) continue;
      if (seen.has(team.name)) duplicates.add(team.name);
      seen.add(team.name);
    }
    const centers = new Set(teams.map(t=>t.name).filter(name=>!duplicates.has(name)));
    choose.hidden = !centers.size;
    choose.disabled = false;
    status.textContent = !teams.length ? "Нет команд для просмотра."
      : !centers.size ? "В плане несколько команд с таким названием. Нельзя однозначно определить состав."
      : "Источник: сохранённые зарплаты за "+year+" год.";
    // On mobile the system file picker itself can hide the browser tab.
    document.addEventListener("visibilitychange",()=>{
      if (document.hidden && choose.disabled) rosterDialog.close();
    },{signal:request.signal});
    rosterDialog.onclose = () => {
      request.abort();
      rosterDialog.onclose = null;
      input.onchange = select.onchange = null;
      input.value = "";
      list.replaceChildren();
      select.replaceChildren();
      list.hidden = $("rosterPeriod").hidden = true;
      status.textContent = "";
      refreshOnNewDay();
    };
    async function loadRoster(file) {
      choose.disabled = true;
      choose.hidden = true;
      status.textContent = "Загружаю состав…";
      try {
        const credentials = file ? {key:await payrollKey(file)} : rosterSession;
        const {byMonth,owner} = await teamRoster(credentials,year,centers,request.signal);
        if (request.signal.aborted || !rosterDialog.open) return;
        if (document.hidden) return rosterDialog.close();
        // Only reuse a verified, non-extractable key for this owner in this tab.
        rosterSession = owner == null ? null : {key:credentials.key,owner};
        if (!byMonth.size) {
          renewRoster();
          status.textContent = "За "+year+" год нет сохранённых месяцев с сотрудниками.";
          return;
        }
        for (const month of byMonth.keys()) select.add(new Option(months[month-1]+" "+year,month));
        $("rosterPeriod").hidden = false;
        function displayMonth() {
          renewRoster();
          renderRoster(teams,byMonth.get(select.value),duplicates,Boolean(groupTitle));
        }
        select.onchange = () => Date.now() >= rosterExpires ? lockRoster() : displayMonth();
        displayMonth();
        select.focus();
      } catch {
        if (request.signal.aborted || !rosterDialog.open) return;
        rosterSession = null;
        clearTimeout(rosterTimer);
        choose.disabled = choose.hidden = false;
        status.textContent = "Не удалось открыть состав. Проверьте файл-ключ и доступ CFO.";
      }
    }
    input.onchange = () => {
      const file = input.files[0];
      input.value = "";
      if (file) loadRoster(file);
    };
    rosterDialog.showModal();
    if (!centers.size) return;
    if (rosterSession) loadRoster();
    else input.click();
  }
  $("chooseRosterKey").onclick = () => $("rosterKey").click();
  window.addEventListener("pagehide",lockRoster);

  let transferRequest;
  $("lookupEmployeeCenters").onclick = () => $("transferKey").click();
  function clearTransfer() {
    $("transferGrouping").hidden = true;
    $("transferGrouping").onclick = null;
    $("transferKey").value = "";
    $("transferKey").onchange = null;
    $("transferLookup").hidden = true;
    $("lookupHint").textContent = "";
    $("transferBody").replaceChildren();
  }
  $("transferDialog").onclose = () => {
    transferRequest?.abort();
    clearTransfer();
  };
  async function showTransfer(team,month) {
    const direction = model.directions.find(d=>d.id===team.direction_id);
    const active = transferRequest = new AbortController();
    const status = $("transferStatus");
    const period = month ? `${months[month-1]} ${model.year}` : `${model.year} год`;
    $("transferTitle").textContent = `${team.name} · ${direction.name} · ${period}`;
    status.textContent = "Загрузка…";
    clearTransfer();
    $("transferDialog").showModal();
    try {
      const query = new URLSearchParams({as_of:model.as_of,revision:team.revision});
      if (month) query.set("month",month);
      const response = await api(`/api/year-model/transfer-details/${encodeURIComponent(team.id)}?${query}`,{signal:active.signal});
      const {detail} = await response.json();
      if (active.signal.aborted) return;
      const refresh = "Проверьте импорт зарплат и нажмите «Заполнить модель года» в разделе «Зарплаты сотрудников».";
      if (!detail) {
        status.textContent = "Нет сохранённой расшифровки за " + (month ? "месяц" : "год") + ". " + refresh;
        return;
      }
      const days = (detail.days || [detail.day]).map(day=>day.split("-").reverse().join("."));
      const notes = [(days.length > 1 ? "Срезы Redmine: " : "Срез Redmine: ") + days.join(", ") + "."];
      let missing = [];
      if (!month) {
        notes.push("Месяцы: "+detail.months.map(m=>shortMonths[m-1]).join(", ")+".");
        missing = months.filter((_,i)=>Number(teamCosts(team)[i]) && !detail.months.includes(i+1));
        if (missing.length) notes.push("В итог не вошли месяцы без расшифровки: "+missing.join(", ")+".");
      }
      const given = team.team_role === "staff_given";
      if (detail.restored) notes.push("Проекты восстановлены по часам исходного среза и текущим привязкам.");
      if (missing.length) notes.push(refresh);
      if (!detail.people.length) notes.push("Нет списаний за выбранный период.");
      const renderRows = (people, matched=false) => {
        const unresolved = people.some(p=>!p.center);
        const extra = [];
        if (matched) extra.push("Центры сверены с сохранёнными зарплатами. План не изменён.");
        if (unresolved && matched) extra.push("Не для всех сотрудников найден центр в зарплатах. Проверьте указанные месяцы.");
        status.textContent = [...notes,...extra].join(" ");
        $("transferLookup").hidden = !unresolved;
        if (!people.length) return;
        const grouping = $("transferGrouping");
        grouping.hidden = false;
        const draw = value => {
          for (const button of grouping.querySelectorAll("button")) {
            button.setAttribute("aria-pressed",String(button.value === value));
          }
          renderTransferTable(people, value === "project", given, detail.rubles, missing.length);
        };
        grouping.onclick = event => {
          const button = event.target.closest("button");
          if (button && button.getAttribute("aria-pressed") !== "true") draw(button.value);
        };
        draw(matched ? grouping.querySelector('[aria-pressed="true"]').value : "center");
      };
      renderRows(detail.people);
      if (!$("transferLookup").hidden) {
        const year = model.year;
        const button = $("lookupEmployeeCenters");
        button.disabled = false;
        $("lookupHint").textContent = "В старом расчёте нет центров. Выберите ключ CFO или повторите «Заполнить модель года» в зарплатах.";
        $("transferKey").onchange = async event => {
          const file = event.target.files[0];
          event.target.value = "";
          if (!file) return;
          button.disabled = true;
          $("lookupHint").textContent = "Сверяем центры по месяцам…";
          try {
            const people = await matchEmployeeCenters(file,year,month,detail.people,active.signal);
            if (active.signal.aborted) return;
            $("lookupHint").textContent = "";
            renderRows(people,true);
          } catch {
            if (!active.signal.aborted) $("lookupHint").textContent = "Не удалось сверить центры. Проверьте файл-ключ, год и доступ CFO.";
          } finally {
            if (!active.signal.aborted) button.disabled = false;
          }
        };
      }
    } catch(error) {
      if (!active.signal.aborted) status.textContent = error.message;
    }
  }
  async function payrollKey(file) {
    if (file.size > 4096) throw Error();
    const {readKeyFile} = await import("./payroll-crypto.js");
    return readKeyFile(await file.text());
  }
  async function readPayrollSlots({key,owner},year,signal) {
    const {reveal} = await import("./payroll-crypto.js");
    const snapshot = await (await api("/api/salaries/years/"+year,{signal})).json();
    if (snapshot.year !== year || (owner != null && snapshot.owner !== owner)) throw Error();
    const slots = await reveal(snapshot,key);
    const access = await (await api("/api/salaries/access",{signal})).json();
    if (access.owner !== snapshot.owner || signal.aborted) throw Error();
    return {slots,owner:snapshot.keyId ? snapshot.owner : null};
  }
  async function teamRoster(credentials,year,centers,signal) {
    const {slots,owner} = await readPayrollSlots(credentials,year,signal);
    const {calculate,normalize} = await import("./payroll-model.js");
    const {people} = calculate(year,slots);
    const byMonth = new Map();
    const order = new Intl.Collator("ru",{sensitivity:"base",numeric:true});
    const compare = (a,b)=>Number(!a.role)-Number(!b.role) || order.compare(a.role,b.role) || order.compare(a.name,b.name);
    // Assign colors across the whole year before filtering by team or month.
    const roles = new Set(people.flatMap(person=>person.history.map(row=>normalize(row.role))).filter(Boolean));
    const hues = new Map([...roles].sort(order.compare).map((role,i)=>[role,(205+i*137.508)%360]));
    for (let month=12; month>=1; month--) {
      if (!slots[month]?.rows) continue;
      const groups = new Map();
      for (const person of people) {
        const row = person.history[month];
        if (!row) continue;
        const center = row.center?.trim(), name = row.name?.trim();
        if (!centers.has(center) || !name) continue;
        if (!groups.has(center)) groups.set(center,[]);
        const role = row.role?.trim() || "";
        groups.get(center).push({name,role,hue:hues.get(normalize(role)),rate:person.calendar[month].rate});
      }
      for (const members of groups.values()) members.sort(compare);
      byMonth.set(String(month),groups);
    }
    return {byMonth,owner};
  }
  async function matchEmployeeCenters(file,year,month,people,signal) {
    const {normalize} = await import("./payroll-model.js");
    const {slots} = await readPayrollSlots({key:await payrollKey(file)},year,signal);
    const index = new Map();
    for (const [m,slot] of Object.entries(slots)) {
      for (const row of slot.rows || []) {
        const name = normalize(row.redmine);
        if (!name) continue;
        const id = m+":"+name;
        const center = row.center?.trim();
        if (!center) continue;
        if (!index.has(id)) index.set(id,center);
        else if (normalize(index.get(id)) !== normalize(center)) index.set(id,null);
      }
    }
    return people.flatMap(person=>{
      if (person.center) return person;
      return (person.periods || [person]).map(part=>{
        const m = part.month || month;
        const center = index.get(m+":"+normalize(part.name));
        if (center) return {...part,center};
        const reason = center === null ? "разные центры для одного ФИО" : "не найден центр в зарплатах";
        return {...part,reason:months[m-1]+": "+reason};
      });
    });
  }
  function renderTransferTable(people,byProject,given,rubles,partial) {
    const groups = new Map();
    let totalHours = 0;
    for (const person of people) {
      const center = person.center || "Нужны данные зарплат";
      const id = person.reason ? [person.name,person.reason].join(":") : person.user_id ?? person.name;
      const name = person.reason ? person.name+" · "+person.reason : person.name;
      totalHours += Number(person.hours);
      const projects = [...(person.projects || [])];
      const missingHours = Number(person.hours) - projects.reduce((total,p)=>total+Number(p.hours),0);
      if (!projects.length || missingHours > 0.00005) {
        projects.push({hours:missingHours,rubles:person.rubles-projects.reduce((sum,p)=>sum+p.rubles,0)});
      }
      for (const part of projects) {
        const {product,project,project_center:projectCenter} = part;
        const pair = product ? product+" / "+project : "Нет детализации в исходном срезе";
        const groupKey = byProject ? JSON.stringify([product,project]) : person.center || "";
        if (!groups.has(groupKey)) groups.set(groupKey,{
          name:byProject ? pair : center, missing:byProject ? !product : !person.center, hours:0,rubles:0,people:new Map()
        });
        const group = groups.get(groupKey);
        if (!group.people.has(id)) group.people.set(id,{name,hours:0,rubles:0,parts:new Map()});
        const row = group.people.get(id);
        const key = byProject ? person.center || "" : JSON.stringify([product,project,given ? projectCenter : ""]);
        if (!row.parts.has(key)) row.parts.set(key,{
          name:byProject ? center : pair,product,project,projectCenter,hours:0,rubles:0
        });
        for (const item of [group,row,row.parts.get(key)]) {
          item.hours += Number(part.hours);
          item.rubles += part.rubles;
        }
      }
    }
    const format = new Intl.NumberFormat("ru-RU",{maximumFractionDigits:4});
    const byName = (a,b)=>a.name.localeCompare(b.name,"ru");
    const centerLabel = "Центр затрат сотрудника";
    const detailLabel = byProject ? centerLabel : "Проекты";
    function detailCells(part) {
      if (byProject) return `<td>${esc(part.name)}</td>`;
      if (!part.product) return `<td colspan="2">${esc(part.name)}</td>`;
      const target = given && part.projectCenter ? `<small>Центр проекта: ${esc(part.projectCenter)}</small>` : "";
      return `<td>${esc(part.product)}</td><td>${esc(part.project)}${target}</td>`;
    }
    const line = (row,cls="",hours=format.format(row.hours)) => `<tr class="${cls}"><td>${esc(row.name)}</td><td class="number">${hours}</td><td class="number">${format.format(row.rubles)}</td></tr>`;
    let index = 0;
    function employee(row) {
      const id = "transferProjects-"+(++index);
      const hours = format.format(row.hours);
      const label = `${detailLabel}: ${esc(row.name)}`;
      const button = `<button type="button" class="transfer-hours" aria-expanded="false" aria-controls="${id}" aria-label="${label}, ${hours} ч" title="${detailLabel}">${hours}</button>`;
      const parts = [...row.parts.values()].sort(byName);
      const headings = byProject ? `<th>${centerLabel}</th>` : '<th class="project-product">Продукт</th><th>Проект</th>';
      const table = `<table aria-label="${label}">
        <thead><tr>${headings}<th class="number project-hours">Часы</th><th class="number">Сумма, ₽</th></tr></thead>
        <tbody>${parts.map(p=>`<tr>${detailCells(p)}<td class="number">${format.format(p.hours)}</td><td class="number">${format.format(p.rubles)}</td></tr>`).join("")}</tbody></table>`;
      return line(row,"transfer-person",button)+`<tr id="${id}" class="transfer-projects" hidden><td colspan="3">${table}</td></tr>`;
    }
    const body = [...groups.values()].sort((a,b)=>Number(a.missing)-Number(b.missing) || byName(a,b)).map(group=>
      `<tbody>${line(group,"transfer-center")}${[...group.people.values()].sort(byName).map(employee).join("")}</tbody>`).join("");
    $("transferBody").innerHTML = `<div class="transfer-scroll crm-deals-list"><table><thead><tr><th>${byProject ? "Продукт / Проект" : centerLabel} / Сотрудник</th><th class="number">Часы</th><th class="number">Сумма, ₽</th></tr></thead>
      ${body}</table></div><div class="transfer-total"><table aria-label="Итого по списаниям"><tfoot>${line({name:partial ? "Итого по расшифровкам" : "Итого",hours:totalHours,rubles})}</tfoot></table></div>`;
  }
  $("transferBody").addEventListener("click",event=>{
    const button = event.target.closest(".transfer-hours");
    if (!button) return;
    const detail = $(button.getAttribute("aria-controls"));
    detail.hidden = !detail.hidden;
    button.setAttribute("aria-expanded",String(!detail.hidden));
    if (!detail.hidden) {
      const scroll = button.closest(".transfer-scroll");
      const top = button.closest("tr").getBoundingClientRect().top;
      const header = scroll.querySelector("thead").getBoundingClientRect().height;
      const box = scroll.getBoundingClientRect();
      const overflow = detail.getBoundingClientRect().bottom - box.bottom;
      scroll.scrollTop += Math.max(0,Math.min(overflow,top-box.top-header));
    }
  });
  function createTopicInMonth(event) {
    const month=event.target.closest("[data-create-topic]");
    if (month && !isHistorical()) openEditor("topic",null,month.dataset.createTopic,{
      expected_date:`${model.year}-${month.dataset.month.padStart(2,'0')}-01`,date_precision:"month",
    });
  }
  $("board").addEventListener("dblclick",createTopicInMonth);
  $("board").addEventListener("keydown",event=>{
    if ((event.key === "Enter" || event.key === " ") && event.target.matches("[data-create-topic]")) {
      event.preventDefault(); createTopicInMonth(event);
    }
  });
  $("asOf").addEventListener("input",()=>{dateEdited=true;});
  $("comparisonDate").addEventListener("input",()=>{comparisonEdited=Boolean($("comparisonDate").value);});
  document.addEventListener("visibilitychange",refreshOnNewDay);
  window.addEventListener("pageshow",refreshOnNewDay);
  $("editor").addEventListener("close",()=>{
    crmDealsController?.abort(); crmDealsController = null;
    refreshOnNewDay();
  });
  $("apply").addEventListener("click",load);
  $("withoutCrm").addEventListener("change",load);
  $("deviationPercent").addEventListener("input",()=>{
    clearTimeout(deviationSaveTimer);
    if(deviationThreshold() !== null){renderCrmCheck();deviationSaveTimer=setTimeout(saveDeviation,300);}
  });
  $("deviationPercent").addEventListener("blur",saveDeviation);
  function syncCrm() {
    if (busy || $("apply").disabled) return;
    // Payroll may have been published in another tab since this plan was opened.
    load({afterWrite:true, sync:true});
  }
  $("refreshCrm").addEventListener("click",syncCrm);
  $("syncCrm").addEventListener("click",syncCrm);
  $("editFields").addEventListener("change",event=>{
    if (!event.target.matches("#crmStageGroup, #crmInvoiceMode")) return;
    for (const button of $("editFields").querySelectorAll("[data-crm-template]")) {
      const [template] = crmNoteTemplates[Number(button.dataset.crmTemplate)];
      button.textContent = crmTemplate(template, $("crmStageGroup").value, $("crmInvoiceMode").value);
    }
  });
  $("editFields").addEventListener("click",event=>{
    if (event.target.closest("[data-add-todo]") && !isHistorical()) {
      insertRule("TODO: ");
      return;
    }
    if (event.target.closest("#chooseDecision") && editing?.kind === "decision" && !isHistorical()) {
      chooseReference();
      return;
    }
    const costRule = event.target.closest("[data-cost-rule]");
    if (costRule && editing?.kind === "decision" && !isHistorical()) {
      insertRule(costRule.textContent);
      return;
    }
    if (event.target.closest("#copyCrmAmount")) { copyCrmAmount(); return; }
    if (event.target.closest("#showCrmDeals")) { showCrmDeals(); return; }
    if (event.target.closest("#compareCrmDeals")) { showCrmDeals(true); return; }
    const button=event.target.closest("[data-crm-template]");
    if (!button || editing?.kind !== "topic" || isHistorical()) return;
    const [,,kind] = crmNoteTemplates[Number(button.dataset.crmTemplate)];
    if (kind === "reference") chooseReference();
    else insertRule(button.textContent);
  });
  ["closeReference","cancelReference"].forEach(id=>$(id).addEventListener("click",()=>$("referenceDialog").close()));
  $("crmCoverageBody").addEventListener("change",event=>{
    if (event.target.id === "selectAllDeals") selectAllDeals(event.target.checked);
    else if (event.target.matches("[data-deal-select]")) updateSelection();
  });
  $("clearDeals").addEventListener("click",()=>selectAllDeals(false));
  function onCrmClick(event) {
    const create = event.target.closest("[data-create-deal-topic]");
    if (create) { createDealTopic(create.dataset.createDealTopic); return; }
    const link = event.target.closest("[data-link-deal-topic]");
    if (link) { chooseTopic(link.dataset.linkDealTopic); return; }
    const button=event.target.closest("[data-crm-topic]");
    if(button){const item=model?.items.find(item=>item.id===button.dataset.crmTopic);if(item)openCrmEditor(item);}
  }
  $("crmCheck").addEventListener("click",onCrmClick);
  $("dealChanges").addEventListener("click",onCrmClick);
  comparisonFields.addEventListener("change",renderDealChanges);
  $("dealChangesRows").addEventListener("click",event=>{
    const button = event.target.closest("[data-invoice-changes]");
    if (button) showInvoiceChanges(button.dataset.invoiceChanges);
  });
  $("closeInvoiceChanges").addEventListener("click",()=>$("invoiceChangesDialog").close());
  $("invoiceChangesDialog").addEventListener("close",refreshOnNewDay);
  async function confirmPlanDeletion(year, revision, sourceYear = null) {
    const dialog = $("deletePlanDialog"), input = $("confirmPlanYear");
    const action = $("confirmDeletePlan");
    $("deletePlanTitle").textContent = sourceYear
      ? `Заменить план на ${year} год?` : `Удалить план на ${year} год?`;
    $("deletePlanWarning").textContent = sourceYear
      ? `План на ${year} год уже существует. Он будет удалён целиком. Вместо него будут записаны только выбранные разделы плана на ${sourceYear} год. Исходный план не изменится.`
      : `Будут удалены все направления, команды, дела и решения плана на ${year} год, включая скрытые фильтрами.`;
    $("confirmYearLabel").textContent = `Для подтверждения введите ${year}`;
    input.value = "";
    input.pattern = String(year);
    action.textContent = sourceYear ? "Удалить и заменить" : "Удалить план";
    action.disabled = true;
    input.oninput = () => { action.disabled = input.value !== String(year); };
    dialog.returnValue = "";
    const closed = new Promise(resolve => dialog.addEventListener("close",resolve,{once:true}));
    dialog.showModal();
    await closed;
    if (dialog.returnValue !== "confirm" || input.value !== String(year)) return null;
    return {confirm_year:Number(input.value),revision};
  }
  $("cancelDeletePlan").onclick = () => $("deletePlanDialog").close();
  $("deletePlan")?.addEventListener("click", async () => {
    if (busy || !model?.plan_revision || isHistorical() || $("apply").disabled) return;
    const {year, plan_revision} = model;
    if ($("year").valueAsNumber !== year || $("asOf").value !== model.as_of) {
      $("status").className = "error";
      $("status").textContent = "Сначала нажмите «Показать», чтобы открыть выбранный год и дату.";
      return;
    }
    busy = true;
    try {
      const confirmation = await confirmPlanDeletion(year,plan_revision);
      if (!confirmation) return;
      $("status").className = "";
      $("status").textContent = `Удаляем план на ${year} год…`;
      await api(`/api/year-model/plans/${year}`, {
        method:"DELETE", headers:{"Content-Type":"application/json"}, body:JSON.stringify(confirmation),
      });
      await load({afterWrite:true,sync:true});
      if (model.year === year && !model.items.length) $("status").textContent = `План на ${year} год удалён.`;
    } catch (error) {
      $("status").className = "error";
      $("status").textContent = `Не удалось удалить план на ${year} год. ${error.message}`;
    } finally {
      busy = false;
    }
  });

  const planParts = [...$("planParts").querySelectorAll('input[name="kinds"]')];
  function updatePlanOptions() {
    const kinds = planParts.filter(part => part.checked).map(part => part.value);
    const events = kinds.includes("topic") || kinds.includes("decision");
    const year = $("targetYear").valueAsNumber;
    const hints = [];
    if (!kinds.includes("direction")) hints.push("Для выбранных записей перенесутся только названия нужных направлений, без целей и примечаний.");
    if (!kinds.includes("team")) hints.push("Обязательные строки команд создадутся с нулевыми затратами.");
    $("planParents").hidden = !kinds.length || !hints.length;
    $("planParents").textContent = hints.join(" ");
    $("shiftPlanDates").hidden = !events || year === model.year;
    $("skipDealsOption").hidden = !kinds.includes("topic");
    const validYear = $("targetYear").validity.valid;
    const anotherYear = validYear && year !== model.year;
    $("transferTargetsOption").hidden = !anotherYear || !kinds.includes("direction");
    $("transferCostsOption").hidden = !anotherYear || !kinds.includes("team");
    $("downloadPlan").disabled = busy || !kinds.length || !validYear;
    $("copyPlan").disabled = $("downloadPlan").disabled || year === model.year;
    $("copyPlan").textContent = validYear ? `Сохранить в ${year}` : "Сохранить в другой год";
    $("savePlanError").textContent = kinds.length ? "" : "Выберите хотя бы один раздел.";
    const shift = events && $("shiftDates").checked && year !== model.year;
    const dates = shift ? `Например, 15.03.${model.year} станет 15.03.${year}. ` : "";
    const targetHint = $("deletePlan")
      ? `Если план на ${year} год уже есть, перед его заменой потребуется подтверждение.`
      : `Сохранить напрямую можно только в пустой ${year} год. Заменить план может администратор.`;
    $("savePlanHelp").textContent = validYear ? dates + (year === model.year
      ? "Для прямого сохранения выберите другой год. Сейчас можно только скачать файл."
      : targetHint + " Скачивание JSON не меняет данные в базе.") : "";
  }
  $("savePlan").addEventListener("click", () => {
    if (!model || busy || $("apply").disabled) return;
    $("savePlanForm").reset();
    $("targetYear").value = model.year > 2000 ? model.year - 1 : 2001;
    $("savePlanSource").textContent = `План на ${model.year} год по состоянию на ${model.as_of.split("-").reverse().join(".")}. Фильтры экрана не применяются.`;
    for (const part of planParts) {
      const count = model.items.filter(item => item.kind === part.value).length;
      part.checked = count > 0;
      part.disabled = !count;
      part.nextElementSibling.textContent = count;
    }
    updatePlanOptions();
    $("savePlanDialog").showModal();
  });
  $("savePlanForm").addEventListener("input", updatePlanOptions);
  $("savePlanDialog").addEventListener("close", refreshOnNewDay);
  $("savePlanDialog").addEventListener("cancel", event => { if (busy) event.preventDefault(); });
  for (const id of ["closeSavePlan", "cancelSavePlan"]) $(id).onclick = () => {
    if (!busy) $("savePlanDialog").close();
  };
  function downloadFile(blob, name) {
    const url = URL.createObjectURL(blob), a = document.createElement("a");
    a.href = url;
    a.download = name;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 10000);
  }
  $("savePlanForm").addEventListener("submit", async event => {
    event.preventDefault();
    const direct = event.submitter === $("copyPlan");
    const action = direct ? $("copyPlan") : $("downloadPlan");
    if (busy || action.disabled) return;
    const payload = {year:model.year, as_of:model.as_of, target_year:$("targetYear").valueAsNumber,
      kinds:planParts.filter(part => part.checked).map(part => part.value), shift_dates:$("shiftDates").checked,
      skip_deals:$("skipDeals").checked, transfer_costs:$("transferCosts").checked,
      transfer_targets:$("transferTargets").checked};
    busy = true;
    const controls = [...event.currentTarget.elements].filter(el => !el.disabled);
    controls.forEach(el => el.disabled = true);
    $("savePlanError").textContent = "";
    const label = action.textContent;
    action.textContent = "Сохраняем…";
    try {
      const send = data => api(direct ? "/api/year-model/copy-plan" : "/api/year-model/save-plan", {
        method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(data),
      });
      let response;
      try {
        response = await send(payload);
      } catch (error) {
        if (!direct || !$("deletePlan") || !error.planRevision) throw error;
        const replace = await confirmPlanDeletion(payload.target_year,error.planRevision,payload.year);
        if (!replace) return;
        response = await send({...payload,replace});
      }
      if (direct) {
        const {year} = await response.json();
        location.assign(`/year-model?year=${year}`);
      } else {
        downloadFile(await response.blob(), `План-${payload.target_year}-из-${payload.year}.json`);
      }
      $("savePlanDialog").close();
    } catch (error) {
      $("savePlanError").textContent = error.message;
    } finally {
      busy = false;
      controls.forEach(el => el.disabled = false);
      action.textContent = label;
    }
  });
  $("importFile").addEventListener("change",async event=>{
    const file=event.target.files[0]; if(!file)return;
    $("status").textContent="Загружаем начальный план…";
    try {
      if(file.size>2000000)throw new Error("Файл плана не должен превышать 2 МБ");
      const payload=JSON.parse(await file.text());
      if(payload.year !== model.year)throw new Error(`Сначала выберите год ${payload.year}, указанный в плане`);
      const result = await (await api("/api/year-model/import",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(payload)})).json();
      await load({afterWrite:true});
      if (result.already_imported) $("status").textContent = "План уже загружен. Существующие данные не изменены.";
    } catch(error){$("status").className="error";$("status").textContent=`Не удалось загрузить план: ${error.message}`;}
    finally{event.target.value="";}
  });
  $("addDirection").addEventListener("click",()=>openEditor("direction"));
  $("editForm").addEventListener("submit",event=>{event.preventDefault();save();});
  $("linkDealForm").addEventListener("submit",linkDeal);
  $("linkDealSearch").addEventListener("input",filterTopics);
  $("linkDealChoices").addEventListener("change",filterTopics);
  $("linkDealDialog").addEventListener("cancel",event=>{if (busy) event.preventDefault();});
  $("linkDealDialog").addEventListener("close",()=>{dealsToLink = []; refreshOnNewDay();});
  ["closeLinkDeal","cancelLinkDeal"].forEach(id=>$(id).addEventListener("click",()=>$("linkDealDialog").close()));
  ["closeCrmDeals","cancelCrmDeals"].forEach(id=>$(id).addEventListener("click",closeCrmDeals));
  $("includeNoteChanges").addEventListener("change",()=>showCrmDeals(true));
  document.querySelectorAll(".crm-deals-list").forEach(list=>list.addEventListener("click",event=>{
    const toggle = event.target.closest(".crm-invoice-toggle");
    if (!toggle) return;
    const detail = $(toggle.getAttribute("aria-controls"));
    detail.hidden = !detail.hidden;
    toggle.setAttribute("aria-expanded", String(!detail.hidden));
  }));
  $("crmDealsDialog").addEventListener("cancel",event=>{event.preventDefault();closeCrmDeals();});
  $("editFields").addEventListener("input",event=>{
    const input=event.target;
    if (input.name === "expected_date" && input.value && !input.value.endsWith("-01")) {
      input.form.elements.date_precision.value = "day";
    }
    if ($("copyStatus") && ["amount","note"].includes(input.name)) $("copyStatus").textContent = "";
    if (!input.matches('input[inputmode="decimal"]') || !input.value.includes('.')) return;
    const start=input.selectionStart, end=input.selectionEnd;
    input.value=input.value.replaceAll('.',',');
    input.setSelectionRange(start,end);
  });
  $("deleteItem").addEventListener("click",()=>save(true));
  $("historyButton").addEventListener("click",showHistory);
  ["closeEditor","cancelEdit"].forEach(id=>$(id).addEventListener("click",()=>$("editor").close()));
  async function exportExcel(button, directionId) {
    if(!model)return;
    const direction = model.directions.find(item=>item.id===directionId);
    const year = model.year, original = button.textContent;
    const url = direction
      ? `/api/year-model/directions/${encodeURIComponent(direction.id)}/export?year=${year}&as_of=${model.as_of}`
      : `/api/year-model/export?${currentQuery}`;
    button.disabled = true;
    button.textContent = "Выгружаем…";
    try {
      const response=await api(url);
      downloadFile(await response.blob(), `${direction?.name || "Модель"}-${year}.xlsx`);
    } catch(error){$("status").className="error";$("status").textContent=error.message;}
    finally{button.disabled=false; button.textContent=original;}
  }
  $("export").addEventListener("click",()=>exportExcel($("export")));
  let lastTimelineWidth = 0, resizeFrame = null;
  new ResizeObserver(entries => {
    const width = entries[0].contentRect.width;
    if (Math.abs(width-lastTimelineWidth)<1) return;
    lastTimelineWidth = width;
    cancelAnimationFrame(resizeFrame);
    resizeFrame = requestAnimationFrame(renderLanes);
  }).observe($("monthHeaders"));
  async function initialize() {
    const initial=new URLSearchParams(location.search);
    try {
      const preferences=await (await api("/api/year-model/view-settings")).json();
      collapsedDirections=new Set(preferences.collapsed_directions);
      savedYear=preferences.selected_year;
      $("deviationPercent").value=editAmount(preferences.deviation_percent ?? 1);
      preferencesReady=true;
      if(savedYear)$("year").value=savedYear;
    } catch(error) {$("viewStatus").textContent=`Не удалось восстановить сохраненный вид: ${error.message}`;}
    if(initial.has("year"))$("year").value=initial.get("year");
    if(initial.has("as_of"))$("asOf").value=initial.get("as_of");
    if(initial.has("comparison_date")){
      $("comparisonDate").value=initial.get("comparison_date");
      comparisonEdited=Boolean($("comparisonDate").value);
    }
    if(initial.has("confidence"))document.querySelectorAll(".confidence-filter input").forEach(input=>input.checked=initial.get("confidence").split(",").includes(input.value));
    $("withoutCrm").checked = ["true", "1"].includes(initial.get("without_crm"));
    await load();
  }
  initialize();
})();
