import assert from "node:assert/strict";
import test from "node:test";
import {appendNoteRule, checkedDeals, copyAmount, crmTemplate, dealActionScope, dealTopicName, decisionReference, linkedDeals, matchesDealChanges, newDealTopic, noteParts, referenceChoices, sameCrmInputs, selectionAmount, styledNoteParts, visibleCrmReport, withDealLinks} from "../src/redmine/static/year-model-crm.js";

const link = "https://crm.example.org/crm/deal/details/10/";
const data = {name:"Поставка", direction_id:"d", amount:"2.00000001", confidence:"high",
  expected_date:"2027-01-21", date_precision:"day", attention:true, note:"CRM: Продукты = Тест"};
const topic = {...data, id:"t", revision:5, kind:"topic"};
const second = {...topic, id:"u", name:"Поддержка", amount:"2.0"};
const plan = {year:2027, as_of:"2026-12-19", items:[topic,second]};
const deals = [
  {id:10,url:link,title:"Лицензии",topic_amount:"2.50000001",partial:true,invoices:[{date:"2027-04-04T00:00:00"}]},
  {id:20,url:link.replace("/10/","/20/"),title:"Обучение",topic_amount:"0.1",invoices:[{date:"2027-03-01"}]},
];

test("comparison filters by selected fields, including invoices independently of deal changes", () => {
  const before = {title:"Deal",stage:"A",opportunity:0};
  const row = {before,after:{...before,stage:"B"},invoices:[]};
  assert.equal(matchesDealChanges(row,["title","opportunity","invoices"]),false);
  assert.equal(matchesDealChanges(row,["title","stage"]),true);
  assert.equal(matchesDealChanges({...row,before:null},["title"]),true);
  assert.equal(matchesDealChanges({...row,after:null},["invoices"]),false);
  assert.equal(matchesDealChanges({...row,after:null},[]),false);
  const invoicesOnly = {before,after:before,invoices:[{changed:true}]};
  assert.equal(matchesDealChanges(invoicesOnly,["invoices"]),true);
  assert.equal(matchesDealChanges(invoicesOnly,["stage"]),false);
  assert.equal(matchesDealChanges({...row,after:{...before,opportunity:null}},["opportunity"]),true);
});

test("only the top selected deal acts on the group; zero or one check restores row actions", () => {
  assert.equal(dealActionScope("10", deals), "group");
  assert.equal(dealActionScope("20", deals), "disabled");
  assert.equal(dealActionScope("30", deals), "disabled");
  assert.equal(dealActionScope("20", [deals[1], {id:30}]), "group");
  assert.equal(dealActionScope("20", [deals[0]]), "single");
  assert.equal(dealActionScope("10", [deals[0]]), "single");
  assert.equal(dealActionScope("10", []), "single");
});

test("one new topic for all checked deals, using uncovered amounts and earliest invoice", () => {
  assert.deepEqual(newDealTopic(deals),{
    name:"Лицензии; Обучение", amount:"2.60000001", note:link+"\n"+deals[1].url,
    expected_date:"2027-03-01",date_precision:"day",
  });
  assert.deepEqual(selectionAmount(deals),{millions:"2.60000001",rubles:"2600000.01"});
  assert.equal(newDealTopic([deals[0]]).amount,"2.50000001");
  assert.equal(newDealTopic([deals[0]]).name,"Лицензии");
  assert.ok(newDealTopic([{...deals[0],title:"a".repeat(245)},deals[1]]).name.length <= 250);
});

test("copying from deals fills only a blank topic name and respects the title limit", () => {
  assert.equal(dealTopicName(deals, "  "), "Лицензии; Обучение");
  assert.equal(dealTopicName([deals[1]], ""), "Обучение");
  assert.equal(dealTopicName(deals, "  Мой план  "), "  Мой план  ");
  assert.equal(dealTopicName([], ""), "");
  const many = [deals[0], {title:"д".repeat(250)}, deals[1]];
  assert.equal(dealTopicName(many), "Лицензии и ещё 2");
  assert.equal(dealTopicName([{title:"а".repeat(260)}]).length, 250);
});

test("selection totals preserve kopecks, whole millions, zero and negative corrections", () => {
  const sum = (...values)=>selectionAmount(values.map(topic_amount=>({topic_amount})));
  assert.deepEqual(sum(),{millions:"0",rubles:"0.00"});
  assert.deepEqual(sum("0.00000001","-0.00000002"),{millions:"-0.00000001",rubles:"-0.01"});
  assert.equal(sum("9.7","0.1","0.2").millions,"10");
  assert.equal(sum("999999999","0.00000001").millions,"999999999.00000001");
});

test("group link keeps amount and notes, skips existing links and preserves commented and excluded lines", () => {
  const note = [data.note, link.slice(0,-1), "//"+deals[1].url, "- "+deals[1].url].join("\n");
  const updated = withDealLinks({...topic,note},[...deals,deals[1]]);
  assert.deepEqual(updated,{...data,note:note+"\n"+deals[1].url});
  assert.throws(()=>withDealLinks(updated,deals), /уже есть/);
  assert.deepEqual(linkedDeals(deals,note),[deals[0]]);
  assert.deepEqual(linkedDeals(deals,updated.note),deals);
});

test("CRM dropdowns only extend active CRM templates and do not rewrite links or comments", () => {
  const stage = "CRM: Стадия >= В бюджете";
  assert.equal(crmTemplate(stage, "Сделка в работе", "Любые"), stage);
  assert.equal(crmTemplate("CRM:", "Сделка в работе", "Любые"), "CRM: Группа стадий = Сделка в работе");
  assert.equal(crmTemplate("-" + stage, "Сделка успешна", "С счетами"),
    "-" + stage + "; Группа стадий = Сделка успешна; Сделки с счетами = С счетами");
  assert.equal(crmTemplate(stage, "Сделка в работе", "Без счетов"), stage + "; Сделки с счетами = Без счетов");
  assert.equal(crmTemplate(stage, "Все, кроме проваленных", "Любые"), stage + "; Группа стадий = Все, кроме проваленных");
  for (const template of [link, "//" + stage, "- Deal: КОТ.Тема"]) {
    assert.equal(crmTemplate(template, "Сделка провалена", "Без счетов"), template);
  }
});

test("templates append on a new line without overwriting text or entering a comment", () => {
  const rule = "- Deal: КОТ.Сделки 2026";
  assert.equal(appendNoteRule("", rule, 12001), rule);
  for (const note of ["Текст", "Текст\n"]) {
    assert.equal(appendNoteRule(note, rule, 12001), "Текст\n" + rule);
  }
  assert.throws(() => appendNoteRule("/*", rule, 12001), /закройте комментарий/);
  assert.throws(() => appendNoteRule("Текст", rule, 10), /не более/);
});

test("Deal picker includes hidden topics but not decisions, the draft or empty directions", () => {
  const directions = [{kind:"direction", id:"d", name:"КОТ"}, {kind:"direction", id:"e", name:"Пусто"}];
  const hidden = {...second, confidence:"none"};
  const items = [...directions, topic, hidden, {...topic, id:"r", kind:"decision"}];
  assert.deepEqual(referenceChoices(items, topic.id), [{name:"КОТ", id:"d", targets:[hidden]}]);
});

const source = {id:"r", kind:"decision", direction_id:"d", name:"План 1.2", amount:"-12.345678"};
const decisions = [
  {kind:"direction", id:"d", name:"КОТ"}, {kind:"direction", id:"e", name:"Отдел А.Б"},
  {...topic, name:source.name}, source, {...source, id:"r2", direction_id:"e", amount:"0.000001"},
];

test("decision picker limits choices to other decisions; notes use direction and full name", () => {
  assert.deepEqual(referenceChoices(decisions, "r2", "decision"), [{name:"КОТ", id:"d", targets:[source]}]);
  const line = "Minus decision: КОТ.План 1.2";
  const note = appendNoteRule("Описание", line, 10000);
  assert.equal(decisionReference(note, decisions, "r2").amount, "12.345678");
  assert.equal(decisionReference("minus decision: отдел а.б. План 1.2", decisions, "r").amount, "-0.000001");
  assert.equal(decisionReference(line, [decisions[0], {...source, amount:"-0.00"}]).amount, "0");
  assert.equal(decisionReference("/* " + line + " */\n// " + line, decisions).amount, undefined);
  assert.equal(decisionReference("Описание", decisions).amount, undefined);
});

test("copying never guesses between missing, self-referencing or ambiguous decisions", () => {
  const line = "Minus decision: КОТ.План 1.2";
  for (const result of [
    decisionReference("Minus decision: КОТ", decisions),
    decisionReference(line, decisions, "r"),
    decisionReference(line, decisions.filter(d => d.id !== "r")),
    decisionReference(line, [...decisions, {...source, id:"r3"}]),
    decisionReference(line + "\nMinus decision: Отдел А.Б.План 1.2", decisions),
  ]) {
    assert.ok(result.error);
    assert.equal(result.amount, undefined);
  }
});

test("TODO is highlighted as a comment without hiding the next rule or decision", () => {
  const note = "  TODO: уточнить сумму /*\n" + link + "\ntodo: ещё";
  const parts = styledNoteParts(note, [{line:2,error:""}]);
  assert.equal(parts.map(p=>p.text).join(""), note);
  assert.deepEqual(parts.filter(p=>p.style==="crm-comment").map(p=>p.text), ["  TODO: уточнить сумму /*","todo: ещё"]);
  assert.equal(parts.find(p=>p.text.startsWith(link)).style, "crm-valid");
  assert.deepEqual(linkedDeals(deals,note), [deals[0]]);
  const line = "Minus decision: КОТ.План 1.2";
  assert.equal(decisionReference("TODO: " + line, decisions).amount, undefined);
  assert.equal(decisionReference("TODO: /*\n" + line, decisions).amount, decisionReference(line, decisions).amount);
});

test("colored rules preserve comments, plain text, blank lines and positions", () => {
  const note = "Заметка\n\n" + link + " /* текст\nещё */\n//не проверять\n- Deal: ошибка";
  const parts = styledNoteParts(note, [{line:3,error:""}, {line:6,error:"Ошибка"}]);
  assert.equal(parts.map(p => p.text).join(""), note);
  assert.equal(parts[0].style, undefined);
  assert.equal(parts.find(p => p.text.startsWith(link)).style, "crm-valid");
  assert.equal(parts.filter(p => p.style === "crm-comment").map(p => p.text).join(""), "/* текст\nещё *///не проверять");
  assert.equal(parts.at(-1).style, "crm-invalid");
});

test("comment highlighting preserves URLs, text, inline and multi-line comments", () => {
  const block = "/*\n" + deals[1].url + "\n*/";
  const note = " // /* отключено\n" + block + "\n" + link + " /* текст *//**/";
  const parts = noteParts(note);
  assert.equal(parts.map(part => part.text).join(""), note);
  assert.deepEqual(parts.filter(part => part.comment).map(part => part.text),
    [" // /* отключено", block, "/* текст */", "/**/"]);
  assert.deepEqual(linkedDeals(deals, note), [deals[0]]);
  assert.equal(withDealLinks({...topic,note}, deals).note, note + "\n" + deals[1].url);
});

test("unfinished block stays commented and cannot swallow a newly appended link", () => {
  const note = "/* незакрытый блок\n" + link;
  assert.deepEqual(linkedDeals(deals, note), []);
  assert.throws(()=>withDealLinks({...topic,note}, deals), /закройте комментарий/);
  assert.deepEqual(linkedDeals(deals, note + "\n*/\n" + link), [deals[0]]);
});

test("oversized groups never truncate notes or save only some links", () => {
  assert.throws(()=>withDealLinks({...topic,note:"a".repeat(11950)},deals), /не помещаются/);
  const many = Array.from({length:400},(_,i)=>({...deals[0],url:link+i}));
  assert.throws(()=>newDealTopic(many), /не помещаются/);
});

test("copy exact amounts including zero, without overwriting on incomplete or empty selections", () => {
  const row = {problems:[], deals:[{}], copy_amount:"1.23456789"};
  assert.equal(copyAmount(row),"1,23456789");
  assert.equal(copyAmount({...row,copy_amount:"0"}),"0");
  assert.equal(copyAmount({...row,deals:[],unlinked_invoice_count:1}),"1,23456789");
  assert.throws(()=>copyAmount({...row,deals:[]}),/нет сделок/);
  assert.throws(()=>copyAmount({...row,problems:["Недоступно"]}),/Недоступно/);
  assert.throws(()=>copyAmount({...row,copy_amount:null}));
});

test("a deferred CRM report cannot supply amounts for a changed saved note or draft", () => {
  const row = {id:topic.id, revision:topic.revision, problems:[], deals:[{}]};
  const report = {year:plan.year,as_of:plan.as_of,rows:[row]};
  const payload = {year:plan.year,as_of:plan.as_of,note:topic.note};
  const edited = {...topic,name:"Другое название",revision:6};
  assert.equal(checkedDeals(report,plan,edited,payload),row);
  const changed = {...payload,note:topic.note+"\n"+link};
  assert.equal(checkedDeals(report,plan,edited,changed),undefined);
  assert.equal(checkedDeals(report,plan,{...edited,note:changed.note},changed),undefined);
  assert.equal(checkedDeals(report,plan,edited,{...payload,year:2028}),undefined);
  assert.equal(checkedDeals(report,plan,edited,{...payload,as_of:"2026-12-18"}),undefined);
});

test("append one active CRM link without changing the amount, existing rules or other fields", () => {
  const note = [data.note, "//" + link, "- " + link, "Комментарий"].join("\n");
  assert.deepEqual(withDealLinks({...topic,note}, [deals[0]]), {...data, note:note + "\n" + link});
  assert.equal(withDealLinks({...topic,note:""}, [deals[0]]).note, link);
  assert.throws(()=>withDealLinks({...topic,note:link + "\n" + note}, [deals[0]]), /уже есть/);
  assert.throws(()=>withDealLinks({...topic,note:link.slice(0,-1)}, [deals[0]]), /уже есть/);
});

test("reuse the check for edits unrelated to amounts or notes, including confidence and direction", () => {
  const edited = {...topic, revision:6, name:"Новое", direction_id:"x", expected_date:"2028-02-13",
    attention:false, confidence:"none"};
  assert.ok(sameCrmInputs(plan, {...plan, items:[{...second,amount:"2.000"}, edited, {kind:"decision"}]}));
  assert.ok(sameCrmInputs({...plan, items:[{...topic,note:"a\r\nb"}]},
    {...plan, items:[{...topic,note:"a\nb"}]}));
});

test("active Deal references make topic names, moves and direction names part of the CRM check", () => {
  const direction = {kind:"direction",id:"d",name:"КОТ"};
  const rule = {...second,note:"/* текст */ - Deal: КОТ.Поставка"};
  const source = {...plan,items:[direction,topic,rule]};
  assert.ok(sameCrmInputs(source,{...source,items:[direction,{...topic,confidence:"low"},rule]}));
  for (const changes of [{name:"Поставка 2"},{direction_id:"x"}]) {
    assert.equal(sameCrmInputs(source,{...plan,items:[direction,{...topic,...changes},rule]}),false);
  }
  const renamed = {...direction,name:"Новое"};
  assert.equal(sameCrmInputs(source,{...plan,items:[renamed,topic,rule]}),false);
  const disabled = {...rule,note:"// - Deal: КОТ.Поставка\n/* - Deal: КОТ.Поставка */"};
  assert.ok(sameCrmInputs({...plan,items:[direction,topic,disabled]},{...plan,items:[renamed,topic,disabled]}));
  const row = {id:topic.id, revision:topic.revision, problems:[], deals:[]};
  const report = {year:plan.year,as_of:plan.as_of,rows:[row]};
  const draft = {year:plan.year,as_of:plan.as_of,note:topic.note,name:topic.name,direction_id:topic.direction_id};
  assert.equal(checkedDeals(report,source,topic,draft),row);
  assert.equal(checkedDeals(report,source,topic,{...draft,name:"Другое"}),undefined);
  assert.equal(checkedDeals(report,source,topic,{...draft,direction_id:"x"}),undefined);
});

test("new checks for changed amounts, links, topic membership or business date", () => {
  for (const items of [
    [topic], [topic, second, {...topic,id:"new"}], [topic,{...second,id:"new"}],
    [topic,{...second,amount:"2.00000001"}], [{...topic,...withDealLinks(topic, deals)},second],
  ]) assert.equal(sameCrmInputs(plan,{...plan,items}),false);
  assert.equal(sameCrmInputs(plan,{...plan,year:2028}),false);
  assert.equal(sameCrmInputs(plan,{...plan,as_of:"2026-12-20"}),false);
  assert.equal(sameCrmInputs(null,plan),false);
});

test("refilter retained results and update labels in both variance and duplicate rows", () => {
  const report = {rows:[{id:"t",crm_amount:8},{id:"u",crm_amount:7}],
    duplicate_pairs:[{topics:[topic,second],deals:[{id:10}]}]};
  const moved = {...topic,name:"Новое",direction_id:"d2"};
  const model = {directions:[{events:[moved, {kind:"decision"}, {...topic,id:"no-crm"}]}]};
  const filtered = visibleCrmReport(report,model);
  assert.deepEqual(filtered.rows,[{id:"t",name:"Новое",direction_id:"d2",crm_amount:8}]);
  assert.equal(filtered.skipped,1);
  assert.equal(filtered.pairs.length,0);
  model.directions.push({events:[second]});
  const all = visibleCrmReport(report,model);
  assert.equal(all.rows.length,2);
  assert.equal(all.pairs[0].topics[0].name,"Новое");
  assert.equal(all.pairs[0].topics[0].direction_id,"d2");
  assert.equal(all.pairs[0].deals[0].id,10);
});
test("Cost copies signed year totals in millions to the ruble, with comments and Cyrillic C",()=>{
  const items = [{company:true,cost_totals:{duty:-1234567,bonuses:0,premium:-2}}];
  assert.equal(decisionReference("Сost: duty\n// Cost: premium",items).amount,"-1.234567");
  assert.equal(decisionReference("Cost: bonuses",items).amount,"0.000000");
  assert.equal(decisionReference("Cost: duty\nCost: premium\n/* Cost: duty */",items).amount,"-1.234569");
  assert.ok(decisionReference("Cost: duty\nCost: duty",items).error);
  assert.ok(decisionReference("Cost: bonuses\nMinus decision: A.B",items).error);
  assert.ok(decisionReference("Cost: premium",[]).error);
  assert.ok(decisionReference("Cost: anything",items).error);
});
