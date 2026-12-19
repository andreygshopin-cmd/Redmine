import assert from "node:assert/strict";
import test from "node:test";
import {checkedDeals, copyAmount, sameCrmInputs, visibleCrmReport, withDealLink} from "../src/redmine/static/year-model-crm.js";

const link = "https://crm.example.org/crm/deal/details/10/";
const data = {name:"Поставка", direction_id:"d", amount:"2.00000001", confidence:"high",
  expected_date:"2027-01-21", date_precision:"day", attention:true, note:"CRM: Продукты = Тест"};
const topic = {...data, id:"t", revision:5, kind:"topic"};
const second = {...topic, id:"u", name:"Поддержка", amount:"2.0"};
const plan = {year:2027, as_of:"2026-12-19", items:[topic,second]};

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
  const report = {year:plan.year,rows:[row]};
  const payload = {year:plan.year,note:topic.note};
  const edited = {...topic,name:"Другое название",revision:6};
  assert.equal(checkedDeals(report,plan,edited,payload),row);
  const changed = {...payload,note:topic.note+"\n"+link};
  assert.equal(checkedDeals(report,plan,edited,changed),undefined);
  assert.equal(checkedDeals(report,plan,{...edited,note:changed.note},changed),undefined);
  assert.equal(checkedDeals(report,plan,edited,{...payload,year:2028}),undefined);
});

test("append one active CRM link without changing the amount, existing rules or other fields", () => {
  const note = [data.note, "//" + link, "- " + link, "Комментарий"].join("\n");
  assert.deepEqual(withDealLink({...topic,note}, link), {...data, note:note + "\n" + link});
  assert.equal(withDealLink({...topic,note:""}, link).note, link);
  assert.throws(()=>withDealLink({...topic,note:link + "\n" + note}, link), /уже есть/);
  assert.throws(()=>withDealLink({...topic,note:link.slice(0,-1)}, link), /уже есть/);
});

test("reuse the check for edits unrelated to amounts or notes, including confidence and direction", () => {
  const edited = {...topic, revision:6, name:"Новое", direction_id:"x", expected_date:"2028-02-13",
    attention:false, confidence:"none"};
  assert.ok(sameCrmInputs(plan, {...plan, items:[{...second,amount:"2.000"}, edited, {kind:"decision"}]}));
  assert.ok(sameCrmInputs({...plan, items:[{...topic,note:"a\r\nb"}]},
    {...plan, items:[{...topic,note:"a\nb"}]}));
});

test("new checks for changed amounts, links, topic membership or business date", () => {
  for (const items of [
    [topic], [topic, second, {...topic,id:"new"}], [topic,{...second,id:"new"}],
    [topic,{...second,amount:"2.00000001"}], [{...topic,...withDealLink(topic,link)},second],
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
