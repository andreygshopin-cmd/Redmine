import {CENTER_COLUMNS, centerReport, overviewReport, ROLE_LABELS, staffReport} from "./payroll-report.js";
import {BREAKDOWN_SOURCE, components} from "./payroll-model.js";
import {crc32} from "./payroll-xlsx.js";

const xml = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>';
const main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const pkg = "http://schemas.openxmlformats.org/package/2006/relationships";
const mime = "application/vnd.openxmlformats-officedocument.spreadsheetml";

// A small ZIP with stored entries keeps all processing local, without loading
// external scripts or sending employee information to an export endpoint.
function archive(files) {
  const encoder = new TextEncoder();
  const content = [], directory = [];
  let offset = 0, directorySize = 0;
  for (const [path,source] of Object.entries(files)) {
    const name = encoder.encode(path), bytes = encoder.encode(xml + source);
    const local = new DataView(new ArrayBuffer(30));
    local.setUint32(0,0x04034b50,true);
    local.setUint16(4,20,true);
    local.setUint16(12,33,true); // DOS date, 1980-01-01
    local.setUint32(14,crc32(bytes),true);
    local.setUint32(18,bytes.length,true);
    local.setUint32(22,bytes.length,true);
    local.setUint16(26,name.length,true);
    const entry = new DataView(new ArrayBuffer(46));
    entry.setUint32(0,0x02014b50,true);
    entry.setUint16(4,20,true);
    new Uint8Array(entry.buffer,6,26).set(new Uint8Array(local.buffer,4,26));
    entry.setUint32(42,offset,true);
    content.push(local.buffer,name,bytes);
    directory.push(entry.buffer,name);
    offset += local.byteLength + name.length + bytes.length;
    directorySize += entry.byteLength + name.length;
  }
  const end = new DataView(new ArrayBuffer(22));
  end.setUint32(0,0x06054b50,true);
  end.setUint16(8,Object.keys(files).length,true);
  end.setUint16(10,Object.keys(files).length,true);
  end.setUint32(12,directorySize,true);
  end.setUint32(16,offset,true);
  return new Blob([...content,...directory,end.buffer], {type:mime + ".sheet"});
}

function escape(value) {
  return String(value).replace(/[\x00-\x08\x0B\x0C\x0E-\x1F\uFFFE\uFFFF]/g,"")
    .replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;");
}

function column(index) {
  let name = "";
  for (let n=index+1; n>0; n=Math.floor((n-1)/26)) name = String.fromCharCode(65+(n-1)%26) + name;
  return name;
}

// Only program-defined formulas are written as formulas. All imported strings,
// including names beginning with '=', are literal inline strings.
function cell(i,row,value,style=0,formula="") {
  const start = `<c r="${column(i)}${row}" s="${style}"`;
  if (value == null || value === "") return start + "/>";
  if (typeof value !== "number") {
    return start + ` t="inlineStr"><is><t xml:space="preserve">${escape(value)}</t></is></c>`;
  }
  if (!Number.isFinite(value)) throw Error("Invalid numeric value");
  return start + ">" + (formula ? `<f>${escape(formula)}</f>` : "") + `<v>${value}</v></c>`;
}

const line = (n,cells,height=21) => `<row r="${n}" ht="${height}" customHeight="1">${cells.join("")}</row>`;
function sheet(widths,rows,merges,frozen,filter="",{pinned=1,gridLines=false,columnStyles=[]}={}) {
  const cols = widths.map((w,i) => {
    const style = columnStyles[i] ? ` style="${columnStyles[i]}"` : "";
    return `<col min="${i+1}" max="${i+1}" width="${w}" customWidth="1"${style}/>`;
  });
  return `<worksheet xmlns="${main}">
    <sheetViews><sheetView workbookViewId="0" showGridLines="${Number(gridLines)}">
      <pane xSplit="${pinned}" ySplit="${frozen}" topLeftCell="${column(pinned)}${frozen+1}" activePane="bottomRight" state="frozen"/>
    </sheetView></sheetViews><cols>${cols.join("")}</cols>
    <sheetData>${rows.join("")}</sheetData>
    ${filter ? `<autoFilter ref="${filter}"/>` : ""}
    <mergeCells count="${merges.length}">${merges.map(ref=>`<mergeCell ref="${ref}"/>`).join("")}</mergeCells>
  </worksheet>`;
}

function styles() {
  const fonts = ["16324A","FFFFFF","17436A","B31E21"].map((rgb,i) =>
    `<font>${i ? "<b/>" : ""}<sz val="11"/><color rgb="FF${rgb}"/><name val="Calibri"/></font>`);
  const fills = ["17436A","E5EFF7","E4F4F1","17625D","FFF3D9","FFE7E5"].map(rgb =>
    `<fill><patternFill patternType="solid"><fgColor rgb="FF${rgb}"/><bgColor indexed="64"/></patternFill></fill>`);
  function xf(fontId,fillId,number=0,align="left",wrap=0) {
    return `<xf numFmtId="${number}" fontId="${fontId}" fillId="${fillId}" borderId="1" xfId="0" applyNumberFormat="1" applyFont="1" applyFill="1" applyBorder="1" applyAlignment="1"><alignment horizontal="${align}" vertical="center" wrapText="${wrap}"/></xf>`;
  }
  const formats = [xf(0,0),xf(1,2,0,"center"),xf(2,3,0,"center",1),xf(0,0,164,"right"),
    xf(2,4,164,"right"),xf(1,5,164,"right"),xf(2,3),xf(0,6,164,"right"),xf(0,0,0,"right"),xf(1,5),
    xf(0,0,166,"right"),xf(1,5,165,"right"),xf(1,5,166,"right"),xf(0,0,167,"center"),
    xf(3,7,0,"center"),xf(3,7,164,"right")];
  return `<styleSheet xmlns="${main}">
    <numFmts count="4"><numFmt numFmtId="164" formatCode="#,##0.00;-#,##0.00;0.00"/><numFmt numFmtId="165" formatCode="0.000"/><numFmt numFmtId="166" formatCode="0.0"/><numFmt numFmtId="167" formatCode="dd.mm.yyyy"/></numFmts>
    <fonts count="${fonts.length}">${fonts.join("")}</fonts>
    <fills count="${fills.length+2}"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill>${fills.join("")}</fills>
    <borders count="2"><border/><border><bottom style="thin"><color rgb="FFD5E4EB"/></bottom></border></borders>
    <cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
    <cellXfs count="${formats.length}">${formats.join("")}</cellXfs>
    <cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>
  </styleSheet>`;
}

function staffSheet(report, costCols) {
  const {groups,columns,rows,totals,departments} = report;
  const titles = [], merges = [];
  let index = 0;
  for (const group of groups) {
    titles.push(cell(index,1,String(group.title),1));
    if (group.fields.length > 1) merges.push(`${column(index)}1:${column(index+group.fields.length-1)}1`);
    index += group.fields.length;
  }
  const widths = {name:37,redmine:34,position:38,center:30,role:30,rate:12,office:14,annual:23};
  const data = [line(1,titles,26),line(2,columns.map(({label},i)=>cell(i,2,label,2)),65)];
  for (const [r,values] of rows.entries()) {
    const n = r+3;
    data.push(line(n,values.map((value,i) => {
      const {key,month,component} = columns[i];
      if (key === "name" && departments[r]) return cell(i,n,value,6);
      if (key === "annual") return cell(i,n,value,4,`SUM(${costCols[component].map(c=>c+n).join(",")})`);
      if (key === "hourly") {
        const monthly = column(columns.findIndex(c=>c.month===month && c.key==="monthly"));
        return cell(i,n,value,3,`${monthly}${n}/'Сводка'!${column(month+1)}$3`);
      }
      const style = costCols[key] ? 4 : key === "rate" ? 8 : typeof value === "number" ? 3 : 0;
      return cell(i,n,value,style);
    })));
  }
  data.push(line(rows.length+3,totals.map((v,i)=> cell(i,rows.length+3,v,!i ? 9 : columns[i].key === "rate" ? 11 : 5,
    `SUM(${column(i)}3:${column(i)}${rows.length+2})`)),25));
  return sheet(columns.map(({key})=>widths[key] ?? 19),data,merges,2,
    rows.length ? `A2:${column(columns.length-1)}${rows.length+2}` : "");
}

function summarySheet(report, year, costCols, totalRow) {
  const lines = [
    line(1,[cell(0,1,`Зарплаты и накладные · ${year} год · ₽`,1)],28),
    line(2,["Период",...report.titles].map((title,i)=>cell(i,2,String(title),2)),25),
  ];
  for (const [index,{key,label,values}] of report.rows.entries()) {
    const n = index+3;
    const cells = values.map((value,j) => {
      const i = j+1, last = i === values.length, col = column(i);
      if (key === "source") return cell(i,n,value,report.zeroSalary[j] ? 14 : 0);
      let formula = "";
      if (last) formula = `SUM(B${n}:O${n})`;
      else if (key === "combined") formula = `SUM(${col}5:${col}${n-1})`;
      else if (costCols[key]) formula = `'Сотрудники'!${costCols[key][j]}${totalRow}`;
      const style = key === "combined" ? 5 : last ? 4 : key === "overhead" ? 7 : key === "hours" ? 8 : 3;
      return cell(i,n,value,key === "cost" && report.zeroSalary[j] ? 15 : style,formula);
    });
    lines.push(line(n,[cell(0,n,label,key === "combined" ? 9 : 6),...cells],23));
  }
  return sheet([25,...Array(14).fill(18),22],lines,["A1:P1"],2);
}

function centersSheet({titles,annualTitle,transferTitle,roles,rows,totals,unallocated,overhead,shares},year,standalone=false) {
  const {annual,next,salary} = CENTER_COLUMNS;
  const top = [cell(0,1,`Затраты на зарплату · ${year} год, ₽`,1),
    cell(annual,1,annualTitle,1),cell(next,1,transferTitle,1)];
  const labels = [...titles], widths = [25.2,...Array(13).fill(18),24,16.8,23,18,18,18,18];
  const merges = [`A1:${column(annual-1)}1`,`${column(annual)}1:${column(next-1)}1`,`${column(next)}1:${column(salary)}1`];
  for (const role of roles) {
    const first = labels.length;
    top.push(cell(first,1,`Роль на проекте · ${role}`,1));
    labels.push(...ROLE_LABELS);
    merges.push(`${column(first)}1:${column(labels.length-1)}1`);
    widths.push(21,22,22);
  }
  const lines = [line(1,top,27),line(2,labels.map((v,i)=>cell(i,2,v,2)),36)];
  // Use only aggregate weights from the monthly flags in both workbooks.
  // Each center's share of all salary plus overhead equals its direct salary
  // plus its share of flagged salary and overhead.
  const overheadTerm = standalone ? `(${overhead})` : "SUM('Сводка'!$C$6:$N$6)";
  const annualTotal = `SUM($O$3:$O$${rows.length+2})+${overheadTerm}`;
  for (const [r,values] of [...rows,totals].entries()) {
    const n = r+3, last = r === rows.length;
    lines.push(line(n,values.map((value,i) => {
      if (!i) return cell(i,n,value,last ? 9 : 6);
      const metric = i < titles.length ? -1 : (i-titles.length) % ROLE_LABELS.length;
      let formula = "";
      if (i === CENTER_COLUMNS.annual) formula = `SUM(C${n}:N${n})`;
      else if (i === salary) formula = `SUM(B${n},${column(annual)}${n},${column(next)}${n})`;
      else if (i === CENTER_COLUMNS.allocated && !last && shares[r] != null) {
        formula = `(${shares[r]})*(${annualTotal})`;
      }
      // The pooled median cannot be computed by adding center medians.
      else if (last && metric !== 1 && rows.length) formula = `SUM(${column(i)}3:${column(i)}${n-1})`;
      const salaryTotal = i === annual || i === CENTER_COLUMNS.allocated || i === salary;
      const style = metric === 2 ? (last ? 12 : 10) : last ? 5 : salaryTotal ? 4 : 3;
      return cell(i,n,value,style,formula);
    }),last ? 25 : 21));
  }
  if (unallocated) {
    const n = rows.length+4;
    merges.push(`A${n}:O${n}`);
    lines.push(line(n,[cell(0,n,"Не распределено из-за нулевой суммы зарплат без АХЧ",6),cell(CENTER_COLUMNS.allocated,n,unallocated,7)]));
  }
  return sheet(widths,lines,merges,2);
}

export function payrollTemplate() {
  const fields = [["number","#"],...BREAKDOWN_SOURCE];
  const titles = {cost:"Затраты на зарплату",extraCost:"Затраты на дежурства",
    bonusCost:"Затраты на бонусы",premiumCost:"Затраты на премии"};
  const widths = {number:7,name:36,redmine:25,start:17,end:19,position:45,rate:12,office:16,center:22,role:24};
  const groups = [], merges = [];
  const amounts = new Set(["monthly"]);
  for (const {key,paid,actual,deferred} of components) {
    const first = fields.findIndex(([field])=>field === paid);
    const last = fields.findIndex(([field])=>field === deferred);
    groups.push(cell(first,1,titles[key],1));
    merges.push(`${column(first)}1:${column(last)}1`);
    for (const field of [paid,actual,deferred]) amounts.add(field);
  }
  const columnStyles = fields.map(([key])=>key==="start" || key==="end" ? 13 : amounts.has(key) ? 3 : 0);
  const rows = [
    line(1,groups,28),
    line(2,fields.map(([,label],i)=>cell(i,2,label,2)),72),
    line(3,columnStyles.map((style,i)=>cell(i,3,null,style))),
  ];
  const template = sheet(fields.map(([key])=>widths[key] ?? 22),rows,merges,2,
    `A2:${column(fields.length-1)}3`,{pinned:2,gridLines:true,columnStyles});
  return workbook([["Сотрудники",template]]);
}

export function centersWorkbook(model,year) {
  return workbook([["Центры затрат",centersSheet(centerReport(model,year),year,true)]]);
}

export function payrollWorkbook(model,year,selected) {
  const staff = staffReport(model.people,year,selected,true);
  const costCols = {};
  staff.columns.forEach(({key,component},i) => {
    if (key === "previous") costCols[component] = [];
    if (costCols[component] && (key === "previous" || key === "next" || key === component)) {
      costCols[component].push(column(i));
    }
  });
  return workbook([
    ["Сводка",summarySheet(overviewReport(model,year),year,costCols,staff.rows.length+3)],
    ["Сотрудники",staffSheet(staff,costCols)],
    ["Центры затрат",centersSheet(centerReport(model,year),year)],
  ]);
}

function workbook(sheets) {
  const paths = sheets.map((_,i)=>`worksheets/sheet${i+1}.xml`);
  const relationships = items => `<Relationships xmlns="${pkg}">${items.map(([type,target],i) =>
    `<Relationship Id="rId${i+1}" Type="${rel}/${type}" Target="${target}"/>`).join("")}</Relationships>`;
  return archive({
    "[Content_Types].xml":`<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
      <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
      <Default Extension="xml" ContentType="application/xml"/>
      <Override PartName="/xl/workbook.xml" ContentType="${mime}.sheet.main+xml"/>
      <Override PartName="/xl/styles.xml" ContentType="${mime}.styles+xml"/>
      ${paths.map(path=>`<Override PartName="/xl/${path}" ContentType="${mime}.worksheet+xml"/>`).join("")}
    </Types>`,
    "_rels/.rels":relationships([["officeDocument","xl/workbook.xml"]]),
    "xl/workbook.xml":`<workbook xmlns="${main}" xmlns:r="${rel}"><sheets>
      ${sheets.map(([name],i)=>`<sheet name="${name}" sheetId="${i+1}" r:id="rId${i+1}"/>`).join("")}
    </sheets><calcPr calcId="191029" fullCalcOnLoad="1"/></workbook>`,
    "xl/_rels/workbook.xml.rels":relationships([...paths.map(path=>["worksheet",path]),["styles","styles.xml"]]),
    "xl/styles.xml":styles(),
    ...Object.fromEntries(sheets.map(([,source],i)=>["xl/"+paths[i],source])),
  });
}
