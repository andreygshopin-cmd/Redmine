import { BREAKDOWN_SOURCE, SOURCE, TEXT_FIELDS, components, hasBreakdown, normalize, decimal } from "./payroll-model.js";
import {calendarDate} from "./payroll-calendar.js";

class SheetError extends Error {}
const text = new TextDecoder("utf-8", {fatal:true});
const parts = (node, tag) => Array.from(node.getElementsByTagNameNS("*", tag));
const stringValue = node => parts(node, "t").map(t => t.textContent).join("");
const MAX_SIZE = 25 * 1024 * 1024;

const crcTable = Uint32Array.from({ length: 256 }, (_, n) => {
  for (let i = 0; i < 8; i++) n = (n >>> 1) ^ ((n & 1) ? 0xedb88320 : 0);
  return n;
});

export function crc32(data) {
  let checksum = -1;
  for (const byte of data) checksum = (checksum >>> 8) ^ crcTable[(checksum ^ byte) & 255];
  return (checksum ^ -1) >>> 0;
}

function unpack(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
  const u16 = at => view.getUint16(at, true);
  const u32 = at => view.getUint32(at, true);
  let end = bytes.length - 22;
  const min = Math.max(0, end - 65535);
  while (end >= min && (u32(end) !== 0x06054b50 || end + 22 + u16(end+20) !== bytes.length)) end--;
  if (end < min || u16(end+10) > 1024) throw Error();
  const files = new Map();
  let total = 0, pos = u32(end+16);
  for (let i = 0; i < u16(end+10); i++) {
    if (u32(pos) !== 0x02014b50 || (u16(pos+8) & 1)) throw Error();
    const length = u16(pos+28);
    const name = text.decode(bytes.subarray(pos+46, pos+46+length));
    const size = u32(pos+24);
    total += size;
    if (files.has(name) || /vbaProject\.bin$/i.test(name) || total > MAX_SIZE) throw Error();
    files.set(name, { at:u32(pos+42), packed:u32(pos+20), method:u16(pos+10), crc:u32(pos+16), size });
    pos += 46 + length + u16(pos+30) + u16(pos+32);
  }

  return async (name, optional = false) => {
    if (optional && !files.has(name)) return null;
    const {at, packed, method, size, crc} = files.get(name);
    if (u32(at) !== 0x04034b50) throw Error();
    const start = at + 30 + u16(at+26) + u16(at+28);
    if (start + packed > end) throw Error();
    let data = bytes.subarray(start, start+packed);
    if (method === 8) {
      const reader = new Blob([data]).stream().pipeThrough(new DecompressionStream("deflate-raw")).getReader();
      data = new Uint8Array(size);
      let offset = 0;
      for (;;) {
        const {done, value} = await reader.read();
        if (done) break;
        if (offset + value.length > size) {
          await reader.cancel();
          throw Error();
        }
        data.set(value, offset);
        offset += value.length;
      }
      if (offset !== size) throw Error();
    } else if (method !== 0 || data.length !== size) throw Error();
    if (crc32(data) !== crc) throw Error();
    const xml = text.decode(data);
    if (/<!DOCTYPE|<!ENTITY/i.test(xml)) throw Error();
    const doc = new DOMParser().parseFromString(xml, "application/xml");
    if (parts(doc,"parsererror").length) throw Error();
    return doc;
  };
}

function dateValue(value, legacyMac) {
  if (typeof value !== "number") {
    const iso = /^(\d{4})-(\d{2})-(\d{2})/.exec(value);
    return iso ? `${iso[3]}.${iso[2]}.${iso[1]}` : value;
  }
  if (value < 0 || value > 2958465) throw new SheetError("Проверьте даты начала и завершения работы в Excel.");
  const day = Date.UTC(legacyMac ? 1904 : 1899, legacyMac ? 0 : 11, legacyMac ? 1 : 30);
  return new Date(day + Math.floor(value) * 86400000).toISOString().slice(0,10).split("-").reverse().join(".");
}

function cellValue(cell, strings, line) {
  const type = cell.getAttribute("t");
  if (type === "inlineStr") return stringValue(cell);
  const raw = parts(cell, "v")[0]?.textContent;
  if (type === "e" || (raw == null && parts(cell, "f").length)) {
    throw new SheetError(`Строка ${line}. Исправьте ошибку или пересчитайте формулы и сохраните файл в Excel.`);
  }
  if (raw == null || !raw.trim()) return "";
  if (type === "s") {
    if (strings[raw] == null) throw Error();
    return strings[raw];
  }
  if (!type || type === "n") {
    const value = Number(raw);
    if (!Number.isFinite(value)) throw Error();
    return value;
  }
  return raw;
}

const header = value => normalize(value).replace(/^в\s*т\.\s*ч\.\s*/, "в т. ч. ")
  .replace(/ проведено в текущем году$/, " начислено в текущем году")
  .replace(/^бонусы есн(?:\d{2,4})?_год$/, "бонусы есн_год");

export function payrollColumns(cells, grouped = false) {
  const entries = Array.from(cells, ([col,value]) => [col,header(value)]);
  const breakdown = grouped || entries.some(([,label]) => label === "затраты с начала года");
  const columns = new Map();
  for (const [key,label] of breakdown ? BREAKDOWN_SOURCE : SOURCE) {
    const matches = entries.filter(([,value]) => value === header(label));
    if (matches.length !== 1) throw new SheetError("В строке заголовков нужен один столбец «" + label + "».");
    columns.set(matches[0][0], [key,label]);
  }
  return columns;
}

function isTotalsRow(cells) {
  const populated = cells.filter(cell => cell.textContent.trim());
  return populated.length > 0 && populated.every(cell => {
    const formula = parts(cell,"f")[0]?.textContent ?? "";
    return /^\s*SUBTOTAL\s*\(/i.test(formula) || /\[\[#Totals\],\[[^\]]+\]\]\s*\*\s*12\s*$/i.test(formula);
  });
}

function table(sheet, strings, legacyMac) {
  let columns, grouped = false;
  const output = [], names = new Map();
  const data = parts(sheet, "sheetData")[0];
  const lines = parts(data, "row");
  if (lines.length > 5004) throw new SheetError("На листе больше 5 000 строк. Уберите пустые строки и повторите загрузку.");
  for (const [index, row] of lines.entries()) {
    const line = Number(row.getAttribute("r")) || index + 1;
    // The sample has a SUBTOTAL row, an annualized table total and trailing blank rows.
    const rowCells = parts(row,"c");
    if (columns && isTotalsRow(rowCells)) continue;
    const cells = new Map();
    for (const cell of rowCells) {
      const col = /^([A-Z]+)\d+$/.exec(cell.getAttribute("r"))?.[1];
      if (!col || cells.has(col)) throw Error();
      if (columns && !columns.has(col)) continue;
      const value = cellValue(cell, strings, line);
      if (String(value).trim()) cells.set(col, value);
    }
    if (!cells.size) continue;
    if (!columns) {
      if (!grouped && [...cells.values()].some(value => header(value) === "затраты на зарплату")) {
        grouped = true;
        continue;
      }
      columns = payrollColumns(cells,grouped);
      continue;
    }
    const result = {};
    for (const [col,[key,label]] of columns) {
      const value = cells.get(col) ?? "";
      if (key === "start" || key === "end") result[key] = dateValue(value, legacyMac);
      else if (TEXT_FIELDS.has(key)) result[key] = String(value).trim();
      else {
        result[key] = decimal(value);
        if (Number.isNaN(result[key])) throw new SheetError(`Строка ${line}. В поле «${label}» должно быть число.`);
      }
    }
    if (!result.name) throw new SheetError(`Строка ${line}. Заполните ФИО сотрудника.`);
    if (output.length >= 5000) throw new SheetError("На листе больше 5 000 сотрудников.");
    if (hasBreakdown(result)) {
      for (const {paid,actual,deferred,label} of components) {
        if (result[paid] == null && (result[actual] != null || result[deferred] != null)) {
          throw new SheetError("Строка " + line + ". " + label + ": укажите затраты с начала года.");
        }
        if (result[paid] != null && result[actual] == null) {
          throw new SheetError("Строка " + line + ". " + label + ": укажите сумму, начисленную в текущем году.");
        }
      }
    }
    const start = calendarDate(result.start), end = calendarDate(result.end);
    if (Number.isNaN(start) || Number.isNaN(end) || (start != null && end != null && start > end)) {
      throw new SheetError("Строка " + line + ". Проверьте даты начала и завершения работы. Формат ДД.ММ.ГГГГ.");
    }
    if (result.rate < 0) throw new SheetError("Строка " + line + ". Ставка не может быть отрицательной.");
    const id = normalize(result.name);
    if (names.has(id)) throw new SheetError(`Одинаковые ФИО в строках ${names.get(id)} и ${line}. Уточните имена перед загрузкой.`);
    names.set(id,line);
    output.push(result);
  }
  if (!output.length) throw new SheetError("В первом видимом листе нет данных о сотрудниках.");
  return output;
}

export const projectPair = ({product,project}) => JSON.stringify([normalize(product),normalize(project)]);

function projectCenters(sheet, strings) {
  const lines = parts(parts(sheet,"sheetData")[0], "row");
  if (lines.length > 5001) throw new SheetError("На листе больше 5 000 строк данных.");
  const items = new Map();
  let columns;
  for (const [index,row] of lines.entries()) {
    const line = Number(row.getAttribute("r")) || index + 1;
    const values = new Map();
    for (const cell of parts(row,"c")) {
      const col = /^([A-Z]+)\d+$/.exec(cell.getAttribute("r"))?.[1];
      if (!col || (columns && !columns.includes(col))) continue;
      const value = String(cellValue(cell,strings,line)).trim();
      if (value) values.set(col,value);
    }
    if (!values.size) continue;
    if (!columns) {
      const headers = new Map([...values].map(([col,label])=>[normalize(label),col]));
      columns = [headers.get("проект"),headers.get("центр затрат для проекта") ?? headers.get("центр затрат")];
      if (columns.includes(undefined)) throw new SheetError("Нужны заголовки «Проект» и «Центр затрат для проекта».");
      columns.push(headers.get("продукт"));
      continue;
    }
    const [project,center,product] = columns.map(col=>values.get(col));
    if (columns[2] && (!product || product.length > 255)) {
      throw new SheetError(`Строка ${line}: заполните продукт (до 255 символов). Для проекта без продукта укажите [отсутствует].`);
    }
    if (!project || !center || project.length > 255 || center.length > 255) {
      throw new SheetError(`Строка ${line}: заполните проект и центр затрат (до 255 символов).`);
    }
    const key = projectPair({product,project});
    if (items.has(key) && normalize(items.get(key).center) !== normalize(center)) {
      throw new SheetError(`Строка ${line}: для проекта «${project}» указаны разные центры затрат.`);
    }
    items.set(key,{product,project,center});
  }
  if (!items.size) throw new SheetError("В таблице нет привязок для импорта.");
  return [...items.values()];
}

export const readProjectCenters = file => readWorkbook(file, projectCenters);

export function payrollImportFiles(files, year) {
  const byMonth = new Map();
  for (const file of files) {
    // Both the supplied YearModel files and downloaded templates end in month_year.
    const match = file.name.match(/(?:^|[^\d])(\d{1,2})[_. -]+(\d{4})(?:\s*\(\d+\))?\.xlsx$/i);
    const month = Number(match?.[1]);
    if (!(month >= 1 && month <= 12)) {
      throw Error("Не удалось определить месяц и год в имени «" + file.name + "». Пример: YearModel_1_" + year + ".xlsx.");
    }
    if (Number(match[2]) !== year) {
      throw Error("В имени «" + file.name + "» указан " + match[2] + " год, а на форме выбран " + year + ".");
    }
    if (byMonth.has(month)) {
      throw Error("За один месяц выбраны два файла: «" + byMonth.get(month).name + "» и «" + file.name + "». Оставьте один.");
    }
    byMonth.set(month, file);
  }
  return [...byMonth].sort(([a],[b]) => a - b).map(([month,file]) => ({month,file}));
}

export async function readWorkbook(file, parse = table) {
  if (!/\.xlsx$/i.test(file.name) || file.size > 5 * 1024 * 1024) throw Error("Выберите файл .xlsx до 5 МБ.");
  try {
    const xml = unpack(new Uint8Array(await file.arrayBuffer()));
    const book = await xml("xl/workbook.xml");
    const sheet = parts(book,"sheet").find(s => !s.getAttribute("state") || s.getAttribute("state") === "visible");
    if (!sheet) throw new SheetError("Нет видимых листов в книге.");
    const id = sheet.getAttribute("r:id") || Array.from(sheet.attributes).find(a => a.localName === "id")?.value;
    const links = await xml("xl/_rels/workbook.xml.rels");
    const rel = parts(links,"Relationship").find(r => r.getAttribute("Id") === id);
    if (!rel || rel.getAttribute("TargetMode") === "External") throw Error();
    const target = rel.getAttribute("Target");
    const path = target.startsWith("/") ? target.slice(1) : "xl/" + target;
    if (!/^xl\/worksheets\/[^/]+\.xml$/i.test(path)) throw Error();
    const shared = await xml("xl/sharedStrings.xml", true);
    const strings = shared ? parts(shared, "si").map(stringValue) : [];
    const legacyMac = ["1","true"].includes(parts(book,"workbookPr")[0]?.getAttribute("date1904"));
    return parse(await xml(path), strings, legacyMac);
  } catch (error) {
    if (error instanceof SheetError) throw error;
    throw Error("Не удалось прочитать книгу. Сохраните её в формате .xlsx без пароля и макросов и повторите загрузку в современном браузере.");
  }
}
