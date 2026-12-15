import { SOURCE, TEXT_FIELDS, normalize, decimal } from "./payroll-model.js";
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

const header = value => normalize(value).replace(/^бонусы есн(?:\d{2,4})?_год$/, "бонусы есн_год");
function table(sheet, strings, legacyMac) {
  let columns;
  const output = [], names = new Map();
  const data = parts(sheet, "sheetData")[0];
  const lines = parts(data, "row");
  if (lines.length > 5001) throw new SheetError("На листе больше 5 000 строк. Уберите пустые строки и повторите загрузку.");
  for (const [index, row] of lines.entries()) {
    const line = Number(row.getAttribute("r")) || index + 1;
    // An Excel table footer can consist solely of SUBTOTAL formulas with
    // cached values. It is not a payroll row, even when the totals are zero.
    const rowCells = parts(row,"c");
    if (columns && index === lines.length-1) {
      const populated = rowCells.filter(cell => cell.textContent.trim());
      if (populated.length && populated.every(cell =>
        /^\s*SUBTOTAL\s*\(/i.test(parts(cell,"f")[0]?.textContent ?? ""))) continue;
    }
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
      columns = new Map();
      for (const [key,label] of SOURCE) {
        const matches = [...cells].filter(([,value]) => header(value) === header(label));
        if (matches.length !== 1) throw new SheetError(`В первой строке нужен один столбец «${label}».`);
        columns.set(matches[0][0], [key,label]);
      }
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

export async function readWorkbook(file) {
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
    return table(await xml(path), strings, legacyMac);
  } catch (error) {
    if (error instanceof SheetError) throw error;
    throw Error("Не удалось прочитать книгу. Сохраните её в формате .xlsx без пароля и макросов и повторите загрузку в современном браузере.");
  }
}
