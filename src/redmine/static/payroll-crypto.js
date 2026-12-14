const encoder = new TextEncoder();
const format = "sms-cfo-key-v1";

function encode(bytes) {
  let binary = "";
  for (let i = 0; i < bytes.length; i += 8192) {
    binary += String.fromCharCode(...bytes.subarray(i, i + 8192));
  }
  return btoa(binary);
}

function decode(text) {
  const binary = atob(text), bytes = new Uint8Array(binary.length);
  for (let i = 0; i < bytes.length; ++i) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

export function newKeyFile() {
  const bytes = crypto.getRandomValues(new Uint8Array(32));
  const file = JSON.stringify({ format, key: encode(bytes) });
  bytes.fill(0);
  return file;
}

export async function readKeyFile(text) {
  const data = JSON.parse(text);
  if (data.format !== format || typeof data.key !== "string") throw Error();
  const bytes = decode(data.key);
  if (bytes.length !== 32) throw Error();
  try {
    const id = encode(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)));
    const key = await crypto.subtle.importKey("raw", bytes, "AES-KW", false, ["wrapKey", "unwrapKey"]);
    return { id, key };
  } finally {
    bytes.fill(0);
  }
}

function params(iv, owner, year, revision, periods, period) {
  const binding = ["sms-pay-v1", owner, year, revision, periods, period];
  return { name: "AES-GCM", iv, additionalData: encoder.encode(JSON.stringify(binding)), tagLength: 128 };
}

export async function protect(slots, master, owner, year, revision) {
  const periods = Object.keys(slots).sort();
  const months = {};
  for (const period of periods) {
    const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, true, ["encrypt"]);
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const data = encoder.encode(JSON.stringify(slots[period]));
    try {
      const sealed = await crypto.subtle.encrypt(params(iv, owner, year, revision, periods, period), key, data);
      const wrapped = await crypto.subtle.wrapKey("raw", key, master.key, "AES-KW");
      months[period] = { iv: encode(iv), wrappedKey: encode(new Uint8Array(wrapped)),
        ciphertext: encode(new Uint8Array(sealed)) };
    } finally {
      data.fill(0);
    }
  }
  return months;
}

export async function reveal({months, owner, year, revision, keyId}, master) {
  if (keyId && keyId !== master.id) throw Error();
  const periods = Object.keys(months).sort();
  const slots = {};
  for (const period of periods) {
    const { iv, wrappedKey, ciphertext } = months[period];
    const key = await crypto.subtle.unwrapKey("raw", decode(wrappedKey), master.key, "AES-KW",
      { name: "AES-GCM", length: 256 }, false, ["decrypt"]);
    const data = new Uint8Array(await crypto.subtle.decrypt(
      params(decode(iv), owner, year, revision, periods, period), key, decode(ciphertext)));
    try {
      slots[period] = JSON.parse(new TextDecoder("utf-8", {fatal:true}).decode(data));
    } finally {
      data.fill(0);
    }
  }
  return slots;
}
