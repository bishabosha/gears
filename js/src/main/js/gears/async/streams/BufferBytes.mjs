// Imported by `gears.async.streams.BufferBytesGlue`, as a `data:` URL the build makes of this file.

const scratch = new ArrayBuffer(32);
const words = new DataView(scratch);
const wordBytes = new Uint8Array(scratch);
const NodeBuffer = globalThis.Buffer;

export function view(memory, offset, count) {
  return new Uint8Array(memory, offset, count);
}

export function pour(chunk, at, count, a, b, c, d, e, f, g, h) {
  words.setInt32(0, a, true);
  words.setInt32(4, b, true);
  words.setInt32(8, c, true);
  words.setInt32(12, d, true);
  words.setInt32(16, e, true);
  words.setInt32(20, f, true);
  words.setInt32(24, g, true);
  words.setInt32(28, h, true);
  if (count === 32) chunk.set(wordBytes, at);
  else chunk.set(wordBytes.subarray(0, count), at);
}

// Node's own where there is Node, and else by way of 16-bit units, which are this machine's: every machine
// WebAssembly runs on keeps the lower byte first.
export function pairs(memory, offset, count) {
  const even = count - (count & 1);
  if (NodeBuffer) return NodeBuffer.from(memory, offset, even).ucs2Slice(0, even);
  let bytes = new Uint8Array(memory, offset, even);
  if (bytes.byteOffset & 1) bytes = bytes.slice();
  const units = new Uint16Array(bytes.buffer, bytes.byteOffset, even >> 1);
  let text = '';
  for (let i = 0; i < units.length; i += 8192)
    text += String.fromCharCode.apply(null, units.subarray(i, i + 8192));
  return text;
}

export function byteAt(memory, index) {
  return new Uint8Array(memory, index, 1)[0];
}

export function copy(memory, offset, count) {
  return new Uint8Array(memory, offset, count).slice();
}

export function make(count) {
  return new Uint8Array(count);
}
