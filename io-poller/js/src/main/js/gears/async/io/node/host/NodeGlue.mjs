// Imported by `gears.async.io.node.host.NodeGlue`, as a `data:` URL the build makes of this file.

export function putFrom(socket, memory, offset, count) {
  if (socket.writableLength > 0) return -1;
  const chunk = Buffer.allocUnsafe(count);
  chunk.set(new Uint8Array(memory, offset, count));
  socket.write(chunk);
  return count;
}

export function sendFrom(socket, memory, offset, count, port, host, sent) {
  const packet = Buffer.allocUnsafe(count);
  packet.set(new Uint8Array(memory, offset, count));
  if (host === undefined) socket.send(packet, sent);
  else socket.send(packet, port, host, sent);
}

export function put(socket, chunk) {
  socket.write(chunk);
}

export function copyIn(chunk, from, count, memory, offset) {
  let source = chunk;
  if (from !== 0 || count !== chunk.length) source = chunk.subarray(from, from + count);
  new Uint8Array(memory, offset, count).set(source);
}

export function copyOut(memory, offset, count, chunk, at) {
  chunk.set(new Uint8Array(memory, offset, count), at);
}

export function allocate(n) {
  return Buffer.allocUnsafe(n);
}
