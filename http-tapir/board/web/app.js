// The board's page: it asks the server's /api as any client does, and is told what happens on the board over a web
// socket, or by server-sent events, as the choice at the top says. Nothing here is specific to the server's platform.
'use strict';

const $ = id => document.getElementById(id);
const board = $('board');
const colors = ['yellow', 'pink', 'blue', 'green', 'orange'];
const notes = new Map(); // by id: {note, element}
let me = null;            // who is signed in, if anyone
let dragging = null;      // the note being dragged, if any
let source = null;        // the web socket or the event source the page is told by
let retry = 500;

// ---- asking the server ------------------------------------------------------------------------------------------

async function ask(method, path, body, headers) {
  const json = body !== undefined && !(body instanceof Blob) && !(body instanceof FormData);
  const response = await fetch('api/' + path, {
    method,
    headers: {...(json ? {'Content-Type': 'application/json'} : {}), ...headers},
    body: json ? JSON.stringify(body) : body,
  });
  if (response.status === 204) return null;
  const text = await response.text();
  let answer = null;
  try { answer = JSON.parse(text); } catch { /* not JSON: an answer of tapir's own, as to what it could not read */ }
  if (!response.ok) throw new Error((answer && answer.message) || text || response.statusText);
  return answer;
}

function toast(message) {
  const toast = $('toast');
  toast.textContent = message;
  toast.hidden = false;
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => (toast.hidden = true), 3500);
}

const trying = action => (...args) => action(...args).catch(failure => toast(failure.message));

// ---- who is signed in -------------------------------------------------------------------------------------------

function signedIn(name) {
  me = name;
  $('signin').hidden = !!name;
  $('signedin').hidden = !name;
  $('me').textContent = name || '';
  document.body.classList.toggle('signed', !!name);
  watch(); // again, as whoever the page now is: those who watch are told who else does
}

$('signin').addEventListener('submit', trying(async event => {
  event.preventDefault();
  const session = await ask('POST', 'login', {name: $('name').value});
  signedIn(session.name); // the token is in a cookie that the page cannot read, and need not
}));

$('signout').addEventListener('click', trying(async () => {
  await ask('POST', 'logout');
  signedIn(null);
}));

// ---- the notes --------------------------------------------------------------------------------------------------

function shade(name) {
  let hash = 0;
  for (const c of name) hash = (hash * 31 + c.codePointAt(0)) % 360;
  return `hsl(${hash} 70% 78%)`;
}

function place(element, x, y) {
  element.style.left = x + 'px';
  element.style.top = y + 'px';
}

function show(note) {
  let entry = notes.get(note.id);
  if (entry && entry.note.version > note.version) return; // an older telling of it, come late
  if (!entry) {
    entry = {element: build(note.id)};
    notes.set(note.id, entry);
    board.append(entry.element);
  }
  entry.note = note;
  const element = entry.element;
  element.className = 'note ' + note.color + (dragging === entry ? ' dragging' : '');
  const text = element.querySelector('.text');
  if (text.contentEditable !== 'true') text.textContent = note.text;
  element.querySelector('.author').textContent = note.author + ' · v' + note.version;
  const pinned = element.querySelector('.pinned');
  pinned.hidden = !note.attachment;
  if (note.attachment) {
    pinned.href = `api/notes/${note.id}/attachment`;
    pinned.textContent = `📎 ${note.attachment.name} (${size(note.attachment.size)})`;
  }
  if (dragging !== entry) place(element, note.x, note.y);
}

function size(bytes) {
  return bytes < 1024 ? bytes + ' B' : bytes < 1 << 20 ? (bytes / 1024).toFixed(1) + ' kB' : (bytes / (1 << 20)).toFixed(1) + ' MB';
}

function build(id) {
  const element = document.createElement('div');
  element.innerHTML =
    '<div class="text"></div><a class="pinned" hidden></a>' +
    '<div class="foot"><span class="author"></span><span class="tools"></span></div>';
  const tools = element.querySelector('.tools');
  for (const color of colors) {
    const dot = document.createElement('button');
    dot.className = 'dot';
    dot.style.background = `var(--${color})`;
    dot.title = color;
    dot.addEventListener('click', trying(() => ask('PATCH', 'notes/' + id, {color})));
    tools.append(dot);
  }
  const clip = document.createElement('button');
  clip.textContent = '📎';
  clip.title = 'Pin a file (sent as a form)';
  clip.addEventListener('click', () => pick(id));
  const gone = document.createElement('button');
  gone.textContent = '✕';
  gone.title = 'Take down';
  gone.addEventListener('click', trying(() => ask('DELETE', 'notes/' + id)));
  tools.append(clip, gone);

  const text = element.querySelector('.text');
  element.addEventListener('dblclick', event => {
    event.stopPropagation();
    if (!me) return toast('Sign in to change a note');
    text.contentEditable = 'true';
    text.focus();
  });
  text.addEventListener('keydown', event => {
    if (event.key === 'Enter' && !event.shiftKey) { event.preventDefault(); text.blur(); }
    if (event.key === 'Escape') { text.textContent = notes.get(id).note.text; text.blur(); }
  });
  text.addEventListener('blur', trying(async () => {
    text.contentEditable = 'false';
    const said = text.textContent.trim();
    const was = notes.get(id);
    if (!was || said === was.note.text) return;
    text.textContent = was.note.text; // until the server says otherwise
    await ask('PATCH', 'notes/' + id, {text: said});
  }));

  // Dragging: the others are told where it is as it goes, over the web socket, and the server where it was put down.
  element.addEventListener('pointerdown', event => {
    if (!me || event.button !== 0 || event.target.closest('button, a') || text.contentEditable === 'true') return;
    const entry = notes.get(id);
    dragging = entry;
    entry.grip = {x: event.clientX - entry.note.x, y: event.clientY - entry.note.y, moved: false};
    element.setPointerCapture(event.pointerId);
  });
  element.addEventListener('pointermove', event => {
    const entry = notes.get(id);
    if (dragging !== entry) return;
    const x = Math.max(0, Math.round(event.clientX - entry.grip.x));
    const y = Math.max(0, Math.round(event.clientY - entry.grip.y));
    if (!entry.grip.moved && Math.abs(x - entry.note.x) + Math.abs(y - entry.note.y) < 4) return;
    entry.grip.moved = true;
    entry.at = {x, y};
    element.classList.add('dragging');
    place(element, x, y);
    saying(id, x, y);
  });
  const dropped = trying(async () => {
    const entry = notes.get(id);
    if (dragging !== entry) return;
    dragging = null;
    element.classList.remove('dragging');
    if (entry.grip.moved) await ask('PATCH', 'notes/' + id, entry.at);
  });
  element.addEventListener('pointerup', dropped);
  element.addEventListener('pointercancel', dropped);

  // A file dropped on it is pinned to it: sent as it is, a stream, which the server writes to a file as it arrives.
  element.addEventListener('dragover', event => { event.preventDefault(); element.classList.add('over'); });
  element.addEventListener('dragleave', () => element.classList.remove('over'));
  element.addEventListener('drop', trying(async event => {
    event.preventDefault();
    element.classList.remove('over');
    const file = event.dataTransfer.files[0];
    if (!file) return;
    if (!me) throw new Error('Sign in to pin a file');
    const query = new URLSearchParams({name: file.name, type: file.type || 'application/octet-stream'});
    toast(`Sending ${file.name}…`);
    await ask('PUT', `notes/${id}/attachment?${query}`, file, {'Content-Type': 'application/octet-stream'});
    toast(`Pinned ${file.name}`);
  }));
  return element;
}

// A file chosen with the paperclip is sent as a form sends one (multipart/form-data).
function pick(id) {
  const input = document.createElement('input');
  input.type = 'file';
  input.addEventListener('change', trying(async () => {
    if (!input.files[0]) return;
    const form = new FormData();
    form.append('file', input.files[0]);
    await ask('POST', `notes/${id}/attachment`, form);
    toast(`Pinned ${input.files[0].name}`);
  }));
  input.click();
}

board.addEventListener('dblclick', trying(async event => {
  if (event.target !== board) return;
  if (!me) throw new Error('Sign in to pin a note');
  const box = board.getBoundingClientRect();
  const x = Math.round(event.clientX - box.left + board.scrollLeft - 95);
  const y = Math.round(event.clientY - box.top + board.scrollTop - 20);
  const color = colors[Math.floor(Math.random() * colors.length)];
  await ask('POST', 'notes', {text: 'A new note', color, x: Math.max(0, x), y: Math.max(0, y)});
}));

// ---- being told what happens ------------------------------------------------------------------------------------

function logged(text) {
  const line = document.createElement('li');
  const time = document.createElement('time');
  time.textContent = new Date().toLocaleTimeString();
  line.append(time, text);
  $('log').prepend(line);
  while ($('log').children.length > 60) $('log').lastChild.remove();
}

function people(names) {
  $('people').replaceChildren(...names.map(name => {
    const person = document.createElement('span');
    person.className = 'person';
    person.style.background = shade(name);
    person.title = name;
    person.textContent = name.slice(0, 2);
    return person;
  }));
}

function told(event) {
  switch (event.kind) {
    case 'snapshot': {
      const there = new Set((event.notes || []).map(note => note.id));
      for (const [id, entry] of notes) if (!there.has(id)) { entry.element.remove(); notes.delete(id); }
      (event.notes || []).forEach(show);
      people(event.people || []);
      break;
    }
    case 'created':
    case 'updated':
      show(event.note);
      notes.get(event.note.id).element.classList.remove('theirs');
      logged(`${event.who} ${event.kind === 'created' ? 'pinned' : 'changed'} note ${event.note.id}`);
      break;
    case 'deleted': {
      const entry = notes.get(event.id);
      if (entry) { entry.element.remove(); notes.delete(event.id); }
      logged(`${event.who} took down note ${event.id}`);
      break;
    }
    case 'moving': {
      const entry = notes.get(event.id);
      if (entry && dragging !== entry) {
        entry.element.classList.add('theirs');
        place(entry.element, event.x || 0, event.y || 0);
      }
      break;
    }
    case 'people':
      people(event.people || []);
      break;
  }
}

function watching(how) {
  const live = $('live');
  live.textContent = how || 'not watching';
  live.className = 'badge ' + (how ? 'on' : 'off');
}

// What the page is dragging is said at most once a frame, and only over a web socket: events come one way.
let pending = null;
function saying(id, x, y) {
  if (!(source instanceof WebSocket) || source.readyState !== WebSocket.OPEN) return;
  if (!pending) requestAnimationFrame(() => {
    if (source instanceof WebSocket && source.readyState === WebSocket.OPEN) source.send(JSON.stringify(pending));
    pending = null;
  });
  pending = {kind: 'moving', id, x, y};
}

function watch() {
  if (source) { source.onclose = source.onerror = null; source.close(); }
  watching(null);
  const again = () => {
    watching(null);
    setTimeout(watch, retry);
    retry = Math.min(retry * 2, 8000);
  };
  if ($('via').value === 'events') {
    const events = source = new EventSource('api/events');
    events.onopen = () => { retry = 500; watching('server-sent events'); };
    for (const kind of ['snapshot', 'created', 'updated', 'deleted', 'moving', 'people'])
      events.addEventListener(kind, event => told(JSON.parse(event.data)));
    events.onerror = () => { events.close(); if (source === events) again(); };
  } else {
    const socket = source = new WebSocket(`${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/api/live`);
    socket.onopen = () => {
      retry = 500;
      watching('web socket' + (socket.extensions.includes('permessage-deflate') ? ', compressed' : ''));
    };
    socket.onmessage = message => told(JSON.parse(message.data));
    socket.onclose = () => { if (source === socket) again(); };
  }
}

$('via').addEventListener('change', watch);

// ---- starting ---------------------------------------------------------------------------------------------------

(async () => {
  const info = await ask('GET', 'info');
  $('connection').textContent = [info.protocol, info.secured || 'not secured', info.platform].join(' · ');
  $('connection').className = 'badge ' + (info.secured ? 'on' : '');
  // Whoever the cookie says the page is, if it has one that the server still knows.
  const who = await ask('GET', 'me').catch(() => null);
  signedIn(who && who.name);
})().catch(failure => toast(failure.message));
