// What a subscriber of `/events` is promised: every event has an id,
// and one that connects again with the last id it got is sent what came
// after it, in order, before anything new.
// Run with `node --test` in the bridge's folder.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { appendFileSync, chmodSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { EventHub } from './events.js';
import { EVENTS_FILE, ownsFile } from './message-store.js';

/** A subscriber's connection: what was written to it, as SSE blocks. */
function connection() {
  const written = [];
  return {
    res: { write: (text) => written.push(text), on: () => {} },
    /** The events received, as [id, name, data]; comment lines left out. */
    events: () =>
      written
        .filter((block) => block.includes('\ndata: '))
        .map((block) => {
          const field = (name) => block.split('\n').find((line) => line.startsWith(`${name}: `)).slice(name.length + 2);
          return [field('id'), field('event'), JSON.parse(field('data'))];
        }),
    comments: () => written.filter((block) => block.startsWith(':')),
    /** The ids told on blocks that hold nothing else, in order. */
    told: () => written.filter((block) => /^id: [^\n]*\n\n$/.test(block)).map((block) => block.slice(4, -2)),
  };
}

/** A hub whose log began at 1000, in a folder of its own. */
function hubIn(dir, keep = 1000) {
  return new EventHub(dir, keep, () => 1000);
}

function tempDir() {
  return mkdtempSync(join(tmpdir(), 'weft-bridge-events-'));
}

test('every event carries an id that counts up', () => {
  const hub = new EventHub(null, 1000, () => 1000);
  const live = connection();
  hub.addSseClient(live.res, ['message.received']);
  hub.emit('message.received', { messageId: 'A' });
  hub.emit('message.received', { messageId: 'B' });
  assert.deepEqual(live.events(), [
    ['1000-1', 'message.received', { messageId: 'A' }],
    ['1000-2', 'message.received', { messageId: 'B' }],
  ]);
});

test('a subscriber that connects again gets what came after its last event, then what is new', () => {
  const hub = new EventHub(null, 1000, () => 1000);
  for (const id of ['A', 'B', 'C']) hub.emit('message.received', { messageId: id });
  const back = connection();
  hub.addSseClient(back.res, ['message.received'], '1000-1');
  hub.emit('message.received', { messageId: 'D' });
  assert.deepEqual(back.events().map(([id, , data]) => [id, data.messageId]), [
    ['1000-2', 'B'],
    ['1000-3', 'C'],
    ['1000-4', 'D'],
  ]);
  assert.deepEqual(back.comments(), [], 'nothing can be missing');

  const upToDate = connection();
  hub.addSseClient(upToDate.res, ['message.received'], '1000-4');
  assert.deepEqual(upToDate.events(), [], 'nothing came after its last event');

  const first = connection();
  hub.addSseClient(first.res, ['message.received']);
  assert.deepEqual(first.events(), [], 'a subscriber that names no event starts from now');
});

test('each subscriber is sent again only the events it subscribes to', () => {
  const hub = new EventHub(null, 1000, () => 1000);
  hub.emit('message.received', { messageId: 'A' });
  hub.emit('connection.update', { status: 'connected' });
  hub.emit('message.received', { messageId: 'B' });
  const messages = connection();
  const status = connection();
  const all = connection();
  hub.addSseClient(messages.res, ['message.received'], '1000-1');
  hub.addSseClient(status.res, ['connection.update'], '1000-1');
  hub.addSseClient(all.res, ['*'], '1000-1');
  assert.deepEqual(messages.events().map(([id]) => id), ['1000-3']);
  assert.deepEqual(status.events().map(([id]) => id), ['1000-2']);
  assert.deepEqual(all.events().map(([id]) => id), ['1000-2', '1000-3']);
});

test('after a restart the kept events are still sent again under their ids, and new ones never reuse one', () => {
  const dir = tempDir();
  const before = hubIn(dir);
  before.emit('message.received', { messageId: 'A' });
  before.emit('message.received', { messageId: 'B' });

  // The restarted bridge reads its log; its clock says another time.
  const after = new EventHub(dir, 1000, () => 5000);
  const back = connection();
  after.addSseClient(back.res, ['message.received'], '1000-1');
  after.emit('message.received', { messageId: 'C' });
  assert.deepEqual(back.events().map(([id, , data]) => [id, data.messageId]), [
    ['1000-2', 'B'],
    ['5000-1', 'C'],
  ]);
  assert.deepEqual(back.comments(), [], 'nothing can be missing');

  // A second restart, with a clock that went back: the ids still go up.
  const again = new EventHub(dir, 1000, () => 4000);
  const later = connection();
  again.addSseClient(later.res, ['message.received'], '1000-2');
  again.emit('message.received', { messageId: 'D' });
  assert.deepEqual(later.events().map(([id, , data]) => [id, data.messageId]), [
    ['5000-1', 'C'],
    ['5001-1', 'D'],
  ]);
  assert.deepEqual(later.comments(), []);
  for (const name of readdirSync(dir)) assert.ok(ownsFile(name), `${name} is the bridge's own file, kept when a phone is unpaired`);
  rmSync(dir, { recursive: true });
});

test('a connection is told where the stream stands before it gets any event', () => {
  const hub = new EventHub(null, 1000, () => 1000);
  const first = connection();
  hub.addSseClient(first.res, ['message.received']);
  assert.deepEqual(first.told(), ['1000-0'], 'nothing was given yet: the start of this bridge');

  // The connection drops with no event received, and one arrives meanwhile.
  hub.emit('message.received', { messageId: 'A' });
  const back = connection();
  hub.addSseClient(back.res, ['message.received'], first.told()[0]);
  assert.deepEqual(back.events().map(([id, , data]) => [id, data.messageId]), [['1000-1', 'A']]);
  assert.deepEqual(back.comments(), [], 'nothing can be missing');
  assert.deepEqual(back.told(), ['1000-1'], 'told again, after what it was sent');

  // An event of another name moves the id a quiet subscriber asks from.
  hub.emit('connection.update', { status: 'connected' });
  const quiet = connection();
  hub.addSseClient(quiet.res, ['message.received'], '1000-1');
  assert.deepEqual(quiet.events(), []);
  assert.deepEqual(quiet.told(), ['1000-2']);
});

test('a log that is gone begins again above every id given before', () => {
  const hub = new EventHub(null, 1000, () => 9000);
  hub.emit('message.received', { messageId: 'A' });
  const back = connection();
  hub.addSseClient(back.res, ['message.received'], '1000-57');
  assert.deepEqual(back.events().map(([id]) => id), ['9000-1'], 'everything kept is sent');
  assert.equal(back.comments().length, 1, 'and the stream says what was missed cannot be told');
  assert.match(back.comments()[0], /from before this bridge's list of events began/);
});

test('an id older than the kept events, or one that cannot be read, gets every kept event and a warning', () => {
  const hub = new EventHub(null, 2, () => 1000);
  for (const id of ['A', 'B', 'C', 'D']) hub.emit('message.received', { messageId: id });

  const late = connection();
  hub.addSseClient(late.res, ['message.received'], '1000-1');
  assert.deepEqual(late.events().map(([id]) => id), ['1000-3', '1000-4']);
  assert.match(late.comments()[0], /the 1 events after '1000-1' are older than the 2 this bridge keeps/);

  const edge = connection();
  hub.addSseClient(edge.res, ['message.received'], '1000-2');
  assert.deepEqual(edge.events().map(([id]) => id), ['1000-3', '1000-4']);
  assert.deepEqual(edge.comments(), [], 'the event right before the oldest kept one misses nothing');

  for (const unknown of ['garbage', '1000-99', '2000-1']) {
    const lost = connection();
    hub.addSseClient(lost.res, ['message.received'], unknown);
    assert.deepEqual(lost.events().map(([id]) => id), ['1000-3', '1000-4'], unknown);
    assert.equal(lost.comments().length, 1, unknown);
  }
});

test('the log on disk stays bounded and survives a line cut short', () => {
  const dir = tempDir();
  const hub = hubIn(dir, 2);
  for (let i = 1; i <= 9; i += 1) hub.emit('message.received', { messageId: `m${i}` });
  const lines = readFileSync(join(dir, EVENTS_FILE), 'utf-8').trim().split('\n');
  assert.ok(lines.length <= 4, `${lines.length} lines for 2 kept events`);

  // The bridge stopped while writing a line.
  appendFileSync(join(dir, EVENTS_FILE), '{"began":1000,"n":10,"eve');
  const again = hubIn(dir, 2);
  const back = connection();
  again.addSseClient(back.res, ['message.received'], '1000-8');
  again.emit('message.received', { messageId: 'm10' });
  assert.deepEqual(back.events().map(([id, , data]) => [id, data.messageId]), [
    ['1000-9', 'm9'],
    ['1001-1', 'm10'],
  ]);
  const onDisk = readFileSync(join(dir, EVENTS_FILE), 'utf-8');
  assert.ok(onDisk.endsWith('\n') && onDisk.split('\n').filter(Boolean).every((line) => JSON.parse(line)), 'the cut line is gone from the log');

  // One more restart: the event written after the cut line is still
  // there under the id it was sent with, and the next one gets its own.
  const third = new EventHub(dir, 2, () => 1000);
  const late = connection();
  third.addSseClient(late.res, ['message.received'], '1000-9');
  third.emit('message.received', { messageId: 'm11' });
  assert.deepEqual(late.events().map(([id, , data]) => [id, data.messageId]), [
    ['1001-1', 'm10'],
    ['1002-1', 'm11'],
  ]);
  assert.deepEqual(late.comments(), []);
  rmSync(dir, { recursive: true });
});

test('a line cut short is taken out at the start, so the next event is not written onto its end', () => {
  const dir = tempDir();
  hubIn(dir).emit('message.received', { messageId: 'A' });
  appendFileSync(join(dir, EVENTS_FILE), '{"began":1000,"n":2,"eve');
  hubIn(dir).emit('message.received', { messageId: 'B' });

  const third = hubIn(dir);
  const back = connection();
  third.addSseClient(back.res, ['message.received'], '1000-1');
  assert.deepEqual(back.events().map(([id, , data]) => [id, data.messageId]), [['1001-1', 'B']]);
  assert.deepEqual(back.comments(), []);
  rmSync(dir, { recursive: true });
});

test('an event whose write failed is written with the next one', () => {
  const dir = tempDir();
  const hub = hubIn(dir);
  hub.emit('message.received', { messageId: 'A' });
  chmodSync(join(dir, EVENTS_FILE), 0o400);
  chmodSync(dir, 0o500);
  hub.emit('message.received', { messageId: 'B' });
  chmodSync(dir, 0o700);
  chmodSync(join(dir, EVENTS_FILE), 0o600);
  hub.emit('message.received', { messageId: 'C' });

  const back = connection();
  hubIn(dir).addSseClient(back.res, ['message.received'], '1000-1');
  assert.deepEqual(back.events().map(([id, , data]) => [id, data.messageId]), [
    ['1000-2', 'B'],
    ['1000-3', 'C'],
  ]);
  rmSync(dir, { recursive: true });
});

test('an event whose write failed keeps its id to itself after a restart', () => {
  const dir = tempDir();
  const hub = hubIn(dir);
  hub.emit('message.received', { messageId: 'A' });
  const live = connection();
  hub.addSseClient(live.res, ['message.received']);
  // The disk refuses the next write: the event is sent all the same.
  chmodSync(join(dir, EVENTS_FILE), 0o400);
  chmodSync(dir, 0o500);
  hub.emit('message.received', { messageId: 'B' });
  chmodSync(dir, 0o700);
  chmodSync(join(dir, EVENTS_FILE), 0o600);
  assert.deepEqual(live.events().map(([id, , data]) => [id, data.messageId]), [['1000-2', 'B']]);

  const after = hubIn(dir);
  after.emit('message.received', { messageId: 'C' });
  const back = connection();
  after.addSseClient(back.res, ['message.received'], '1000-2');
  assert.deepEqual(back.events().map(([id, , data]) => [id, data.messageId]), [['1001-1', 'C']], 'C never takes the id B was sent with');
  assert.equal(back.comments().length, 1, 'and the stream says B was not kept');
  assert.match(back.comments()[0], /is not an event this bridge kept/);
  rmSync(dir, { recursive: true });
});
