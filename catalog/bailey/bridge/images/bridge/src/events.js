import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

import { EVENTS_FILE, writeAtomic } from './message-store.js';

/**
 * Fans the bridge's events out to its `/events` subscribers (Server-Sent
 * Events). The weft listener holds one such stream per BaileyReceive
 * trigger and fires a run for each `message.received` it is sent.
 *
 * Every event has an id, sent on its `id:` line, and the hub keeps the
 * last `keep` events it sent. A subscriber whose connection dropped
 * connects again with the id of the last event it got (`Last-Event-ID`,
 * which an SSE client sends on its own) and is first sent every kept
 * event after that one that it subscribes to, in order, before anything
 * new.
 *
 * An id is `<began>-<n>`: `began` is when the bridge process that gave
 * it started (milliseconds since 1970, and always above the `began` of
 * every event kept from before), and `n` counts that process's events up
 * from 1. So an id is given once: a bridge that starts again never counts
 * on from a number it may already have used, whatever its last write to
 * disk became. The kept events are on disk (`persistDir`), each with its
 * own id, and an event is written there before it is sent to anyone, so
 * after a restart they are still there to send again. A log left with a
 * line cut short is written clean again when it is read.
 *
 * Every connection is first told the id of the last event the bridge
 * gave, on a block holding only an `id:` line, after what it is sent
 * again. A subscriber that got no event yet still has an id to ask from
 * when its connection drops.
 *
 * When the id a subscriber asks from is not one the hub can place (it is
 * older than the oldest kept event, from a log that is gone, of an event
 * whose write to disk failed, or unreadable), the hub cannot know what
 * the subscriber missed. It then sends the kept events that may have come
 * after it, says so in its log and on the stream (a `:` comment line),
 * and goes on. The subscriber tells the events it already has by their
 * ids.
 */
export class EventHub {
  constructor(persistDir = null, keep = 1000, now = Date.now) {
    if (!(keep >= 1)) throw new RangeError(`keep must be at least 1, got ${keep}`);
    this.sseClients = new Set(); // { res, events }
    this.keep = keep;
    this.logPath = persistDir ? join(persistDir, EVENTS_FILE) : null;
    /** The kept events, oldest first: { began, n, event, data }. */
    this.kept = [];
    /** How many lines the log on disk holds. */
    this.logged = 0;
    if (this.logPath && existsSync(this.logPath)) this._load();
    /** When this process started, above every `began` kept. */
    this.began = Math.max(now(), (this.kept.at(-1)?.began ?? 0) + 1);
    /** The count of the last event this process gave an id. */
    this.n = 0;
    console.log(`[events] ${this.kept.length} recent events kept, the last one ${this.kept.length > 0 ? idOf(this.kept.at(-1)) : 'none'}`);
  }

  /**
   * Subscribe `res` to `events`. `lastEventId` is the id of the last event
   * the subscriber got on an earlier connection, when it says one: what
   * came after it is written first.
   */
  addSseClient(res, events = ['message.received'], lastEventId = undefined) {
    const client = { res, events };
    if (lastEventId !== undefined && lastEventId !== '') this._sendAgain(client, lastEventId);
    // Where the stream stands, so a subscriber that gets no event before
    // its connection drops can still ask for what came after this.
    res.write(`id: ${this.lastId()}\n\n`);
    this.sseClients.add(client);
    console.log(`[events] SSE client connected (events: ${events.join(', ')}), total: ${this.sseClients.size}`);
    res.on('close', () => {
      this.sseClients.delete(client);
      console.log(`[events] SSE client disconnected, total: ${this.sseClients.size}`);
    });
  }

  emit(event, data) {
    this.n += 1;
    const record = { began: this.began, n: this.n, event, data };
    this._log(record);
    this.kept.push(record);
    if (this.kept.length > this.keep) this.kept.shift();
    for (const client of this.sseClients) {
      if (!wants(client, event)) continue;
      try {
        client.res.write(this._frame(record));
      } catch (err) {
        console.error(`[events] SSE write failed:`, err.message);
        this.sseClients.delete(client);
      }
    }
  }

  /**
   * The id of the last event given: this process's, else the last kept
   * one from before, else this process's start (`<began>-0`), which
   * every event it gives comes after.
   */
  lastId() {
    if (this.n > 0 || this.kept.length === 0) return `${this.began}-${this.n}`;
    return idOf(this.kept.at(-1));
  }

  // Per the SSE spec, the `event:` line sets the event name (defaults
  // to "message" when absent). The weft-listener filters on this name;
  // without an explicit `event:` line every event would be dispatched
  // as "message" and the listener's per-subscription filter
  // (`event_name = "message.received"`) would reject every payload.
  _frame(record) {
    return `id: ${idOf(record)}\nevent: ${record.event}\ndata: ${JSON.stringify(record.data)}\n\n`;
  }

  /**
   * The kept events that came after the event `lastEventId` names, and
   * why some may be missing between the two (`null` when none can be).
   */
  after(lastEventId) {
    const read = /^(\d+)-(\d+)$/.exec(lastEventId);
    if (!read) return { events: this.kept, missing: `'${lastEventId}' is not an id this bridge gives` };
    const asked = { began: Number(read[1]), n: Number(read[2]) };
    if (inOrder(asked, { began: this.began, n: this.n }) > 0) {
      return { events: this.kept, missing: `'${lastEventId}' is an id this bridge has not given` };
    }
    const events = this.kept.filter((record) => inOrder(record, asked) > 0);
    const next = events[0];
    const known = events.length < this.kept.length && inOrder(this.kept[this.kept.length - events.length - 1], asked) === 0;
    // Nothing can be missing when the event asked from is kept, when the
    // first kept event after it is the next one its process gave, or
    // when it is the last id given and nothing came after.
    if (known || (next && next.began === asked.began && next.n === asked.n + 1) || (!next && lastEventId === this.lastId())) {
      return { events, missing: null };
    }
    const oldest = this.kept[0];
    if (oldest && inOrder(asked, oldest) < 0) {
      const missing =
        oldest.began === asked.began
          ? `the ${oldest.n - 1 - asked.n} events after '${lastEventId}' are older than the ${this.keep} this bridge keeps`
          : `'${lastEventId}' is from before this bridge's list of events began`;
      return { events, missing };
    }
    return { events, missing: `'${lastEventId}' is not an event this bridge kept (it stopped while writing it, or could not write it)` };
  }

  _sendAgain(client, lastEventId) {
    const { events, missing } = this.after(lastEventId);
    const mine = events.filter((record) => wants(client, record.event));
    if (missing) {
      console.warn(
        `[events] a subscriber asked for what came after an event this bridge cannot place (${missing}); ` +
          `some events may be lost to it. Sending it the ${mine.length} kept events it subscribes to`,
      );
      client.res.write(`: cannot tell what came after the last event you got (${missing.replace(/[\r\n]/g, ' ')}); sending every kept event\n\n`);
    }
    for (const record of mine) client.res.write(this._frame(record));
  }

  /** Write `record` to the log before anyone is sent it. */
  _log(record) {
    if (!this.logPath) return;
    try {
      if (this.logged >= 2 * this.keep) {
        // Rewritten down to the kept events, so the log stays bounded.
        const lines = [...this.kept.slice(Math.max(0, this.kept.length - (this.keep - 1))), record].map(lineOf);
        writeAtomic(this.logPath, lines.join(''));
        this.logged = lines.length;
      } else {
        appendFileSync(this.logPath, lineOf(record));
        this.logged += 1;
      }
    } catch (err) {
      // Sent all the same: a subscriber connected now gets it. One that
      // is away does not get it again if the bridge stops before a later
      // event is written. The write may have left part of a line, so the
      // next event writes the whole log again, this one included.
      this.logged = 2 * this.keep;
      console.error(`[events] could not write event ${idOf(record)} to ${this.logPath}:`, err.message);
    }
  }

  _load() {
    const text = readFileSync(this.logPath, 'utf-8');
    const lines = text.split('\n').filter((line) => line !== '');
    let unread = 0;
    for (const line of lines) {
      let record;
      try {
        record = JSON.parse(line);
        if (!Number.isSafeInteger(record.began) || !Number.isSafeInteger(record.n) || typeof record.event !== 'string') {
          throw new Error('not an event');
        }
      } catch {
        // A line cut short by a stop mid-write, or damaged.
        unread += 1;
        continue;
      }
      this.kept.push({ began: record.began, n: record.n, event: record.event, data: record.data });
    }
    this.kept = this.kept.slice(-this.keep);
    this.logged = lines.length;
    if (unread === 0 && (text === '' || text.endsWith('\n'))) return;
    // A line cut short would have the next event written onto its end,
    // and both lost at the next start: the log is written clean now.
    if (unread > 0) {
      console.error(`[events] ${unread} lines of ${this.logPath} could not be read; those events cannot be sent again`);
    }
    try {
      writeAtomic(this.logPath, this.kept.map(lineOf).join(''));
      this.logged = this.kept.length;
    } catch (err) {
      // The next event writes the whole log instead of adding a line.
      this.logged = 2 * this.keep;
      console.error(`[events] could not write ${this.logPath} clean again:`, err.message);
    }
  }
}

/** The id of a kept event. */
function idOf({ began, n }) {
  return `${began}-${n}`;
}

/** A kept event as its line of the log. */
function lineOf({ began, n, event, data }) {
  return `${JSON.stringify({ began, n, event, data })}\n`;
}

/** Below zero when event `a` was given before `b`, zero for the same one. */
function inOrder(a, b) {
  return a.began - b.began || a.n - b.n;
}

/** Whether `client` subscribes to events named `event`. */
function wants(client, event) {
  return client.events.includes(event) || client.events.includes('*');
}
