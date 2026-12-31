import assert from 'node:assert/strict';
import test from 'node:test';
import { authKeys } from './auth-keys.js';

/** Baileys' store in memory; the ids in `damaged` do not read. */
function store(files, damaged = new Set()) {
  return {
    files,
    async get(type, ids) {
      const found = {};
      for (const id of ids) {
        const file = `${type}-${id}`;
        if (damaged.has(file)) throw Object.assign(new Error(`corrupt: ${file}`), { name: 'AuthFileCorruptError' });
        if (file in files) found[id] = files[file];
      }
      return found;
    },
    async set(data) {
      for (const [type, entries] of Object.entries(data)) {
        for (const [id, value] of Object.entries(entries)) {
          damaged.delete(`${type}-${id}`);
          if (value) files[`${type}-${id}`] = value;
          else delete files[`${type}-${id}`];
        }
      }
    },
  };
}

test('message secrets never reach the disk and the other keys do', async () => {
  const disk = store({});
  const keys = authKeys(disk);
  await keys.set({ 'message-secret': { a: 'x' }, session: { b: 'y' } });
  assert.deepEqual(disk.files, { 'session-b': 'y' });
  assert.deepEqual(await keys.get('message-secret', ['a']), {});
  assert.deepEqual(await keys.get('session', ['b', 'none']), { b: 'y' });
});

test('a damaged key file counts as missing, the others beside it still read, and a new key replaces it', async () => {
  const disk = store({ 'session-a': 'half', 'session-b': 'y' }, new Set(['session-a']));
  const keys = authKeys(disk);
  assert.deepEqual(await keys.get('session', ['a', 'b']), { b: 'y' });
  await keys.set({ session: { a: 'new' } });
  assert.deepEqual(await keys.get('session', ['a', 'b']), { a: 'new', b: 'y' });
});

test('any other failure to read a key is not taken for a missing one', async () => {
  const disk = { ...store({}), get: async () => { throw new Error('EIO'); } };
  await assert.rejects(authKeys(disk).get('session', ['a']), /EIO/);
});
