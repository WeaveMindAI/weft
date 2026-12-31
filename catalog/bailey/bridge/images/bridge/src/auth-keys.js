/**
 * The encryption keys Baileys keeps on disk, one file each, with two
 * things of ours around them.
 *
 * - `message-secret` is not written. Baileys makes one file per message
 *   that carries a secret and never removes most of them, so they would
 *   fill the bridge's disk. They only serve to read encrypted reactions,
 *   comments and edits of a message; Baileys holds the last thousand of
 *   a connection in memory for that.
 * - A key file that does not read (a write cut half way by a stop) counts
 *   as missing, where it would otherwise fail every message that needs it.
 *   Baileys agrees on a new key for most kinds and writes it over the
 *   damaged file.
 */
const NOT_KEPT = 'message-secret';

/** Whether `err` says a file of the pairing is there and does not read. */
export function isDamagedFile(err) {
  return err?.name === 'AuthFileCorruptError';
}

export function authKeys(keys) {
  async function getOne(type, id) {
    try {
      return await keys.get(type, [id]);
    } catch (err) {
      if (!isDamagedFile(err)) throw err;
      console.warn(`[bridge] ${err.message}; it counts as missing`);
      return {};
    }
  }

  return {
    ...keys,
    async get(type, ids) {
      if (type === NOT_KEPT) return {};
      return Object.assign({}, ...(await Promise.all(ids.map((id) => getOne(type, id)))));
    },
    async set(data) {
      const { [NOT_KEPT]: _secrets, ...kept } = data;
      await keys.set(kept);
    },
  };
}
