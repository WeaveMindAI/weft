import assert from 'node:assert/strict';
import { test } from 'node:test';

import { readDataUrl } from './data-url.js';

test('a data: URL gives its mime type, parameters included, and its bytes', () => {
  assert.deepEqual(readDataUrl('data:image/png;base64,aGk='), { mime: 'image/png', bytes: Buffer.from('hi') });
  assert.deepEqual(readDataUrl('data:audio/ogg; codecs=opus;base64,aGk='), { mime: 'audio/ogg; codecs=opus', bytes: Buffer.from('hi') });
  assert.equal(readDataUrl('data:text/plain,hi'), null);
});
