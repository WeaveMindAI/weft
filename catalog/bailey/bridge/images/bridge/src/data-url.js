/**
 * The mime type and the bytes of a base64 `data:` URL, or null when it
 * is not one. The mime type may carry parameters of its own
 * (`audio/ogg; codecs=opus`).
 */
export function readDataUrl(url) {
  const m = url.match(/^data:(.*?);base64,(.*)$/s);
  return m && { mime: m[1], bytes: Buffer.from(m[2], 'base64') };
}
