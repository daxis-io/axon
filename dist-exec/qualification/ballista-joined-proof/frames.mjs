// Splits a scan stream into its frames: a one-byte tag, a little-endian length and a payload.
export const BATCH = 2, SUCCESS = 3, FAILURE = 4;
export const terminal = tag => tag === SUCCESS || tag === FAILURE;

export function frameParser() {
    const header = new Uint8Array(5);
    let used = 0, left = 0, control = [];
    // Yields each frame that ends in this chunk, with the offset where it ends.
    return function* (value) {
        let offset = 0;
        while (offset < value.length) {
            if (used < 5) {
                const length = Math.min(5 - used, value.length - offset);
                header.set(value.subarray(offset, offset + length), used);
                offset += length;
                used += length;
                if (used < 5) return;
                left = new DataView(header.buffer).getUint32(1, true);
            }
            const length = Math.min(left, value.length - offset);
            if (terminal(header[0])) control.push(...value.subarray(offset, offset + length));
            left -= length;
            offset += length;
            if (left) return;
            used = 0;
            yield {tag: header[0], offset, control: new Uint8Array(control)};
            control = [];
        }
    };
}
