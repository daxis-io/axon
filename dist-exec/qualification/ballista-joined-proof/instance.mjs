// One ID per Worker process. A replacement process loads this module again and gets a new one.
// Workers may not create random values while a module loads, so the first request does it.
let id;
export const instance = () => id ??= crypto.randomUUID();
