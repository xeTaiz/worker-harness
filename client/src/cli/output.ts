/** Resolves when everything is written: `wh` ends with `process.exit`, which drops buffered output to a pipe. */
export function writeAll(stream: NodeJS.WriteStream, text: string): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  stream.write(text, (error) => (error ? reject(error) : resolve()));
  return promise;
}
