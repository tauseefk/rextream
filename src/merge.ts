import { Stream } from './stream';

export function merge<U>(...sources: Stream<unknown>[]): Stream<U> {
  return new Stream((observer) => {
    const teardowns = sources.map((source) => {
      return source.subscribe({ next: observer.next, complete: () => {} });
    });

    // biome-ignore lint/complexity/noForEach: this will only ever have one operation
    return () => teardowns.forEach((t) => t());
  });
}
