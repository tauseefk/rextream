export interface Observer<T> {
  next(t: T): void;
  complete(): void;
}

interface Observable<T> {
  subscribe: (observer: Observer<T>) => () => void;
}

/**
 * @extends Observable
 * @param {function} subscribe
 */
export default class Stream<T> implements Observable<T> {
  subscribe: (o: Observer<T>) => () => void;

  constructor(subscribe: (o: Observer<T>) => () => void) {
    this.subscribe = subscribe;
  }

  private compose<U>(operator: (s: Stream<T>) => Stream<U>): Stream<U> {
    return operator(this);
  }

  /**
   * Creates a new stream after applying a mapping function to each item of the current stream.
   *
   */
  map<U>(fn: (t: T) => U): Stream<U> {
    return this.compose(_map(fn));
  }

  /**
   *
   * Inner completion ends the whole stream.
   */
  switchMap<U>(fn: (t: T) => Stream<U>): Stream<U> {
    return this.compose(_switchMap(fn));
  }

  filter(fn: (t: T) => boolean): Stream<T> {
    return this.compose(_filter(fn));
  }

  scan<U>(reducer: (acc: U, value: T) => U, initialValue: U): Stream<U> {
    return this.compose(_scan(reducer, initialValue));
  }

  debounceTime(ms: number) {
    return this.compose(debounceTime(ms));
  }

  /**
   * @template U
   * @param {Stream<U>} stream
   */
  withLatestFrom<U>(stream: Stream<U>) {
    return this.compose(_withLatestFrom(stream));
  }

  /**
   * @param {string} type
   * @param {HTMLElement} target
   * @returns {Stream<Event>}
   */
  static fromEvent(type: string, target: HTMLElement): Stream<Event> {
    const _streamFromEvent: Stream<Event> = new Stream((observer) => {
      target.addEventListener(type, observer.next);
      const teardown = () => {
        observer.complete();
        target.removeEventListener(type, observer.next);
      };

      return teardown;
    });

    return _streamFromEvent;
  }

  /**
   * @param {number} ms
   * @returns {Stream<number>}
   */
  static fromTimer(ms: number): Stream<number> {
    const _streamFromTimer: Stream<number> = new Stream((observer) => {
      let _tick = 0;
      const _timer = setTimeout(() => {
        _tick += 1;
        observer.next(_tick);
      }, ms);

      const teardown = () => {
        observer.complete();
        clearTimeout(_timer);
      };

      return teardown;
    });

    return _streamFromTimer;
  }

  /**
   * Lazy stream
   *
   * @param {ReadableStream<T>} rs
   * @returns {Stream<T>}
   */
  static fromReadableStream<T>(
    rs: ReadableStream<T>,
  ): Stream<{ value: T; done: boolean }> {
    const _streamFromReadableStream: Stream<{ value: T; done: boolean }> =
      new Stream((observer) => {
        const read = async () => {
          const reader = rs.getReader();
          const result = await reader.read();
          reader.releaseLock();
          if (!result.done) {
            observer.next({ value: result.value, done: result.done });
          } else {
            observer.complete();
          }
        };

        const teardown = () => {
          observer.complete();
        };

        // read a chunk
        read();

        return teardown;
      });

    return _streamFromReadableStream;
  }

  /**
   * Eager stream
   *
   * @param {ReadableStream<T>} rs
   * @returns {Stream<T>}
   */
  static eagerFromReadableStream<T>(
    rs: ReadableStream<T>,
  ): Stream<{ value: T; done: boolean }> {
    const _streamFromReadableStream: Stream<{ value: T; done: boolean }> =
      new Stream((observer) => {
        const read = async () => {
          const reader = rs.getReader();
          const result = await reader.read();
          reader.releaseLock();
          if (!result.done) {
            observer.next({ value: result.value, done: result.done });
            await read();
          } else {
            observer.complete();
          }
        };

        const teardown = () => {
          observer.complete();
        };

        // read a chunk
        read();

        return teardown;
      });

    return _streamFromReadableStream;
  }

  /**
   * Creates a stream that emits a value after each interval in milliseconds.
   *
   * @param {number} ms
   * @returns {Stream<number>}
   */
  static fromInterval(ms: number): Stream<number> {
    const _streamFromInterval: Stream<number> = new Stream((observer) => {
      let _tick = 0;
      const _timer = setInterval(() => {
        _tick += 1;
        observer.next(_tick);
      }, ms);

      const teardown = () => {
        observer.complete();
        clearInterval(_timer);
      };

      return teardown;
    });

    return _streamFromInterval;
  }
}

function _map<T, U>(fn: (t: T) => U): (s: Stream<T>) => Stream<U> {
  return (stream) => {
    const _mappedStream: Stream<U> = new Stream((observer) =>
      stream.subscribe({
        next: (data) => observer.next(fn(data)),
        complete: observer.complete,
      }),
    );

    return _mappedStream;
  };
}

const noOp = () => {};

/**
 * Filters items emitted by the source stream using a predicate.
 *
 * @template T
 * @param {(t: T) => boolean} fn
 * @returns {(s: Stream<T>) => Stream<T>}
 */
function _filter<T>(fn: (t: T) => boolean): (s: Stream<T>) => Stream<T> {
  return (stream) => {
    const _filteredStream: Stream<T> = new Stream((observer) => {
      const streamTeardown = stream.subscribe({
        next: (data) => (fn(data) ? observer.next(data) : noOp()),
        complete: observer.complete,
      });

      return streamTeardown;
    });

    return _filteredStream;
  };
}

/**
 * Delays the emission of items from the observable stream by a specified time in milliseconds.
 *
 * @template T
 * @param {number} ms
 * @returns {(s: Stream<T>) => Stream<T>}
 */
function debounceTime<T>(ms: number): (s: Stream<T>) => Stream<T> {
  let _timer: ReturnType<typeof setTimeout> | null = null;
  return (stream) => {
    const _debouncedStream: Stream<T> = new Stream((observer) =>
      stream.subscribe({
        next: (data) => {
          if (_timer) {
            clearTimeout(_timer);
            _timer = null;
          }
          _timer = setTimeout(() => observer.next(data), ms);
        },
        complete: () => {
          if (_timer) clearTimeout(_timer);
          observer.complete();
        },
      }),
    );

    return _debouncedStream;
  };
}

/**
 * Combines two streams, emitting values as tuples of the most recent values from each stream whenever either stream emits a value.
 *
 * @template T, U
 * @param {Stream<T>} streamA
 * @returns {(streamB: Stream<U>) => Stream<[T, U]>}
 */
function _withLatestFrom<T, U>(
  streamA: Stream<T>,
): (streamB: Stream<U>) => Stream<[T, U]> {
  let dataA: T;
  let dataB: U;

  let shouldComplete = false;
  return (streamB) => {
    const _tupleStream: Stream<[T, U]> = new Stream((observer) => {
      const streamATeardown = streamA.subscribe({
        next: (data) => {
          dataA = data;
          observer.next([dataA, dataB]);
        },
        complete: () => {
          if (!shouldComplete) {
            shouldComplete = true;
            return;
          }

          observer.complete();
        },
      });
      const streamBTeardown = streamB.subscribe({
        next: (data) => {
          dataB = data;
          observer.next([dataA, dataB]);
        },
        complete: () => {
          if (!shouldComplete) {
            shouldComplete = true;
            return;
          }

          observer.complete();
        },
      });

      return () => {
        streamBTeardown();
        streamATeardown();
      };
    });

    return _tupleStream;
  };
}

/**
 * @template T, U
 * @param {(t: T) => Stream<U>} fn
 * @returns {(s: Stream<T>) => Stream<U>}
 */
function _switchMap<T, U>(
  fn: (t: T) => Stream<U>,
): (s: Stream<T>) => Stream<U> {
  let innerStream: Stream<U> | null = null;
  let innerStreamTeardown: () => void = noOp;

  return (outerStream) =>
    new Stream((observer) => {
      const outerStreamTeardown = outerStream.subscribe({
        next: (data) => {
          innerStreamTeardown();

          innerStream = fn(data);
          innerStreamTeardown = innerStream.subscribe(observer);
        },
        complete: () => observer.complete(),
      });

      const teardown = () => {
        innerStreamTeardown();
        outerStreamTeardown();
        observer.complete();
      };

      return teardown;
    });
}

/**
 * Applies a reducer function to each value emitted by the stream, emitting the accumulated result.
 *
 * @param reducer
 * @param initialState
 * @returns
 */
function _scan<T, U>(
  reducer: (acc: U, value: T) => U,
  initialState: U,
): (s: Stream<T>) => Stream<U> {
  return (s: Stream<T>) => {
    return new Stream((observer) => {
      let acc = initialState;
      observer.next(initialState);

      return s.subscribe({
        next: (value) => {
          acc = reducer(acc, value);
          observer.next(acc);
        },
        complete: () => observer.complete(),
      });
    });
  };
}
