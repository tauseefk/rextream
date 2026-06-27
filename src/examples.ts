import { Stream } from './index.js';

/**
 * Returns a function that evaluates to true once every `n` calls.
 */
const skipN = (n: number) => {
  let counter = 0;
  return () => {
    counter = (counter + 1) % n;
    return counter === 0;
  };
};

// Emit a value every 100 millisecond and skip every 10
//
// - `Stream.fromInterval(100)` creates a stream that emits a value every 100 milliseconds.
// - `skipN(10)` creates a filter that allows only every 10th value to pass through.
const $oneSecStream = Stream.fromInterval(100).filter(skipN(10));

// - The stream will print emitted values until the emitted value is 50, then unsubscribes.
// - Once unsubscribed or naturally completed, the completion handler is executed.
const oneSecStreamTeardown = $oneSecStream.subscribe({
  next: (tick) => {
    console.log(tick);
    if (tick >= 50) oneSecStreamTeardown();
  },
  complete: () => {
    console.log('stream concluded');
  },
});

// Emit a tuple of values every 500 millisecond
//
// - `Stream.fromInterval(500)` creates a stream that emits a value every 500 milliseconds.
// - `Stream.fromInterval(1000)` creates a stream that emits a value every 1 second.
// - withLatestFrom combines both the Streams.
const $halfSecStream = Stream.fromInterval(500);
const $mixedTimerStream =
  Stream.fromInterval(1000).withLatestFrom($halfSecStream);

const mixedTimerStreamTeardown = $mixedTimerStream.subscribe({
  next: ([halfSecTick, oneSecTick]) => {
    console.log(halfSecTick, oneSecTick);
    if (halfSecTick >= 5) mixedTimerStreamTeardown();
  },
  complete: () => {
    console.log('stream concluded');
  },
});

function* numberGenerator(): Generator<number> {
  yield 1;
  yield 2;
  yield 3;
}

// Create a ReadableStream from the numberGenerator function
const rs = new ReadableStream({
  start: (controller) => {
    const getNumbers = numberGenerator();
    const read = async () => {
      while (true) {
        const result = getNumbers.next();

        if (result.done) {
          break;
        }

        controller.enqueue(result.value);
      }
      controller.close();
    };

    read();
  },
});

// Emit a tuple of values every 500 millisecond
//
// The inner readable stream is driven externally via the timer stream.
const readableStreamUnsubscribe = $halfSecStream
  .switchMap(() => {
    return Stream.fromReadableStream(rs);
  })
  .subscribe({
    next: ({ done, value }) => {
      console.log('$readableStream', value);
      if (done) {
        readableStreamUnsubscribe();
      }
    },
    complete: () => {
      console.log('$readableStream concluded');
    },
  });

// Emit all values eagerly
//
// The inner readable stream is driven internally to completion.
const $eagerFromReadableStream = Stream.eagerFromReadableStream(rs);
const eagerFromReadableStreamUnsubscribe = $eagerFromReadableStream.subscribe({
  next: ({ done, value }) => {
    console.log('$readableStream', value);
    if (done) {
      eagerFromReadableStreamUnsubscribe();
    }
  },
  complete: () => {
    console.log('$readableStream concluded');
  },
});
