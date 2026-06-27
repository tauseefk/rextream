import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Observer, Stream, Subject, merge } from '../src/index';

function collect<T>(stream: Stream<T>) {
  const values: T[] = [];
  let completed = false;
  const teardown = stream.subscribe({
    next: (v) => values.push(v),
    complete: () => {
      completed = true;
    },
  });
  return { values, teardown, isDone: () => completed };
}

// a source stream to allow tests to drive emissions synchronously
function manualStream<T>() {
  let observer: Observer<T>;
  const stream: Stream<T> = new Stream<T>((obs) => {
    observer = obs;
    return () => obs.complete();
  });
  return {
    stream,
    next: (v: T) => observer.next(v),
    complete: () => observer.complete(),
  };
}

function readableFrom<T>(values: T[]) {
  return new ReadableStream<T>({
    start(controller) {
      for (const v of values) controller.enqueue(v);
      controller.close();
    },
  });
}

const flush = () => new Promise<void>((r) => setTimeout(r, 0));

describe('map', () => {
  it('maps each emitted value', () => {
    const src = manualStream<number>();
    const collectedStream = collect(src.stream.map((x) => x * 2));
    src.next(1);
    src.next(2);
    expect(collectedStream.values).toEqual([2, 4]);
  });
});

describe('scan', () => {
  it('emits the initial value then accumulates', () => {
    const src = manualStream<number>();
    const collectedStream = collect(src.stream.scan((acc, v) => acc + v, 0));
    src.next(1);
    src.next(2);
    src.next(3);
    expect(collectedStream.values).toEqual([0, 1, 3, 6]);
  });
});

describe('debounceTime', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('emits only the last value within the window', () => {
    const src = manualStream<number>();
    const collectedStream = collect(src.stream.debounceTime(100));
    src.next(1);
    src.next(2);
    src.next(3);
    expect(collectedStream.values).toEqual([]);
    vi.advanceTimersByTime(100);
    expect(collectedStream.values).toEqual([3]);
  });
});

describe('switchMap', () => {
  it('switches to the latest inner stream', () => {
    const outer = manualStream<number>();
    const inners = [manualStream<string>(), manualStream<string>()];
    let i = 0;
    const collectedStream = collect(
      outer.stream.switchMap(() => inners[i++].stream),
    );

    outer.next(0);
    inners[0].next('a');
    outer.next(1); // switch: previous inner is torn down
    inners[1].next('b');
    expect(collectedStream.values).toEqual(['a', 'b']);
  });

  it('completes the output when the inner stream completes', () => {
    const outer = manualStream<number>();
    const inner = manualStream<string>();
    const collectedStream = collect(outer.stream.switchMap(() => inner.stream));
    outer.next(0);
    inner.next('a');
    inner.complete();
    expect(collectedStream.isDone()).toBe(true);
  });
});

describe('fromTimer', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('emits once after the delay (one-shot)', () => {
    const collectedStream = collect(Stream.fromTimer(200));
    vi.advanceTimersByTime(200);
    expect(collectedStream.values).toEqual([1]);
    vi.advanceTimersByTime(1000);
    expect(collectedStream.values).toEqual([1]);
  });
});

describe('fromInterval', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('emits incrementing ticks and stops on unsubscribe', () => {
    const s = Stream.fromInterval(100);
    const collectedStream = collect(s);
    vi.advanceTimersByTime(300);
    expect(collectedStream.values).toEqual([1, 2, 3]);

    collectedStream.teardown();
    vi.advanceTimersByTime(300);
    expect(collectedStream.values).toEqual([1, 2, 3]);
    expect(collectedStream.isDone()).toBe(true);
  });
});

describe('fromEvent', () => {
  it('emits dispatched events and stops after unsubscribe', () => {
    const target = new EventTarget() as unknown as HTMLElement;
    const s = Stream.fromEvent('ping', target);
    const collectedStream = collect(s);

    target.dispatchEvent(new Event('ping'));
    expect(collectedStream.values.length).toBe(1);

    collectedStream.teardown();
    target.dispatchEvent(new Event('ping'));
    expect(collectedStream.values.length).toBe(1);
    expect(collectedStream.isDone()).toBe(true);
  });
});

describe('fromReadableStream (lazy)', () => {
  it('emits only the first chunk', async () => {
    const collectedStream = collect(
      Stream.fromReadableStream(readableFrom([1, 2, 3])),
    );
    await flush();
    expect(collectedStream.values).toEqual([{ value: 1, done: false }]);
  });

  it('completes on an empty stream', async () => {
    const collectedStream = collect(
      Stream.fromReadableStream(readableFrom<number>([])),
    );
    await flush();
    expect(collectedStream.values).toEqual([]);
    expect(collectedStream.isDone()).toBe(true);
  });
});

describe('eagerFromReadableStream', () => {
  it('emits all chunks then completes', async () => {
    const collectedStream = collect(
      Stream.eagerFromReadableStream(readableFrom([1, 2, 3])),
    );
    await flush();
    expect(collectedStream.values).toEqual([
      { value: 1, done: false },
      { value: 2, done: false },
      { value: 3, done: false },
    ]);
    expect(collectedStream.isDone()).toBe(true);
  });
});

describe('switchMap into fromReadableStream', () => {
  it('reads from the inner readable stream', async () => {
    const outer = manualStream<number>();
    const collectedStream = collect(
      outer.stream.switchMap(() =>
        Stream.fromReadableStream(readableFrom([42])),
      ),
    );
    outer.next(0);
    await flush();
    expect(collectedStream.values).toEqual([{ value: 42, done: false }]);
  });
});

describe('merge', () => {
  it('forwards values from all source streams in order', () => {
    const a = manualStream<number>();
    const b = manualStream<number>();
    const collectedStream = collect(merge<number>(a.stream, b.stream));

    a.next(1);
    b.next(2);
    a.next(3);
    b.next(4);

    expect(collectedStream.values).toEqual([1, 2, 3, 4]);
  });
});

describe('Subject', () => {
  it('emits the current value on subscribe then forwards subsequent values', () => {
    const subject = new Subject<number>(0);
    const collectedStream = collect(subject);

    subject.next(1);
    subject.next(2);

    expect(collectedStream.values).toEqual([0, 1, 2]);
  });

  it('replays the latest value to a late subscriber', () => {
    const subject = new Subject<number>(0);
    subject.next(1);
    subject.next(2);

    const collectedStream = collect(subject);

    expect(collectedStream.values).toEqual([2]);
  });

  it('casts to all concurrent subscribers', () => {
    const subject = new Subject<number>(0);
    const a = collect(subject);
    const b = collect(subject);

    subject.next(1);

    expect(a.values).toEqual([0, 1]);
    expect(b.values).toEqual([0, 1]);
  });

  it("doesn't emit to unsubscribed observer", () => {
    const subject = new Subject<number>(0);
    const collectedStream = collect(subject);

    collectedStream.teardown();
    subject.next(1);

    expect(collectedStream.values).toEqual([0]);
  });
});
