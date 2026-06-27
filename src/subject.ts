import { Observer, Stream } from './stream';

/**
 * A stream that holds on to the last value,
 * replays it to new subscribers.
 */
export class Subject<T> extends Stream<T> {
  private observers = new Set<Observer<T>>();
  private value: T;

  constructor(initialValue: T) {
    super((observer) => {
      this.observers.add(observer);
      observer.next(this.value);
      return () => this.observers.delete(observer);
    });

    this.value = initialValue;
  }

  next(value: T) {
    this.value = value;
    for (const observer of this.observers) {
      observer.next(value);
    }
  }
}
