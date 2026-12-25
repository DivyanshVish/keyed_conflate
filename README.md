# keyed_conflate

Keep only the latest value per key from a high-frequency stream, and deliver
those values in timed batches. Pure Dart, no runtime dependencies.

> **This is lossy by design.** Intermediate values are discarded. Use it for
> state that the next value replaces, such as quotes, sensor readings or
> positions. **Never use it for trades, orders, audit logs** or anything else
> where every event matters.

```dart
import 'package:keyed_conflate/keyed_conflate.dart';

ticks
    .conflateBy((tick) => tick.symbol, every: Duration(milliseconds: 100))
    .listen((batch) => render(batch)); // At most one tick per symbol.
```

## Behavior

| Situation | What happens |
|---|---|
| First value reaches an empty buffer | One timer starts, shared by all keys. No timer runs while the buffer is empty. |
| Key already pending | The new value replaces it, or `merge` combines them. The key keeps its place in the batch. |
| New key, buffer has `maxKeys` keys | The batch is delivered early. If the consumer is paused, the oldest key is evicted. |
| Consumer paused | The source is still read and conflated. Pending values arrive on resume if the interval has passed. |
| Source error | Pending values are delivered, then the error. While paused, values stay pending and the error is queued. |
| `keyOf` or `merge` throws | The error is forwarded and that value is dropped. Pending values are unaffected. |
| Source done | Pending values are delivered, then the stream closes. |
| Cancel | The timer stops, pending values are discarded and the source is cancelled. |

The output is a single-subscription stream.

`maxKeys` bounds pending values, not errors: a source that keeps failing while
the consumer is paused queues every error.

### Slow consumers

`await for` pauses the stream while its body runs, so a slow body gets fresh
values instead of a growing backlog:

```dart
await for (final batch in ticks.conflateBy((tick) => tick.symbol)) {
  await save(batch); // Ticks arriving meanwhile are conflated.
}
```

### Merging

```dart
ticks.conflateBy(
  (tick) => tick.symbol,
  merge: (pending, next) => next.copyWith(volume: pending.volume + next.volume),
);
```

### Statistics

```dart
final stats = ConflationStats();
ticks.conflateBy((tick) => tick.symbol, stats: stats).listen(render);
// Later: stats.received, stats.delivered, stats.conflated, stats.evicted
```

A growing `evicted` count means the consumer is paused for too long or
`maxKeys` is too small.

## With BLoC

One state per batch, instead of one per tick:

```dart
typedef Tick = ({String symbol, double price});

final class QuotesStarted {}

class QuotesBloc extends Bloc<QuotesStarted, Map<String, Tick>> {
  QuotesBloc(Stream<Tick> ticks) : super(const {}) {
    on<QuotesStarted>(
      (event, emit) => emit.forEach(
        ticks.conflateBy((tick) => tick.symbol),
        onData: (batch) => {
          ...state,
          for (final tick in batch) tick.symbol: tick,
        },
        onError: (error, stackTrace) => state, // Or an error state.
      ),
    );
  }
}
```

Closing the bloc cancels the subscription and its timer.

## Do you need this package?

If you already use rxdart, this has the same steady-state output shape:

```dart
ticks
    .bufferTime(const Duration(milliseconds: 100))
    .map((all) => {for (final t in all) t.symbol: t}.values.toList());
```

`conflateBy` differs in that it:

- holds at most `maxKeys` values, where `bufferTime` holds every event in the
  window;
- keeps conflating while the consumer is paused;
- runs no timer while idle, where `bufferTime` uses a periodic one;
- offers `merge` and drop statistics.

## Benchmark

500 keys, 200 windows, 20 updates per key per window (2,000,000 events), AOT
compiled with Dart 3.13.7 on an Apple M5. Median of 7 runs.

| Pipeline | Timers fired | Callbacks | Elapsed |
|---|---:|---:|---:|
| `conflateBy` | 200 | 200 | 58 ms |
| rxdart `groupBy` + `throttleTime` per key | 100,000 | 100,000 | 189 ms |
| rxdart `bufferTime` + dedupe | 200 | 200 | 83 ms |

Elapsed time is processing cost only, about 0.03 µs per event for `conflateBy`.
Timers are fired by hand, so waiting and the platform's timer scheduling are not
included. In most apps the useful gain is fewer callbacks, and so fewer
rebuilds, rather than the time saved here. Run it yourself:

```sh
dart run benchmark/conflate_benchmark.dart
```

## Testing with fake_async

`conflateBy` uses ordinary timers, so `fakeAsync` controls it. When compiled to
JavaScript, code after an `await for` loop does not run inside `fakeAsync`; this
happens with any stream, not only this one.
