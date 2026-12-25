import 'dart:async';

import 'package:fake_async/fake_async.dart';
import 'package:keyed_conflate/keyed_conflate.dart';
import 'package:test/test.dart';

typedef Tick = (String, int);

String keyOf(Tick tick) => tick.$1;

const every = Duration(milliseconds: 100);
const almost = Duration(milliseconds: 99);
const ms = Duration(milliseconds: 1);

/// Runs [body] in fake time with a synchronous source, recording batches,
/// errors and `'done'` in [Harness.events].
void run(
  void Function(Harness h) body, {
  int maxKeys = 10000,
  Tick Function(Tick, Tick)? merge,
  String Function(Tick) key = keyOf,
}) {
  fakeAsync((async) => body(Harness(async, key, maxKeys, merge)));
}

class Harness {
  Harness(
    this.async,
    String Function(Tick) key,
    int maxKeys,
    Tick Function(Tick, Tick)? merge,
  ) {
    sub = source.stream
        .conflateBy(
          key,
          every: every,
          maxKeys: maxKeys,
          merge: merge,
          stats: stats,
        )
        .listen(
          (batch) {
            events.add(batch);
            onBatch?.call(batch);
          },
          onError: (Object e) => events.add('error: $e'),
          onDone: () => events.add('done'),
        );
  }

  final FakeAsync async;
  final source = StreamController<Tick>(sync: true);
  final stats = ConflationStats();
  final events = <Object>[];
  late final StreamSubscription<List<Tick>> sub;
  void Function(List<Tick> batch)? onBatch;

  void add(String key, int value) => source.add((key, value));

  int get timers => async.pendingTimers.length;

  List<int> get counts => [
    stats.received,
    stats.delivered,
    stats.conflated,
    stats.evicted,
  ];
}

void main() {
  group('batching', () {
    test('delivers only the latest value per key', () {
      run((h) {
        h
          ..add('a', 1)
          ..add('b', 1)
          ..add('a', 2)
          ..async.elapse(almost);
        expect(h.events, isEmpty);

        h.async.elapse(ms);
        expect(h.events, [
          [('a', 2), ('b', 1)],
        ]);
      });
    });

    test('keeps first-arrival order when keys are updated', () {
      run((h) {
        for (final key in ['c', 'a', 'b', 'a', 'c']) {
          h.add(key, 0);
        }
        h.async.elapse(every);
        expect((h.events.single as List<Tick>).map(keyOf), ['c', 'a', 'b']);
      });
    });

    test('order restarts with each batch', () {
      run((h) {
        h
          ..add('a', 1)
          ..add('b', 1)
          ..async.elapse(every)
          ..add('b', 2)
          ..add('a', 2)
          ..async.elapse(every);
        expect(h.events.last, [('b', 2), ('a', 2)]);
      });
    });

    test('conflates nullable values and keys', () {
      fakeAsync((async) {
        final source = StreamController<int?>(sync: true);
        final batches = <List<int?>>[];
        source.stream
            .conflateBy(
              (v) => null,
              every: every,
              merge: (pending, next) => pending == null ? next : -1,
            )
            .listen(batches.add);
        source
          ..add(null)
          ..add(7);
        async.elapse(every);
        expect(batches, [
          [7],
        ]);
      });
    });

    test('defaults to a 100 ms interval', () {
      fakeAsync((async) {
        final source = StreamController<Tick>(sync: true);
        final batches = <List<Tick>>[];
        source.stream.conflateBy(keyOf).listen(batches.add);
        source.add(('a', 1));
        async.elapse(almost);
        expect(batches, isEmpty);
        async.elapse(ms);
        expect(batches, hasLength(1));
      });
    });
  });

  group('timer', () {
    test('is shared by all keys and absent while the buffer is empty', () {
      run((h) {
        expect(h.timers, 0);
        for (var i = 0; i < 500; i++) {
          h.add('$i', i);
        }
        expect(h.timers, 1);
        h.async.elapse(every);
        expect(h.events, hasLength(1));
        expect(h.timers, 0);
      });
    });

    test('is not restarted by later values in the same window', () {
      run((h) {
        h
          ..add('a', 1)
          ..async.elapse(almost)
          ..add('a', 2)
          ..async.elapse(ms);
        expect(h.events, [
          [('a', 2)],
        ]);
      });
    });
  });

  group('merge', () {
    test('combines the pending and next value', () {
      run(merge: (pending, next) => (next.$1, pending.$2 + next.$2), (h) {
        h
          ..add('a', 1)
          ..add('a', 2)
          ..add('a', 3)
          ..async.elapse(every);
        expect(h.events, [
          [('a', 6)],
        ]);
        expect(h.counts, [3, 1, 2, 0]);
      });
    });

    test('exception is forwarded and keeps the pending value', () {
      run(merge: (_, _) => throw StateError('merge'), (h) {
        h
          ..add('a', 1)
          ..add('a', 2);
        expect(h.events, ['error: Bad state: merge']);
        h.async.elapse(every);
        expect(h.events.last, [('a', 1)]);
        expect(h.counts, [2, 1, 0, 0]);
      });
    });
  });

  group('keyOf', () {
    test('exception is forwarded without ending the stream', () {
      run(key: (t) => t.$2 < 0 ? throw StateError('key') : t.$1, (h) {
        h
          ..add('a', 1)
          ..add('a', -1)
          ..add('b', 2);
        expect(h.events, ['error: Bad state: key']);
        h.async.elapse(every);
        expect(h.events.last, [('a', 1), ('b', 2)]);
        expect(h.counts, [3, 2, 0, 0]);
      });
    });

    test('exception starts no timer', () {
      run(key: (_) => throw StateError('key'), (h) {
        h.add('a', 1);
        expect(h.timers, 0);
      });
    });
  });

  group('maxKeys', () {
    test('below 1 is rejected immediately', () {
      for (final bad in [0, -1]) {
        expect(
          () => const Stream<Tick>.empty().conflateBy(keyOf, maxKeys: bad),
          throwsRangeError,
        );
      }
    });

    test('flushes early when a new key arrives at a full buffer', () {
      run(maxKeys: 2, (h) {
        h
          ..add('a', 1)
          ..add('b', 1)
          ..async.elapse(almost)
          ..add('b', 2);
        expect(h.events, isEmpty, reason: 'a known key needs no room');

        h.add('c', 1);
        expect(h.events, [
          [('a', 1), ('b', 2)],
        ]);
        expect(h.timers, 1);

        h.async.elapse(almost);
        expect(h.events, hasLength(1), reason: 'c gets a full interval');
        h.async.elapse(ms);
        expect(h.events.last, [('c', 1)]);
        expect(h.counts, [4, 3, 1, 0]);
      });
    });

    test('evicts the oldest key while paused', () {
      run(maxKeys: 2, (h) {
        h.sub.pause();
        h
          ..add('a', 1)
          ..add('b', 1)
          ..add('a', 2)
          ..add('c', 1)
          ..async.elapse(every);
        expect(h.events, isEmpty);

        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events, [
          [('b', 1), ('c', 1)],
        ]);
        expect(h.counts, [4, 2, 1, 1]);
      });
    });

    test('of 1 works in both modes', () {
      run(maxKeys: 1, (h) {
        h
          ..add('a', 1)
          ..add('b', 1);
        expect(h.events, [
          [('a', 1)],
        ]);
        h.sub.pause();
        h
          ..add('c', 1)
          ..async.elapse(every);
        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events.last, [('c', 1)]);
        expect(h.counts, [3, 2, 0, 1]);
      });
    });
  });

  group('pause and resume', () {
    test('keeps reading the source and conflating, with no repeat timer', () {
      run((h) {
        h.sub.pause();
        expect(h.source.isPaused, isFalse);
        h.add('a', 1);
        h.async.elapse(every * 5);
        expect(h.timers, 0);
        h
          ..add('a', 2)
          ..add('b', 1);
        expect(h.timers, 0, reason: 'the flush is already due');
        h.async.elapse(every * 5);
        expect(h.events, isEmpty);

        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events, [
          [('a', 2), ('b', 1)],
        ]);
      });
    });

    test('resume before the interval has passed waits for the timer', () {
      run((h) {
        h.add('a', 1);
        h.sub.pause();
        h.async.elapse(almost);
        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events, isEmpty);
        h.async.elapse(ms);
        expect(h.events, hasLength(1));
      });
    });

    test('a new window starts after a flush on resume', () {
      run((h) {
        h.add('a', 1);
        h.sub.pause();
        h.async.elapse(every);
        h.sub.resume();
        h.async.flushMicrotasks();
        h.add('a', 2);
        h.sub.pause();
        h.sub.resume();
        h.async.elapse(almost);
        expect(h.events, hasLength(1));
        h.async.elapse(ms);
        expect(h.events.last, [('a', 2)]);
      });
    });

    test('nested pauses need matching resumes', () {
      run((h) {
        h.add('a', 1);
        h.sub
          ..pause()
          ..pause();
        h.async.elapse(every);
        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events, isEmpty);
        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events, hasLength(1));
      });
    });

    test('`await for` with a slow body sees fresh values, never a backlog', () {
      fakeAsync((async) {
        final source = StreamController<Tick>();
        final stats = ConflationStats();
        final seen = <List<Tick>>[];

        Future<void> consume() async {
          final batches = source.stream.conflateBy(
            keyOf,
            every: every,
            stats: stats,
          );
          await for (final batch in batches) {
            seen.add(batch);
            await Future<void>.delayed(every * 10);
          }
        }

        unawaited(consume());
        async.flushMicrotasks();
        // One tick every 10 ms: at 10, 20, ... 2000 ms.
        for (var i = 1; i <= 200; i++) {
          async.elapse(const Duration(milliseconds: 10));
          source.add(('a', i));
        }
        source.close();
        async.elapse(every * 30);

        // First flush at 110 ms, then one per 1000 ms body, then the rest.
        expect(seen, hasLength(3));
        expect(seen[0].single.$2, inInclusiveRange(10, 11));
        expect(seen[1].single.$2, inInclusiveRange(110, 111));
        expect(seen[2], [('a', 200)]);
        expect(stats.received, 200);
        expect(stats.delivered + stats.conflated, 200);
        expect(async.pendingTimers, isEmpty);
      });
    });

    test('`await for` ends after the final batch', () async {
      final source = StreamController<Tick>()..add(('a', 1));
      unawaited(source.close());
      final seen = <List<Tick>>[];
      await for (final batch in source.stream.conflateBy(keyOf)) {
        seen.add(batch);
      }
      expect(seen, [
        [('a', 1)],
      ]);
    });

    test('`await for` with break cancels the source', () async {
      var cancelled = false;
      final source = StreamController<Tick>(onCancel: () => cancelled = true)
        ..add(('a', 1));
      await for (final batch in source.stream.conflateBy(keyOf, every: ms)) {
        expect(batch, [('a', 1)]);
        break;
      }
      expect(cancelled, isTrue);
    });
  });

  group('source error', () {
    test('flushes pending values first, then is forwarded', () {
      run((h) {
        h.add('a', 1);
        h.source.addError('boom');
        expect(h.events, [
          [('a', 1)],
          'error: boom',
        ]);
        expect(h.timers, 0);

        h
          ..add('a', 2)
          ..async.elapse(every);
        expect(h.events.last, [('a', 2)]);
      });
    });

    test('with nothing pending emits no empty batch', () {
      run((h) {
        h.source.addError('boom');
        expect(h.events, ['error: boom']);
      });
    });

    test('while paused is forwarded and leaves values conflating', () {
      run((h) {
        h.sub.pause();
        h.add('a', 1);
        h.source.addError('boom');
        h
          ..add('a', 2)
          ..async.elapse(every);
        expect(h.events, isEmpty);

        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events, [
          'error: boom',
          [('a', 2)],
        ]);
      });
    });

    test('keeps the original stack trace', () {
      fakeAsync((async) {
        final trace = StackTrace.current;
        final source = StreamController<Tick>(sync: true);
        StackTrace? received;
        source.stream
            .conflateBy(keyOf)
            .listen(null, onError: (Object _, StackTrace s) => received = s);
        source.addError('boom', trace);
        expect(received, same(trace));
      });
    });

    test('with cancelOnError cancels the source', () async {
      final source = StreamController<Tick>(sync: true);
      final events = <Object>[];
      source.stream
          .conflateBy(keyOf)
          .listen(events.add, onError: events.add, cancelOnError: true);
      source
        ..add(('a', 1))
        ..addError('boom');
      await pumpEventQueue();
      expect(events, [
        [('a', 1)],
        'boom',
      ]);
      expect(source.hasListener, isFalse);
    });
  });

  group('done', () {
    test('flushes pending values, then closes', () {
      run((h) {
        h.add('a', 1);
        h.source.close();
        h.async.flushMicrotasks();
        expect(h.events, [
          [('a', 1)],
          'done',
        ]);
        expect(h.timers, 0);
      });
    });

    test('with nothing pending just closes', () {
      run((h) {
        h.source.close();
        h.async.flushMicrotasks();
        expect(h.events, ['done']);
      });
    });

    test('while paused delivers the rest on resume', () {
      run((h) {
        h.sub.pause();
        h.add('a', 1);
        h.source.close();
        h.async.elapse(every);
        expect(h.events, isEmpty);
        expect(h.timers, 0);

        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events, [
          [('a', 1)],
          'done',
        ]);
      });
    });

    test('then cancelling while still paused completes', () async {
      final source = StreamController<Tick>(sync: true);
      final sub = source.stream.conflateBy(keyOf).listen(null)..pause();
      source.add(('a', 1));
      unawaited(source.close());
      await sub.cancel();
    });
  });

  group('cancel', () {
    test('stops the timer, drops pending values and cancels the source', () {
      run((h) {
        h.add('a', 1);
        h.sub.cancel();
        expect(h.timers, 0);
        expect(h.source.hasListener, isFalse);
        h.async.elapse(every);
        expect(h.events, isEmpty);
        expect(h.counts, [1, 0, 0, 0]);
      });
    });

    test('waits for the source to finish cancelling', () {
      fakeAsync((async) {
        final gate = Completer<void>();
        final source = StreamController<Tick>(onCancel: () => gate.future);
        var cancelled = false;
        source.stream
            .conflateBy(keyOf)
            .listen(null)
            .cancel()
            .then((_) => cancelled = true);
        async.flushMicrotasks();
        expect(cancelled, isFalse);
        gate.complete();
        async.flushMicrotasks();
        expect(cancelled, isTrue);
      });
    });
  });

  group('reentrancy', () {
    test('values added while a batch is delivered go to the next batch', () {
      run((h) {
        h.onBatch = (batch) {
          if (h.events.length == 1) h.add('a', 2);
        };
        h
          ..add('a', 1)
          ..async.elapse(every);
        expect(h.events, [
          [('a', 1)],
        ]);
        expect(h.timers, 1);
        h.async.elapse(every);
        expect(h.events.last, [('a', 2)]);
        expect(h.timers, 0);
      });
    });

    test('adding during an early flush loses and reorders nothing', () {
      run(maxKeys: 1, (h) {
        h.onBatch = (batch) {
          if (batch.single.$1 == 'a') h.add('c', 1);
        };
        h
          ..add('a', 1)
          ..add('b', 1)
          ..async.elapse(every);
        expect(h.events, [
          [('a', 1)],
          [('b', 1)],
          [('c', 1)],
        ]);
        expect(h.counts, [3, 3, 0, 0]);
      });
    });

    test('cancelling during an early flush leaves no timer behind', () {
      run(maxKeys: 1, (h) {
        h.onBatch = (_) => h.sub.cancel();
        h
          ..add('a', 1)
          ..add('b', 1);
        expect(h.events, hasLength(1));
        expect(h.timers, 0);
        expect(h.source.hasListener, isFalse);
      });
    });

    test('cancelling during the flush before an error drops the error', () {
      run((h) {
        h.onBatch = (_) => h.sub.cancel();
        h.add('a', 1);
        h.source.addError('boom');
        h.async.flushMicrotasks();
        expect(h.events, hasLength(1));
        expect(h.timers, 0);
      });
    });

    test('pausing during delivery takes effect at once', () {
      run(maxKeys: 1, (h) {
        h.onBatch = (_) => h.sub.pause();
        h
          ..add('a', 1)
          ..add('b', 1)
          ..add('c', 1)
          ..async.elapse(every);
        expect(h.events, [
          [('a', 1)],
        ]);
        expect(h.stats.evicted, 1);
        h.sub.resume();
        h.async.flushMicrotasks();
        expect(h.events.last, [('c', 1)]);
      });
    });

    test('a batch is not changed by later values', () {
      run((h) {
        h
          ..add('a', 1)
          ..async.elapse(every);
        final first = h.events.first;
        h
          ..add('a', 2)
          ..add('b', 2)
          ..async.elapse(every);
        expect(first, [('a', 1)]);
      });
    });
  });

  group('stream contract', () {
    test('output is single-subscription, even for a broadcast source', () {
      final source = StreamController<Tick>.broadcast();
      final output = source.stream.conflateBy(keyOf);
      expect(output.isBroadcast, isFalse);
      output.listen(null);
      expect(() => output.listen(null), throwsStateError);
    });

    test('does not listen to the source until listened to', () {
      final source = StreamController<Tick>();
      final output = source.stream.conflateBy(keyOf);
      expect(source.hasListener, isFalse);
      output.listen(null);
      expect(source.hasListener, isTrue);
    });
  });

  test('stats account for every value', () {
    run(maxKeys: 3, (h) {
      for (var i = 0; i < 1000; i++) {
        if (i == 300) h.sub.pause();
        if (i == 600) h.sub.resume();
        h.add('${i * 7 % 5}', i);
        h.async.elapse(ms * (i % 9));
      }
      h.source.close();
      h.async.flushMicrotasks();
      final delivered = h.events
          .whereType<List<Tick>>()
          .expand((batch) => batch)
          .length;
      expect(h.stats.received, 1000);
      expect(h.stats.delivered, delivered);
      expect(h.stats.evicted, greaterThan(0));
      expect(
        h.stats.delivered + h.stats.conflated + h.stats.evicted,
        h.stats.received,
      );
    });
  });
}
