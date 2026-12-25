/// Compares `conflateBy` with two rxdart pipelines for 500 keys.
///
/// Timers are captured by a zone and fired by hand at the end of each window,
/// so elapsed time is processing cost only: no waiting is included, and neither
/// is the platform's own cost of scheduling the timers counted here.
///
///     dart run benchmark/conflate_benchmark.dart
library;

import 'dart:async';

import 'package:keyed_conflate/keyed_conflate.dart';
import 'package:rxdart/rxdart.dart';

typedef Tick = ({int key, int value});

const keyCount = 500;
const windows = 200;
const repeats = 7;
const every = Duration(milliseconds: 100);

int keyOf(Tick tick) => tick.key;

/// Builds a pipeline and reports each callback's number of values.
typedef Pipeline =
    StreamSubscription<void> Function(
      Stream<Tick> source,
      void Function(int values) onCallback,
    );

final pipelines = <String, Pipeline>{
  'conflateBy': (source, onCallback) => source
      .conflateBy(keyOf, every: every)
      .listen((batch) => onCallback(batch.length)),
  'rxdart groupBy+throttleTime': (source, onCallback) => source
      .groupBy(keyOf)
      .flatMap(
        (group) => group.throttleTime(every, trailing: true, leading: false),
      )
      .listen((_) => onCallback(1)),
  'rxdart bufferTime+dedupe': (source, onCallback) => source
      .bufferTime(every)
      .map((all) => {for (final tick in all) tick.key: tick}.values.toList())
      .listen((batch) => onCallback(batch.length)),
};

/// Records timers instead of scheduling them.
class ManualTimers {
  var fired = 0;
  var _pending = <_ManualTimer>[];

  late final zone = Zone.current.fork(
    specification: ZoneSpecification(
      createTimer: (_, _, _, _, callback) =>
          _add(_ManualTimer((_) => callback(), periodic: false)),
      createPeriodicTimer: (_, _, _, _, callback) =>
          _add(_ManualTimer(callback, periodic: true)),
    ),
  );

  Timer _add(_ManualTimer timer) {
    _pending.add(timer);
    return timer;
  }

  void fireAll() {
    final due = _pending;
    _pending = [];
    for (final timer in due) {
      if (!timer.isActive) continue;
      fired++;
      timer.tick++;
      if (timer.periodic) {
        _pending.add(timer);
      } else {
        timer.isActive = false;
      }
      timer.callback(timer);
    }
  }
}

class _ManualTimer implements Timer {
  _ManualTimer(this.callback, {required this.periodic});

  final void Function(Timer) callback;
  final bool periodic;

  @override
  bool isActive = true;

  @override
  int tick = 0;

  @override
  void cancel() => isActive = false;
}

typedef Result = ({int timers, int callbacks, int values, int micros});

Future<Result> measure(Pipeline pipeline, int updatesPerKey) async {
  final events = [
    for (var update = 0; update < updatesPerKey; update++)
      for (var key = 0; key < keyCount; key++) (key: key, value: update),
  ];
  // Runs in the outer zone, so it lets microtasks finish without being fired.
  Future<void> drain() => Future<void>(() {});

  final timers = ManualTimers();
  final source = StreamController<Tick>(sync: true);
  var callbacks = 0;
  var values = 0;
  final subscription = timers.zone.run(
    () => pipeline(source.stream, (count) {
      callbacks++;
      values += count;
    }),
  );

  final watch = Stopwatch()..start();
  for (var window = 0; window < windows; window++) {
    timers.zone.run(() => events.forEach(source.add));
    await drain();
    timers.zone.run(timers.fireAll);
    await drain();
  }
  watch.stop();

  await subscription.cancel();
  return (
    timers: timers.fired,
    callbacks: callbacks,
    values: values,
    micros: watch.elapsedMicroseconds,
  );
}

Future<void> main() async {
  print(
    '$keyCount keys, $windows windows, median of $repeats runs '
    'after one warm-up\n',
  );
  for (final updatesPerKey in [1, 20]) {
    print(
      '$updatesPerKey update(s) per key per window '
      '(${keyCount * updatesPerKey * windows} events)',
    );
    print('| Pipeline | Timers fired | Callbacks | Values | Elapsed ms |');
    print('|---|---:|---:|---:|---:|');

    final results = {for (final name in pipelines.keys) name: <Result>[]};
    // Interleaved, so that drift affects every pipeline alike.
    for (var run = 0; run <= repeats; run++) {
      for (final MapEntry(key: name, value: pipeline) in pipelines.entries) {
        final result = await measure(pipeline, updatesPerKey);
        if (run > 0) results[name]!.add(result);
      }
    }
    for (final MapEntry(key: name, value: runs) in results.entries) {
      runs.sort((a, b) => a.micros.compareTo(b.micros));
      final median = runs[runs.length ~/ 2];
      print(
        '| $name | ${median.timers} | ${median.callbacks} | ${median.values} '
        '| ${(median.micros / 1000).toStringAsFixed(1)} |',
      );
    }
    print('');
  }
}
