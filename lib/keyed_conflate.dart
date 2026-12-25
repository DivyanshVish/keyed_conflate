/// Keeps only the latest value per key from a high-frequency stream and
/// delivers those values in timed batches.
///
/// **This is lossy by design.** Use it for state that is replaced by the next
/// value, such as quotes or sensor readings. Never use it for trades, orders,
/// audit logs or anything else where every event matters.
library;

import 'dart:async';

/// Counters filled in by [KeyedConflate.conflateBy].
///
/// Create one, pass it in, and read it at any time. Passing the same instance
/// to several streams adds their counts together.
///
/// A received value ends up delivered, conflated or evicted, unless it is still
/// pending, was pending when the subscription was cancelled, or made `keyOf` or
/// `merge` throw.
final class ConflationStats {
  int _received = 0;
  int _delivered = 0;
  int _conflated = 0;
  int _evicted = 0;

  /// Values read from the source.
  int get received => _received;

  /// Values emitted in a batch.
  int get delivered => _delivered;

  /// Values replaced by, or merged into, a newer value for the same key.
  int get conflated => _conflated;

  /// Values dropped because the buffer was full while the consumer was paused.
  int get evicted => _evicted;
}

/// Adds [conflateBy] to every stream.
extension KeyedConflate<T> on Stream<T> {
  /// Emits batches holding at most one value, the latest, per key.
  ///
  /// **Lossy: intermediate values are discarded.** Not suitable for trades,
  /// orders, audit logs or anything else where every event matters.
  ///
  /// The first value to reach an empty buffer starts a single timer, shared by
  /// all keys. After [every], the buffer is emitted as one list, in the order
  /// the keys first arrived. No timer runs while the buffer is empty.
  ///
  /// ```dart
  /// ticks
  ///     .conflateBy((tick) => tick.symbol)
  ///     .listen((batch) => render(batch));
  /// ```
  ///
  /// * [keyOf] returns the key of a value. Keys need a consistent `==` and
  ///   `hashCode`.
  /// * [maxKeys] bounds the buffer and must be at least 1. When a new key
  ///   arrives at a full buffer, the buffer is emitted early or, if the
  ///   consumer is paused, the oldest key is evicted.
  /// * [merge] combines the pending value with the next one for the same key,
  ///   for example to sum volumes. By default the next value wins.
  /// * [stats] receives counts of what was delivered and dropped.
  ///
  /// **Pausing** the subscription, as `await for` does while its body runs,
  /// does not pause the source: values keep being conflated, and are emitted on
  /// resume if [every] has passed.
  ///
  /// **Errors** from the source are forwarded after any pending values. While
  /// paused, pending values stay in the buffer and errors are queued for
  /// resume; errors are never conflated, so [maxKeys] does not bound them. If
  /// [keyOf] or [merge] throws, the error is forwarded, that value is dropped
  /// and pending values are left alone.
  ///
  /// When the source is done, pending values are emitted and the stream closes.
  /// Cancelling discards them.
  ///
  /// The returned stream is single-subscription and delivers synchronously from
  /// the timer or source event that triggered the batch.
  Stream<List<T>> conflateBy<K>(
    K Function(T value) keyOf, {
    Duration every = const Duration(milliseconds: 100),
    int maxKeys = 10000,
    T Function(T pending, T next)? merge,
    ConflationStats? stats,
  }) {
    if (maxKeys < 1) throw RangeError.range(maxKeys, 1, null, 'maxKeys');

    final counts = stats ?? ConflationStats();
    final buffer = <K, T>{};
    Timer? timer;
    var overdue = false;
    late final StreamSubscription<T> subscription;

    // Synchronous, so that a listener pausing on a batch takes effect before
    // the next source event instead of letting batches queue up.
    late final StreamController<List<T>> controller;

    List<T> takeBatch() {
      timer?.cancel();
      timer = null;
      overdue = false;
      final batch = buffer.values.toList(growable: false);
      buffer.clear();
      return batch;
    }

    // Listeners may add, pause or cancel from inside this call, so callers must
    // leave the buffer and timer consistent before making it.
    void emit(List<T> batch) {
      if (batch.isEmpty) return;
      counts._delivered += batch.length;
      controller.add(batch);
    }

    void onTimer() {
      timer = null;
      if (controller.isPaused) {
        overdue = true;
      } else {
        emit(takeBatch());
      }
    }

    void onData(T value) {
      counts._received++;
      var fullBatch = <T>[];
      try {
        final key = keyOf(value);
        if (buffer.containsKey(key)) {
          buffer[key] = merge == null ? value : merge(buffer[key] as T, value);
          counts._conflated++;
          return;
        }
        if (buffer.length >= maxKeys) {
          if (controller.isPaused) {
            // shortcut: on the Dart VM `keys.first` skips slots of removed keys,
            // so cost grows with maxKeys; use a linked list if that matters.
            buffer.remove(buffer.keys.first);
            counts._evicted++;
          } else {
            fullBatch = takeBatch();
          }
        }
        buffer[key] = value;
      } catch (error, stackTrace) {
        controller.addError(error, stackTrace);
        return;
      }
      if (!overdue) timer ??= Timer(every, onTimer);
      emit(fullBatch);
    }

    controller = StreamController<List<T>>(
      sync: true,
      onListen: () {
        subscription = listen(
          onData,
          onError: (Object error, StackTrace stackTrace) {
            if (!controller.isPaused) emit(takeBatch());
            controller.addError(error, stackTrace);
          },
          onDone: () {
            emit(takeBatch());
            // Nothing left to cancel, and waiting for it would delay `done`.
            controller.onCancel = null;
            controller.close();
          },
        );
      },
      onResume: () {
        if (overdue) emit(takeBatch());
      },
      onCancel: () {
        takeBatch();
        return subscription.cancel();
      },
    );
    return controller.stream;
  }
}
