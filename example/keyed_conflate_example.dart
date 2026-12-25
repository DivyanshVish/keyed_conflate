import 'dart:async';
import 'dart:math';

import 'package:keyed_conflate/keyed_conflate.dart';

typedef Tick = ({String symbol, double price});

/// Simulated feed: a random symbol moves every millisecond.
Stream<Tick> simulatedTicks() {
  final random = Random();
  final prices = {'AAPL': 190.0, 'GOOG': 140.0, 'MSFT': 410.0, 'TSLA': 250.0};
  final symbols = prices.keys.toList();
  return Stream.periodic(const Duration(milliseconds: 1), (_) {
    final symbol = symbols[random.nextInt(symbols.length)];
    final price = prices[symbol]! + random.nextDouble() - 0.5;
    prices[symbol] = price;
    return (symbol: symbol, price: price);
  });
}

Future<void> main() async {
  final stats = ConflationStats();

  final batches = simulatedTicks()
      .conflateBy(
        (tick) => tick.symbol,
        every: const Duration(milliseconds: 250),
        stats: stats,
      )
      .take(8);

  await for (final batch in batches) {
    print(
      batch
          .map((tick) => '${tick.symbol} ${tick.price.toStringAsFixed(2)}')
          .join('  '),
    );
  }

  print(
    'received ${stats.received}, delivered ${stats.delivered}, '
    'conflated ${stats.conflated}, evicted ${stats.evicted}',
  );
}
