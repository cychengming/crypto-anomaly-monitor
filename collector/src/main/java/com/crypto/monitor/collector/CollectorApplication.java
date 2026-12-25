package com.crypto.monitor.collector;

import com.crypto.monitor.collector.binance.BinanceConnectivityChecker;
import com.crypto.monitor.collector.binance.BinanceKafkaCollector;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Entry point for the Binance market-data collector.
 *
 * <p>Supports {@code --mode=collect} (default, streams combined {@code @aggTrade} into Kafka) and
 * {@code --mode=check} (Stage 0 REST/WebSocket connectivity verifier).
 */
public final class CollectorApplication {

    private CollectorApplication() {
    }

    public static void main(String[] args) {
        String mode = "collect";
        List<String> forwarded = new ArrayList<>();

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.startsWith("--mode=")) {
                mode = arg.substring("--mode=".length());
            } else if ("--mode".equals(arg) && i + 1 < args.length) {
                mode = args[++i];
            } else {
                forwarded.add(arg);
            }
        }

        String[] remainingArgs = forwarded.toArray(String[]::new);
        boolean ok = switch (mode.trim().toLowerCase(Locale.ROOT)) {
            case "collect" -> new BinanceKafkaCollector().run(remainingArgs);
            case "check" -> new BinanceConnectivityChecker().run(remainingArgs);
            default -> throw new IllegalArgumentException("Unsupported --mode: " + mode + " (expected collect or check)");
        };

        if (!ok) {
            System.exit(1);
        }
    }
}
