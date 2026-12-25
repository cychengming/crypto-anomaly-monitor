package com.crypto.monitor.flink.window;

import com.crypto.monitor.common.model.AggTradeEvent;
import java.math.BigDecimal;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Event-time-aware trade window aggregator.
 *
 * <p>Determines {@code firstPrice} and {@code lastPrice} strictly by {@code (tradeTime, aggTradeId)}
 * rather than arrival order so live runs and out-of-order replays match identically.
 */
public class TradeWindowAggregateFunction
        implements AggregateFunction<AggTradeEvent, TradeWindowAccumulator, TradeWindowAccumulator> {

    private static final long serialVersionUID = 1L;

    @Override
    public TradeWindowAccumulator createAccumulator() {
        return new TradeWindowAccumulator();
    }

    @Override
    public TradeWindowAccumulator add(AggTradeEvent event, TradeWindowAccumulator acc) {
        if (event == null || event.getPrice() == null || event.getQuantity() == null) {
            return acc;
        }

        long tradeTime = event.getTradeTime();
        long aggTradeId = event.getAggTradeId();
        BigDecimal price = event.getPrice();
        BigDecimal qty = event.getQuantity();

        if (acc.getTradeCount() == 0
                || isEarlier(tradeTime, aggTradeId, acc.getMinTradeTime(), acc.getMinAggTradeId())) {
            acc.setMinTradeTime(tradeTime);
            acc.setMinAggTradeId(aggTradeId);
            acc.setFirstPrice(price);
        }

        if (acc.getTradeCount() == 0
                || isLater(tradeTime, aggTradeId, acc.getMaxTradeTime(), acc.getMaxAggTradeId())) {
            acc.setMaxTradeTime(tradeTime);
            acc.setMaxAggTradeId(aggTradeId);
            acc.setLastPrice(price);
        }

        if (acc.getHigh() == null || price.compareTo(acc.getHigh()) > 0) {
            acc.setHigh(price);
        }
        if (acc.getLow() == null || price.compareTo(acc.getLow()) < 0) {
            acc.setLow(price);
        }

        acc.setVolume(acc.getVolume().add(qty));
        acc.setTurnover(acc.getTurnover().add(price.multiply(qty)));
        acc.setTradeCount(acc.getTradeCount() + 1L);
        if (event.isBackfilled()) {
            acc.setContainsBackfilled(true);
        }
        return acc;
    }

    @Override
    public TradeWindowAccumulator getResult(TradeWindowAccumulator accumulator) {
        return accumulator;
    }

    @Override
    public TradeWindowAccumulator merge(TradeWindowAccumulator a, TradeWindowAccumulator b) {
        if (a.getTradeCount() == 0) {
            return b;
        }
        if (b.getTradeCount() == 0) {
            return a;
        }

        TradeWindowAccumulator merged = new TradeWindowAccumulator();
        if (isEarlier(a.getMinTradeTime(), a.getMinAggTradeId(), b.getMinTradeTime(), b.getMinAggTradeId())) {
            merged.setMinTradeTime(a.getMinTradeTime());
            merged.setMinAggTradeId(a.getMinAggTradeId());
            merged.setFirstPrice(a.getFirstPrice());
        } else {
            merged.setMinTradeTime(b.getMinTradeTime());
            merged.setMinAggTradeId(b.getMinAggTradeId());
            merged.setFirstPrice(b.getFirstPrice());
        }

        if (isLater(a.getMaxTradeTime(), a.getMaxAggTradeId(), b.getMaxTradeTime(), b.getMaxAggTradeId())) {
            merged.setMaxTradeTime(a.getMaxTradeTime());
            merged.setMaxAggTradeId(a.getMaxAggTradeId());
            merged.setLastPrice(a.getLastPrice());
        } else {
            merged.setMaxTradeTime(b.getMaxTradeTime());
            merged.setMaxAggTradeId(b.getMaxAggTradeId());
            merged.setLastPrice(b.getLastPrice());
        }

        merged.setHigh(a.getHigh().compareTo(b.getHigh()) >= 0 ? a.getHigh() : b.getHigh());
        merged.setLow(a.getLow().compareTo(b.getLow()) <= 0 ? a.getLow() : b.getLow());
        merged.setVolume(a.getVolume().add(b.getVolume()));
        merged.setTurnover(a.getTurnover().add(b.getTurnover()));
        merged.setTradeCount(a.getTradeCount() + b.getTradeCount());
        merged.setContainsBackfilled(a.isContainsBackfilled() || b.isContainsBackfilled());
        return merged;
    }

    private static boolean isEarlier(long t1, long id1, long t2, long id2) {
        return t1 < t2 || (t1 == t2 && id1 < id2);
    }

    private static boolean isLater(long t1, long id1, long t2, long id2) {
        return t1 > t2 || (t1 == t2 && id1 > id2);
    }
}
