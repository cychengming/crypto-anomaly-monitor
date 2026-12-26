package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * Stateless Active-Active HA {@link OmsStateStore} backed by atomic Redis Lua scripts.
 * Enables multiple {@code risk-gateway} replicas behind a load balancer with zero split-brain
 * exposure overshoots, zero double-fills, and persistent ledger state across pod restarts.
 */
public final class RedisLuaOmsStateStore implements OmsStateStore {

    private static final String ORDER_INDEX_KEY = "risk:oms:order_index";
    private static final String ACCOUNTS_SET_KEY = "risk:oms:accounts";
    private static final String CONTROL_PREFIX = "risk:control:";
    private static final String MARK_PREFIX = "market:latest:";

    private static final String LUA_RESERVE_ORDER = """
            local ledgerKey = KEYS[1]
            local posKey = KEYS[2]
            local avgKey = KEYS[3]
            local pendingKey = KEYS[4]
            local rateKey = KEYS[5]
            local controlKey = KEYS[6]
            local markKey = KEYS[7]
            local orderIndexKey = KEYS[8]
            local accountsKey = KEYS[9]

            local accountId = ARGV[1]
            local orderId = ARGV[2]
            local symbol = ARGV[3]
            local side = ARGV[4]
            local orderType = ARGV[5]
            local qtyStr = ARGV[6]
            local limitPriceStr = ARGV[7]
            local reduceOnlyFlag = ARGV[8]
            local nowMs = tonumber(ARGV[9])
            local maxMarkAgeMs = tonumber(ARGV[10])
            local initialEquityStr = ARGV[11]
            local maxOrderQty = tonumber(ARGV[12])
            local maxOrderNotional = tonumber(ARGV[13])
            local maxSymbolNotional = tonumber(ARGV[14])
            local maxGrossNotional = tonumber(ARGV[15])
            local maxLeverage = tonumber(ARGV[16])
            local priceCollarPct = tonumber(ARGV[17])
            local maxOrdersPerSec = tonumber(ARGV[18])
            local fallbackEvalPrice = tonumber(ARGV[19]) or 0

            redis.call('SADD', accountsKey, accountId)
            redis.call('HSETNX', ledgerKey, 'cash_balance', initialEquityStr)
            redis.call('HSETNX', ledgerKey, 'realized_pnl', '0')

            -- 1. Order-rate throttle (1-second sliding window)
            local windowStart = nowMs - 1000
            redis.call('ZREMRANGEBYSCORE', rateKey, '-inf', windowStart)
            local recentCount = redis.call('ZCARD', rateKey)
            if recentCount >= maxOrdersPerSec then
                return {0, 429, 'ORDER_RATE_LIMIT', 'Exceeded max_orders_per_sec=' .. ARGV[18], '', 0}
            end
            redis.call('ZADD', rateKey, nowMs, orderId)
            redis.call('EXPIRE', rateKey, 5)

            -- 2. Control state check
            local controlState = redis.call('HGET', controlKey, 'control_state')
            if (not controlState) or (controlState == '') then
                controlState = 'ACTIVE'
            end
            if controlState == 'HALTED' then
                return {0, 423, 'ACCOUNT_HALTED', 'Account control_state is HALTED', '', 0}
            end

            local function parsePending(raw)
                local parts = {}
                for token in string.gmatch(raw .. '|', '([^|]*)|') do
                    table.insert(parts, token)
                end
                return parts
            end

            local qtyNum = tonumber(qtyStr)
            local currentPos = tonumber(redis.call('HGET', posKey, symbol)) or 0
            local signedQty = (side == 'BUY') and qtyNum or (-qtyNum)

            local reducing = false
            local allPendingRaw = redis.call('HGETALL', pendingKey)
            if currentPos ~= 0 then
                local sameSign = (currentPos > 0 and signedQty > 0) or (currentPos < 0 and signedQty < 0)
                if not sameSign then
                    local sameDirPending = 0
                    for i = 1, #allPendingRaw, 2 do
                        local parts = parsePending(allPendingRaw[i + 1])
                        if parts[2] == symbol then
                            local pQty = tonumber(parts[5]) or 0
                            local pSigned = (parts[3] == 'BUY') and pQty or (-pQty)
                            local oppSign = (currentPos > 0 and pSigned < 0) or (currentPos < 0 and pSigned > 0)
                            if oppSign then
                                sameDirPending = sameDirPending + math.abs(pSigned)
                            end
                        end
                    end
                    if (sameDirPending + math.abs(signedQty)) <= (math.abs(currentPos) + 1e-9) then
                        reducing = true
                    end
                end
            end

            if (controlState == 'REDUCE_ONLY' or reduceOnlyFlag == '1') and (not reducing) then
                return {0, 422, 'REDUCE_ONLY_ACTIVE', 'Order increases exposure while control_state=' .. controlState, '', 0}
            end

            -- 3. Fail-closed stale market price check
            local markPriceRaw = redis.call('HGET', markKey, 'latest_price')
            local markTimeRaw = redis.call('HGET', markKey, 'event_time')
            local markPrice = tonumber(markPriceRaw)
            local markTime = tonumber(markTimeRaw)
            local stale = true
            if markPrice and markPrice > 0 and markTime then
                if maxMarkAgeMs <= 0 or (nowMs - markTime) <= maxMarkAgeMs then
                    stale = false
                end
            end

            if stale and (not reducing) then
                local mOut = (markPrice and markPrice > 0) and markPriceRaw or ''
                return {0, 503, 'STALE_MARK_PRICE', 'Missing or expired Redis mark price; failing closed', mOut, 0}
            end

            local evalPrice
            if markPrice and markPrice > 0 then
                evalPrice = markPrice
            elseif limitPriceStr ~= '' and tonumber(limitPriceStr) and tonumber(limitPriceStr) > 0 then
                evalPrice = tonumber(limitPriceStr)
            elseif fallbackEvalPrice > 0 then
                evalPrice = fallbackEvalPrice
            else
                evalPrice = 1
            end
            local evalPriceStr = string.format('%.8f', evalPrice)

            -- 4. Price collar for LIMIT orders
            if orderType == 'LIMIT' and markPrice and markPrice > 0 then
                local lp = tonumber(limitPriceStr)
                local deviation = math.abs(lp - markPrice) / markPrice
                if deviation > (priceCollarPct + 1e-12) then
                    return {0, 422, 'PRICE_COLLAR_BREACH', 'Limit price deviates ' .. string.format('%.8f', deviation) .. ' > collar ' .. ARGV[17], markPriceRaw, reducing and 1 or 0}
                end
            end

            -- 5. Fat-finger order quantity & notional caps
            if not reducing then
                if qtyNum > (maxOrderQty + 1e-9) then
                    return {0, 422, 'MAX_ORDER_QTY_EXCEEDED', 'Order qty ' .. qtyStr .. ' > max_order_qty ' .. ARGV[12], evalPriceStr, 0}
                end
                local orderNotional = qtyNum * evalPrice
                if orderNotional > (maxOrderNotional + 1e-6) then
                    return {0, 422, 'MAX_ORDER_NOTIONAL_EXCEEDED', 'Order notional ' .. string.format('%.4f', orderNotional) .. ' > max_order_notional ' .. ARGV[13], evalPriceStr, 0}
                end

                -- 6. Projected symbol exposure, gross exposure, and leverage INCLUDING all pending orders
                local filledPos = {}
                local buyReserved = {}
                local sellReserved = {}
                local refPrices = {}
                local symbols = {}

                local function trackSym(s)
                    if not symbols[s] then
                        symbols[s] = true
                    end
                end

                local allPosRaw = redis.call('HGETALL', posKey)
                for i = 1, #allPosRaw, 2 do
                    local s = allPosRaw[i]
                    local q = tonumber(allPosRaw[i + 1]) or 0
                    filledPos[s] = q
                    trackSym(s)
                    local m = tonumber(redis.call('HGET', 'market:latest:' .. s, 'latest_price'))
                    if (not m) or m <= 0 then
                        m = tonumber(redis.call('HGET', avgKey, s)) or 0
                    end
                    refPrices[s] = m
                end

                for i = 1, #allPendingRaw, 2 do
                    local parts = parsePending(allPendingRaw[i + 1])
                    local s = parts[2]
                    local pSide = parts[3]
                    local pQty = tonumber(parts[5]) or 0
                    local pReserved = tonumber(parts[7]) or 0
                    trackSym(s)
                    if pSide == 'BUY' then
                        buyReserved[s] = (buyReserved[s] or 0) + pQty
                    else
                        sellReserved[s] = (sellReserved[s] or 0) + pQty
                    end
                    if not refPrices[s] then
                        refPrices[s] = pReserved
                    end
                end

                trackSym(symbol)
                if side == 'BUY' then
                    buyReserved[symbol] = (buyReserved[symbol] or 0) + qtyNum
                else
                    sellReserved[symbol] = (sellReserved[symbol] or 0) + qtyNum
                end
                refPrices[symbol] = evalPrice

                local projectedSymbol = 0
                local projectedGross = 0
                for s, _ in pairs(symbols) do
                    local f = filledPos[s] or 0
                    local maxLong = math.abs(f + (buyReserved[s] or 0))
                    local maxShort = math.abs(f - (sellReserved[s] or 0))
                    local worstQty = math.max(maxLong, maxShort)
                    local symNotional = worstQty * (refPrices[s] or 0)
                    if s == symbol then
                        projectedSymbol = symNotional
                    end
                    projectedGross = projectedGross + symNotional
                end

                if projectedSymbol > (maxSymbolNotional + 1e-6) then
                    return {0, 422, 'SYMBOL_EXPOSURE_EXCEEDED', 'Projected ' .. symbol .. ' exposure ' .. string.format('%.4f', projectedSymbol) .. ' > ' .. ARGV[14], evalPriceStr, 0}
                end
                if projectedGross > (maxGrossNotional + 1e-6) then
                    return {0, 422, 'GROSS_EXPOSURE_EXCEEDED', 'Projected gross exposure ' .. string.format('%.4f', projectedGross) .. ' > ' .. ARGV[15], evalPriceStr, 0}
                end
                local maxLeveragedGross = tonumber(initialEquityStr) * maxLeverage
                if projectedGross > (maxLeveragedGross + 1e-6) then
                    return {0, 422, 'MAX_LEVERAGE_EXCEEDED', 'Projected gross ' .. string.format('%.4f', projectedGross) .. ' > equity*maxLeverage ' .. string.format('%.4f', maxLeveragedGross), evalPriceStr, 0}
                end
            end

            -- 7. Atomically reserve pending order + global order index
            local encoded = table.concat({
                orderId, symbol, side, orderType, qtyStr, limitPriceStr, evalPriceStr, ARGV[9]
            }, '|')
            redis.call('HSET', pendingKey, orderId, encoded)
            redis.call('HSET', orderIndexKey, orderId, accountId)
            return {1, 201, 'OK', 'OK', evalPriceStr, reducing and 1 or 0}
            """;

    private static final String LUA_FILL_ORDER = """
            local orderIndexKey = KEYS[1]
            local orderId = ARGV[1]
            local overrideFillPrice = tonumber(ARGV[2]) or 0

            local accountId = redis.call('HGET', orderIndexKey, orderId)
            if (not accountId) or (accountId == '') then
                return {'NOT_FOUND'}
            end

            local ledgerKey = 'risk:oms:{' .. accountId .. '}:ledger'
            local posKey = 'risk:oms:{' .. accountId .. '}:positions'
            local avgKey = 'risk:oms:{' .. accountId .. '}:avg_entry'
            local pendingKey = 'risk:oms:{' .. accountId .. '}:pending'

            local raw = redis.call('HGET', pendingKey, orderId)
            if (not raw) or (raw == '') then
                redis.call('HDEL', orderIndexKey, orderId)
                return {'NOT_FOUND'}
            end
            redis.call('HDEL', pendingKey, orderId)
            redis.call('HDEL', orderIndexKey, orderId)

            local parts = {}
            for token in string.gmatch(raw .. '|', '([^|]*)|') do
                table.insert(parts, token)
            end
            local symbol = parts[2]
            local side = parts[3]
            local qty = tonumber(parts[5])
            local reservedPrice = tonumber(parts[7])

            local fillPrice = overrideFillPrice
            if fillPrice <= 0 then
                local live = tonumber(redis.call('HGET', 'market:latest:' .. symbol, 'latest_price'))
                if live and live > 0 then
                    fillPrice = live
                else
                    fillPrice = reservedPrice
                end
            end

            local signedDelta = (side == 'BUY') and qty or (-qty)
            local cashBalance = tonumber(redis.call('HGET', ledgerKey, 'cash_balance')) or 0
            local realizedPnl = tonumber(redis.call('HGET', ledgerKey, 'realized_pnl')) or 0
            cashBalance = cashBalance - (signedDelta * fillPrice)

            local oldQty = tonumber(redis.call('HGET', posKey, symbol)) or 0
            local oldAvg = tonumber(redis.call('HGET', avgKey, symbol)) or 0
            local newQty = oldQty + signedDelta

            if oldQty == 0 or (oldQty > 0 and signedDelta > 0) or (oldQty < 0 and signedDelta < 0) then
                local absOld = math.abs(oldQty)
                local absAdd = math.abs(signedDelta)
                local weightedAvg = (oldQty == 0)
                        and fillPrice
                        or ((oldAvg * absOld + fillPrice * absAdd) / (absOld + absAdd))
                redis.call('HSET', posKey, symbol, string.format('%.8f', newQty))
                redis.call('HSET', avgKey, symbol, string.format('%.8f', weightedAvg))
            else
                local closedQty = math.min(math.abs(oldQty), math.abs(signedDelta))
                local pnlPerUnit = (oldQty > 0) and (fillPrice - oldAvg) or (oldAvg - fillPrice)
                realizedPnl = realizedPnl + (closedQty * pnlPerUnit)

                if math.abs(newQty) <= 1e-10 then
                    redis.call('HDEL', posKey, symbol)
                    redis.call('HDEL', avgKey, symbol)
                elseif (newQty > 0 and oldQty > 0) or (newQty < 0 and oldQty < 0) then
                    redis.call('HSET', posKey, symbol, string.format('%.8f', newQty))
                else
                    redis.call('HSET', posKey, symbol, string.format('%.8f', newQty))
                    redis.call('HSET', avgKey, symbol, string.format('%.8f', fillPrice))
                end
            end

            redis.call('HSET', ledgerKey, 'cash_balance', string.format('%.8f', cashBalance))
            redis.call('HSET', ledgerKey, 'realized_pnl', string.format('%.8f', realizedPnl))

            return {accountId, raw, string.format('%.8f', fillPrice)}
            """;

    private static final String LUA_CANCEL_ORDER = """
            local orderIndexKey = KEYS[1]
            local orderId = ARGV[1]

            local accountId = redis.call('HGET', orderIndexKey, orderId)
            if (not accountId) or (accountId == '') then
                return {'NOT_FOUND'}
            end

            local pendingKey = 'risk:oms:{' .. accountId .. '}:pending'
            local raw = redis.call('HGET', pendingKey, orderId)
            redis.call('HDEL', pendingKey, orderId)
            redis.call('HDEL', orderIndexKey, orderId)
            if (not raw) or (raw == '') then
                return {'NOT_FOUND'}
            end
            return {accountId, raw}
            """;

    private static final String LUA_CANCEL_ALL = """
            local pendingKey = KEYS[1]
            local orderIndexKey = KEYS[2]

            local allPendingRaw = redis.call('HGETALL', pendingKey)
            if #allPendingRaw == 0 then
                return {}
            end
            local canceled = {}
            for i = 1, #allPendingRaw, 2 do
                local orderId = allPendingRaw[i]
                local raw = allPendingRaw[i + 1]
                redis.call('HDEL', orderIndexKey, orderId)
                table.insert(canceled, raw)
            end
            redis.call('DEL', pendingKey)
            return canceled
            """;

    private final JedisPool pool;
    private final MarkPriceProvider markPriceProvider;
    private final long maxMarkAgeMs;
    private final Set<String> knownAccountIds = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<String, BigDecimal> lastSeenPrices = new ConcurrentHashMap<>();

    public RedisLuaOmsStateStore(
            JedisPool pool,
            MarkPriceProvider markPriceProvider,
            long maxMarkAgeMs,
            Set<String> initialAccountIds) {
        this.pool = pool;
        this.markPriceProvider = markPriceProvider;
        this.maxMarkAgeMs = maxMarkAgeMs;
        if (initialAccountIds != null) {
            this.knownAccountIds.addAll(initialAccountIds);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public ReserveResult reserveOrder(
            String orderId,
            PreTradeRiskEngine.OrderRequest req,
            AccountRiskLimits limits,
            long nowMs) {
        String accountId = req.accountId().trim();
        String symbol = req.symbol().trim().toUpperCase(Locale.ROOT);
        String side = req.side().trim().toUpperCase(Locale.ROOT);
        String orderType = (req.orderType() == null || req.orderType().isBlank())
                ? "MARKET"
                : req.orderType().trim().toUpperCase(Locale.ROOT);
        BigDecimal fallbackPrice = lastSeenPrices.getOrDefault(symbol, BigDecimal.ZERO);

        knownAccountIds.add(accountId);

        List<String> keys = List.of(
                ledgerKey(accountId),
                positionsKey(accountId),
                avgEntryKey(accountId),
                pendingKey(accountId),
                rateKey(accountId),
                CONTROL_PREFIX + accountId,
                MARK_PREFIX + symbol,
                ORDER_INDEX_KEY,
                ACCOUNTS_SET_KEY);

        List<String> args = List.of(
                accountId,
                orderId,
                symbol,
                side,
                orderType,
                req.quantity().toPlainString(),
                req.limitPrice() != null ? req.limitPrice().toPlainString() : "",
                req.reduceOnly() ? "1" : "0",
                Long.toString(nowMs),
                Long.toString(maxMarkAgeMs),
                limits.getInitialEquity().toPlainString(),
                limits.getMaxOrderQty().toPlainString(),
                limits.getMaxOrderNotional().toPlainString(),
                limits.getMaxSymbolNotional().toPlainString(),
                limits.getMaxGrossNotional().toPlainString(),
                limits.getMaxLeverage().toPlainString(),
                limits.getPriceCollarPct().toPlainString(),
                Integer.toString(limits.getMaxOrdersPerSec()),
                fallbackPrice.toPlainString());

        try (Jedis jedis = pool.getResource()) {
            List<Object> res = (List<Object>) jedis.eval(LUA_RESERVE_ORDER, keys, args);
            boolean accepted = toLong(res.get(0)) == 1L;
            int httpStatus = (int) toLong(res.get(1));
            String reasonCode = toStr(res.get(2));
            String reasonDetail = toStr(res.get(3));
            String priceStr = toStr(res.get(4));
            BigDecimal evalPrice = priceStr.isEmpty() ? null : new BigDecimal(priceStr);
            if (evalPrice != null && evalPrice.signum() > 0) {
                lastSeenPrices.put(symbol, evalPrice);
            }
            boolean reducing = toLong(res.get(5)) == 1L;
            return new ReserveResult(accepted, httpStatus, reasonCode, reasonDetail, evalPrice, reducing);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public Optional<FilledOrderResult> fillOrder(String orderId, BigDecimal overrideFillPrice, long nowMs) {
        String overrideStr = overrideFillPrice != null && overrideFillPrice.signum() > 0
                ? overrideFillPrice.toPlainString()
                : "0";
        try (Jedis jedis = pool.getResource()) {
            List<Object> res = (List<Object>) jedis.eval(
                    LUA_FILL_ORDER,
                    List.of(ORDER_INDEX_KEY),
                    List.of(orderId, overrideStr, Long.toString(nowMs)));
            if (res == null || res.isEmpty() || "NOT_FOUND".equals(toStr(res.get(0)))) {
                return Optional.empty();
            }
            String accountId = toStr(res.get(0));
            PreTradeRiskEngine.PendingOrder pending = decodePending(accountId, toStr(res.get(1)));
            BigDecimal fillPrice = new BigDecimal(toStr(res.get(2)));
            return Optional.of(new FilledOrderResult(accountId, pending, fillPrice));
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public Optional<CanceledOrderResult> cancelOrder(String orderId) {
        try (Jedis jedis = pool.getResource()) {
            List<Object> res = (List<Object>) jedis.eval(
                    LUA_CANCEL_ORDER,
                    List.of(ORDER_INDEX_KEY),
                    List.of(orderId));
            if (res == null || res.isEmpty() || "NOT_FOUND".equals(toStr(res.get(0)))) {
                return Optional.empty();
            }
            String accountId = toStr(res.get(0));
            PreTradeRiskEngine.PendingOrder pending = decodePending(accountId, toStr(res.get(1)));
            return Optional.of(new CanceledOrderResult(accountId, pending));
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<PreTradeRiskEngine.PendingOrder> cancelAllPendingOrders(String accountId) {
        try (Jedis jedis = pool.getResource()) {
            List<Object> res = (List<Object>) jedis.eval(
                    LUA_CANCEL_ALL,
                    List.of(pendingKey(accountId), ORDER_INDEX_KEY),
                    List.of());
            if (res == null || res.isEmpty()) {
                return List.of();
            }
            List<PreTradeRiskEngine.PendingOrder> canceled = new ArrayList<>(res.size());
            for (Object item : res) {
                canceled.add(decodePending(accountId, toStr(item)));
            }
            return canceled;
        }
    }

    @Override
    public PreTradeRiskEngine.AccountSnapshot getAccountSnapshot(
            String accountId,
            AccountRiskLimits limits,
            String controlState,
            long nowMs) {
        try (Jedis jedis = pool.getResource()) {
            Map<String, String> ledgerMap = jedis.hgetAll(ledgerKey(accountId));
            Map<String, String> posRaw = jedis.hgetAll(positionsKey(accountId));
            Map<String, String> avgRaw = jedis.hgetAll(avgEntryKey(accountId));
            Map<String, String> pendRaw = jedis.hgetAll(pendingKey(accountId));

            BigDecimal cashBalance = ledgerMap != null && ledgerMap.containsKey("cash_balance")
                    ? new BigDecimal(ledgerMap.get("cash_balance"))
                    : limits.getInitialEquity();
            BigDecimal realizedPnl = ledgerMap != null && ledgerMap.containsKey("realized_pnl")
                    ? new BigDecimal(ledgerMap.get("realized_pnl"))
                    : BigDecimal.ZERO;

            Map<String, BigDecimal> positions = new LinkedHashMap<>();
            if (posRaw != null) {
                for (Map.Entry<String, String> e : posRaw.entrySet()) {
                    positions.put(e.getKey(), new BigDecimal(e.getValue()));
                }
            }
            Map<String, BigDecimal> avgEntry = new LinkedHashMap<>();
            if (avgRaw != null) {
                for (Map.Entry<String, String> e : avgRaw.entrySet()) {
                    avgEntry.put(e.getKey(), new BigDecimal(e.getValue()));
                }
            }
            List<PreTradeRiskEngine.PendingOrder> pendingOrders = new ArrayList<>();
            if (pendRaw != null) {
                for (String encoded : pendRaw.values()) {
                    pendingOrders.add(decodePending(accountId, encoded));
                }
            }

            BigDecimal grossWithPending = computeProjectedGrossExposure(positions, avgEntry, pendingOrders, nowMs);
            return new PreTradeRiskEngine.AccountSnapshot(
                    accountId,
                    controlState,
                    cashBalance,
                    realizedPnl,
                    positions,
                    avgEntry,
                    pendingOrders,
                    grossWithPending);
        }
    }

    @Override
    public Set<String> getKnownAccountIds() {
        Set<String> ids = new LinkedHashSet<>(knownAccountIds);
        try (Jedis jedis = pool.getResource()) {
            Set<String> stored = jedis.smembers(ACCOUNTS_SET_KEY);
            if (stored != null) {
                ids.addAll(stored);
            }
        } catch (Exception ignored) {
            // Fall back cleanly to locally known account IDs if Redis query fails transiently.
        }
        return ids;
    }

    private BigDecimal computeProjectedGrossExposure(
            Map<String, BigDecimal> positions,
            Map<String, BigDecimal> avgEntry,
            List<PreTradeRiskEngine.PendingOrder> pendingOrders,
            long nowMs) {
        Map<String, BigDecimal> buyReserved = new HashMap<>();
        Map<String, BigDecimal> sellReserved = new HashMap<>();
        Map<String, BigDecimal> refPrices = new HashMap<>();

        for (String sym : positions.keySet()) {
            BigDecimal mark = markPriceProvider.getLatestMark(sym, nowMs)
                    .map(MarkPriceProvider.MarkQuote::price)
                    .orElse(avgEntry.getOrDefault(sym, lastSeenPrices.getOrDefault(sym, BigDecimal.ZERO)));
            refPrices.put(sym, mark);
        }
        for (PreTradeRiskEngine.PendingOrder pending : pendingOrders) {
            if ("BUY".equals(pending.side())) {
                buyReserved.merge(pending.symbol(), pending.quantity(), BigDecimal::add);
            } else {
                sellReserved.merge(pending.symbol(), pending.quantity(), BigDecimal::add);
            }
            refPrices.putIfAbsent(pending.symbol(), pending.reservedPrice());
        }

        BigDecimal gross = BigDecimal.ZERO;
        for (String sym : refPrices.keySet()) {
            BigDecimal filled = positions.getOrDefault(sym, BigDecimal.ZERO);
            BigDecimal maxLong = filled.add(buyReserved.getOrDefault(sym, BigDecimal.ZERO)).abs();
            BigDecimal maxShort = filled.subtract(sellReserved.getOrDefault(sym, BigDecimal.ZERO)).abs();
            gross = gross.add(maxLong.max(maxShort).multiply(refPrices.getOrDefault(sym, BigDecimal.ZERO)));
        }
        return gross;
    }

    private static PreTradeRiskEngine.PendingOrder decodePending(String accountId, String raw) {
        String[] parts = (raw + "|").split("\\|", -1);
        String orderId = parts[0];
        String symbol = parts[1];
        String side = parts[2];
        String orderType = parts[3];
        BigDecimal qty = new BigDecimal(parts[4]);
        BigDecimal limitPrice = parts[5].isEmpty() ? null : new BigDecimal(parts[5]);
        BigDecimal reservedPrice = new BigDecimal(parts[6]);
        long submittedAt = Long.parseLong(parts[7]);
        return new PreTradeRiskEngine.PendingOrder(
                orderId, accountId, symbol, side, orderType, qty, limitPrice, reservedPrice, submittedAt);
    }

    private static String ledgerKey(String accountId) {
        return "risk:oms:{" + accountId + "}:ledger";
    }

    private static String positionsKey(String accountId) {
        return "risk:oms:{" + accountId + "}:positions";
    }

    private static String avgEntryKey(String accountId) {
        return "risk:oms:{" + accountId + "}:avg_entry";
    }

    private static String pendingKey(String accountId) {
        return "risk:oms:{" + accountId + "}:pending";
    }

    private static String rateKey(String accountId) {
        return "risk:oms:{" + accountId + "}:rate";
    }

    private static long toLong(Object obj) {
        if (obj instanceof Number num) {
            return num.longValue();
        }
        return Long.parseLong(String.valueOf(obj));
    }

    private static String toStr(Object obj) {
        if (obj == null) {
            return "";
        }
        if (obj instanceof byte[] bytes) {
            return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
        }
        return String.valueOf(obj);
    }
}
