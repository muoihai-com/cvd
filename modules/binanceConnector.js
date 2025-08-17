// modules/binanceConnector.js

const WebSocket = require("ws");

// Cấu hình
const SYMBOL = "btcusdt";
const USD_100K = 100_000;
const USD_1M = 1_000_000;

// Các hàm xử lý logic (không thay đổi, chỉ di chuyển vào đây)
function handleAggTrade(data, aggregators, globalState) {
    if (data.e !== "aggTrade") return;
    const price = parseFloat(data.p); const quantity = parseFloat(data.q); const tradeTime = parseInt(data.T, 10);
    if (!Number.isFinite(price) || !Number.isFinite(quantity)) return;
    const notional = price * quantity; const isBuyerMaker = !!data.m; const sign = isBuyerMaker ? -1 : +1; const delta = sign * notional;
    const candleOpenTime = new Date(tradeTime); candleOpenTime.setSeconds(0, 0);
    
    if (aggregators.openTime?.getTime() !== candleOpenTime.getTime()) {
        aggregators.isNewCandle = true;
        aggregators.openTime = candleOpenTime;
    }
    if (aggregators.isNewCandle) {
        initializeNewCandle(price, aggregators, globalState);
        aggregators.isNewCandle = false;
    }

    globalState.price = price; globalState.cvd_all += delta;
    let tradeRangeKey;
    if (notional < USD_100K) { tradeRangeKey = 'cvd_0_100k'; globalState.cvd_0_100k += delta; }
    else if (notional < USD_1M) { tradeRangeKey = 'cvd_100k_1m'; globalState.cvd_100k_1m += delta; }
    else { tradeRangeKey = 'cvd_gte_1m'; globalState.cvd_gte_1m += delta; }
    
    updateAggregators(price, notional, tradeRangeKey, aggregators, globalState);
}

function initializeNewCandle(price, aggregators, globalState) {
    aggregators.price = { open: price, high: price, low: price, close: price, total_volume_usd: 0, trade_count: 0 };
    for (const key of ['cvd_all', 'cvd_0_100k', 'cvd_100k_1m', 'cvd_gte_1m']) {
        const currentCvd = globalState[key];
        aggregators[key] = { open: currentCvd, high: currentCvd, low: currentCvd, close: currentCvd, volume: 0, count: 0 };
    }
}

function updateAggregators(price, notional, tradeRangeKey, aggregators, globalState) {
    const priceAgg = aggregators.price;
    priceAgg.high = Math.max(priceAgg.high, price); priceAgg.low = Math.min(priceAgg.low, price); priceAgg.close = price;
    priceAgg.total_volume_usd += notional; priceAgg.trade_count += 1;
    
    const cvdAllAgg = aggregators.cvd_all;
    cvdAllAgg.high = Math.max(cvdAllAgg.high, globalState.cvd_all); cvdAllAgg.low = Math.min(cvdAllAgg.low, globalState.cvd_all);
    cvdAllAgg.close = globalState.cvd_all;

    const cvdRangeAgg = aggregators[tradeRangeKey];
    cvdRangeAgg.high = Math.max(cvdRangeAgg.high, globalState[tradeRangeKey]); cvdRangeAgg.low = Math.min(cvdRangeAgg.low, globalState[tradeRangeKey]);
    cvdRangeAgg.close = globalState[tradeRangeKey]; cvdRangeAgg.volume += notional; cvdRangeAgg.count += 1;
}

// Hàm kết nối chính
function connectToBinance(aggregators, globalState) {
    const url = `wss://fstream.binance.com/ws/${SYMBOL}@aggTrade`;
    const ws = new WebSocket(url);
    ws.on("open", () => console.log(`🔌 Connected to Binance WebSocket: ${url}`));
    ws.on("message", (raw) => {
        try {
            handleAggTrade(JSON.parse(raw), aggregators, globalState);
        } catch (_) {}
    });
    ws.on("close", () => {
        console.error("Binance WS closed. Reconnecting...");
        setTimeout(() => connectToBinance(aggregators, globalState), 5000);
    });
    ws.on("error", (err) => console.error("Binance WS error:", err.message));
}

// Xuất các hàm cần thiết để file server.js có thể sử dụng
module.exports = {
    startBinanceConnection: connectToBinance,
    getInitialAggregatorState: () => ({
        openTime: null, isNewCandle: true,
        price: { open: 0, high: 0, low: Infinity, close: 0, total_volume_usd: 0, trade_count: 0 },
        cvd_all: { open: 0, high: 0, low: Infinity, close: 0 },
        cvd_0_100k:  { open: 0, high: 0, low: Infinity, close: 0, volume: 0, count: 0 },
        cvd_100k_1m: { open: 0, high: 0, low: Infinity, close: 0, volume: 0, count: 0 },
        cvd_gte_1m:  { open: 0, high: 0, low: Infinity, close: 0, volume: 0, count: 0 },
    }),
    getInitialGlobalCvdState: () => ({ price: 0, cvd_all: 0, cvd_0_100k: 0, cvd_100k_1m: 0, cvd_gte_1m: 0 }),
};
