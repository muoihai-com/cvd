// agg-saver.js - Binance Futures aggTrade -> MongoDB 1-minute Candles (Price & CVD)

const WebSocket = require("ws");
const { MongoClient } = require("mongodb");

// ==============================================================================
// -------------------------------- CẤU HÌNH ------------------------------------
// ==============================================================================

const SYMBOL = "btcusdt";

// --- Cấu hình MongoDB ---
const MONGO_URI = "mongodb://localhost:27017";
const MONGO_DB_NAME = "binance_data";
const COLLECTIONS = {
    price: `${SYMBOL}_price_1m`,
    cvd_all: `${SYMBOL}_cvd_all_1m`,
    cvd_0_100k: `${SYMBOL}_cvd_0_100k_1m`,
    cvd_100k_1m: `${SYMBOL}_cvd_100k_1m_1m`,
    cvd_gte_1m: `${SYMBOL}_cvd_gte_1m_1m`,
};

// --- Ngưỡng USD cho các dải CVD ---
const USD_100K = 100_000;
const USD_1M = 1_000_000;

// ==============================================================================
// -------------------------------- TRẠNG THÁI ----------------------------------
// ==============================================================================

// --- Trạng thái Global (tích lũy liên tục) ---
let globalCvdState = {
    price: 0,
    cvd_all: 0,
    cvd_0_100k: 0,
    cvd_100k_1m: 0,
    cvd_gte_1m: 0,
};

// --- Bộ tổng hợp cho nến 1 phút HIỆN TẠI (lưu trong bộ nhớ) ---
// Sẽ được reset khi có trade đầu tiên của phút mới
let currentMinuteAggregators = getInitialAggregatorState();

function getInitialAggregatorState() {
    return {
        openTime: null,
        isNewCandle: true,
        price: { open: 0, high: 0, low: Infinity, close: 0, total_volume_usd: 0, trade_count: 0 },
        cvd_all: { open: 0, high: 0, low: Infinity, close: 0 },
        cvd_0_100k: { open: 0, high: 0, low: Infinity, close: 0, volume: 0, count: 0 },
        cvd_100k_1m: { open: 0, high: 0, low: Infinity, close: 0, volume: 0, count: 0 },
        cvd_gte_1m: { open: 0, high: 0, low: Infinity, close: 0, volume: 0, count: 0 },
    };
}


// ==============================================================================
// ----------------------------- LOGIC XỬ LÝ TRADE ------------------------------
// ==============================================================================

function handleAggTrade(data) {
    if (data.e !== "aggTrade") return;

    // --- 1. Phân tích dữ liệu trade ---
    const price = parseFloat(data.p);
    const quantity = parseFloat(data.q);
    const tradeTime = parseInt(data.T, 10);
    if (!Number.isFinite(price) || !Number.isFinite(quantity)) return;

    const notional = price * quantity;
    const isBuyerMaker = !!data.m;
    const sign = isBuyerMaker ? -1 : +1;
    const delta = sign * notional;

    // --- 2. Kiểm tra và khởi tạo nến mới ---
    const candleOpenTime = new Date(tradeTime);
    candleOpenTime.setSeconds(0, 0); // Làm tròn xuống đầu phút

    if (currentMinuteAggregators.openTime?.getTime() !== candleOpenTime.getTime()) {
        currentMinuteAggregators.isNewCandle = true;
        currentMinuteAggregators.openTime = candleOpenTime;
    }

    if (currentMinuteAggregators.isNewCandle) {
        initializeNewCandle(price);
        currentMinuteAggregators.isNewCandle = false;
    }

    // --- 3. Cập nhật trạng thái Global CVD ---
    globalCvdState.price = price;
    globalCvdState.cvd_all += delta;

    let tradeRangeKey;
    if (notional < USD_100K) {
        tradeRangeKey = 'cvd_0_100k';
        globalCvdState.cvd_0_100k += delta;
    } else if (notional < USD_1M) {
        tradeRangeKey = 'cvd_100k_1m';
        globalCvdState.cvd_100k_1m += delta;
    } else {
        tradeRangeKey = 'cvd_gte_1m';
        globalCvdState.cvd_gte_1m += delta;
    }

    // --- 4. Cập nhật bộ tổng hợp nến hiện tại ---
    updateAggregators(price, notional, tradeRangeKey);
}

function initializeNewCandle(price) {
    // Price
    currentMinuteAggregators.price = {
        open: price, high: price, low: price, close: price,
        total_volume_usd: 0, trade_count: 0
    };
    // CVDs
    for (const key of ['cvd_all', 'cvd_0_100k', 'cvd_100k_1m', 'cvd_gte_1m']) {
        const currentCvd = globalCvdState[key];
        currentMinuteAggregators[key] = {
            open: currentCvd, high: currentCvd, low: currentCvd, close: currentCvd,
            volume: 0, count: 0
        };
    }
}

function updateAggregators(price, notional, tradeRangeKey) {
    // Price
    const priceAgg = currentMinuteAggregators.price;
    priceAgg.high = Math.max(priceAgg.high, price);
    priceAgg.low = Math.min(priceAgg.low, price);
    priceAgg.close = price;
    priceAgg.total_volume_usd += notional;
    priceAgg.trade_count += 1;

    // CVD All
    const cvdAllAgg = currentMinuteAggregators.cvd_all;
    cvdAllAgg.high = Math.max(cvdAllAgg.high, globalCvdState.cvd_all);
    cvdAllAgg.low = Math.min(cvdAllAgg.low, globalCvdState.cvd_all);
    cvdAllAgg.close = globalCvdState.cvd_all;

    // CVD Range
    const cvdRangeAgg = currentMinuteAggregators[tradeRangeKey];
    cvdRangeAgg.high = Math.max(cvdRangeAgg.high, globalCvdState[tradeRangeKey]);
    cvdRangeAgg.low = Math.min(cvdRangeAgg.low, globalCvdState[tradeRangeKey]);
    cvdRangeAgg.close = globalCvdState[tradeRangeKey];
    cvdRangeAgg.volume += notional;
    cvdRangeAgg.count += 1;
}

// ==============================================================================
// ----------------------------- LOGIC DATABASE ---------------------------------
// ==============================================================================

async function saveCandlesToDB(db, candleToSave) {
    if (!candleToSave || !candleToSave.openTime) {
        console.log("🟡 No data to save for this minute.");
        return;
    }

    const openTime = candleToSave.openTime;
    console.log(`\n💾 Saving candles for minute: ${openTime.toISOString()}`);

    try {
        // 1. Save Price Candle
        const priceDoc = {
            _id: openTime,
            symbol: SYMBOL,
            price: {
                open: candleToSave.price.open,
                high: candleToSave.price.high,
                low: candleToSave.price.low,
                close: candleToSave.price.close,
            },
            total_volume_usd: candleToSave.price.total_volume_usd,
            trade_count: candleToSave.price.trade_count,
        };
        await db.collection(COLLECTIONS.price).updateOne({ _id: openTime }, { $set: priceDoc }, { upsert: true });

        // 2. Save CVD Candles
        for (const key of ['cvd_all', 'cvd_0_100k', 'cvd_100k_1m', 'cvd_gte_1m']) {
            const agg = candleToSave[key];
            const doc = {
                _id: openTime,
                symbol: SYMBOL,
                cvd: {
                    open: agg.open,
                    high: agg.high,
                    low: agg.low,
                    close: agg.close,
                },
            };
            // Thêm volume và count cho các dải cụ thể
            if (key !== 'cvd_all') {
                doc.total_volume_usd_in_range = agg.volume;
                doc.trade_count_in_range = agg.count;
            }
            await db.collection(COLLECTIONS[key]).updateOne({ _id: openTime }, { $set: doc }, { upsert: true });
        }
        console.log("✅ Successfully saved all candles to DB.");
    } catch (error) {
        console.error("❌ Error saving candles to DB:", error);
    }
}


function scheduleSave(db) {
    const now = new Date();
    // Tính thời gian chờ đến đầu phút tiếp theo
    const delay = 60000 - (now.getSeconds() * 1000 + now.getMilliseconds());

    console.log(`⏳ Scheduling first save in ${delay / 1000} seconds.`);

    setTimeout(() => {
        // Lưu nến của phút vừa kết thúc
        const candleToSave = { ...currentMinuteAggregators };
        saveCandlesToDB(db, candleToSave);

        // Sau lần đầu tiên, các lần sau sẽ chạy mỗi 60 giây
        setInterval(() => {
            const candleToSave = { ...currentMinuteAggregators };
            saveCandlesToDB(db, candleToSave);
        }, 60000);

    }, delay);
}


// ==============================================================================
// --------------------------- KẾT NỐI & KHỞI CHẠY ------------------------------
// ==============================================================================

function connectToBinance() {
    const url = `wss://fstream.binance.com/ws/${SYMBOL}@aggTrade`;
    const ws = new WebSocket(url);

    ws.on("open", () => console.log(`🔌 Connected to Binance WebSocket: ${url}`));
    ws.on("message", (raw) => {
        try {
            handleAggTrade(JSON.parse(raw));
        } catch (_) {}
    });
    ws.on("close", () => {
        console.error("Binance WS closed. Reconnecting...");
        setTimeout(connectToBinance, 5000);
    });
    ws.on("error", (err) => console.error("Binance WS error:", err.message));
}

async function main() {
    console.log("🚀 Starting application...");
    let mongoClient;
    try {
        // Kết nối MongoDB
        mongoClient = new MongoClient(MONGO_URI);
        await mongoClient.connect();
        const db = mongoClient.db(MONGO_DB_NAME);
        console.log(`🗄️ Connected successfully to MongoDB server at ${MONGO_URI}`);

        // Bắt đầu lưu trữ theo lịch
        scheduleSave(db);

        // Bắt đầu nhận dữ liệu từ Binance
        connectToBinance();

        // In log trạng thái mỗi 10 giây
        setInterval(() => {
            console.log(`[STATUS] Price: ${globalCvdState.price.toFixed(2)} | CVD All: ${globalCvdState.cvd_all.toLocaleString('en-US', {maximumFractionDigits:0})}`);
        }, 10000);

    } catch (error) {
        console.error("🚨 Failed to start application:", error);
        if (mongoClient) {
            await mongoClient.close();
        }
        process.exit(1);
    }
}

main();
