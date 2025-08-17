// modules/databaseManager.js

const { MongoClient } = require("mongodb");

const SYMBOL = "btcusdt";
const COLLECTIONS = {
    price: `${SYMBOL}_price_1m`,
    cvd_all: `${SYMBOL}_cvd_all_1m`,
    cvd_0_100k: `${SYMBOL}_cvd_0_100k_1m`,
    cvd_100k_1m: `${SYMBOL}_cvd_100k_1m_1m`,
    cvd_gte_1m: `${SYMBOL}_cvd_gte_1m_1m`,
};

async function connectToDB(uri, dbName) {
    const client = new MongoClient(uri);
    await client.connect();
    return client.db(dbName);
}

async function saveCandlesToDB(db, candleToSave, io) {
    if (!candleToSave || !candleToSave.openTime) {
        return;
    }

    const openTime = candleToSave.openTime;
    console.log(`\n💾 Saving candles for minute: ${openTime.toISOString()}`);
    
    try {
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
            trade_count: candleToSave.price.trade_count
        };

        await db.collection(COLLECTIONS.price).updateOne({ _id: openTime }, { $set: priceDoc }, { upsert: true });

        io.emit('new_1m_candle', {
            time: openTime.getTime() / 1000,
            open: priceDoc.price.open,
            high: priceDoc.price.high,
            low: priceDoc.price.low,
            close: priceDoc.price.close,
            value: priceDoc.total_volume_usd,
            color: priceDoc.price.open > priceDoc.price.close ? 'rgba(255, 82, 82, 0.8)' : 'rgba(0, 150, 136, 0.8)'
        });
        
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
            
            if (key !== 'cvd_all') {
                doc.total_volume_usd_in_range = agg.volume;
                doc.trade_count_in_range = agg.count;
            }

            await db.collection(COLLECTIONS[key]).updateOne({ _id: openTime }, { $set: doc }, { upsert: true });
        }
        
        console.log("✅ Successfully saved all candles and emitted update.");

    } catch (error) {
        console.error("❌ Error saving candles to DB:", error);
    }
}

function startScheduledSave(db, aggregators, io) {
    const now = new Date();
    const delay = 60000 - (now.getSeconds() * 1000 + now.getMilliseconds());
    
    console.log(`⏳ Scheduling first save in ${delay / 1000} seconds.`);

    setTimeout(() => {
        saveCandlesToDB(db, { ...aggregators }, io); 
        
        setInterval(() => {
            saveCandlesToDB(db, { ...aggregators }, io);
        }, 60000);
    }, delay);
}

module.exports = { connectToDB, startScheduledSave };
