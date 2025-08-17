// server.js (Điểm khởi đầu với chức năng khôi phục trạng thái)

const { connectToDB, startScheduledSave } = require('./modules/databaseManager');
const { startBinanceConnection, getInitialAggregatorState, getInitialGlobalCvdState } = require('./modules/binanceConnector');
const { setupWebServer } = require('./modules/webServer');

// --- Cấu hình ---
const PORT = 3000;
const SYMBOL = "btcusdt";
const MONGO_URI = "mongodb://localhost:27017";
const MONGO_DB_NAME = "binance_data";

const COLLECTIONS = {
    price: `${SYMBOL}_price_1m`,
    cvd_all: `${SYMBOL}_cvd_all_1m`,
    cvd_0_100k: `${SYMBOL}_cvd_0_100k_1m`,
    cvd_100k_1m: `${SYMBOL}_cvd_100k_1m_1m`,
    cvd_gte_1m: `${SYMBOL}_cvd_gte_1m_1m`,
};

// --- Trạng thái dùng chung cho các module ---
const globalCvdState = getInitialGlobalCvdState();
const currentMinuteAggregators = getInitialAggregatorState();


// ==============================================================================
// ----------------------- CHỨC NĂNG KHÔI PHỤC TRẠNG THÁI ------------------------
// ==============================================================================
/**
 * Đọc nến cuối cùng từ DB để khôi phục trạng thái CVD tích lũy.
 * @param {Db} db - Instance của database.
 * @param {object} stateToRestore - Object globalCvdState để cập nhật.
 */
async function restoreGlobalState(db, stateToRestore) {
    console.log('🔄 Restoring global CVD state from database...');
    
    try {
        for (const key of ['cvd_all', 'cvd_0_100k', 'cvd_100k_1m', 'cvd_gte_1m']) {
            const collectionName = COLLECTIONS[key];
            
            // Tìm nến cuối cùng bằng cách sắp xếp theo _id (thời gian) giảm dần
            const lastCandle = await db.collection(collectionName).findOne({}, { sort: { _id: -1 } });

            if (lastCandle && lastCandle.cvd && typeof lastCandle.cvd.close === 'number') {
                stateToRestore[key] = lastCandle.cvd.close;
                console.log(`  ✅ Restored ${key} to: ${lastCandle.cvd.close.toLocaleString()}`);
            } else {
                console.log(`  🟡 No previous data found for ${key}. Starting from 0.`);
            }
        }
        console.log('🔄 State restoration complete.');
    } catch (error) {
        console.error('❌ Error during state restoration:', error);
        // Có thể quyết định dừng ứng dụng nếu không khôi phục được
        // process.exit(1);
    }
}


// ==============================================================================
// ----------------------------- HÀM KHỞI ĐỘNG CHÍNH ----------------------------
// ==============================================================================
async function main() {
    console.log("🚀 Starting application...");
    try {
        // 1. Kết nối Database
        const db = await connectToDB(MONGO_URI, MONGO_DB_NAME);
        console.log(`🗄️ Connected successfully to MongoDB`);

        // 2. *** KHÔI PHỤC TRẠNG THÁI TÍCH LŨY (BƯỚC MỚI) ***
        await restoreGlobalState(db, globalCvdState);

        // 3. Cài đặt Web Server
        const { server, io } = setupWebServer(db);

        // 4. Bắt đầu lịch trình lưu trữ
        startScheduledSave(db, currentMinuteAggregators, io);

        // 5. Bắt đầu nhận dữ liệu từ Binance
        startBinanceConnection(currentMinuteAggregators, globalCvdState);

        // 6. Khởi động server
        server.listen(PORT, () => {
            console.log(`💹 Chart server is running on http://localhost:${PORT}`);
        });

    } catch (error) {
        console.error("🚨 Failed to start application:", error);
        process.exit(1);
    }
}

main();
