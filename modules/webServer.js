// modules/webServer.js

const express = require('express');
const http = require('http');
const { Server } = require("socket.io");
const path = require('path');

const SYMBOL = "btcusdt";
const COLLECTIONS = {
    price: `${SYMBOL}_price_1m`,
    cvd_all: `${SYMBOL}_cvd_all_1m`,
    cvd_0_100k: `${SYMBOL}_cvd_0_100k_1m`,
    cvd_100k_1m: `${SYMBOL}_cvd_100k_1m_1m`,
    cvd_gte_1m: `${SYMBOL}_cvd_gte_1m_1m`,
};

function setupWebServer(db) {
    const app = express();
    const server = http.createServer(app);
    const io = new Server(server);

    app.use(express.static(path.join(__dirname, '..', 'public')));

    // API mới để lấy dữ liệu CVD theo khoảng thời gian
    app.get('/api/cvd-data', async (req, res) => {
        const { period = '1d', type } = req.query;
        
        if (!db) return res.status(503).json({ error: "Database not connected" });
        if (!type || !COLLECTIONS[type]) return res.status(400).json({ error: "Invalid data type specified" });

        // Xác định ngày bắt đầu và khoảng thời gian tổng hợp
        let startDate;
        let groupIntervalMs;
        const now = new Date();

        switch (period) {
            case '7d':
                startDate = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);
                groupIntervalMs = 60 * 60 * 1000; // 1 giờ
                break;
            case '14d':
                startDate = new Date(now.getTime() - 14 * 24 * 60 * 60 * 1000);
                groupIntervalMs = 2 * 60 * 60 * 1000; // 2 giờ
                break;
            case '1d':
            default:
                startDate = new Date(now.getTime() - 1 * 24 * 60 * 60 * 1000);
                groupIntervalMs = 5 * 60 * 1000; // 15 phút
                break;
        }

        const collectionName = COLLECTIONS[type];
        const pipeline = [
            // 1. Lọc các bản ghi trong khoảng thời gian yêu cầu
            { $match: { _id: { $gte: startDate } } },
            // 2. Nhóm lại để giảm mật độ dữ liệu (downsampling)
            {
                $group: {
                    _id: { $toDate: { $subtract: [{ $toLong: "$_id" }, { $mod: [{ $toLong: "$_id" }, groupIntervalMs] }] }},
                    close: { $last: "$cvd.close" },
                }
            },
            { $sort: { _id: 1 } }
        ];

        try {
            const data = await db.collection(collectionName).aggregate(pipeline).toArray();
            // Trả về dữ liệu đã được định dạng sẵn cho Chart.js
            const formattedData = data.map(item => ({
                x: item._id, // Timestamp
                y: item.close // Giá trị close
            }));
            res.json(formattedData);
        } catch (error) {
            console.error(`API Error fetching ${type} for ${period}:`, error);
            res.status(500).json({ error: "Internal server error" });
        }
    });

    io.on('connection', (socket) => {
        console.log('✅ A user connected to the web page');
    });

    return { app, server, io };
}

module.exports = { setupWebServer };
