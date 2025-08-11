// ===================================
// Access Control WebSocket Server
// satadavomat.richman.uz uchun
// ===================================

import { WebSocketServer } from "ws";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";

// ✅ PORT va sozlamalar
const PORT = process.env.PORT || 8080;
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// ✅ WebSocket Server yaratish
const wss = new WebSocketServer({
  port: PORT,
  perMessageDeflate: false, // Performance uchun
});

// ✅ Log papkasini yaratish
const logDir = path.join(__dirname, "logs");
if (!fs.existsSync(logDir)) {
  fs.mkdirSync(logDir, { recursive: true });
}

// ✅ Ma'lumotlarni faylga saqlash
function saveToFile(data) {
  try {
    const today = new Date().toISOString().split("T")[0];
    const logFile = path.join(logDir, `access_events_${today}.json`);

    // Mavjud ma'lumotlarni o'qish
    let events = [];
    if (fs.existsSync(logFile)) {
      try {
        const content = fs.readFileSync(logFile, "utf8");
        events = content ? JSON.parse(content) : [];
      } catch (err) {
        console.log("⚠️ Fayl o'qishda xato, yangi fayl yaratiladi");
        events = [];
      }
    }

    // Yangi ma'lumot qo'shish
    events.push({
      ...data,
      receivedAt: new Date().toISOString(),
      serverTime: new Date().toLocaleString("uz-UZ", {
        timeZone: "Asia/Tashkent",
      }),
    });

    // Faylga yozish
    fs.writeFileSync(logFile, JSON.stringify(events, null, 2));
    console.log(`💾 Faylga saqlandi: ${logFile}`);
  } catch (error) {
    console.error("❌ Faylga saqlashda xato:", error.message);
  }
}

// ✅ Ma'lumotni validatsiya qilish
function validateEventData(data) {
  if (!data || typeof data !== "object") {
    return { valid: false, error: "Ma'lumot obyekt emas" };
  }

  if (!data.name || typeof data.name !== "string") {
    return { valid: false, error: "name maydoni yo'q yoki noto'g'ri" };
  }

  if (!data.dateTime || typeof data.dateTime !== "string") {
    return { valid: false, error: "dateTime maydoni yo'q yoki noto'g'ri" };
  }

  if (!data.serialNo || typeof data.serialNo !== "string") {
    return { valid: false, error: "serialNo maydoni yo'q yoki noto'g'ri" };
  }

  return { valid: true };
}

// ✅ Barcha clientlarga broadcast
function broadcastToAllClients(data, excludeClient = null) {
  const message = JSON.stringify({
    type: "new_access_event",
    data: data,
    timestamp: new Date().toISOString(),
    totalClients: wss.clients.size,
  });

  let sentCount = 0;
  wss.clients.forEach((client) => {
    if (client !== excludeClient && client.readyState === 1) {
      try {
        client.send(message);
        sentCount++;
      } catch (error) {
        console.error("❌ Client ga yuborishda xato:", error.message);
      }
    }
  });

  console.log(`📤 ${sentCount} ta clientga broadcast qilindi`);
}

// ✅ Client statistikasini yuborish
function sendClientStats(ws) {
  const stats = {
    type: "server_stats",
    data: {
      connectedClients: wss.clients.size,
      serverUptime: process.uptime(),
      serverTime: new Date().toISOString(),
      localTime: new Date().toLocaleString("uz-UZ", {
        timeZone: "Asia/Tashkent",
      }),
    },
    timestamp: new Date().toISOString(),
  };

  if (ws.readyState === 1) {
    ws.send(JSON.stringify(stats));
  }
}

// ✅ WebSocket server hodisalari
wss.on("connection", (ws, req) => {
  const clientIP = req.socket.remoteAddress || "unknown";
  const userAgent = req.headers["user-agent"] || "unknown";
  const clientId = `${clientIP}_${Date.now()}`;

  console.log(`🟢 Yangi client ulandi:`);
  console.log(`   📍 IP: ${clientIP}`);
  console.log(`   🔧 User-Agent: ${userAgent}`);
  console.log(`   👥 Jami clientlar: ${wss.clients.size}`);
  console.log("─".repeat(60));

  // Welcome message
  const welcomeMessage = {
    type: "connection_success",
    message: "satadavomat.richman.uz serveriga muvaffaqiyatli ulandi",
    clientId: clientId,
    serverTime: new Date().toISOString(),
    timestamp: new Date().toISOString(),
  };

  ws.send(JSON.stringify(welcomeMessage));

  // Statistikani yuborish
  setTimeout(() => sendClientStats(ws), 1000);

  // ✅ Ma'lumot kelganda
  ws.on("message", async (message) => {
    try {
      console.log(`📨 Yangi ma'lumot keldi (${clientIP}):`);

      const rawData = message.toString();
      console.log(`📄 Raw data: ${rawData.substring(0, 200)}...`);

      const eventData = JSON.parse(rawData);

      // Validatsiya
      const validation = validateEventData(eventData);
      if (!validation.valid) {
        console.error(`❌ Validatsiya xatosi: ${validation.error}`);

        ws.send(
          JSON.stringify({
            type: "validation_error",
            error: validation.error,
            timestamp: new Date().toISOString(),
          })
        );
        return;
      }

      // Ma'lumotni chiroyli ko'rsatish
      console.log(`   👤 Ism: ${eventData.name}`);
      console.log(`   📅 Vaqt: ${eventData.dateTime}`);
      console.log(`   🔢 Serial: ${eventData.serialNo}`);
      console.log(`   🕐 Server vaqti: ${new Date().toLocaleString("uz-UZ")}`);
      console.log("═".repeat(60));

      // ✅ Faylga saqlash
      saveToFile(eventData);

      // ✅ Boshqa clientlarga broadcast
      broadcastToAllClients(eventData, ws);

      // ✅ Clientga tasdiqlash
      const confirmation = {
        type: "data_received",
        message: "Ma'lumot muvaffaqiyatli qabul qilindi va saqlandi",
        data: eventData,
        savedAt: new Date().toISOString(),
        clientsNotified: wss.clients.size - 1,
      };

      ws.send(JSON.stringify(confirmation));
    } catch (error) {
      console.error("❌ Ma'lumot qayta ishlashda xato:", error.message);

      const errorResponse = {
        type: "processing_error",
        message: "Ma'lumot qayta ishlashda xato yuz berdi",
        error: error.message,
        timestamp: new Date().toISOString(),
      };

      ws.send(JSON.stringify(errorResponse));
    }
  });

  // ✅ Ping/Pong uchun
  ws.on("ping", () => {
    ws.pong();
    console.log(`🏓 Ping keldi: ${clientIP}`);
  });

  // ✅ Client uzilganda
  ws.on("close", (code, reason) => {
    console.log(`🔴 Client uzildi: ${clientIP}`);
    console.log(`   📊 Code: ${code}, Reason: ${reason}`);
    console.log(`   👥 Qolgan clientlar: ${wss.clients.size}`);
    console.log("─".repeat(60));
  });

  // ✅ Xato holatida
  ws.on("error", (error) => {
    console.error(`❌ WebSocket client xatosi (${clientIP}):`, error.message);
  });
});

// ✅ Server hodisalari
wss.on("listening", () => {
  console.log("🚀".repeat(20));
  console.log("🚀 ACCESS CONTROL WEBSOCKET SERVER");
  console.log("🚀".repeat(20));
  console.log(`🌐 Server manzili: ws://localhost:${PORT}`);
  console.log(`🌍 Tashqi manzil: ws://satadavomat.richman.uz:${PORT}`);
  console.log(`📅 Ishga tushgan vaqt: ${new Date().toLocaleString("uz-UZ")}`);
  console.log(`📁 Log papkasi: ${logDir}`);
  console.log("🎯 Ma'lumotlar qabul qilishga tayyor...");
  console.log("═".repeat(60));
});

wss.on("error", (error) => {
  console.error("❌ WebSocket Server xatosi:", error);
});

// ✅ Server statistikasi (har 5 daqiqada)
setInterval(() => {
  const activeClients = Array.from(wss.clients).filter(
    (client) => client.readyState === 1
  ).length;

  const stats = {
    activeClients,
    serverUptime: Math.floor(process.uptime()),
    memoryUsage: Math.round(process.memoryUsage().heapUsed / 1024 / 1024),
    timestamp: new Date().toLocaleString("uz-UZ"),
  };

  console.log("📊 SERVER STATISTIKA:");
  console.log(`   👥 Faol clientlar: ${stats.activeClients}`);
  console.log(`   ⏱️ Uptime: ${stats.serverUptime} soniya`);
  console.log(`   💾 Memory: ${stats.memoryUsage} MB`);
  console.log(`   🕐 Vaqt: ${stats.timestamp}`);
  console.log("─".repeat(60));

  // Statistikani barcha clientlarga yuborish
  if (activeClients > 0) {
    broadcastToAllClients({
      type: "server_statistics",
      stats: stats,
    });
  }
}, 300000); // 5 daqiqa

// ✅ Graceful shutdown
function gracefulShutdown() {
  console.log("\n🛑 Server to'xtatilmoqda...");

  // Barcha clientlarga xabar berish
  const shutdownMessage = JSON.stringify({
    type: "server_shutdown",
    message: "Server maintenance uchun to'xtatilmoqda",
    timestamp: new Date().toISOString(),
  });

  wss.clients.forEach((client) => {
    if (client.readyState === 1) {
      try {
        client.send(shutdownMessage);
        client.close(1001, "Server shutdown");
      } catch (err) {
        console.error("Client close xatosi:", err.message);
      }
    }
  });

  // Serverni yopish
  wss.close(() => {
    console.log("✅ WebSocket Server to'xtatildi");
    console.log(`📊 Oxirgi statistika:`);
    console.log(`   ⏱️ Ishlagan vaqt: ${Math.floor(process.uptime())} soniya`);
    console.log(
      `   💾 Memory: ${Math.round(
        process.memoryUsage().heapUsed / 1024 / 1024
      )} MB`
    );
    process.exit(0);
  });
}

// ✅ Signal handlerlar
process.on("SIGINT", gracefulShutdown); // Ctrl+C
process.on("SIGTERM", gracefulShutdown); // PM2 stop

// ✅ Xatolarni tutish
process.on("uncaughtException", (error) => {
  console.error("❌ Tutilmagan xato:", error);
  gracefulShutdown();
});

process.on("unhandledRejection", (reason, promise) => {
  console.error("❌ Rad etilgan promise:", reason);
});

// ✅ Sog'lik tekshiruvi (health check)
setInterval(() => {
  const memUsage = process.memoryUsage();
  const memUsageMB = Math.round(memUsage.heapUsed / 1024 / 1024);

  // Agar xotira 500MB dan oshsa, ogohlantirish
  if (memUsageMB > 500) {
    console.warn(`⚠️ Yuqori xotira foydalanish: ${memUsageMB} MB`);
  }
}, 60000); // Har daqiqada

console.log("🎯 Server ishga tushmoqda...");
