// binance-futures-change.ts
import WebSocket from "ws";
import axios from "axios";

type PricePoint = { t: number; p: number }; // timestamp ms, price

// 配置
const WS_URL = "wss://fstream.binance.com/stream?streams=!miniTicker@arr";
const REST_PRICE_ALL = "https://fapi.binance.com/fapi/v1/ticker/price"; // current prices for all symbols
// 可选：用于按 symbol 拉取历史 kline（谨慎使用，容易触发 rate limit）
// const KLINES_ENDPOINT = "https://fapi.binance.com/fapi/v1/klines?symbol=%s&interval=1m&limit=20";

const KEEP_MS = 15 * 60 * 1000; // 保留 15 分钟数据
const CHECK_INTERVAL_MS = 1000; // 计算频率

// 内存结构：symbol -> price points (按时间升序)
const store = new Map<string, PricePoint[]>();

function pushPrice(symbol: string, price: number, ts: number) {
    let arr = store.get(symbol);
    if (!arr) {
        arr = [];
        store.set(symbol, arr);
    }
    // 只在价格发生变化或时间间隔足够时 push，避免数据爆炸（miniTicker 每s 发）
    const last = arr.length ? arr[arr.length - 1] : null;
    if (!last || last.p !== price || ts - last.t >= 1000) {
        arr.push({t: ts, p: price});
    }
    // prune older than KEEP_MS
    const cutoff = ts - KEEP_MS;
    while (arr.length && arr[0].t < cutoff) arr.shift();
}

function findPriceAtOrBefore(symbol: string, targetTs: number): number | null {
    const arr = store.get(symbol);
    if (!arr || arr.length === 0) return null;
    // binary search for last index with t <= targetTs
    let lo = 0, hi = arr.length - 1, idx = -1;
    while (lo <= hi) {
        const mid = Math.floor((lo + hi) / 2);
        if (arr[mid].t <= targetTs) {
            idx = mid;
            lo = mid + 1;
        } else hi = mid - 1;
    }
    if (idx === -1) return null;
    return arr[idx].p;
}

function pctChange(current: number, past: number) {
    return ((current - past) / past) * 100;
}

// Optionally seed with current prices to avoid empty store at startup
async function seedCurrentPrices() {
    try {
        const res = await axios.get(REST_PRICE_ALL, {timeout: 15000});
        const data: { symbol: string; price: string }[] = res.data;
        const now = Date.now();
        for (const item of data) {
            const sym = item.symbol;
            const price = parseFloat(item.price);
            if (!Number.isFinite(price)) continue;
            pushPrice(sym, price, now);
        }
        console.log(`Seeded ${data.length} symbols with current price.`);
    } catch (err: any) {
        console.warn("Seed current prices failed:", err?.message ?? err);
    }
}

// 启动 websocket 并处理消息
function startWs() {
    const ws = new WebSocket(WS_URL, {handshakeTimeout: 10000});

    ws.on("open", () => {
        console.log("WS opened:", WS_URL);
    });

    ws.on("message", (raw) => {
        try {
            const msg = JSON.parse(raw.toString());
            // combined stream wrapper: { stream: "...", data: [...] }
            const payload = msg.data ?? msg;
            // miniTicker array item shape (per symbol):
            // { "e":"24hrMiniTicker", "E":123456789, "s":"BTCUSDT", "c":"50000.00", ... }
            // or the combined array contains multiple items; but for !miniTicker@arr payload is an array of mini tickers
            if (Array.isArray(payload)) {
                const ts = Date.now();
                for (const it of payload) {
                    if (!it || !it.s || !it.c) continue;
                    const symbol = it.s;
                    const price = parseFloat(it.c);
                    if (!Number.isFinite(price)) continue;
                    pushPrice(symbol, price, ts);
                }
            } else {
                // sometimes payload could be a single ticker object
                const it = payload;
                if (it && it.s && it.c) {
                    const ts = Date.now();
                    pushPrice(it.s, parseFloat(it.c), ts);
                }
            }
        } catch (err) {
            // ignore parse errors
        }
    });

    ws.on("close", (code, reason) => {
        console.warn("WS closed:", code, reason.toString());
        setTimeout(startWs, 2000);
    });

    ws.on("error", (err) => {
        console.error("WS error:", err?.message ?? err);
        ws.terminate();
    });
}

// 周期性计算并输出变化大的合约（示例：输出涨跌幅超过阈值）
function startChecker() {
    const SYMBOLS_TO_MONITOR = null; // null -> monitor all symbols in store; or set e.g. ["BTCUSDT","ETHUSDT"]
    const ALERT_THRESHOLD_PCT = 1; // 示例阈值：5m 或 15m 超过 0.5%

    setInterval(() => {
        const now = Date.now();
        const symbols = SYMBOLS_TO_MONITOR ?? Array.from(store.keys());
        const results: { symbol: string; p5?: number | null; p15?: number | null }[] = [];
        console.log("SYMBOLS_TO_MONITOR:", symbols);
        for (const s of symbols) {
            const arr = store.get(s);
            if (!arr || arr.length === 0) continue;
            const cur = arr[arr.length - 1].p;
            const t5 = findPriceAtOrBefore(s, now - 5 * 60 * 1000);
            const t15 = findPriceAtOrBefore(s, now - 15 * 60 * 1000);
            const r: any = {symbol: s};
            if (t5) r.p5 = pctChange(cur, t5);
            if (t15) r.p15 = pctChange(cur, t15);
            // 输出示例：满足阈值或全部输出
            if ((r.p5 && Math.abs(r.p5) >= ALERT_THRESHOLD_PCT) || (r.p15 && Math.abs(r.p15) >= ALERT_THRESHOLD_PCT)) {
                results.push(r);
            }
        }

        if (results.length) {
            // 这里简单打印，实际可触发告警/写入 DB/推送到前端等
            results.sort((a, b) => Math.abs((b.p5 || 0)) - Math.abs((a.p5 || 0)));
            console.log(new Date().toISOString(), "alerts:", results.slice(0, 50));
        }
    }, CHECK_INTERVAL_MS);
}

// 主流程
(async function main() {
    await seedCurrentPrices(); // 可选：避免 store 为空
    startWs();
    startChecker();
})();
