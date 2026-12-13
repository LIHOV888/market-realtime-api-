package com.lihov.tradingapp.api

import okhttp3.*
import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException
import java.util.concurrent.TimeUnit
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/**
 * Protected Real-Time Market API Client for Android / Kotlin (Code on the Go compatible)
 *
 * Security built in:
 * - x-api-key header
 * - x-timestamp + x-signature (HMAC-SHA256) with replay protection
 * - x-app-id lock
 * - Authenticated WebSocket handshake (no secrets in URL!)
 *
 * Gradle dependency:
 *   implementation("com.squareup.okhttp3:okhttp:4.12.0")
 */
data class WatchlistItem(
    val symbol: String,
    val name: String,
    val price: Double,
    val change24h: Double,
    val changePct24h: Double,
    val high24h: Double,
    val low24h: Double,
    val volume24h: Double,
    val rangePct24h: Double,
    val direction: String,
    val source: String,
    val ts: Long
)

data class OhlcvCandle(
    val symbol: String,
    val interval: String,
    val time: Long,
    val open: Double,
    val high: Double,
    val low: Double,
    val close: Double,
    val volume: Double
) {
    fun toJsonString(): String =
        """{"time":$time,"open":$open,"high":$high,"low":$low,"close":$close,"volume":$volume}"""
}

class MarketApiClient(
    private val baseUrl: String,
    private val apiKey: String,
    private val apiSecret: String,
    private val appId: String = "com.lihov.tradingapp"
) {
    private val cleanBase = baseUrl.trimEnd('/')
    private val client = OkHttpClient.Builder()
        .pingInterval(20, TimeUnit.SECONDS)
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .build()

    private var webSocket: WebSocket? = null

    private fun hmacSha256Hex(payload: String): String {
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(apiSecret.toByteArray(Charsets.UTF_8), "HmacSHA256"))
        return mac.doFinal(payload.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }
    }

    private fun signedRequest(method: String, pathWithQuery: String): Request {
        val ts = System.currentTimeMillis().toString()
        val sig = hmacSha256Hex("$ts:${method.uppercase()}:$pathWithQuery")
        val builder = Request.Builder()
            .url("$cleanBase$pathWithQuery")
            .addHeader("x-api-key", apiKey)
            .addHeader("x-timestamp", ts)
            .addHeader("x-signature", sig)
        if (appId.isNotEmpty()) builder.addHeader("x-app-id", appId)
        if (method.equals("POST", ignoreCase = true)) {
            builder.post(RequestBody.create(null, ByteArray(0)))
        }
        return builder.build()
    }

    /** Fetch enriched live watchlist (XAUUSD, BTCUSD, ETHUSD) */
    fun fetchWatchlist(onResult: (List<WatchlistItem>) -> Unit, onError: (Throwable) -> Unit) {
        val req = signedRequest("GET", "/api/v1/watchlist")
        client.newCall(req).enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) = onError(e)
            override fun onResponse(call: Call, response: Response) {
                response.use { res ->
                    if (!res.isSuccessful) {
                        onError(IOException("HTTP ${res.code}"))
                        return
                    }
                    val root = JSONObject(res.body?.string().orEmpty())
                    val arr = root.optJSONArray("watchlist") ?: JSONArray()
                    val items = mutableListOf<WatchlistItem>()
                    for (i in 0 until arr.length()) {
                        items.add(parseWatchlistItem(arr.getJSONObject(i)))
                    }
                    onResult(items)
                }
            }
        })
    }

    /** Fetch TradingView-ready OHLCV candles from RAM cache (< 5ms server time) */
    fun fetchCandles(
        symbol: String,
        interval: String = "5m",
        limit: Int = 300,
        onResult: (List<OhlcvCandle>) -> Unit,
        onError: (Throwable) -> Unit
    ) {
        val path = "/api/v1/candles/$symbol?interval=$interval&limit=$limit"
        val req = signedRequest("GET", path)
        client.newCall(req).enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) = onError(e)
            override fun onResponse(call: Call, response: Response) {
                response.use { res ->
                    if (!res.isSuccessful) {
                        onError(IOException("HTTP ${res.code}"))
                        return
                    }
                    val root = JSONObject(res.body?.string().orEmpty())
                    val arr = root.optJSONArray("candles") ?: JSONArray()
                    val list = mutableListOf<OhlcvCandle>()
                    for (i in 0 until arr.length()) {
                        val c = arr.getJSONObject(i)
                        list.add(
                            OhlcvCandle(
                                symbol = symbol,
                                interval = interval,
                                time = c.getLong("time"),
                                open = c.getDouble("open"),
                                high = c.getDouble("high"),
                                low = c.getDouble("low"),
                                close = c.getDouble("close"),
                                volume = c.optDouble("volume", 0.0)
                            )
                        )
                    }
                    onResult(list)
                }
            }
        })
    }

    /** Connect protected real-time WebSocket stream (signed headers, no key in URL) */
    fun connectStream(
        symbols: List<String> = listOf("XAUUSD", "BTCUSD", "ETHUSD"),
        interval: String = "5m",
        onWatchlistSnapshot: (List<WatchlistItem>) -> Unit = {},
        onTick: (WatchlistItem) -> Unit,
        onCandle: (OhlcvCandle) -> Unit = {},
        onStatus: (String) -> Unit = {}
    ) {
        disconnect()
        val path = "/ws?symbols=${symbols.joinToString(",")}&interval=$interval"
        val ts = System.currentTimeMillis().toString()
        val sig = hmacSha256Hex("$ts:GET:$path")
        val wsBase = cleanBase.replaceFirst(Regex("^http", RegexOption.IGNORE_CASE), "ws")

        val reqBuilder = Request.Builder()
            .url("$wsBase$path")
            .addHeader("x-api-key", apiKey)
            .addHeader("x-timestamp", ts)
            .addHeader("x-signature", sig)
        if (appId.isNotEmpty()) reqBuilder.addHeader("x-app-id", appId)

        webSocket = client.newWebSocket(reqBuilder.build(), object : WebSocketListener() {
            override fun onOpen(ws: WebSocket, response: Response) = onStatus("LIVE")

            override fun onMessage(ws: WebSocket, text: String) {
                try {
                    val msg = JSONObject(text)
                    when (msg.optString("type")) {
                        "snapshot" -> {
                            val arr = msg.optJSONArray("watchlist") ?: return
                            val list = mutableListOf<WatchlistItem>()
                            for (i in 0 until arr.length()) list.add(parseWatchlistItem(arr.getJSONObject(i)))
                            onWatchlistSnapshot(list)
                        }
                        "tick" -> {
                            val d = msg.optJSONObject("data") ?: return
                            onTick(parseWatchlistItem(d))
                        }
                        "candle" -> {
                            val d = msg.optJSONObject("data") ?: return
                            onCandle(
                                OhlcvCandle(
                                    symbol = msg.optString("symbol"),
                                    interval = msg.optString("interval"),
                                    time = d.getLong("time"),
                                    open = d.getDouble("open"),
                                    high = d.getDouble("high"),
                                    low = d.getDouble("low"),
                                    close = d.getDouble("close"),
                                    volume = d.optDouble("volume", 0.0)
                                )
                            )
                        }
                    }
                } catch (_: Exception) {}
            }

            override fun onFailure(ws: WebSocket, t: Throwable, response: Response?) = onStatus("DISCONNECTED")
            override fun onClosed(ws: WebSocket, code: Int, reason: String) = onStatus("CLOSED")
        })
    }

    /** Switch live timeframe without reconnecting */
    fun switchInterval(interval: String, symbols: List<String> = listOf("XAUUSD", "BTCUSD", "ETHUSD")) {
        val payload = JSONObject()
            .put("action", "subscribe")
            .put("symbols", JSONArray(symbols))
            .put("interval", interval)
        webSocket?.send(payload.toString())
    }

    private fun parseWatchlistItem(d: JSONObject): WatchlistItem = WatchlistItem(
        symbol = d.optString("symbol"),
        name = d.optString("name"),
        price = d.optDouble("price", 0.0),
        change24h = d.optDouble("change24h", 0.0),
        changePct24h = d.optDouble("changePct24h", 0.0),
        high24h = d.optDouble("high24h", 0.0),
        low24h = d.optDouble("low24h", 0.0),
        volume24h = d.optDouble("volume24h", 0.0),
        rangePct24h = d.optDouble("rangePct24h", 50.0),
        direction = d.optString("direction", "flat"),
        source = d.optString("source", ""),
        ts = d.optLong("ts", System.currentTimeMillis())
    )

    fun disconnect() {
        webSocket?.close(1000, "Client disconnect")
        webSocket = null
    }
}
