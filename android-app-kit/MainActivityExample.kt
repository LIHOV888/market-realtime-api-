package com.lihov.tradingapp

import android.annotation.SuppressLint
import android.os.Bundle
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.appcompat.app.AppCompatActivity
import com.lihov.tradingapp.api.MarketApiClient

/**
 * Example Activity showing how to connect your Protected API to:
 * 1. An in-app TradingView-style Candlestick Chart (local_chart.html in assets/)
 * 2. A Live Watchlist (XAUUSD, BTCUSD, ETHUSD)
 *
 * Put your real API_KEY and API_SECRET in BuildConfig (local.properties / gradle),
 * never hardcode secrets into public repos!
 */
class MainActivityExample : AppCompatActivity() {

    private lateinit var api: MarketApiClient
    private lateinit var chartWebView: WebView
    private var activeSymbol = "XAUUSD"
    private var activeInterval = "5m"

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        // 1. Initialize your protected API client
        api = MarketApiClient(
            baseUrl = "https://your-app.onrender.com",
            apiKey = "YOUR_API_KEY_FROM_RENDER",
            apiSecret = "YOUR_API_SECRET_FROM_RENDER",
            appId = "com.lihov.tradingapp"
        )

        // 2. Load the local TradingView candlestick chart inside your app (no public website needed!)
        chartWebView = WebView(this).apply {
            settings.javaScriptEnabled = true
            settings.domStorageEnabled = true
            webViewClient = object : WebViewClient() {
                override fun onPageFinished(view: WebView?, url: String?) {
                    loadChartAndStream()
                }
            }
            loadUrl("file:///android_asset/local_chart.html")
        }
        setContentView(chartWebView)
    }

    private fun loadChartAndStream() {
        // Fetch initial 300 candles (< 5ms from your API server's RAM cache)
        api.fetchCandles(
            symbol = activeSymbol,
            interval = activeInterval,
            limit = 300,
            onResult = { bars ->
                val jsonArray = bars.joinToString(prefix = "[", postfix = "]") { it.toJsonString() }
                runOnUiThread {
                    chartWebView.evaluateJavascript(
                        "window.setCandles('$activeSymbol','$activeInterval',$jsonArray)",
                        null
                    )
                }
            },
            onError = { err -> err.printStackTrace() }
        )

        // Connect protected real-time WebSocket for live watchlist + live chart updates
        api.connectStream(
            symbols = listOf("XAUUSD", "BTCUSD", "ETHUSD"),
            interval = activeInterval,
            onWatchlistSnapshot = { watchlist ->
                // Update your RecyclerView / Compose Watchlist UI here
                watchlist.forEach { item ->
                    println("${item.symbol}: ${item.price} (${item.changePct24h}%)")
                }
            },
            onTick = { tick ->
                // Live price update for XAUUSD, BTCUSD, or ETHUSD
                runOnUiThread {
                    // updateWatchlistRow(tick)
                }
            },
            onCandle = { candle ->
                if (candle.symbol == activeSymbol && candle.interval == activeInterval) {
                    runOnUiThread {
                        chartWebView.evaluateJavascript(
                            "window.updateCandle(${candle.toJsonString()})",
                            null
                        )
                    }
                }
            }
        )
    }

    override fun onDestroy() {
        super.onDestroy()
        api.disconnect()
    }
}
