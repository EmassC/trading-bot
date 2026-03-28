/**
 * ══════════════════════════════════════════════════════════════════
 *  TradingSystem v2.0 — Binance Edition
 *
 *  Tryby działania:
 *    backtest  — dane historyczne z Binance REST API (/api/v3/klines)
 *    paper     — live WebSocket stream, papierowe zlecenia (bezpieczne)
 *    live      — live WebSocket stream, REALNE zlecenia na Binance ⚠️
 *
 *  Zależności:
 *    Ubuntu/Debian:
 *      sudo apt-get install libcurl4-openssl-dev libssl-dev libboost-all-dev
 *
 *    nlohmann/json (header-only, pobierz do katalogu projektu):
 *      wget -O json.hpp \
 *        https://raw.githubusercontent.com/nlohmann/json/v3.11.3/\
 *        single_include/nlohmann/json.hpp
 *
 *  Kompilacja (ręcznie):
 *    g++ -std=c++17 -O2 -o trading trading_system.cpp \
 *        -lcurl -lssl -lcrypto -lboost_system -pthread
 *
 *  Użycie:
 *    ./trading                   # użyje config.ini z bieżącego katalogu
 *    ./trading /ścieżka/config   # niestandardowa ścieżka do konfiguracji
 * ══════════════════════════════════════════════════════════════════
 */

// ─── Standard library ────────────────────────────────────────────
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include <deque>
#include <functional>
#include <memory>
#include <thread>
#include <mutex>
#include <atomic>
#include <chrono>
#include <ctime>
#include <cmath>
#include <numeric>
#include <algorithm>
#include <iomanip>
#include <stdexcept>
#include <csignal>
#include <random>
#include <unordered_map>
#include <sys/stat.h>   // mkdir POSIX

// ─── Third-party ─────────────────────────────────────────────────
#include <curl/curl.h>
#include <openssl/hmac.h>
#include <openssl/evp.h>
#include <openssl/err.h>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/stream.hpp>
#include "json.hpp"   // nlohmann/json — patrz instrukcja kompilacji

namespace beast     = boost::beast;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = net::ssl;
using tcp           = net::ip::tcp;
using json          = nlohmann::json;

// ════════════════════════════════════════════════════════════════
//  SEKCJA 1 — TYPY WSPÓLNE
// ════════════════════════════════════════════════════════════════

namespace Color {
    const std::string RESET   = "\033[0m";
    const std::string RED     = "\033[31m";
    const std::string GREEN   = "\033[32m";
    const std::string YELLOW  = "\033[33m";
    const std::string CYAN    = "\033[36m";
    const std::string BOLD    = "\033[1m";
    const std::string DIM     = "\033[2m";
}

// Świeczka OHLCV
struct Candle {
    int       bar      = 0;
    double    open = 0, high = 0, low = 0, close = 0;
    double    volume   = 0;
    long long openTime = 0;   // Unix ms

    bool   isBullish() const { return close > open; }
    double range()     const { return high - low; }
};

// Zapis zamkniętej transakcji
struct Trade {
    int    entryBar, exitBar;
    double entryPrice, exitPrice, qty, pnl, pnlPct;
    std::string exitReason;
    long long entryTimeMs = 0;  // Unix ms świecy wejścia
    long long exitTimeMs  = 0;  // Unix ms świecy wyjścia
};

// ════════════════════════════════════════════════════════════════
//  SEKCJA 2 — KONFIGURACJA
// ════════════════════════════════════════════════════════════════

struct Config {
    // Binance
    std::string apiKey;
    std::string secretKey;
    std::string symbol   = "BTCUSDT";
    std::string interval = "1m";

    // Tryb
    std::string mode     = "backtest";   // backtest | paper | live
    std::string strategy = "macross";    // macross | rsi | bollinger

    // Portfel
    double initialCash   = 10000.0;
    double commission    = 0.001;        // 0.1% (Binance standard)
    double positionPct   = 0.95;         // % kapitału per pozycja
    double stopLossPct   = 0.02;         // 2% stop-loss (0 = wył.)
    double takeProfitPct = 0.0;          // take-profit (0 = wył.)

    // ── Symulacja egzekucji (paper/backtest) ──────────────────
    double slippagePct      = 0.0005;   // 0.05% bazowy poślizg (wartość oczekiwana)
    double slippageSigmaPct = 0.0003;   // odchylenie standardowe losowego slippage
                                        //   losujemy z N(slippagePct, slippageSigmaPct)
                                        //   wynik ograniczony do [0, 3*slippagePct]

    double spreadPct        = 0.0002;   // 0.02% spread bid/ask (BUY po ask, SELL po bid)
                                        //   ask = close + spread/2
                                        //   bid = close - spread/2

    bool   execDelay        = true;     // true = wejście na OPEN następnej świecy
                                        //   (nie możemy kupić na tym samym barze
                                        //    na którym pojawił się sygnał)

    double fillFailProb     = 0.01;     // 1% szansa na całkowity brak filla
    double partialFillProb  = 0.05;     // 5% szansa na partial fill
    double partialFillMin   = 0.40;     // min 40% ilości przy partial fill
    double partialFillMax   = 0.85;     // max 85% ilości przy partial fill

    // Backtest
    int histBars = 500;

    // Parametry strategii
    int    fastMA     = 10;
    int    slowMA     = 30;
    int    rsiPeriod  = 14;
    double rsiOverbuy = 70.0;
    double rsiOversell= 30.0;
    int    bollPeriod = 20;
    double bollK      = 2.0;

    // Filtr trendu EMA
    bool   trendFilter = true;   // true = aktywny filtr EMA(emaPeriod)
    int    emaPeriod   = 200;    // okres EMA filtra trendu

    // Logowanie / eksport
    int         printEvery = 50;     // co ile barów drukować wiersz tabeli
    std::string logDir     = "logs"; // katalog na pliki logów i eksportów
    bool        logToFile  = true;   // zapisuj .log (plain text bez ANSI)
    bool        csvEquity  = true;   // equity_curve.csv  (każdy zamknięty bar)
    bool        csvTrades  = true;   // trades.csv        (każda transakcja)
    bool        jsonReport = true;   // summary.json      (raport końcowy)
};

// ════════════════════════════════════════════════════════════════
//  SEKCJA 3 — NARZĘDZIA
// ════════════════════════════════════════════════════════════════

namespace Utils {

    std::string fmt(double v, int p = 2) {
        std::ostringstream oss;
        oss << std::fixed << std::setprecision(p) << v;
        return oss.str();
    }

    std::string fmtPnl(double v, int p = 2) {
        std::string s = (v >= 0 ? "+" : "") + fmt(v, p);
        return (v >= 0 ? Color::GREEN : Color::RED) + s + Color::RESET;
    }

    void sep(char c = '-', int n = 72) {
        std::cout << std::string(n, c) << "\n";
    }

    void header(const std::string& t) {
        sep('=');
        std::cout << Color::BOLD << Color::CYAN << "  " << t << Color::RESET << "\n";
        sep('=');
    }

    std::string toLower(std::string s) {
        std::transform(s.begin(), s.end(), s.begin(), ::tolower);
        return s;
    }

    long long nowMs() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    }

    // FIX 1: Sharpe annualizacja — poprawna liczba barów/rok dla każdego interwału.
    // Poprzednia stała sqrt(365.25*24) zakładała zawsze interwał 1h,
    // co dla 1m dawało błąd zawyżenia ×7.7 (sqrt(60)).
    int barsPerYear(const std::string& interval) {
        static const std::unordered_map<std::string, int> bpy = {
            {"1m",525600}, {"3m",175200}, {"5m",105120}, {"15m",35040},
            {"30m",17520}, {"1h",8760},   {"2h",4380},   {"4h",2190},
            {"6h",1460},   {"8h",1095},   {"12h",730},
            {"1d",365},    // FIX 3: krypto handluje 365 dni/rok (poprzednio 252 = NYSE)
            {"3d",122},    {"1w",52},     {"1M",12}
        };
        auto it = bpy.find(interval);
        return (it != bpy.end()) ? it->second : 8760;  // fallback: 1h
    }

    // HMAC-SHA256 podpis dla Binance private API
    std::string hmacSha256(const std::string& key, const std::string& data) {
        unsigned char digest[EVP_MAX_MD_SIZE];
        unsigned int  dlen = 0;
        HMAC(EVP_sha256(),
             key.data(), static_cast<int>(key.size()),
             reinterpret_cast<const unsigned char*>(data.data()), data.size(),
             digest, &dlen);
        std::ostringstream hex;
        for (unsigned i = 0; i < dlen; i++)
            hex << std::hex << std::setw(2) << std::setfill('0') << static_cast<int>(digest[i]);
        return hex.str();
    }

    // Odczyt pliku config.ini (format: klucz = wartość)
    Config loadConfig(const std::string& path) {
        Config cfg;
        std::ifstream f(path);
        if (!f) throw std::runtime_error("Nie można otworzyć: " + path);

        auto trim = [](const std::string& s) -> std::string {
            const std::string ws = " \t\r\n";
            auto b = s.find_first_not_of(ws);
            auto e = s.find_last_not_of(ws);
            return (b == std::string::npos) ? "" : s.substr(b, e - b + 1);
        };

        std::string line;
        while (std::getline(f, line)) {
            line = trim(line);
            if (line.empty() || line[0] == '#' || line[0] == ';') continue;
            auto eq = line.find('=');
            if (eq == std::string::npos) continue;
            std::string key = trim(line.substr(0, eq));
            std::string val = trim(line.substr(eq + 1));

            if      (key == "api_key")         cfg.apiKey        = val;
            else if (key == "secret_key")      cfg.secretKey     = val;
            else if (key == "symbol")          cfg.symbol        = val;
            else if (key == "interval")        cfg.interval      = val;
            else if (key == "mode")            cfg.mode          = val;
            else if (key == "strategy")        cfg.strategy      = val;
            else if (key == "initial_cash")    cfg.initialCash   = std::stod(val);
            else if (key == "commission")      cfg.commission    = std::stod(val);
            else if (key == "position_pct")    cfg.positionPct   = std::stod(val);
            else if (key == "stop_loss_pct")   cfg.stopLossPct   = std::stod(val);
            else if (key == "take_profit_pct") cfg.takeProfitPct = std::stod(val);
            else if (key == "slippage_pct")       cfg.slippagePct      = std::stod(val);
            else if (key == "slippage_sigma_pct") cfg.slippageSigmaPct = std::stod(val);
            else if (key == "spread_pct")         cfg.spreadPct        = std::stod(val);
            else if (key == "exec_delay")         cfg.execDelay        = (val == "true" || val == "1");
            else if (key == "fill_fail_prob")     cfg.fillFailProb     = std::stod(val);
            else if (key == "partial_fill_prob")  cfg.partialFillProb  = std::stod(val);
            else if (key == "partial_fill_min")   cfg.partialFillMin   = std::stod(val);
            else if (key == "partial_fill_max")   cfg.partialFillMax   = std::stod(val);
            else if (key == "hist_bars")       cfg.histBars      = std::stoi(val);
            else if (key == "fast_ma")         cfg.fastMA        = std::stoi(val);
            else if (key == "slow_ma")         cfg.slowMA        = std::stoi(val);
            else if (key == "rsi_period")      cfg.rsiPeriod     = std::stoi(val);
            else if (key == "rsi_overbuy")     cfg.rsiOverbuy    = std::stod(val);
            else if (key == "rsi_oversell")    cfg.rsiOversell   = std::stod(val);
            else if (key == "boll_period")     cfg.bollPeriod    = std::stoi(val);
            else if (key == "boll_k")          cfg.bollK         = std::stod(val);
            else if (key == "trend_filter")    cfg.trendFilter   = (val == "true" || val == "1");
            else if (key == "ema_period")      cfg.emaPeriod     = std::stoi(val);
            else if (key == "print_every")     cfg.printEvery    = std::stoi(val);
            else if (key == "log_dir")         cfg.logDir        = val;
            else if (key == "log_to_file")     cfg.logToFile     = (val == "true" || val == "1");
            else if (key == "csv_equity")      cfg.csvEquity     = (val == "true" || val == "1");
            else if (key == "csv_trades")      cfg.csvTrades     = (val == "true" || val == "1");
            else if (key == "json_report")     cfg.jsonReport    = (val == "true" || val == "1");
        }
        return cfg;
    }

} // namespace Utils

// ════════════════════════════════════════════════════════════════
//  SEKCJA 3c — SYMULATOR EGZEKUCJI
//
//  Odpowiada za wyliczenie REALISTYCZNEJ ceny i ilości filla
//  w trybach paper i backtest. W trybie live zastępowany
//  danymi zwróconymi przez Binance API.
//
//  Modele:
//    1. Spread      — BUY po ask = close + spread/2
//                     SELL po bid = close - spread/2
//    2. Slippage    — losowy wg N(μ, σ), obcięty do [0, 4σ]
//                     BUY:  fillPrice += slip
//                     SELL: fillPrice -= slip
//    3. Delay       — sygnał na barze N → fill na open bara N+1
//                     (pendingOrder_ w TradingEngine)
//    4. Fill errors — rzucamy kośćmi przy każdym zleceniu:
//                     a) fillFailProb  → całkowity brak filla
//                     b) partialFillProb → losowa ilość [min, max]
// ════════════════════════════════════════════════════════════════

class ExecSimulator {
public:
    // Wynik symulowanego filla
    struct FillResult {
        enum class Status { FILLED, PARTIAL, REJECTED };

        Status      status      = Status::FILLED;
        double      fillPrice   = 0;     // cena po spread + slippage
        double      fillQty     = 0;     // faktyczna ilość (< requested przy partial)
        double      spreadCost  = 0;     // koszt spreadu w USDT
        double      slippageCost= 0;     // koszt slippage w USDT
        std::string note;                // opis do loga

        bool filled()  const { return status == Status::FILLED || status == Status::PARTIAL; }
        bool partial() const { return status == Status::PARTIAL; }
    };

    explicit ExecSimulator(const Config& cfg)
        : cfg_(cfg)
        , rng_(std::random_device{}())
        , normalDist_(cfg.slippagePct, cfg.slippageSigmaPct)
        , uniformDist_(0.0, 1.0)
        , partialDist_(cfg.partialFillMin, cfg.partialFillMax)
    {}

    // Symuluj fill zlecenia kupna/sprzedaży
    // isBuy=true → BUY, isBuy=false → SELL
    // referencePrice = close aktualnej / open następnej świecy
    FillResult simulate(bool isBuy, double referencePrice, double requestedQty) {
        FillResult r;
        r.fillQty = requestedQty;
        ++stats_.totalOrders;

        // ── 1. Brak filla ────────────────────────────────────
        if (cfg_.fillFailProb > 0 && roll() < cfg_.fillFailProb) {
            r.status = FillResult::Status::REJECTED;
            r.note   = "NO_FILL (prob=" + pct(cfg_.fillFailProb) + ")";
            ++stats_.rejected;
            return r;
        }

        // ── 2. Partial fill ──────────────────────────────────
        if (cfg_.partialFillProb > 0 && roll() < cfg_.partialFillProb) {
            double ratio = partialDist_(rng_);
            r.fillQty = std::floor(requestedQty * ratio * 1e5) / 1e5;
            if (r.fillQty < 1e-5) {
                r.status = FillResult::Status::REJECTED;
                r.note   = "NO_FILL (partial rounded to zero)";
                ++stats_.rejected;
                return r;
            }
            r.status = FillResult::Status::PARTIAL;
            r.note   = "PARTIAL " + Utils::fmt(ratio * 100, 0) + "%";
            ++stats_.partials;
        }

        // ── 3. Spread bid/ask ────────────────────────────────
        double halfSpread  = referencePrice * cfg_.spreadPct / 2.0;
        double spreadAdj   = isBuy ? +halfSpread : -halfSpread;
        r.spreadCost       = halfSpread * r.fillQty;
        stats_.totalSpreadCost += r.spreadCost;

        // ── 4. Losowy slippage ───────────────────────────────
        double rawSlip  = normalDist_(rng_);
        double maxSlip  = cfg_.slippagePct + 4.0 * cfg_.slippageSigmaPct;
        double slip     = std::max(0.0, std::min(rawSlip, maxSlip));
        double slipAmt  = referencePrice * slip;
        double slipAdj  = isBuy ? +slipAmt : -slipAmt;
        r.slippageCost  = slipAmt * r.fillQty;
        stats_.totalSlippageCost += r.slippageCost;

        r.fillPrice = referencePrice + spreadAdj + slipAdj;
        r.fillPrice = std::max(r.fillPrice, referencePrice * 0.5);

        if (r.note.empty()) r.note = "FILLED";
        r.note += "  sprd=" + Utils::fmt(halfSpread * 2, 2)
               + "  slip=" + Utils::fmt(slipAmt, 2);

        return r;
    }

    // Statystyki sesji
    struct Stats {
        int    totalOrders       = 0;
        int    rejected          = 0;
        int    partials          = 0;
        double totalSpreadCost   = 0;
        double totalSlippageCost = 0;
    };
    const Stats& stats() const { return stats_; }

    // Opis konfiguracji do bannera
    std::string describe() const {
        std::ostringstream s;
        s << "sprd="     << pct(cfg_.spreadPct)
          << "  slip=N(" << pct(cfg_.slippagePct)
          << ",σ="       << pct(cfg_.slippageSigmaPct) << ")"
          << "  delay="  << (cfg_.execDelay ? "1bar" : "off")
          << "  fail="   << pct(cfg_.fillFailProb)
          << "  partial="<< pct(cfg_.partialFillProb);
        return s.str();
    }

private:
    const Config& cfg_;
    std::mt19937  rng_;
    std::normal_distribution<double>       normalDist_;
    std::uniform_real_distribution<double> uniformDist_;
    std::uniform_real_distribution<double> partialDist_;
    Stats stats_;

    double roll() { return uniformDist_(rng_); }

    static std::string pct(double v) {
        std::ostringstream o;
        o << std::fixed << std::setprecision(3) << v * 100.0 << "%";
        return o.str();
    }
};

// ════════════════════════════════════════════════════════════════
//  SEKCJA 3b — LOGGER
//
//  Pliki tworzone w <log_dir>/<timestamp>_<SYMBOL>_<mode>/:
//    session.log         — pełny dziennik (bez kodów ANSI)
//    equity_curve.csv    — bar, czas, OHLCV, equity, cash, pos, drawdown, sygnał
//    trades.csv          — każda zamknięta transakcja
//    summary.json        — raport końcowy w JSON
// ════════════════════════════════════════════════════════════════

class Logger {
public:
    enum class Level { INFO, TRADE, WARN, ERROR };

    Logger() = default;

    // Wywołaj zaraz po starcie silnika
    void init(const Config& cfg) {
        cfg_   = &cfg;
        active_ = true;

        // Utwórz katalog sesji: logs/20250101_120000_BTCUSDT_paper/
        std::string ts  = sessionTimestamp();
        sessionDir_     = cfg.logDir + "/" + ts + "_" + cfg.symbol + "_" + cfg.mode;
        mkdirP(sessionDir_);

        if (cfg.logToFile) {
            logFile_.open(sessionDir_ + "/session.log", std::ios::out | std::ios::app);
            if (!logFile_)
                std::cerr << "  [LOGGER] Nie mozna otworzyc session.log\n";
            else
                logFile_ << "# TradingSystem v2.0 — session log\n"
                         << "# Started : " << ts << "\n"
                         << "# Symbol  : " << cfg.symbol << "\n"
                         << "# Mode    : " << cfg.mode   << "\n"
                         << "# Strategy: " << cfg.strategy << "\n"
                         << "#\n";
        }

        if (cfg.csvEquity) {
            equityCsv_.open(sessionDir_ + "/equity_curve.csv");
            equityCsv_ << "bar,timestamp_ms,open,high,low,close,volume,"
                          "equity,cash,position,avg_entry,upnl,"
                          "drawdown_pct,signal\n";
        }

        std::cout << Color::DIM
                  << "  [LOG] Sesja zapisywana do: " << sessionDir_ << "/\n"
                  << Color::RESET;
    }

    // ── Główny log ────────────────────────────────────────────

    void log(Level lvl, const std::string& msg) {
        if (!active_) return;
        std::lock_guard<std::mutex> lk(mu_);

        std::string prefix = levelPrefix(lvl);
        std::string ts     = nowIso();
        std::string line   = ts + " " + prefix + " " + msg;

        // konsola (z kolorami)
        std::cout << levelColor(lvl) << line << Color::RESET << "\n";

        // plik (bez kodów ANSI)
        if (logFile_.is_open())
            logFile_ << line << "\n";
    }

    void info (const std::string& m) { log(Level::INFO,  m); }
    void trade(const std::string& m) { log(Level::TRADE, m); }
    void warn (const std::string& m) { log(Level::WARN,  m); }
    void error(const std::string& m) { log(Level::ERROR, m); }

    // ── Wiersz equity curve ───────────────────────────────────

    struct BarSnapshot {
        const Candle& c;
        double equity, cash, pos, avgEntry, upnl, drawdownPct;
        int    signal;
    };

    void logBar(const BarSnapshot& s) {
        if (!active_ || !equityCsv_.is_open()) return;
        std::lock_guard<std::mutex> lk(mu_);
        equityCsv_
            << s.c.bar         << ","
            << s.c.openTime    << ","
            << s.c.open        << ","
            << s.c.high        << ","
            << s.c.low         << ","
            << s.c.close       << ","
            << s.c.volume      << ","
            << fixed6(s.equity)      << ","
            << fixed6(s.cash)        << ","
            << fixed8(s.pos)         << ","
            << fixed6(s.avgEntry)    << ","
            << fixed6(s.upnl)        << ","
            << fixed6(s.drawdownPct) << ","
            << s.signal        << "\n";
    }

    // ── Zamknięta transakcja ──────────────────────────────────

    void logTrade(const Trade& t) {
        if (!active_) return;
        std::lock_guard<std::mutex> lk(mu_);

        std::string msg =
            "[TRADE] entry=" + std::to_string(t.entryBar)
            + " exit="    + std::to_string(t.exitBar)
            + " entryPx=" + Utils::fmt(t.entryPrice)
            + " exitPx="  + Utils::fmt(t.exitPrice)
            + " qty="     + Utils::fmt(t.qty, 5)
            + " pnl="     + (t.pnl >= 0 ? "+" : "") + Utils::fmt(t.pnl)
            + " (" + (t.pnlPct >= 0 ? "+" : "") + Utils::fmt(t.pnlPct) + "%)"
            + " reason="  + t.exitReason;

        std::string col = t.pnl >= 0 ? Color::GREEN : Color::RED;
        std::cout << col << nowIso() << " " << msg << Color::RESET << "\n";
        if (logFile_.is_open())
            logFile_ << nowIso() << " " << msg << "\n";

        trades_.push_back({t});   // timestampy już w Trade
    }

    // ── Eksport na koniec sesji ───────────────────────────────

    struct Metrics {
        double finalEquity, totalReturn, maxDD, sharpe, winRate;
        int    numTrades, numWins;
        double totalPnl, bestPnl, worstPnl, totalComm;
        std::string strategy, symbol, mode, interval;
        long long startMs, endMs;
        // Statystyki egzekucji
        int    ordersTotal   = 0;
        int    ordersRejected= 0;
        int    ordersPartial = 0;
        double spreadCost    = 0;
        double slippageCost  = 0;
    };

    void exportAll(const Metrics& m) {
        if (!active_) return;
        std::lock_guard<std::mutex> lk(mu_);

        if (cfg_->csvEquity  && equityCsv_.is_open())  equityCsv_.flush();
        if (cfg_->csvTrades)  writeTradeCsv();
        if (cfg_->jsonReport) writeJsonSummary(m);
        if (logFile_.is_open()) {
            logFile_ << "# Session ended\n";
            logFile_.flush();
        }
        std::cout << Color::CYAN
                  << "  [LOG] Eksport zakończony -> " << sessionDir_ << "/\n"
                  << Color::RESET;
    }

    const std::string& dir() const { return sessionDir_; }

private:
    const Config*    cfg_    = nullptr;
    bool             active_ = false;
    std::string      sessionDir_;
    std::ofstream    logFile_;
    std::ofstream    equityCsv_;
    std::mutex       mu_;

    struct TradeRecord { Trade t; };
    std::vector<TradeRecord> trades_;

    // ── Pomocnicze ────────────────────────────────────────────

    static std::string nowIso() {
        auto now = std::chrono::system_clock::now();
        std::time_t tt = std::chrono::system_clock::to_time_t(now);
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      now.time_since_epoch()).count() % 1000;
        std::tm tm_buf;
        gmtime_r(&tt, &tm_buf);
        char buf[32];
        std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &tm_buf);
        std::ostringstream oss;
        oss << buf << "." << std::setw(3) << std::setfill('0') << ms << "Z";
        return oss.str();
    }

    static std::string sessionTimestamp() {
        auto now = std::chrono::system_clock::now();
        std::time_t tt = std::chrono::system_clock::to_time_t(now);
        std::tm tm_buf;
        gmtime_r(&tt, &tm_buf);
        char buf[20];
        std::strftime(buf, sizeof(buf), "%Y%m%d_%H%M%S", &tm_buf);
        return buf;
    }

    static std::string levelPrefix(Level l) {
        switch (l) {
            case Level::INFO:  return "[INFO ]";
            case Level::TRADE: return "[TRADE]";
            case Level::WARN:  return "[WARN ]";
            case Level::ERROR: return "[ERROR]";
        }
        return "[?    ]";
    }

    static std::string levelColor(Level l) {
        switch (l) {
            case Level::INFO:  return Color::DIM;
            case Level::TRADE: return "";
            case Level::WARN:  return Color::YELLOW;
            case Level::ERROR: return Color::RED;
        }
        return "";
    }

    static std::string fixed6(double v) {
        std::ostringstream o; o << std::fixed << std::setprecision(6) << v; return o.str();
    }
    static std::string fixed8(double v) {
        std::ostringstream o; o << std::fixed << std::setprecision(8) << v; return o.str();
    }

    // Utwórz katalog (rekurencyjnie, POSIX)
    static void mkdirP(const std::string& path) {
        std::string cur;
        for (char c : path + "/") {
            if (c == '/') {
                if (!cur.empty()) ::mkdir(cur.c_str(), 0755);
            }
            cur += c;
        }
    }

    void writeTradeCsv() {
        std::ofstream f(sessionDir_ + "/trades.csv");
        if (!f) return;
        f << "entry_bar,exit_bar,entry_time_ms,exit_time_ms,"
             "entry_price,exit_price,qty,pnl,pnl_pct,reason\n";
        for (auto& r : trades_)
            f << r.t.entryBar         << ","
              << r.t.exitBar          << ","
              << r.t.entryTimeMs      << ","
              << r.t.exitTimeMs       << ","
              << fixed6(r.t.entryPrice) << ","
              << fixed6(r.t.exitPrice)  << ","
              << fixed8(r.t.qty)        << ","
              << fixed6(r.t.pnl)        << ","
              << fixed6(r.t.pnlPct)     << ","
              << r.t.exitReason        << "\n";
    }

    void writeJsonSummary(const Metrics& m) {
        std::ofstream f(sessionDir_ + "/summary.json");
        if (!f) return;

        // Ręczny JSON (bez zewnętrznych zależności)
        f << "{\n"
          << "  \"session\": {\n"
          << "    \"symbol\":   \"" << m.symbol   << "\",\n"
          << "    \"mode\":     \"" << m.mode     << "\",\n"
          << "    \"strategy\": \"" << m.strategy << "\",\n"
          << "    \"interval\": \"" << m.interval << "\",\n"
          << "    \"start_ms\": "   << m.startMs  << ",\n"
          << "    \"end_ms\":   "   << m.endMs    << "\n"
          << "  },\n"
          << "  \"performance\": {\n"
          << "    \"final_equity\":   " << fixed6(m.finalEquity)  << ",\n"
          << "    \"total_return_pct\":" << fixed6(m.totalReturn) << ",\n"
          << "    \"max_drawdown_pct\":" << fixed6(m.maxDD)       << ",\n"
          << "    \"sharpe_ratio\":   "  << fixed6(m.sharpe)      << ",\n"
          << "    \"win_rate_pct\":   "  << fixed6(m.winRate)     << ",\n"
          << "    \"num_trades\":     "  << m.numTrades            << ",\n"
          << "    \"num_wins\":       "  << m.numWins              << ",\n"
          << "    \"total_pnl\":      "  << fixed6(m.totalPnl)    << ",\n"
          << "    \"best_trade_pnl\": "  << fixed6(m.bestPnl)     << ",\n"
          << "    \"worst_trade_pnl\":"  << fixed6(m.worstPnl)    << ",\n"
          << "    \"total_commission\":"  << fixed6(m.totalComm)   << ",\n"
          << "    \"exec_orders_total\":"  << m.ordersTotal          << ",\n"
          << "    \"exec_rejected\":"      << m.ordersRejected       << ",\n"
          << "    \"exec_partial\":"       << m.ordersPartial        << ",\n"
          << "    \"exec_spread_cost\":"   << fixed6(m.spreadCost)   << ",\n"
          << "    \"exec_slippage_cost\":" << fixed6(m.slippageCost) << "\n"
          << "  },\n"
          << "  \"trades\": [\n";

        for (size_t i = 0; i < trades_.size(); ++i) {
            auto& r = trades_[i];
            f << "    { \"entry_bar\": " << r.t.entryBar
              << ", \"exit_bar\": "      << r.t.exitBar
              << ", \"entry_time_ms\": " << r.t.entryTimeMs
              << ", \"exit_time_ms\": "  << r.t.exitTimeMs
              << ", \"entry_price\": "   << fixed6(r.t.entryPrice)
              << ", \"exit_price\": "    << fixed6(r.t.exitPrice)
              << ", \"qty\": "           << fixed8(r.t.qty)
              << ", \"pnl\": "           << fixed6(r.t.pnl)
              << ", \"pnl_pct\": "       << fixed6(r.t.pnlPct)
              << ", \"reason\": \""      << r.t.exitReason << "\" }"
              << (i + 1 < trades_.size() ? "," : "") << "\n";
        }
        f << "  ]\n}\n";
    }
};

// (Logger jest tworzony jako składowa TradingEngine — patrz logger_ w sekcji 9)

// ════════════════════════════════════════════════════════════════
//  SEKCJA 4 — WSKAŹNIKI TECHNICZNE
// ════════════════════════════════════════════════════════════════

namespace Ind {

    static const double NaN = std::numeric_limits<double>::quiet_NaN();

    // Prosta SMA — używana przez MACrossStrategy i Ind::bollinger()
    double sma(const std::deque<double>& p, int n) {
        if (static_cast<int>(p.size()) < n) return NaN;
        double s = 0;
        for (int i = static_cast<int>(p.size()) - n; i < static_cast<int>(p.size()); ++i)
            s += p[i];
        return s / n;
    }

    // UWAGA: Ind::rsi() usunięta — była martwa (nigdy nie wywoływana).
    // Właściwa implementacja RSI Wildera żyje jako stan RSIStrategy
    // (pola avgGain_, avgLoss_, wilderReady_). Pojedyncze źródło prawdy.

    // UWAGA: Ind::ema() usunięta — była martwa (nigdy nie wywoływana).
    // Właściwa implementacja EMA żyje w TrendFilter::update()
    // (inkrementalna EWMA z SMA seed). Pojedyncze źródło prawdy.

    struct Bands { double upper, mid, lower; };

    // Bollinger Bands — używana przez BollingerStrategy
    Bands bollinger(const std::deque<double>& p, int n = 20, double k = 2.0) {
        double mid = sma(p, n);
        if (std::isnan(mid)) return {NaN, NaN, NaN};
        double var = 0;
        for (int i = static_cast<int>(p.size()) - n; i < static_cast<int>(p.size()); ++i)
            var += (p[i] - mid) * (p[i] - mid);
        double sd = std::sqrt(var / n);
        return {mid + k * sd, mid, mid - k * sd};
    }

} // namespace Ind

// ════════════════════════════════════════════════════════════════
//  SEKCJA 5a — FILTR TRENDU (EMA 200)
//
//  Jeśli trend_filter = true w Config:
//    BUY  generowany tylko gdy close > EMA(200)   → trend wzrostowy
//    SELL generowany tylko gdy close < EMA(200)   → trend spadkowy
//
//  Zapobiega kupowaniu na szczycie bessy i shortowaniu w hossie.
//  Efekt: mniej transakcji, wyższy winrate, mniejszy drawdown.
// ════════════════════════════════════════════════════════════════

class TrendFilter {
public:
    explicit TrendFilter(int period = 200)
        : period_(period), k_(2.0 / (period + 1.0)) {}

    // FIX 3: Inkrementalna EMA — update O(1) zamiast O(n) od zera.
    // Seed: pierwszych `period_` barów wylicza SMA, potem przełącza
    // na EWMA(alpha=2/(n+1)). Eliminuje błąd seed-zmiany poprzedniej wersji.
    int update(double close) {
        if (std::isnan(ema_)) {
            // Faza rozgrzewania — akumuluj w seed_
            seed_.push_back(close);
            if (static_cast<int>(seed_.size()) < period_) return 0;
            // Mamy dokładnie period_ wartości — oblicz SMA jako seed EMA
            ema_ = std::accumulate(seed_.begin(), seed_.end(), 0.0) / period_;
            seed_.clear();
        } else {
            // Normalny inkrementalny update EWMA
            ema_ = close * k_ + ema_ * (1.0 - k_);
        }
        last_ = close;
        return (close > ema_) ? 1 : -1;
    }

    double ema()    const { return ema_; }
    bool   ready()  const { return !std::isnan(ema_); }
    int    period() const { return period_; }

    int apply(int signal) const {
        if (!ready() || signal == 0) return signal;
        int trend = (last_ > ema_) ? 1 : -1;
        if (signal ==  1 && trend == -1) return 0;
        if (signal == -1 && trend ==  1) return 0;
        return signal;
    }

private:
    int    period_;
    double k_;
    double ema_  = Ind::NaN;
    double last_ = 0.0;
    std::vector<double> seed_;   // używany tylko podczas rozgrzewania
};

class Strategy {
public:
    virtual ~Strategy() = default;
    virtual std::string name() const = 0;
    // +1 = kup, -1 = sprzedaj, 0 = czekaj
    virtual int onBar(const Candle& c) = 0;
    virtual void reset() {}
};

// ── Moving Average Crossover ──────────────────────────────────
class MACrossStrategy : public Strategy {
public:
    MACrossStrategy(int fast, int slow) : fast_(fast), slow_(slow) {}

    std::string name() const override {
        return "MA Cross SMA(" + std::to_string(fast_) + "/" + std::to_string(slow_) + ")";
    }

    int onBar(const Candle& c) override {
        prices_.push_back(c.close);
        if (static_cast<int>(prices_.size()) > slow_ + 20) prices_.pop_front();
        double f = Ind::sma(prices_, fast_);
        double s = Ind::sma(prices_, slow_);
        int sig = 0;
        if (!std::isnan(f) && !std::isnan(s) && !std::isnan(prevF_) && !std::isnan(prevS_)) {
            if (prevF_ <= prevS_ && f > s) sig =  1;
            if (prevF_ >= prevS_ && f < s) sig = -1;
        }
        prevF_ = f; prevS_ = s;
        return sig;
    }
    void reset() override { prices_.clear(); prevF_ = prevS_ = Ind::NaN; }

private:
    int fast_, slow_;
    double prevF_ = Ind::NaN, prevS_ = Ind::NaN;
    std::deque<double> prices_;
};

// ── RSI Oversold/Overbought ───────────────────────────────────
class RSIStrategy : public Strategy {
public:
    RSIStrategy(int period, double overbuy, double oversell)
        : period_(period), overbuy_(overbuy), oversell_(oversell) {}

    std::string name() const override {
        return "RSI(" + std::to_string(period_) + ") OB=" +
               Utils::fmt(overbuy_,0) + " OS=" + Utils::fmt(oversell_,0);
    }

    int onBar(const Candle& c) override {
        // RSI Wilder — stanowy, inkrementalny update O(1) per bar.
        // Ind::rsi() została usunięta (martwy kod z błędnym Wilder loop).
        // Jedyne źródło prawdy: avgGain_, avgLoss_, wilderReady_ w tej klasie.
        // Seed: SMA z pierwszych period_ różnic → potem jeden krok EWMA(alpha=1/n).

        double r = Ind::NaN;

        if (!wilderReady_) {
            // Faza seed: akumuluj różnice do SMA inicjalizacji
            if (!prices_.empty()) {
                double d = c.close - prices_.back();
                if (d > 0) seedGain_ += d; else seedLoss_ -= d;
            }
            prices_.push_back(c.close);

            if (static_cast<int>(prices_.size()) == period_ + 1) {
                // Mamy dokładnie period_ różnic — oblicz SMA seed
                avgGain_     = seedGain_ / period_;
                avgLoss_     = seedLoss_ / period_;
                wilderReady_ = true;
                r = (avgLoss_ < 1e-12) ? 100.0
                    : 100.0 - 100.0 / (1.0 + avgGain_ / avgLoss_);
            }
            // Ogranicz bufor żeby nie rósł w nieskończoność
            if (static_cast<int>(prices_.size()) > period_ + 1) prices_.pop_front();
        } else {
            // Inkrementalny krok Wildera: jeden update per bar, O(1)
            double d = c.close - prices_.back();
            avgGain_ = (avgGain_ * (period_ - 1) + (d > 0 ? d : 0.0)) / period_;
            avgLoss_ = (avgLoss_ * (period_ - 1) + (d < 0 ? -d : 0.0)) / period_;
            prices_.push_back(c.close);
            prices_.pop_front();   // utrzymuj bufor rozmiaru period_+1
            r = (avgLoss_ < 1e-12) ? 100.0
                : 100.0 - 100.0 / (1.0 + avgGain_ / avgLoss_);
        }

        int sig = 0;
        if (!std::isnan(r) && !std::isnan(prevR_)) {
            if (prevR_ <= oversell_ && r > oversell_) sig =  1;
            if (prevR_ >= overbuy_  && r < overbuy_)  sig = -1;
        }
        prevR_ = r;
        return sig;
    }

    // reset() czyści cały stan Wildera + bufor cen.
    // Wymagane przy ponownym użyciu instancji (np. multi-run backtest).
    void reset() override {
        prices_.clear();
        prevR_       = Ind::NaN;
        wilderReady_ = false;
        avgGain_     = 0.0;
        avgLoss_     = 0.0;
        seedGain_    = 0.0;
        seedLoss_    = 0.0;
    }

private:
    int    period_;
    double overbuy_, oversell_;
    double prevR_    = Ind::NaN;

    // Stan Wildera
    bool   wilderReady_ = false;
    double avgGain_     = 0.0;
    double avgLoss_     = 0.0;
    double seedGain_    = 0.0;   // akumulator sumy zysków dla SMA seed
    double seedLoss_    = 0.0;   // akumulator sumy strat dla SMA seed

    std::deque<double> prices_;  // potrzebny do obliczenia d = close - prev_close
};

// ── Bollinger Band Breakout ───────────────────────────────────
class BollingerStrategy : public Strategy {
public:
    BollingerStrategy(int period, double k) : period_(period), k_(k) {}

    std::string name() const override {
        return "Bollinger(" + std::to_string(period_) + ", k=" + Utils::fmt(k_,1) + ")";
    }

    // FIX 4: Wykrywanie PRZEJŚCIA przez pasmo (edge crossing), nie stanu.
    // Poprzednia wersja: if (close > upper) return 1  — strzelała co bar poza pasmem.
    // Nowa wersja: sygnał tylko gdy zamknięcie wychodzi ze środka na zewnątrz.
    // Powrót w środek (prevAbove/prevBelow → inside) = sygnał zamknięcia (-1).
    int onBar(const Candle& c) override {
        prices_.push_back(c.close);
        if (static_cast<int>(prices_.size()) > period_ + 15) prices_.pop_front();
        auto [upper, mid, lower] = Ind::bollinger(prices_, period_, k_);
        if (std::isnan(mid)) return 0;

        bool nowAbove = c.close > upper;
        bool nowBelow = c.close < lower;
        bool wasInside = !prevAbove_ && !prevBelow_;

        int sig = 0;
        if (wasInside && nowAbove)                       sig =  1;  // breakout up
        if (wasInside && nowBelow)                       sig = -1;  // breakout down
        if ((prevAbove_ && !nowAbove && !nowBelow) ||
            (prevBelow_ && !nowBelow && !nowAbove))      sig = -1;  // powrót = wyjście

        prevAbove_ = nowAbove;
        prevBelow_ = nowBelow;
        return sig;
    }

    void reset() override {
        prices_.clear();
        prevAbove_ = prevBelow_ = false;
    }

private:
    int    period_;
    double k_;
    bool   prevAbove_ = false;
    bool   prevBelow_ = false;
    std::deque<double> prices_;
};

std::unique_ptr<Strategy> makeStrategy(const Config& cfg) {
    if (cfg.strategy == "rsi")
        return std::make_unique<RSIStrategy>(cfg.rsiPeriod, cfg.rsiOverbuy, cfg.rsiOversell);
    if (cfg.strategy == "bollinger")
        return std::make_unique<BollingerStrategy>(cfg.bollPeriod, cfg.bollK);
    return std::make_unique<MACrossStrategy>(cfg.fastMA, cfg.slowMA);
}

// ════════════════════════════════════════════════════════════════
//  SEKCJA 6 — PORTFEL
// ════════════════════════════════════════════════════════════════

class Portfolio {
public:
    explicit Portfolio(double initCash)
        : cash_(initCash), initCash_(initCash) {}

    bool buy(double price, double qty, double commRate, int bar = 0,
             long long barTimeMs = 0) {
        double cost = price * qty * (1.0 + commRate);
        if (cost > cash_ + 1e-9) {
            std::cout << Color::RED << "  [BRAK SRODKOW] potrzeba "
                      << Utils::fmt(cost) << " masz " << Utils::fmt(cash_)
                      << Color::RESET << "\n";
            return false;
        }
        double newPos = pos_ + qty;
        if (newPos > 1e-9)
            avgEntry_ = (avgEntry_ * pos_ + price * qty) / newPos;
        pos_       = newPos;
        cash_     -= cost;
        comm_     += price * qty * commRate;
        entryBar_  = bar;
        entryTime_ = barTimeMs > 0 ? barTimeMs : Utils::nowMs();
        return true;
    }

    bool sell(double price, double qty, double commRate, int bar = 0,
              const std::string& reason = "SIGNAL", long long barTimeMs = 0) {
        qty = std::min(qty, pos_);
        if (qty < 1e-9) { return false; }
        double proceeds = price * qty * (1.0 - commRate);
        double pnl      = (price - avgEntry_) * qty
                        - avgEntry_ * qty * commRate
                        - price    * qty * commRate;
        // FIX 5: pnlPct liczony po kosztach — spójny z wartością pnl.
        // Poprzednia wersja: (price/avgEntry_ - 1)*100 ignorowała prowizje.
        double totalCost     = avgEntry_ * qty * (1.0 + commRate);
        double totalProceeds = price     * qty * (1.0 - commRate);
        double pnlPct = (totalCost > 1e-12)
                        ? (totalProceeds / totalCost - 1.0) * 100.0
                        : 0.0;
        long long exitTime = barTimeMs > 0 ? barTimeMs : Utils::nowMs();
        trades_.push_back({entryBar_, bar, avgEntry_, price, qty, pnl, pnlPct,
                           reason, entryTime_, exitTime});
        cash_ += proceeds;
        comm_ += price * qty * commRate;
        pos_  -= qty;
        if (pos_ < 1e-9) { pos_ = 0.0; avgEntry_ = 0.0; }
        return true;
    }

    void   nextBar()             { ++barCtr_; }
    double equity(double px)     const { return cash_ + pos_ * px; }
    double upnl(double px)       const { return pos_ > 1e-9 ? (px - avgEntry_) * pos_ : 0.0; }
    double cash()                const { return cash_; }
    double pos()                 const { return pos_; }
    double avgEntry()            const { return avgEntry_; }
    double initCash()            const { return initCash_; }
    double totalComm()           const { return comm_; }
    int    barCtr()              const { return barCtr_; }
    long long entryTime()        const { return entryTime_; }
    const std::vector<Trade>& trades() const { return trades_; }

private:
    double cash_, initCash_;
    double pos_ = 0, avgEntry_ = 0, comm_ = 0;
    int       barCtr_   = 0, entryBar_ = 0;
    long long entryTime_= 0;
    std::vector<Trade> trades_;
};

// ════════════════════════════════════════════════════════════════
//  SEKCJA 7 — BINANCE REST CLIENT
// ════════════════════════════════════════════════════════════════

class BinanceRestClient {
public:
    explicit BinanceRestClient(const Config& cfg)
        : apiKey_(cfg.apiKey), secretKey_(cfg.secretKey) {}

    // ── Publiczne endpointy ────────────────────────────────────

    long long serverTime() {
        return json::parse(httpGet("/api/v3/time"))["serverTime"].get<long long>();
    }

    double currentPrice(const std::string& symbol) {
        return std::stod(
            json::parse(httpGet("/api/v3/ticker/price",
                "symbol=" + symbol))["price"].get<std::string>());
    }

    // Historyczne świeczki Kline/OHLCV
    std::vector<Candle> fetchKlines(const std::string& symbol,
                                    const std::string& interval,
                                    int limit = 500) {
        std::string params = "symbol=" + symbol
                           + "&interval=" + interval
                           + "&limit=" + std::to_string(limit);
        auto j = json::parse(httpGet("/api/v3/klines", params));
        std::vector<Candle> out;
        out.reserve(j.size());
        int bar = 1;
        for (auto& item : j) {
            Candle c;
            c.bar      = bar++;
            c.openTime = item[0].get<long long>();
            c.open     = std::stod(item[1].get<std::string>());
            c.high     = std::stod(item[2].get<std::string>());
            c.low      = std::stod(item[3].get<std::string>());
            c.close    = std::stod(item[4].get<std::string>());
            c.volume   = std::stod(item[5].get<std::string>());
            out.push_back(c);
        }
        return out;
    }

    // ── Prywatne endpointy (wymagają api_key + secret) ─────────

    struct Balance { std::string asset; double free = 0, locked = 0; };

    std::vector<Balance> getBalances() {
        auto j = json::parse(httpGet("/api/v3/account", "", true));
        std::vector<Balance> out;
        for (auto& b : j["balances"]) {
            double f = std::stod(b["free"].get<std::string>());
            double l = std::stod(b["locked"].get<std::string>());
            if (f > 1e-8 || l > 1e-8)
                out.push_back({b["asset"].get<std::string>(), f, l});
        }
        return out;
    }

    struct OrderResult {
        bool        success = false;
        long long   orderId = 0;
        std::string status, side;
        double      executedQty = 0, avgPrice = 0, cummQuoteQty = 0;
        std::string error;
    };

    // Zlecenie rynkowe (BUY/SELL)
    OrderResult placeMarketOrder(const std::string& symbol,
                                 const std::string& side, double qty) {
        std::ostringstream qs;
        qs << std::fixed << std::setprecision(5) << qty;
        std::string params = "symbol=" + symbol
                           + "&side=" + side
                           + "&type=MARKET"
                           + "&quantity=" + qs.str();
        return parseOrder(httpPost("/api/v3/order", params, true));
    }

    // Zlecenie limit
    OrderResult placeLimitOrder(const std::string& symbol, const std::string& side,
                                double qty, double price) {
        std::ostringstream qs, ps;
        qs << std::fixed << std::setprecision(5) << qty;
        ps << std::fixed << std::setprecision(2) << price;
        std::string params = "symbol=" + symbol
                           + "&side=" + side
                           + "&type=LIMIT"
                           + "&timeInForce=GTC"
                           + "&quantity=" + qs.str()
                           + "&price=" + ps.str();
        return parseOrder(httpPost("/api/v3/order", params, true));
    }

    // Anuluj zlecenie po ID
    bool cancelOrder(const std::string& symbol, long long orderId) {
        try {
            auto j = json::parse(httpDelete("/api/v3/order",
                "symbol=" + symbol + "&orderId=" + std::to_string(orderId), true));
            return j.contains("orderId");
        } catch (...) { return false; }
    }

private:
    std::string apiKey_, secretKey_;
    static constexpr const char* BASE_URL = "https://api.binance.com";

    // ── HTTP helpers ──────────────────────────────────────────

    static size_t curlWriteCB(void* ptr, size_t sz, size_t nmemb, std::string* s) {
        s->append(static_cast<char*>(ptr), sz * nmemb);
        return sz * nmemb;
    }

    // Dodaj timestamp + signature do query stringa
    std::string signParams(const std::string& params) const {
        std::string q = params.empty() ? "" : params + "&";
        q += "timestamp=" + std::to_string(Utils::nowMs());
        q += "&signature=" + Utils::hmacSha256(secretKey_, q);
        return q;
    }

    std::string doRequest(const std::string& method,
                          const std::string& endpoint,
                          const std::string& params,
                          bool sign) const {
        bool isPost   = (method == "POST");
        bool isDelete = (method == "DELETE");

        std::string q   = sign ? signParams(params) : params;
        std::string url = std::string(BASE_URL) + endpoint;
        if (!isPost && !q.empty()) url += "?" + q;

        std::string resp;
        CURL* curl = curl_easy_init();
        if (!curl) throw std::runtime_error("curl_easy_init failed");

        curl_slist* hdrs = nullptr;
        if (!apiKey_.empty())
            hdrs = curl_slist_append(hdrs, ("X-MBX-APIKEY: " + apiKey_).c_str());
        if (isPost)
            hdrs = curl_slist_append(hdrs,
                       "Content-Type: application/x-www-form-urlencoded");

        curl_easy_setopt(curl, CURLOPT_URL,           url.c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER,    hdrs);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curlWriteCB);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA,     &resp);
        curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 1L);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT,        15L);
        curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);

        if (isPost)         curl_easy_setopt(curl, CURLOPT_POSTFIELDS, q.c_str());
        if (isDelete)       curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "DELETE");

        CURLcode rc = curl_easy_perform(curl);
        curl_slist_free_all(hdrs);
        curl_easy_cleanup(curl);

        if (rc != CURLE_OK)
            throw std::runtime_error(std::string(method) + " error: " +
                                     curl_easy_strerror(rc));
        // Sprawdź błędy API Binance
        if (resp.size() > 1 && resp[0] == '{') {
            try {
                auto j = json::parse(resp);
                if (j.contains("code") && j["code"].get<int>() < 0)
                    throw std::runtime_error("Binance API " +
                        std::to_string(j["code"].get<int>()) + ": " +
                        j.value("msg", "?"));
            } catch (json::parse_error&) {}
        }
        return resp;
    }

    std::string httpGet(const std::string& ep, const std::string& p = "",
                        bool sign = false) const {
        return doRequest("GET", ep, p, sign);
    }
    std::string httpPost(const std::string& ep, const std::string& p,
                         bool sign = false) const {
        return doRequest("POST", ep, p, sign);
    }
    std::string httpDelete(const std::string& ep, const std::string& p,
                           bool sign = false) const {
        return doRequest("DELETE", ep, p, sign);
    }

    OrderResult parseOrder(const std::string& resp) const {
        OrderResult r;
        try {
            auto j = json::parse(resp);
            r.orderId      = j["orderId"].get<long long>();
            r.status       = j["status"].get<std::string>();
            r.side         = j["side"].get<std::string>();
            r.executedQty  = std::stod(j["executedQty"].get<std::string>());
            r.cummQuoteQty = std::stod(j.value("cummQuoteQty", "0"));
            r.avgPrice     = (r.executedQty > 1e-9)
                             ? r.cummQuoteQty / r.executedQty : 0.0;
            r.success      = true;
        } catch (std::exception& e) {
            r.error = e.what();
        }
        return r;
    }
};

// ════════════════════════════════════════════════════════════════
//  SEKCJA 8 — BINANCE WEBSOCKET  (wss://stream.binance.com:9443)
// ════════════════════════════════════════════════════════════════

class BinanceWebSocket {
public:
    // Callback: (swiecka, czy_zamknieta)
    using CandleCallback = std::function<void(const Candle&, bool)>;

    BinanceWebSocket() : ctx_(ssl::context::tlsv12_client) {
        ctx_.set_default_verify_paths();
        ctx_.set_verify_mode(ssl::verify_peer);
    }
    ~BinanceWebSocket() { stop(); }

    // Nawiaz polaczenie SSL/WSS
    void connect(const std::string& symbol, const std::string& interval) {
        path_ = "/ws/" + Utils::toLower(symbol) + "@kline_" + interval;

        tcp::resolver resolver(ioc_);
        ws_ = std::make_unique<WsStream>(net::make_strand(ioc_), ctx_);

        auto results = resolver.resolve(WS_HOST, WS_PORT);
        beast::get_lowest_layer(*ws_).connect(results);
        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(30));

        // Wymagane SNI dla Binance
        if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), WS_HOST))
            throw beast::system_error(beast::error_code(
                static_cast<int>(::ERR_get_error()),
                net::error::get_ssl_category()));

        ws_->next_layer().handshake(ssl::stream_base::client);
        beast::get_lowest_layer(*ws_).expires_never();

        ws_->set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));
        ws_->set_option(websocket::stream_base::decorator(
            [](websocket::request_type& req) {
                req.set(beast::http::field::user_agent, "TradingSystem/2.0");
            }));
        ws_->handshake(std::string(WS_HOST) + ":" + std::string(WS_PORT), path_);
        running_ = true;

        std::cout << Color::GREEN
                  << "  [WS] Polaczono -> wss://" << WS_HOST << path_
                  << Color::RESET << "\n";
    }

    // Petla odczytu — blokuje watej az do stop()
    void run(CandleCallback cb) {
        callback_ = std::move(cb);
        beast::flat_buffer buf;
        int errors = 0;

        while (running_) {
            try {
                buf.clear();
                ws_->read(buf);
                onMessage(beast::buffers_to_string(buf.data()));
                errors = 0;
            } catch (beast::error_code ec) {
                if (!running_) break;
                std::cerr << Color::YELLOW << "  [WS] " << ec.message() << Color::RESET << "\n";
                if (++errors > 5) { std::cerr << "  [WS] Zbyt wiele bledow, rozlaczam.\n"; break; }
                std::this_thread::sleep_for(std::chrono::seconds(2));
            } catch (std::exception& e) {
                std::cerr << Color::RED << "  [WS] " << e.what() << Color::RESET << "\n";
                break;
            }
        }
    }

    void stop() {
        running_ = false;
        if (ws_) { beast::error_code ec; ws_->close(websocket::close_code::normal, ec); }
    }

private:
    using WsStream = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

    static constexpr const char* WS_HOST = "stream.binance.com";
    static constexpr const char* WS_PORT = "9443";

    net::io_context           ioc_;
    ssl::context              ctx_;
    std::unique_ptr<WsStream> ws_;
    std::string               path_;
    std::atomic<bool>         running_{false};
    CandleCallback            callback_;
    int                       barCtr_ = 0;

    void onMessage(const std::string& msg) {
        try {
            auto j = json::parse(msg);
            if (!j.contains("e") || j["e"] != "kline") return;
            const auto& k = j["k"];
            Candle c;
            c.bar      = ++barCtr_;
            c.openTime = k["t"].get<long long>();
            c.open     = std::stod(k["o"].get<std::string>());
            c.high     = std::stod(k["h"].get<std::string>());
            c.low      = std::stod(k["l"].get<std::string>());
            c.close    = std::stod(k["c"].get<std::string>());
            c.volume   = std::stod(k["v"].get<std::string>());
            bool closed = k["x"].get<bool>();
            if (callback_) callback_(c, closed);
        } catch (...) {} // ignoruj uszkodzone pakiety
    }
};

// ════════════════════════════════════════════════════════════════
//  SEKCJA 9 — SILNIK TRADINGOWY
// ════════════════════════════════════════════════════════════════

class TradingEngine {
public:
    enum class Mode { BACKTEST, PAPER, LIVE };

    explicit TradingEngine(const Config& cfg)
        : cfg_(cfg), portfolio_(cfg.initialCash),
          rest_(cfg), strategy_(makeStrategy(cfg)),
          trendFilter_(cfg.emaPeriod),
          execSim_(cfg)
    {
        maxEquity_ = cfg.initialCash;
        if      (cfg.mode == "live")  mode_ = Mode::LIVE;
        else if (cfg.mode == "paper") mode_ = Mode::PAPER;
        else                          mode_ = Mode::BACKTEST;
    }

    void run() {
        sessionStartMs_ = Utils::nowMs();
        logger_.init(cfg_);
        logger_.info("Start sesji: " + cfg_.symbol + " [" + cfg_.interval + "] "
                     + cfg_.strategy + " mode=" + cfg_.mode);
        printBanner();
        if (mode_ == Mode::BACKTEST) runBacktest();
        else                          runLive();
    }

private:
    Config                    cfg_;
    Portfolio                 portfolio_;
    BinanceRestClient         rest_;
    std::unique_ptr<Strategy> strategy_;
    TrendFilter               trendFilter_;
    ExecSimulator             execSim_;
    Mode                      mode_;
    Logger                    logger_;

    std::vector<double> equityCurve_;
    double maxEquity_ = 0, maxDD_ = 0;
    double slPrice_   = 0, tpPrice_ = 0;
    long long sessionStartMs_ = 0;

    // ── Pending order (delay egzekucji o 1 bar) ───────────────
    struct PendingOrder {
        bool      active    = false;
        bool      isBuy     = false;
        long long barTimeMs = 0;
        int       bar       = 0;
    } pending_;

    // ── Banner ─────────────────────────────────────────────────
    void printBanner() const {
        std::string modeStr =
            mode_ == Mode::BACKTEST ? "BACKTEST" :
            mode_ == Mode::PAPER    ? "PAPER TRADING (live dane, symulowane zlecenia)" :
                                      "LIVE TRADING --- REALNE PIENIADZE [!]";
        Utils::header("TradingSystem v2.0  |  " + modeStr);
        std::cout << "  Symbol    : " << cfg_.symbol << "  Interwał: " << cfg_.interval << "\n"
                  << "  Strategia : " << strategy_->name() << "\n"
                  << "  Filtr EMA : " << (cfg_.trendFilter
                                        ? "EMA(" + std::to_string(cfg_.emaPeriod) + ")  AKTYWNY"
                                        : "wylaczony") << "\n"
                  << "  Kapital   : " << Utils::fmt(cfg_.initialCash) << " USDT"
                  << "  Prowizja: " << Utils::fmt(cfg_.commission * 100, 3) << "%\n"
                  << "  Stop-Loss : " << Utils::fmt(cfg_.stopLossPct * 100, 1) << "%"
                  << (cfg_.takeProfitPct > 0
                      ? "  Take-Profit: " + Utils::fmt(cfg_.takeProfitPct * 100, 1) + "%" : "")
                  << "\n"
                  << "  Egzekucja : " << execSim_.describe() << "\n";
        Utils::sep();
    }

    // ── BACKTEST ──────────────────────────────────────────────
    void runBacktest() {
        std::cout << Color::CYAN
                  << "  Pobieranie " << cfg_.histBars << " swiecek "
                  << cfg_.symbol << " [" << cfg_.interval << "] z Binance REST API...\n"
                  << Color::RESET;

        std::vector<Candle> candles;
        try {
            candles = rest_.fetchKlines(cfg_.symbol, cfg_.interval, cfg_.histBars);
        } catch (std::exception& e) {
            std::cerr << Color::RED << "  BLAD: " << e.what() << Color::RESET << "\n";
            return;
        }

        std::cout << "  Pobrano " << candles.size() << " swiecek "
                  << "(bar 1 -> " << candles.back().bar << ")\n\n";
        printTableHeader();

        for (auto& c : candles) onBarBacktest(c);

        if (portfolio_.pos() > 1e-9)
            doSell(candles.back().close, candles.back().bar, "EOD",
                   candles.back().openTime);

        printReport(candles.back().close);
    }

    // ── LIVE / PAPER ──────────────────────────────────────────
    void runLive() {
        // Warm-up wskaznikow
        std::cout << Color::CYAN << "  Warm-up wskaznikow...\n" << Color::RESET;
        // FIX 8: Przechowaj openTime ostatniego bara warm-up, żeby odfiltrować
        // duplikat który WebSocket wyśle jako pierwszy "unclosed" tick.
        long long lastWarmupTime = 0;
        try {
            auto hist = rest_.fetchKlines(cfg_.symbol, cfg_.interval,
                                          std::max(cfg_.histBars, 200));
            for (auto& c : hist) {
                strategy_->onBar(c);
                trendFilter_.update(c.close);
                lastWarmupTime = c.openTime;
            }
            std::cout << "  Zaladowano " << hist.size() << " barow warm-up"
                      << (cfg_.trendFilter && trendFilter_.ready()
                          ? "  EMA(" + std::to_string(cfg_.emaPeriod) + ")="
                            + Utils::fmt(trendFilter_.ema()) : "")
                      << "\n";
        } catch (std::exception& e) {
            std::cout << Color::YELLOW << "  Pominieto warm-up: " << e.what()
                      << Color::RESET << "\n";
        }

        // Tryb live: sprawdz saldo i potwierdz
        if (mode_ == Mode::LIVE) {
            std::cout << "\n" << Color::RED << Color::BOLD
                      << "  [!] TRYB LIVE — zlecenia zostana ZLOOZONE NA BINANCE!\n"
                      << "      Nacisnij Enter aby kontynuowac, lub Ctrl+C aby anulowac.\n"
                      << Color::RESET;
            try {
                auto bals = rest_.getBalances();
                std::cout << "\n  Salda konta:\n";
                for (auto& b : bals)
                    std::cout << "    " << std::left << std::setw(10) << b.asset
                              << " free=" << Utils::fmt(b.free, 6)
                              << "  locked=" << Utils::fmt(b.locked, 6) << "\n";
            } catch (std::exception& e) {
                std::cout << Color::YELLOW << "  Nie pobrano salda: " << e.what()
                          << Color::RESET << "\n";
            }
            std::cout << "\n  [Enter = start] ";
            std::cin.get();
        }

        Utils::sep();
        printTableHeader();

        // Podlacz WebSocket
        BinanceWebSocket ws;
        try {
            ws.connect(cfg_.symbol, cfg_.interval);
        } catch (std::exception& e) {
            std::cerr << Color::RED << "  BLAD WS: " << e.what() << Color::RESET << "\n";
            return;
        }

        // Glowna petla live
        // FIX 8: Capture lastWarmupTime — odfiltruj pierwszy bar WS jeśli pokrywa się
        // z ostatnim barem warm-up (ten sam openTime = ten sam bar, tylko unclosed).
        ws.run([this, lastWarmupTime](const Candle& c, bool isClosed) {
            // Na każdym ticku sprawdzaj tylko SL/TP — bez equity push
            if (portfolio_.pos() > 1e-9) {
                // Stop-Loss wyzwolony
                if (slPrice_ > 0 && c.low <= slPrice_) {
                    std::cout << Color::YELLOW
                              << "\n  [SL] Stop-Loss @ " << Utils::fmt(slPrice_)
                              << Color::RESET << "\n";
                    doSell(slPrice_, portfolio_.barCtr(), "STOP_LOSS", c.openTime);
                    slPrice_ = tpPrice_ = 0;
                }
                // Take-Profit wyzwolony
                if (tpPrice_ > 0 && c.high >= tpPrice_) {
                    std::cout << Color::GREEN
                              << "\n  [TP] Take-Profit @ " << Utils::fmt(tpPrice_)
                              << Color::RESET << "\n";
                    doSell(tpPrice_, portfolio_.barCtr(), "TAKE_PROFIT", c.openTime);
                    slPrice_ = tpPrice_ = 0;
                }
            }

            // Equity i strategia tylko na ZAMKNIĘTEJ świecy — nie duplikuj punktów
            if (!isClosed) return;

            // FIX 8: Pomiń bar jeśli pokrywa się z ostatnim barem warm-up.
            // Bez tego strategia widziałaby ten sam close dwukrotnie i mogła
            // wygenerować fałszywy sygnał crossover na starcie sesji.
            if (c.openTime <= lastWarmupTime) return;

            portfolio_.nextBar();
            trendFilter_.update(c.close);

            // ── Delay: wykonaj zlecenie z poprzedniego bara ──
            // W trybie live nie opóźniamy — Binance i tak egzekwuje w ms
            // W trybie paper: c.open = pierwsza dostępna cena tego bara
            if (pending_.active && mode_ == Mode::PAPER) {
                pending_.active = false;
                if (pending_.isBuy)
                    doBuy(c.open, pending_.bar, pending_.barTimeMs);
                else {
                    doSell(c.open, pending_.bar, "SIGNAL", pending_.barTimeMs);
                    slPrice_ = tpPrice_ = 0;  // FIX 2: zeruj stare poziomy po delayed SELL
                }
                if (pending_.isBuy && portfolio_.pos() > 1e-9)
                    setExitLevels(portfolio_.avgEntry());
            }

            int signal = strategy_->onBar(c);
            if (cfg_.trendFilter) signal = trendFilter_.apply(signal);

            if (signal == 1 && portfolio_.pos() < 1e-9) {
                if (cfg_.execDelay && mode_ == Mode::PAPER) {
                    pending_ = {true, true, c.openTime, c.bar};
                    std::cout << Color::DIM << "  [DELAY] BUY zaplanowany na open następnego bara"
                              << Color::RESET << "\n";
                } else {
                    if (doBuy(c.close, c.bar, c.openTime)) setExitLevels(c.close);
                }
            } else if (signal == -1 && portfolio_.pos() > 1e-9) {
                if (cfg_.execDelay && mode_ == Mode::PAPER) {
                    pending_ = {true, false, c.openTime, c.bar};
                    std::cout << Color::DIM << "  [DELAY] SELL zaplanowany na open następnego bara"
                              << Color::RESET << "\n";
                } else {
                    doSell(c.close, c.bar, "SIGNAL", c.openTime);
                    slPrice_ = tpPrice_ = 0;
                }
            }

            double closedEq = portfolio_.equity(c.close);
            updateDD(closedEq);
            equityCurve_.push_back(closedEq);

            if (cfg_.csvEquity) {
                logger_.logBar({c, closedEq,
                    portfolio_.cash(), portfolio_.pos(), portfolio_.avgEntry(),
                    portfolio_.upnl(c.close),
                    maxDD_ * 100.0, signal});
            }

            if (signal != 0 || portfolio_.pos() > 1e-9)
                printBar(c, signal, closedEq);
        });

        // Zamknij pozycje na koniec
        if (portfolio_.pos() > 1e-9) {
            double px = 0;
            try { px = rest_.currentPrice(cfg_.symbol); } catch (...) { px = portfolio_.avgEntry(); }
            doSell(px, portfolio_.barCtr(), "EOD");
        }
        double lastPx = 0;
        try { lastPx = rest_.currentPrice(cfg_.symbol); } catch (...) {}
        printReport(lastPx > 0 ? lastPx : portfolio_.avgEntry());
    }

    // ── Logika onBar (backtest) ────────────────────────────────
    void onBarBacktest(const Candle& c) {
        portfolio_.nextBar();
        trendFilter_.update(c.close);

        // ── Delay: wykonaj zlecenie z poprzedniego bara ────────
        // Używamy c.open jako ceny filla (bar N+1 otwiera się = first possible fill)
        if (pending_.active && mode_ != Mode::LIVE) {
            pending_.active = false;
            if (pending_.isBuy)
                doBuy(c.open, pending_.bar, pending_.barTimeMs);
            else {
                doSell(c.open, pending_.bar, "SIGNAL", pending_.barTimeMs);
                slPrice_ = tpPrice_ = 0;  // FIX 2: zeruj stare poziomy po delayed SELL
            }

            // Ustaw SL/TP po opóźnionym wejściu
            if (pending_.isBuy && portfolio_.pos() > 1e-9)
                setExitLevels(portfolio_.avgEntry());
        }

        int signal = strategy_->onBar(c);
        if (cfg_.trendFilter) signal = trendFilter_.apply(signal);

        // Sprawdz SL/TP (na close bieżącego bara)
        if (portfolio_.pos() > 1e-9) {
            // FIX 9: Gdy oba SL i TP trafione w jednym barze — heurystyka:
            // który był bliżej c.open, ten wystąpił pierwszy.
            bool slHit = slPrice_ > 0 && c.low  <= slPrice_;
            bool tpHit = tpPrice_ > 0 && c.high >= tpPrice_;

            if (slHit && tpHit) {
                bool slFirst = std::abs(c.open - slPrice_) <= std::abs(c.open - tpPrice_);
                slHit =  slFirst;
                tpHit = !slFirst;
            }

            if (slHit) {
                // FIX 6: Gap risk — jeśli bar otworzył się już poniżej SL (gap-down),
                // fill po c.open, nie po slPrice_. Realistyczne: nie można sprzedać
                // po cenie której rynek "przeskoczył".
                double slFill = (c.open < slPrice_) ? c.open : slPrice_;
                doSell(slFill, c.bar, "STOP_LOSS", c.openTime);
                slPrice_ = tpPrice_ = 0; signal = 0;
            } else if (tpHit) {
                // FIX 6: Gap risk — jeśli bar otworzył się już powyżej TP (gap-up),
                // fill po c.open (korzystny dla nas, ale realistyczny).
                double tpFill = (c.open > tpPrice_) ? c.open : tpPrice_;
                doSell(tpFill, c.bar, "TAKE_PROFIT", c.openTime);
                slPrice_ = tpPrice_ = 0; signal = 0;
            }
        }

        if (signal == 1 && portfolio_.pos() < 1e-9) {
            if (cfg_.execDelay && mode_ != Mode::LIVE) {
                // Zaplanuj kupno na open następnego bara
                pending_ = {true, true, c.openTime, c.bar};
                std::cout << Color::DIM << "  [DELAY] BUY zaplanowany na open bara "
                          << c.bar + 1 << Color::RESET << "\n";
            } else {
                if (doBuy(c.close, c.bar, c.openTime)) setExitLevels(c.close);
            }
        } else if (signal == -1 && portfolio_.pos() > 1e-9) {
            if (cfg_.execDelay && mode_ != Mode::LIVE) {
                pending_ = {true, false, c.openTime, c.bar};
                std::cout << Color::DIM << "  [DELAY] SELL zaplanowany na open bara "
                          << c.bar + 1 << Color::RESET << "\n";
            } else {
                doSell(c.close, c.bar, "SIGNAL", c.openTime);
                slPrice_ = tpPrice_ = 0;
            }
        }

        double eq = portfolio_.equity(c.close);
        equityCurve_.push_back(eq);
        updateDD(eq);

        // Zapisz każdy zamknięty bar do equity CSV
        if (cfg_.csvEquity) {
            logger_.logBar({c, eq,
                portfolio_.cash(), portfolio_.pos(), portfolio_.avgEntry(),
                portfolio_.upnl(c.close),
                maxDD_ * 100.0, signal});
        }

        bool interesting = signal != 0 || portfolio_.pos() > 1e-9;
        if (c.bar % cfg_.printEvery == 0 || c.bar <= 3 || interesting)
            printBar(c, signal, eq);
    }

    // ── Egzekucja ─────────────────────────────────────────────

    // FIX 7: calcBuyQty — uwzględnia worst-case fill price przy szacowaniu ilości.
    // Poprzednia wersja: budget/price — ignorowała spread+slippage+prowizję,
    // co prowadziło do "BRAK ŚRODKÓW" gdy faktyczny koszt przekraczał budżet.
    // Teraz: szacujemy worst-case fill = price + spread/2 + (μ + 2σ) slippage,
    // plus prowizja → gwarantuje że portfolio_.buy() zawsze ma środki.
    double calcBuyQty(double price) const {
        double worstFill = price * (1.0
            + cfg_.spreadPct / 2.0
            + cfg_.slippagePct + 2.0 * cfg_.slippageSigmaPct);
        double budget = portfolio_.cash() * cfg_.positionPct;
        // Podziel przez (1+commission) żeby uwzględnić prowizję przy kupnie
        return std::floor(budget / worstFill / (1.0 + cfg_.commission) * 1e5) / 1e5;
    }

    bool doBuy(double price, int bar, long long barTimeMs = 0) {
        double qty = calcBuyQty(price);
        if (qty < 1e-5) return false;

        double fillPrice = price;
        double fillQty   = qty;

        if (mode_ == Mode::LIVE) {
            // ── Live: rzeczywiste zlecenie Binance ───────────
            std::cout << Color::GREEN << Color::BOLD
                      << "  >> KUP  " << Utils::fmt(qty, 5) << " " << cfg_.symbol
                      << " @ mkt";
            try {
                auto r = rest_.placeMarketOrder(cfg_.symbol, "BUY", qty);
                if (!r.success) {
                    std::cout << "  BLAD: " << r.error << Color::RESET << "\n";
                    return false;
                }
                if (r.avgPrice > 0) { fillPrice = r.avgPrice; fillQty = r.executedQty; }
                std::cout << "  fill=" << Utils::fmt(fillPrice)
                          << "  [BINANCE #" << r.orderId << " " << r.status << "]"
                          << Color::RESET << "\n";
            } catch (std::exception& e) {
                std::cout << "  API_ERR: " << e.what() << Color::RESET << "\n";
                return false;
            }
        } else {
            // ── Paper/Backtest: symulacja egzekucji ──────────
            auto fill = execSim_.simulate(true, price, qty);
            if (!fill.filled()) {
                std::cout << Color::YELLOW << Color::BOLD
                          << "  >> KUP  " << Utils::fmt(qty, 5) << " " << cfg_.symbol
                          << " @ " << Utils::fmt(price)
                          << "  [" << fill.note << "]"
                          << Color::RESET << "\n";
                logger_.warn("BUY REJECTED bar=" + std::to_string(bar)
                             + " px=" + Utils::fmt(price) + " " + fill.note);
                return false;
            }
            fillPrice = fill.fillPrice;
            fillQty   = fill.fillQty;

            std::cout << Color::GREEN << Color::BOLD
                      << "  >> KUP  " << Utils::fmt(fillQty, 5) << " " << cfg_.symbol
                      << " @ " << Utils::fmt(fillPrice)
                      << "  [" << fill.note << "]"
                      << Color::RESET << "\n";

            if (fill.partial())
                logger_.warn("PARTIAL FILL buy bar=" + std::to_string(bar)
                             + " req=" + Utils::fmt(qty, 5)
                             + " got=" + Utils::fmt(fillQty, 5));
        }

        return portfolio_.buy(fillPrice, fillQty, cfg_.commission, bar, barTimeMs);
    }

    bool doSell(double price, int bar, const std::string& reason = "SIGNAL",
                long long barTimeMs = 0) {
        double qty = portfolio_.pos();
        if (qty < 1e-9) return false;

        double fillPrice = price;
        double fillQty   = qty;

        if (mode_ == Mode::LIVE) {
            // ── Live: rzeczywiste zlecenie Binance ───────────
            std::cout << Color::RED << Color::BOLD
                      << "  << SPRZEDAJ  " << Utils::fmt(qty, 5) << " " << cfg_.symbol
                      << " @ mkt  [" << reason << "]";
            try {
                auto r = rest_.placeMarketOrder(cfg_.symbol, "SELL", qty);
                if (!r.success) {
                    std::cout << "  BLAD: " << r.error << Color::RESET << "\n";
                    return false;
                }
                if (r.avgPrice > 0) fillPrice = r.avgPrice;
                std::cout << "  fill=" << Utils::fmt(fillPrice)
                          << "  [BINANCE #" << r.orderId << " " << r.status << "]"
                          << Color::RESET << "\n";
            } catch (std::exception& e) {
                std::cout << "  API_ERR: " << e.what() << Color::RESET << "\n";
                return false;
            }
        } else {
            // ── Paper/Backtest: symulacja egzekucji ──────────
            auto fill = execSim_.simulate(false, price, qty);
            if (!fill.filled()) {
                std::cout << Color::YELLOW << Color::BOLD
                          << "  << SPRZEDAJ  " << Utils::fmt(qty, 5) << " " << cfg_.symbol
                          << " @ " << Utils::fmt(price)
                          << "  [" << reason << "] [" << fill.note << "]"
                          << Color::RESET << "\n";
                logger_.warn("SELL REJECTED bar=" + std::to_string(bar)
                             + " reason=" + reason + " " + fill.note);
                return false;
            }
            fillPrice = fill.fillPrice;
            fillQty   = fill.fillQty;   // przy partial sell: zmniejszamy ilość

            std::cout << Color::RED << Color::BOLD
                      << "  << SPRZEDAJ  " << Utils::fmt(fillQty, 5) << " " << cfg_.symbol
                      << " @ " << Utils::fmt(fillPrice)
                      << "  [" << reason << "] [" << fill.note << "]"
                      << Color::RESET << "\n";

            if (fill.partial())
                logger_.warn("PARTIAL FILL sell bar=" + std::to_string(bar)
                             + " req=" + Utils::fmt(qty, 5)
                             + " got=" + Utils::fmt(fillQty, 5));
        }

        long long exitMs = barTimeMs > 0 ? barTimeMs : Utils::nowMs();
        bool ok = portfolio_.sell(fillPrice, fillQty, cfg_.commission, bar, reason, exitMs);
        if (ok && !portfolio_.trades().empty())
            logger_.logTrade(portfolio_.trades().back());
        return ok;
    }

    void setExitLevels(double entryPrice) {
        slPrice_ = cfg_.stopLossPct   > 0 ? entryPrice * (1.0 - cfg_.stopLossPct)   : 0.0;
        tpPrice_ = cfg_.takeProfitPct > 0 ? entryPrice * (1.0 + cfg_.takeProfitPct) : 0.0;
        if (slPrice_ > 0 || tpPrice_ > 0) {
            std::cout << Color::DIM << "    ";
            if (slPrice_ > 0) std::cout << "SL=" << Utils::fmt(slPrice_) << "  ";
            if (tpPrice_ > 0) std::cout << "TP=" << Utils::fmt(tpPrice_);
            std::cout << Color::RESET << "\n";
        }
    }

    void updateDD(double eq) {
        maxEquity_ = std::max(maxEquity_, eq);
        if (maxEquity_ > 0)
            maxDD_ = std::max(maxDD_, (maxEquity_ - eq) / maxEquity_);
    }

    // ── Tabela ─────────────────────────────────────────────────
    void printTableHeader() const {
        std::cout << Color::BOLD << std::left
                  << std::setw(6)  << "Bar"
                  << std::setw(14) << "Close"
                  << std::setw(14) << "Gotowka"
                  << std::setw(12) << "Pozycja"
                  << std::setw(16) << "Equity"
                  << std::setw(12) << "P&L otw."
                  << "Sygnal" << Color::RESET << "\n";
        Utils::sep();
    }

    void printBar(const Candle& c, int sig, double eq) const {
        std::string sigStr =
            sig ==  1 ? Color::GREEN + ">> KUP"      + Color::RESET :
            sig == -1 ? Color::RED   + "<< SPRZEDAJ" + Color::RESET : "-";
        std::string upnlStr = portfolio_.pos() > 1e-9
                            ? Utils::fmtPnl(portfolio_.upnl(c.close)) : "-";
        std::cout << std::left
                  << std::setw(6)  << c.bar
                  << std::setw(14) << Utils::fmt(c.close)
                  << std::setw(14) << Utils::fmt(portfolio_.cash())
                  << std::setw(12) << Utils::fmt(portfolio_.pos(), 5)
                  << std::setw(16) << Utils::fmt(eq)
                  << std::setw(12) << upnlStr
                  << sigStr << "\n";
    }

    // ── Raport końcowy ─────────────────────────────────────────
    void printReport(double lastPrice) {
        double finalEq  = portfolio_.equity(lastPrice);
        double totalRet = (finalEq / cfg_.initialCash - 1.0) * 100.0;

        // Sharpe Ratio (annualizowany)
        std::vector<double> rets;
        for (size_t i = 1; i < equityCurve_.size(); ++i)
            rets.push_back((equityCurve_[i] - equityCurve_[i-1]) / equityCurve_[i-1]);
        double mean = rets.empty() ? 0.0
                    : std::accumulate(rets.begin(), rets.end(), 0.0) / rets.size();
        double var  = 0.0;
        for (double r : rets) var += (r - mean) * (r - mean);
        // Korekta Bessela: ÷(N-1) — próbkowa, nie populacyjna (standard finansowy).
        // Przy N=500: różnica ~0.1%; przy N=20: ~2.5%. Bloomberg/QuantLib używają ÷(N-1).
        double stdv = rets.size() > 1
                    ? std::sqrt(var / (rets.size() - 1))
                    : 1e-9;
        // FIX 1: Annualizacja Sharpe zależna od interwału.
        // Poprzednia stała sqrt(365.25*24.0) = sqrt(8766) zakładała zawsze 1h.
        // Dla 1m dawało to błąd ×7.7 zawyżenia. Teraz używamy barsPerYear(interval).
        double annFactor = std::sqrt(static_cast<double>(Utils::barsPerYear(cfg_.interval)));
        double sharpe = stdv > 1e-12 ? (mean / stdv) * annFactor : 0.0;

        const auto& trades = portfolio_.trades();
        int    wins    = 0;
        double bestPnl = trades.empty() ? 0 : std::numeric_limits<double>::lowest();
        double wrstPnl = trades.empty() ? 0 : std::numeric_limits<double>::max();
        double totalPnl = 0;
        for (auto& t : trades) {
            if (t.pnl > 0) ++wins;
            bestPnl   = std::max(bestPnl, t.pnl);
            wrstPnl   = std::min(wrstPnl, t.pnl);
            totalPnl += t.pnl;
        }
        double wr = trades.empty() ? 0 : (double)wins / trades.size() * 100.0;

        Utils::header("RAPORT KONCOWY");

        auto row = [](const std::string& l, const std::string& v) {
            std::cout << "  " << std::left << std::setw(32) << l << v << "\n";
        };
        row("Kapital koncowy:",          Utils::fmt(finalEq) + " USDT");
        row("Zwrot calkowity:",          Utils::fmtPnl(totalRet) + " %");
        row("Max Drawdown:",             Color::YELLOW + Utils::fmt(maxDD_ * 100.0) + "%" + Color::RESET);
        row("Sharpe Ratio:",             Utils::fmt(sharpe, 3));
        row("Win Rate:",                 Utils::fmt(wr, 1) + "% ("
                                         + std::to_string(wins) + "/"
                                         + std::to_string(trades.size()) + ")");
        row("Laczny P&L:",               Utils::fmtPnl(totalPnl) + " USDT");
        row("Najlepsza transakcja:",     Utils::fmtPnl(bestPnl) + " USDT");
        row("Najgorsza transakcja:",     Utils::fmtPnl(wrstPnl) + " USDT");
        row("Laczne prowizje:",          Utils::fmt(portfolio_.totalComm()) + " USDT");
        row("Liczba transakcji:",        std::to_string(trades.size()));

        // Statystyki symulacji egzekucji (paper/backtest)
        if (mode_ != Mode::LIVE) {
            const auto& es = execSim_.stats();
            Utils::sep();
            std::cout << Color::BOLD << "  SYMULACJA EGZEKUCJI:\n" << Color::RESET;
            row("Zlecen lącznie:",        std::to_string(es.totalOrders));
            row("Odrzuconych (NO_FILL):", std::to_string(es.rejected)
                + " (" + Utils::fmt(es.totalOrders > 0
                    ? 100.0 * es.rejected / es.totalOrders : 0.0, 1) + "%)");
            row("Partial fills:",         std::to_string(es.partials)
                + " (" + Utils::fmt(es.totalOrders > 0
                    ? 100.0 * es.partials / es.totalOrders : 0.0, 1) + "%)");
            row("Koszt spreadu łącznie:", Utils::fmt(es.totalSpreadCost) + " USDT");
            row("Koszt slippage łącznie:",Utils::fmt(es.totalSlippageCost) + " USDT");
            row("Koszt egzekucji łącznie:",
                Utils::fmt(es.totalSpreadCost + es.totalSlippageCost) + " USDT");
        }

        if (!trades.empty()) {
            Utils::sep();
            std::cout << Color::BOLD << "  HISTORIA TRANSAKCJI:\n" << Color::RESET;
            std::cout << std::left
                      << std::setw(8) << "Entry" << std::setw(8) << "Exit"
                      << std::setw(12) << "Wejscie"  << std::setw(12) << "Wyjscie"
                      << std::setw(10) << "Qty"
                      << std::setw(22) << "P&L"
                      << "Powod\n";
            Utils::sep('-', 72);
            for (auto& t : trades) {
                std::string pnlStr = Utils::fmtPnl(t.pnl) + " USDT ("
                                   + Utils::fmtPnl(t.pnlPct) + "%)";
                std::cout << std::left
                          << std::setw(8)  << t.entryBar
                          << std::setw(8)  << t.exitBar
                          << std::setw(12) << Utils::fmt(t.entryPrice)
                          << std::setw(12) << Utils::fmt(t.exitPrice)
                          << std::setw(10) << Utils::fmt(t.qty, 5)
                          << std::setw(22) << pnlStr
                          << t.exitReason << "\n";
            }
        }
        Utils::sep('=');

        // ── Eksport danych do plików ──────────────────────────
        Logger::Metrics m;
        m.finalEquity = finalEq;
        m.totalReturn = totalRet;
        m.maxDD       = maxDD_ * 100.0;
        m.sharpe      = sharpe;
        m.winRate     = wr;
        m.numTrades   = static_cast<int>(trades.size());
        m.numWins     = wins;
        m.totalPnl    = totalPnl;
        m.bestPnl     = bestPnl;
        m.worstPnl    = wrstPnl;
        m.totalComm   = portfolio_.totalComm();
        m.strategy    = cfg_.strategy;
        m.symbol      = cfg_.symbol;
        m.mode        = cfg_.mode;
        m.interval    = cfg_.interval;
        m.startMs     = sessionStartMs_;
        m.endMs       = Utils::nowMs();
        // Statystyki symulacji egzekucji
        {
            const auto& es   = execSim_.stats();
            m.ordersTotal    = es.totalOrders;
            m.ordersRejected = es.rejected;
            m.ordersPartial  = es.partials;
            m.spreadCost     = es.totalSpreadCost;
            m.slippageCost   = es.totalSlippageCost;
        }

        logger_.exportAll(m);
    }
};

// ════════════════════════════════════════════════════════════════
//  SEKCJA 10 — MAIN
// ════════════════════════════════════════════════════════════════

static std::atomic<bool> g_running{true};

int main(int argc, char* argv[]) {
    std::signal(SIGINT,  [](int) {
        g_running = false;
        std::cout << "\n" << Color::YELLOW
                  << "  Zatrzymywanie — zamykam pozycje...\n"
                  << Color::RESET;
    });
    std::signal(SIGTERM, [](int) { g_running = false; });

    std::cout << Color::BOLD << Color::CYAN
              << "\n+==================================================+\n"
              << "|    TradingSystem v2.0  --  Binance Edition       |\n"
              << "|    Backtest / Paper Trading / Live Trading        |\n"
              << "+==================================================+\n"
              << Color::RESET << "\n";

    // Wczytaj konfiguracje
    std::string cfgPath = (argc > 1) ? argv[1] : "config.ini";
    Config cfg;
    try {
        cfg = Utils::loadConfig(cfgPath);
        std::cout << "  Konfiguracja: " << cfgPath << "\n";
    } catch (std::exception& e) {
        std::cout << Color::YELLOW
                  << "  Brak config.ini, uzywam domyslnych ustawien\n"
                  << "  (" << e.what() << ")\n" << Color::RESET;
    }

    // Sprawdz polaczenie z Binance
    std::cout << "\n  Sprawdzanie polaczenia z Binance...\n";
    try {
        BinanceRestClient probe(cfg);
        long long st = probe.serverTime();
        double    px = probe.currentPrice(cfg.symbol);
        std::cout << "  OK  Server time: " << st
                  << "  |  " << cfg.symbol << " = "
                  << Utils::fmt(px) << " USDT\n\n";
    } catch (std::exception& e) {
        std::cerr << Color::RED
                  << "  BLAD polaczenia z Binance: " << e.what() << "\n"
                  << "  Sprawdz polaczenie internetowe i klucze API.\n"
                  << Color::RESET;
        return 1;
    }

    // Uruchom silnik
    try {
        TradingEngine engine(cfg);
        engine.run();
    } catch (std::exception& e) {
        std::cerr << Color::RED << "\n  KRYTYCZNY BLAD: " << e.what()
                  << Color::RESET << "\n";
        return 1;
    }

    return 0;
}
