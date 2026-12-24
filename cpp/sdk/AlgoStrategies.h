// AlgoStrategies.h -- strategies as classes, with one shared lifecycle: the C++ port of algo/strategies.py.
//
//   class DipPut : public algo_sdk::IndiaSelfClosing {
//       void build() override {                       // its own signal and order logic, from params.ini (P())
//           ...
//       }
//       void positions(std::vector<Key>& out) const override { ... }      // what is open
//       void leave(Key k, const char* why) override { ... }               // close one position with its own exit
//       void releaseAll() override { ... }                                // unsubscribe every portfolio it holds
//   };
//   ALGO_STRATEGIES(ALGO_CLASS(DipPut, "nifty_bull_put_spread", "india"))   // the three exports, one class per params section
//
//   algo_start("nifty_bull_put_spread")               (algod) read [nifty_bull_put_spread] of params.ini, start it, switch it ON
//
// How a strategy closes is the one thing that differs, so it is the base it picks:
//   IndiaStrategy     the engine's plugin manages the position; algo_stop squares up and unsubscribes every portfolio of the book.
//   IndiaSelfClosing  India, but the strategy subscribed its portfolios itself: it squares up through leave(), waits to be flat
//                     (CLOSE_WAIT_S), then releaseAll() unsubscribes each portfolio with its own payload.
//   UsStrategy        closes with its OWN limit orders, never the engine's squareup: closeOut() arms the exits and drives them
//                     (pump()) until flat or CLOSE_WAIT_S; algo_stop then runs with unsubscribe=false.
//
// The waits the Python does with time.sleep (to be flat, for the fills) run here on later() timers instead: a strategy's
// callbacks share one thread, and the position updates that end the wait arrive on it.
//
// Everything in this header lives inside the strategy's .so: std::string / std::function never cross the ABI.
#pragma once
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "AlgoSDK.h"

namespace algo_sdk {

using Key = int64_t;                                     // a position's key (a token, a slot id ...); label() names it

// "HH:MM" / "HH:MM:SS" -> seconds of the day, or -1 (strategies.py as_time)
inline int32_t parseTime(const char* v) noexcept {
    if (!v) return -1;
    int parts[3] = {0, 0, 0}, n = 0;
    const char* p = v;
    while (*p == ' ') ++p;
    while (n < 3) {
        if (*p < '0' || *p > '9') return -1;
        int x = 0;
        while (*p >= '0' && *p <= '9') x = x * 10 + (*p++ - '0');
        parts[n++] = x;
        if (*p != ':') break;
        ++p;
    }
    while (*p == ' ') ++p;
    if (*p || n < 2 || parts[0] > 23 || parts[1] > 59 || parts[2] > 59) return -1;
    return parts[0] * 3600 + parts[1] * 60 + parts[2];
}

inline std::string hhmm(int32_t s) {
    char b[16];
    if (s % 60) std::snprintf(b, sizeof b, "%02d:%02d:%02d", s / 3600, s / 60 % 60, s % 60);
    else std::snprintf(b, sizeof b, "%02d:%02d", s / 3600, s / 60 % 60);
    return b;
}

class Strategy : public AlgoStrategy {
public:
    // ---- write these --------------------------------------------------------------------------------------------
    virtual void build() = 0;                                         // P() is read; wire its own signal and order logic
    virtual void positions(std::vector<Key>& out) const { (void)out; } // key of every open position
    virtual void leave(Key key, const char* why) {                     // close one position with its own exit
        say(name_ + ": leave() is not written for this strategy; " + label(key) + " NOT closed (" + why + ")");
    }
    virtual std::string label(Key key) const { return std::to_string(key); }
    virtual void report(std::string& out) const { (void)out; }        // its own detail lines for algo_status
    virtual std::string headline() const { return {}; }               // extra text on the status line
    struct PfLine { std::string position; int64_t pf = 0, qty = 0; std::string state; };
    virtual bool positionInfo(Key key, PfLine& out) const { (void)key; (void)out; return false; }   // for algo_pfs
    virtual size_t pendingExits() const { return 0; }                  // orders still working an exit
    virtual void orders(std::vector<std::string>& lines) const { (void)lines; }   // one line per working order (algo_orders)

    // ---- helpers --------------------------------------------------------------------------------------------------
    const AlgoSettings& P() const noexcept { return settings_; }
    const std::string&  strategyName() const noexcept { return name_; }
    int32_t             userId() const noexcept { return user_; }
    bool inWindow() const noexcept {                                   // WINDOW (or WINDOW_START / WINDOW_END) and before EXIT_AT
        const int32_t t = secondsOfDay();
        if (window_start_ >= 0 && !(window_start_ <= t && t <= window_end_)) return false;
        return exit_at_ < 0 || t < exit_at_;
    }
    bool pastExit() const noexcept { return exit_at_ >= 0 && secondsOfDay() >= exit_at_; }
    bool mayEnter() const noexcept { return !entries_paused_ && !stopping_; }   // each entry checks this before it sends
    bool isStopping() const noexcept { return stopping_; }
    bool entriesPaused() const noexcept { return entries_paused_; }

    // fn after `seconds`, on this strategy's thread; the stop cancels it. Returns an id for cancelTimer.
    int64_t later(double seconds, std::function<void()> fn) {
        const int64_t id = ++timer_seq_;
        timers_.push_back(Timer{id, clockNs() + static_cast<int64_t>(seconds * 1e9), std::move(fn)});
        arm();
        return id;
    }
    void cancelTimer(int64_t id) {
        timers_.erase(std::remove_if(timers_.begin(), timers_.end(), [id](const Timer& t) { return t.id == id; }), timers_.end());
    }
    void cancelTimers() { timers_.clear(); }
    void onTeardown(std::function<void()> fn) { teardown_.push_back(std::move(fn)); }   // at the stop, after the close
    void count(const std::string& key, int64_t n = 1) { counts_[key] += n; }            // a signal counter (algo_counts)
    void say(const std::string& text) {                                // the operator sees it (the Python print)
        event(text.c_str());
        log(text.c_str());
    }

    // ---- the lifecycle (what algo_* call) ---------------------------------------------------------------------------
    void stop() {                                                      // close the way this strategy closes, then stop. Once.
        if (stop_started_) return;
        stop_started_ = true;
        stopping_ = true;
        try { doStop(); }
        catch (...) { say(name_ + ": the stop failed; stopping it as it is"); finishStop(false, true); }
    }
    void exitPositions(const char* which) {                            // its own exit for one position, or all; keeps running
        std::vector<Key> keys;
        positions(keys);
        if (which && *which) {
            std::vector<Key> match;
            for (Key k : keys) if (std::to_string(k) == which || label(k) == which) match.push_back(k);
            if (match.empty()) { say(name_ + ": no open position '" + which + "'"); return; }
            keys = match;
        }
        for (Key k : keys) leave(k, "exit_all");
    }
    void pause() {
        entries_paused_ = true;
        say(name_ + ": PAUSED -- no new entries; open positions are still managed and exited. algo_resume('" + name_ + "')");
    }
    void resume() {
        entries_paused_ = false;
        if (!sending() && send_on_start_) sendOn();
        say(name_ + ": entries allowed again");
    }
    std::string summary() const {
        std::vector<Key> keys;
        positions(keys);
        std::string s = name_ + ": sending " + (sending() ? "ON" : "OFF") + ", " + std::to_string(keys.size()) + " open position(s)";
        const std::string extra = headline();
        if (!extra.empty()) s += ", " + extra;
        std::string flags;
        if (entries_paused_) flags += "PAUSED";
        if (stopping_) flags += flags.empty() ? "STOPPING" : " STOPPING";
        if (!flags.empty()) s += "  [" + flags + "]";
        return s;
    }

    // ---- AlgoStrategy (the base owns these; write build() and the hooks instead) ----------------------------------------
    void onStart(const AlgoSettings& settings) override {
        settings_ = settings;
        char buf[64];
        name(buf, sizeof buf);
        name_ = buf;
        user_ = user();
        if (char w[64]; settings_.item("WINDOW", 0, w, sizeof w)) {
            char e[64];
            if (settings_.item("WINDOW", 1, e, sizeof e)) { window_start_ = parseTime(w); window_end_ = parseTime(e); }
        } else if (settings_.has("WINDOW_START") && settings_.has("WINDOW_END")) {
            window_start_ = parseTime(settings_.get("WINDOW_START"));
            window_end_ = parseTime(settings_.get("WINDOW_END"));
        }
        if (window_start_ < 0 || window_end_ < 0) window_start_ = window_end_ = -1;
        if (const char* x = settings_.get("EXIT_AT"); x && *x) exit_at_ = parseTime(x);
        close_wait_s_ = settings_.getDouble("CLOSE_WAIT_S", close_wait_s_);
        build();
        scheduleTimeExit();
    }
    void onTimer() final {
        const int64_t now = clockNs();
        std::vector<Timer> due;
        for (auto it = timers_.begin(); it != timers_.end();) {
            if (it->due_ns <= now) { due.push_back(std::move(*it)); it = timers_.erase(it); }
            else ++it;
        }
        for (auto& t : due) t.fn();
        arm();
    }
    void onStop() override { cancelTimers(); runTeardown(); }

    void onStopRequest() override { stop(); }
    void onExitRequest(const char* which) override { exitPositions(which); }
    void onPauseRequest() override { pause(); }
    void onResumeRequest() override { resume(); }
    void onHaltRequest() override { stopping_ = true; }
    int32_t openPositions() const override { std::vector<Key> k; positions(k); return static_cast<int32_t>(k.size()); }
    uint32_t onReport(int32_t what, char* buf, uint32_t len) const override {
        std::string s;
        if (what == 0) s = summary();
        else if (what == 1) {
            s = summary() + "\n";
            std::string r;
            report(r);
            s += r;
            if (!r.empty() && r.back() != '\n') s += "\n";
            std::string c;
            for (const auto& [k, v] : counts_) c += (c.empty() ? "" : ", ") + k + " " + std::to_string(v);
            s += "   signals: " + (c.empty() ? std::string("none yet") : c);
        } else if (what == 2) {
            std::vector<Key> keys;
            positions(keys);
            for (Key k : keys) {
                PfLine l;
                l.position = label(k);
                positionInfo(k, l);
                s += l.position + "  pf " + (l.pf ? std::to_string(l.pf) : std::string("-")) + "  qty " + std::to_string(l.qty) +
                     (l.state.empty() ? "" : "  " + l.state) + "\n";
            }
            if (s.empty()) s = name_ + ": no portfolios";
        } else if (what == 3) {
            std::vector<std::string> lines;
            orders(lines);
            for (const auto& l : lines) s += l + "\n";
            if (s.empty()) s = name_ + ": no working orders";
        } else if (what == 4) {
            for (const auto& [k, v] : counts_) {
                char b[160];
                std::snprintf(b, sizeof b, "  %-30s %lld\n", k.c_str(), static_cast<long long>(v));
                s += b;
            }
        }
        if (!s.empty() && s.back() == '\n') s.pop_back();
        if (buf && len) {
            const size_t n = std::min<size_t>(s.size(), len - 1);
            std::memcpy(buf, s.data(), n);
            buf[n] = '\0';
        }
        return static_cast<uint32_t>(s.size());
    }

protected:
    virtual void doStop() = 0;                                         // the market's close; ends with finishStop()

    // Cancel the timers, stop the listeners (onTeardown), then the host's algo_stop for the book and the unload.
    void finishStop(bool unsubscribe, bool pause) {
        cancelTimers();
        runTeardown();
        stopSelf(unsubscribe, pause);
    }
    void runTeardown() {
        auto fns = std::move(teardown_);
        teardown_.clear();
        for (auto& fn : fns) {
            try { fn(); } catch (...) { say(name_ + ": a listener did not stop cleanly"); }
        }
    }
    void forEachPosition(const std::function<void(Key)>& fn) const {
        std::vector<Key> keys;
        positions(keys);
        for (Key k : keys) fn(k);
    }
    size_t positionCount() const { std::vector<Key> k; positions(k); return k.size(); }

    double close_wait_s_ = 120.0;                                      // CLOSE_WAIT_S
    bool   send_on_start_ = true;

private:
    struct Timer { int64_t id; int64_t due_ns; std::function<void()> fn; };

    void arm() {                                                       // the host's one-shot timer -> the earliest of ours
        if (timers_.empty()) return;
        int64_t due = timers_.front().due_ns;
        for (const auto& t : timers_) due = std::min(due, t.due_ns);
        const int64_t ms = (due - clockNs() + 999999) / 1000000;
        setTimerMs(static_cast<int32_t>(std::max<int64_t>(1, std::min<int64_t>(ms, INT32_MAX))));
    }
    void scheduleTimeExit() {
        if (exit_at_ < 0) return;
        const int32_t now = secondsOfDay();
        if (now >= 0 && exit_at_ > now) later(exit_at_ - now, [this] { timeExit(); });
    }
    void timeExit() {                                                  // EXIT_AT: close everything and stop, once
        if (stop_started_) return;
        say(name_ + ": time exit " + hhmm(exit_at_) + ": closing every position, then stopping");
        stop();
    }

    AlgoSettings                        settings_;
    std::string                         name_;
    int32_t                             user_ = 0;
    int32_t                             window_start_ = -1, window_end_ = -1, exit_at_ = -1;
    bool                                entries_paused_ = false, stopping_ = false, stop_started_ = false;
    std::vector<Timer>                  timers_;
    int64_t                             timer_seq_ = 0;
    std::vector<std::function<void()>>  teardown_;
    std::map<std::string, int64_t>      counts_;
};

// ---- India: the engine's plugin manages the position; algo_stop squares up and unsubscribes the book ------------------
class IndiaStrategy : public Strategy {
public:
    uint32_t lifecycle() const override { return 1; }
protected:
    void doStop() override {
        cancelTimers();
        runTeardown();
        stopSelf(true, false);                                          // algo_stop(strategy, pause=False)
    }
};

// ---- India, with portfolios the strategy subscribed itself ------------------------------------------------------------
// algo_stop and the console's square-up-all hand over to closeAll(): leave() every position, wait up to CLOSE_WAIT_S to see
// them flat, drop() what never showed flat, releaseAll() (unsubscribe each with its own payload), then 2 s more.
class IndiaSelfClosing : public IndiaStrategy {
public:
    uint32_t lifecycle() const override { return 2; }
    virtual void drop(Key key) { (void)key; }                          // forget a position that never showed flat
    virtual void releaseAll() {}                                       // unsubscribe every portfolio this run still holds

    void onCloseAll() override { closeAll(isStopping(), [this] { closeDone(); }); }

    void closeAll(bool halted, std::function<void()> done) {
        forEachPosition([this](Key k) { leave(k, "stop"); });
        if (close_done_) {                                              // a close is already under way: finish both together
            auto first = std::move(close_done_);
            close_done_ = [first, done] { first(); if (done) done(); };
            close_halted_ = close_halted_ || halted;
            return;
        }
        close_deadline_ns_ = clockNs() + static_cast<int64_t>(P().getDouble("CLOSE_WAIT_S", close_wait_s_) * 1e9);
        close_halted_ = halted;
        close_done_ = std::move(done);
        waitFlat();
    }

protected:
    void doStop() override { stopSelf(true, true); }                   // algo_stop(strategy): it calls closeAll back (onCloseAll)

private:
    void waitFlat() {
        if (positionCount() && clockNs() < close_deadline_ns_) { later(1.0, [this] { waitFlat(); }); return; }
        std::vector<Key> still;
        positions(still);
        if (!still.empty()) {
            std::string names;
            for (Key k : still) names += (names.empty() ? "" : ", ") + label(k);
            char wait[32];
            std::snprintf(wait, sizeof wait, "%g", P().getDouble("CLOSE_WAIT_S", close_wait_s_));
            say(strategyName() + ": " + names + " not seen flat after " + wait + "s -- CHECK THE ENGINE; unsubscribing anyway");
        }
        for (Key k : still) drop(k);
        releaseAll();
        later(2.0, [this] {
            if (close_halted_) { cancelTimers(); runTeardown(); }
            auto done = std::move(close_done_);
            close_done_ = nullptr;
            if (done) done();
        });
    }

    int64_t               close_deadline_ns_ = 0;
    bool                  close_halted_ = false;
    std::function<void()> close_done_;
};

// ---- US: closes with its OWN limit orders, never the engine's squareup --------------------------------------------------
class UsStrategy : public Strategy {
public:
    uint32_t lifecycle() const override { return 3; }
    virtual void beforeClose(const char* why) { (void)why; }           // drop what is half-done (a pending entry, an unsold leg)
    virtual void pump() {}                                             // one pass of the spread gate and the chase
    virtual void releaseRemaining() {}                                 // unsubscribe every portfolio no longer working an order
    virtual void hurryExits(double seconds) { (void)seconds; }         // every working exit's deadline at most `seconds` from now

    void onCloseAll() override { closeOut("square up all", [this](const std::vector<std::string>&) { closeDone(); }); }

    // Arm every exit (leave), give the spread min(SPREAD_WAIT_S, wait / 2), pump until flat or CLOSE_WAIT_S; done(left).
    void closeOut(const std::string& why, std::function<void(const std::vector<std::string>&)> done) {
        beforeClose(why.c_str());
        if (!positionCount()) { done({}); return; }
        const double wait = P().getDouble("CLOSE_WAIT_S", close_wait_s_);
        char b[64];
        std::snprintf(b, sizeof b, "%g", wait);
        say(strategyName() + ": " + why + ": closing " + std::to_string(positionCount()) +
            " position(s) with limit orders (waiting up to " + b + "s for the fills)");
        forEachPosition([this, &why](Key k) { leave(k, why.c_str()); });
        hurryExits(std::min(P().getDouble("SPREAD_WAIT_S", wait), wait / 2.0));
        if (out_done_) {                                                // already closing out: one drive, both callers told
            auto first = std::move(out_done_);
            out_done_ = [first, done](const std::vector<std::string>& left) { first(left); if (done) done(left); };
            return;
        }
        out_deadline_ns_ = clockNs() + static_cast<int64_t>(wait * 1e9);
        out_wait_ = wait;
        out_done_ = std::move(done);
        drive();
    }

protected:
    void doStop() override {
        closeOut("stop", [this](const std::vector<std::string>&) {    // FIRST, with the listeners running: the exits chase
            cancelTimers();
            releaseRemaining();
            runTeardown();
            stopSelf(false, true);                                      // algo_stop(strategy, unsubscribe=False)
        });
    }

private:
    void drive() {
        if ((positionCount() || pendingExits()) && clockNs() < out_deadline_ns_) {
            pump();
            later(1.0, [this] { drive(); });
            return;
        }
        std::vector<std::string> left;
        forEachPosition([this, &left](Key k) { left.push_back(label(k)); });
        if (!left.empty()) {
            std::string names;
            for (const auto& n : left) names += (names.empty() ? "" : ", ") + n;
            char b[32];
            std::snprintf(b, sizeof b, "%g", out_wait_);
            say(strategyName() + ": STILL OPEN after " + b + "s: " + names + ". Nothing was squared up (this strategy only exits with "
                "limit orders): close them from the console, or run algo_exit('" + strategyName() + "') again");
        }
        auto done = std::move(out_done_);
        out_done_ = nullptr;
        if (done) done(left);
    }
    int64_t out_deadline_ns_ = 0;
    double  out_wait_ = 0;
    std::function<void(const std::vector<std::string>&)> out_done_;
};

}  // namespace algo_sdk

// ---- the three exports for a .so of strategy classes ----------------------------------------------------------------------
//   ALGO_STRATEGIES(ALGO_CLASS(DipPut, "nifty_bull_put_spread", "india"), ALGO_CLASS(FlyUs, "fly_us", "us"))
#define ALGO_CLASS(Type, section, market) { section, market, [](const char*) -> AlgoStrategy* { return new Type(); } }
#define ALGO_STRATEGIES(...)                                                                                           \
    namespace {                                                                                                         \
    struct AlgoClassEntry { const char* section; const char* market; AlgoStrategy* (*make)(const char*); };            \
    const AlgoClassEntry kAlgoClassTable[] = {__VA_ARGS__};                                                             \
    constexpr uint32_t kAlgoClassCount = sizeof(kAlgoClassTable) / sizeof(kAlgoClassTable[0]);                          \
    struct AlgoClassLists {                                                                                             \
        const char* names[kAlgoClassCount];                                                                             \
        const char* markets[kAlgoClassCount];                                                                           \
    };                                                                                                                  \
    constexpr AlgoClassLists algoClassLists() {                                                                         \
        AlgoClassLists l{};                                                                                             \
        for (uint32_t i = 0; i < kAlgoClassCount; ++i) { l.names[i] = kAlgoClassTable[i].section; l.markets[i] = kAlgoClassTable[i].market; } \
        return l;                                                                                                       \
    }                                                                                                                   \
    constexpr AlgoClassLists kAlgoClassLists = algoClassLists();                                                        \
    constexpr AlgoPluginInfo kAlgoPluginInfo = {ALGO_SDK_API_VERSION, kAlgoClassCount, "strategies", "1.0.0",          \
                                                kAlgoClassLists.names, kAlgoClassLists.markets};                        \
    }                                                                                                                   \
    extern "C" ALGO_EXPORT const AlgoPluginInfo* algoGetInfo() { return &kAlgoPluginInfo; }                            \
    extern "C" ALGO_EXPORT AlgoStrategy* algoCreate(const char* cls, const char* inst) {                               \
        for (const auto& e : kAlgoClassTable) if (cls && std::strcmp(cls, e.section) == 0) return e.make(inst);         \
        return nullptr;                                                                                                 \
    }                                                                                                                   \
    extern "C" ALGO_EXPORT void algoDestroy(AlgoStrategy* s) { delete s; }
