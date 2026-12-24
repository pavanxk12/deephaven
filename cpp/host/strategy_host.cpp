#include "host/strategy_host.h"

#include <dlfcn.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <set>

#include "data/quote_table.h"
#include "data/token_ids.h"
#include "strategy/algo_control.h"
#include "strategy/registry.h"

namespace algo {

namespace {
int64_t steadyNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}
std::string dirOf(const std::string& path) {
    const size_t s = path.find_last_of('/');
    return s == std::string::npos ? std::string(".") : path.substr(0, s);
}
AlgoStatus statusOf(const std::string& s) {
    if (s == "ok") return AlgoStatus::OK;
    if (s == "off") return AlgoStatus::OFF;
    if (s == "blocked") return AlgoStatus::BLOCKED;
    if (s == "full") return AlgoStatus::FULL;
    if (s == "timeout") return AlgoStatus::TIMEOUT;
    if (s == "no_responders") return AlgoStatus::NO_RESPONDERS;
    if (s == "disconnected") return AlgoStatus::DISCONNECTED;
    if (s == "bad_reply") return AlgoStatus::BAD_REPLY;
    if (s == "service_down" || s == "stopped" || s == "dry") return AlgoStatus::NO_SERVICE;
    if (s == "no_user" || s == "user_not_allowed") return AlgoStatus::NOT_ALLOWED;
    return AlgoStatus::ENGINE_ERROR;
}
const char* legText(AlgoLeg l) {
    switch (l) {
        case AlgoLeg::CALL: return "CALL";
        case AlgoLeg::PUT: return "PUT";
        case AlgoLeg::BUY: return "BUY";
        case AlgoLeg::SELL: return "SELL";
        default: return nullptr;
    }
}
AlgoLeg legOf(const std::optional<std::string>& s) {
    if (!s) return AlgoLeg::NONE;
    if (*s == "CALL") return AlgoLeg::CALL;
    if (*s == "PUT") return AlgoLeg::PUT;
    if (*s == "BUY") return AlgoLeg::BUY;
    if (*s == "SELL") return AlgoLeg::SELL;
    return AlgoLeg::NONE;
}
AlgoCmd cmdOf(const std::string& c, bool paused) {
    if (c == "subscribe") return AlgoCmd::SUBSCRIBE;
    if (c == "unsubscribe") return AlgoCmd::UNSUBSCRIBE;
    if (c == "pause_unpause") return paused ? AlgoCmd::PAUSE : AlgoCmd::UNPAUSE;
    if (c == "apply") return AlgoCmd::APPLY;
    if (c == "squareup") return AlgoCmd::SQUAREUP;
    return AlgoCmd::ACTIVATE;
}
}  // namespace

// =====================================================================================================================
// One running strategy
// =====================================================================================================================
struct StrategyHost::Instance : HostCtx {
    StrategyHost*                       host = nullptr;
    std::weak_ptr<Instance>             self;
    std::string                         section, name, market;
    uint32_t                            lifecycle = 0;
    AlgoStrategy*                       s = nullptr;
    Destroy                             destroy_fn = nullptr;
    Params                              params;
    int64_t                             user = 0;
    std::map<std::string, std::string>  held;             // texts handed to the strategy (AlgoSettings)
    std::map<std::string, std::string>  vars;             // set_var
    // the worker
    std::thread                         worker;
    std::mutex                          mu;
    std::condition_variable             cv;
    std::deque<std::function<void()>>   q;
    bool                                quit = false;
    int64_t                             timer_due_ns = 0;
    std::atomic<bool>                   gone{false};
    std::atomic<bool>                   destroying{false};
    // the close handed over through the Bridge (self-closing / US)
    std::mutex                          close_mu;
    std::condition_variable             close_cv;
    bool                                close_done = false;
    std::function<void()>               remove_close;
    std::set<int64_t>                   own_pfs;          // portfolios it sent a direct command to
    std::mutex                          own_mu;

    void run() {
        for (;;) {
            std::function<void()> task;
            bool fire = false;
            {
                std::unique_lock<std::mutex> l(mu);
                for (;;) {
                    if (!q.empty()) { task = std::move(q.front()); q.pop_front(); break; }
                    if (quit) return;
                    if (timer_due_ns) {
                        if (steadyNs() >= timer_due_ns) { timer_due_ns = 0; fire = true; break; }
                        cv.wait_until(l, std::chrono::steady_clock::time_point(std::chrono::nanoseconds(timer_due_ns)));
                    } else {
                        cv.wait(l);
                    }
                }
            }
            try {
                if (task) task();
                else if (fire && s && !destroying) s->onTimer();
            } catch (const std::exception& e) {
                host->out(name + ": a callback failed (" + e.what() + ")");
            } catch (...) {
                host->out(name + ": a callback failed");
            }
        }
    }
};

static StrategyHost::Instance& I(void* c) { return *static_cast<StrategyHost::Instance*>(static_cast<HostCtx*>(c)); }

// =====================================================================================================================
// The host functions a strategy calls (AlgoHostAPI)
// =====================================================================================================================
struct HostFns {
    // ---- settings: the instance's params.ini section ----
    static const char* lookup(void* c, const char* key) noexcept {
        auto& in = *static_cast<StrategyHost::Instance*>(c);
        const PyValue* v = key ? in.params.get(key) : nullptr;
        if (!v) return nullptr;
        std::string t = v->text();
        auto it = in.held.find(key);
        if (it == in.held.end()) it = in.held.emplace(key, std::move(t)).first;
        else if (it->second != t) it->second = std::move(t);
        return it->second.c_str();
    }
    static uint32_t fill(void* c, const char* key, AlgoParams* out) noexcept {
        auto& in = *static_cast<StrategyHost::Instance*>(c);
        const PyValue* v = key ? in.params.get(key) : nullptr;
        if (!v || v->kind != PyValue::Kind::Dict || !out) return 0;
        uint32_t n = 0;
        for (const auto& [k, x] : v->dict) {
            const std::string name = k.kind == PyValue::Kind::Str ? k.s : k.repr();
            bool ok = false;
            switch (x.kind) {
                case PyValue::Kind::Int: ok = out->setInt(name.c_str(), x.i); break;
                case PyValue::Kind::Bool: ok = out->setInt(name.c_str(), x.b ? 1 : 0); break;
                case PyValue::Kind::Float: ok = out->setDouble(name.c_str(), x.f); break;
                case PyValue::Kind::Str: case PyValue::Kind::Text: ok = out->setStr(name.c_str(), x.s.c_str()); break;
                case PyValue::Kind::None: ok = out->setStr(name.c_str(), ""); break;
                default: ok = out->setStr(name.c_str(), x.repr().c_str()); break;
            }
            n += ok;
        }
        return n;
    }

    // ---- market data ----
    static bool quote(void* c, int32_t token, AlgoQuote* out) noexcept {
        auto& in = I(c);
        const auto& d = in.host->d_;
        if (!d.quotes || !d.ids || !out) return false;
        const int32_t idx = d.ids->find(token);
        Quote q;
        if (idx < 0 || !d.quotes->read(idx, q)) return false;
        *out = AlgoQuote{};
        out->token = token; out->idx = idx; out->ltp = q.ltp; out->bid = q.bid; out->ask = q.ask;
        out->bid_qty = q.bid_qty; out->ask_qty = q.ask_qty; out->cum_volume = q.cum_volume; out->ltt_ns = q.time_ns;
        return true;
    }
    static uint32_t bars(void*, int32_t, uint32_t, const AlgoBar** out) noexcept { if (out) *out = nullptr; return 0; }
    static uint32_t dayBars(void*, int32_t, int32_t, const AlgoBar** out) noexcept { if (out) *out = nullptr; return 0; }
    static bool watchQuotes(void*, const int32_t*, uint32_t) noexcept { return false; }
    static int32_t want(void*, AlgoSeries, AlgoLevel, AlgoRef, const char*, uint32_t) noexcept { return -1; }
    static bool analytics(void*, int32_t, int32_t, AlgoAnalytics*) noexcept { return false; }
    static bool absolute(void*, AlgoSeries, AlgoLevel, const char*, uint32_t, AlgoRef, AlgoAnalytics*) noexcept { return false; }
    static bool relative(void*, AlgoSeries, AlgoLevel, const char*, const char*, AlgoRef, AlgoAnalytics*) noexcept { return false; }
    static uint32_t basket(void*, const char*, int32_t*, uint32_t) noexcept { return 0; }

    // ---- the book ----
    static void track(void* c, const int32_t* tokens, uint32_t n, uint32_t slots) noexcept {
        auto& in = I(c);
        try { in.host->d_.control->pfTrack(in.name, std::vector<int64_t>(tokens, tokens + n), static_cast<int>(slots)); } catch (...) {}
    }
    static AlgoStatus assign(void* c, int32_t token, int32_t pf_token, const char* name, int32_t slot, AlgoAssignment* out) noexcept {
        auto& in = I(c);
        AlgoControl& ctl = *in.host->d_.control;
        try {
            auto a = ctl.pfAssign(in.name, token, pf_token, name ? name : "", slot);
            if (!a) return ctl.algoSending(in.name) ? AlgoStatus::NOT_ALLOWED : AlgoStatus::OFF;
            if (out) {
                *out = AlgoAssignment{};
                out->user = static_cast<int32_t>(in.user); out->pf = static_cast<int32_t>(a->pf);
                out->old_pf = a->old_pf ? static_cast<int32_t>(*a->old_pf) : 0;
                out->token = token; out->pf_token = pf_token; out->slot = static_cast<int16_t>(slot); out->is_new = a->created;
            }
            return AlgoStatus::OK;
        } catch (...) {
            return AlgoStatus::INVALID;
        }
    }
    static int64_t activate(void* c, const AlgoAssignment* a, AlgoLeg leg, const AlgoParams* p) noexcept {
        auto& in = I(c);
        if (!a) return -static_cast<int64_t>(AlgoStatus::INVALID);
        try {
            PfAssignment pa{in.name, a->pf, a->token, a->pf_token, a->slot,
                            a->old_pf ? std::optional<int64_t>(a->old_pf) : std::nullopt, a->is_new != 0};
            const char* lt = legText(leg);
            if (!in.host->d_.control->pfActivate(pa, lt ? lt : "", payloadOf(in, p)))
                return -static_cast<int64_t>(AlgoStatus::OFF);
            return ++in.host->job_seq_;
        } catch (...) {
            return -static_cast<int64_t>(AlgoStatus::INVALID);
        }
    }
    static AlgoLeg leg(void* c, int32_t token, int32_t slot) noexcept {
        auto& in = I(c);
        try { return legOf(in.host->d_.control->pfLeg(in.name, token, slot)); } catch (...) { return AlgoLeg::NONE; }
    }
    static void mark(void* c, int32_t token, AlgoLeg l, int32_t pf_token, int32_t slot) noexcept {
        auto& in = I(c);
        const char* t = legText(l);
        try {
            in.host->d_.control->pfMark(in.name, token, t ? std::optional<std::string>(t) : std::nullopt,
                                        pf_token ? std::optional<int64_t>(pf_token) : std::nullopt, slot);
        } catch (...) {}
    }
    static bool allowed(void* c, int32_t token, int32_t slot) noexcept {
        auto& in = I(c);
        try { return in.host->d_.control->pfAllowed(in.name, token, slot); } catch (...) { return false; }
    }
    static bool cooling(void* c, int32_t token, int32_t seconds, int32_t slot) noexcept {
        auto& in = I(c);
        try { return in.host->d_.control->pfCooling(in.name, token, seconds, slot); } catch (...) { return false; }
    }
    static int32_t newPf(void* c, const char* name) noexcept {
        auto& in = I(c);
        if (!in.host->d_.registry) return 0;
        try { return static_cast<int32_t>(in.host->d_.registry->create(in.user, in.name, name ? name : "")); } catch (...) { return 0; }
    }

    // ---- direct portfolio commands ----
    static Payload payloadOf(const StrategyHost::Instance& in, const AlgoParams* p) {
        Payload out;
        if (!p) return out;
        for (uint32_t k = 0; k < p->n && k < static_cast<uint32_t>(AlgoParams::MAX); ++k) {
            const auto& e = p->e[k];
            switch (e.type) {
                case AlgoParams::T_INT: out[e.key] = e.i; break;
                case AlgoParams::T_DOUBLE: out[e.key] = e.d; break;
                case AlgoParams::T_PRICE: out[e.key] = static_cast<double>(e.i) / in.host->d_.price_div + 0.000001; break;
                case AlgoParams::T_STR: out[e.key] = std::string(e.s); break;
                default: break;
            }
        }
        return out;
    }
    static int64_t send(void* c, int32_t pf, AlgoCmd cmd, const std::function<std::future<Reply>(NatsService&, int64_t, const std::string&)>& fire) noexcept {
        auto& in = I(c);
        NatsService* nats = in.host->d_.nats;
        if (!nats) return -static_cast<int64_t>(AlgoStatus::NO_SERVICE);
        try {
            { std::lock_guard<std::mutex> g(in.own_mu); in.own_pfs.insert(pf); }
            auto fut = fire(*nats, in.user, in.name);
            if (fut.wait_for(std::chrono::seconds(0)) == std::future_status::ready) {
                Reply r = fut.get();
                if (!r.ok) return -static_cast<int64_t>(statusOf(r.status));
                const int64_t id = ++in.host->job_seq_;
                deliver(in, id, pf, cmd, r);
                return id;
            }
            const int64_t id = ++in.host->job_seq_;
            {
                std::lock_guard<std::mutex> g(in.host->reap_mu_);
                in.host->pending_.push_back(StrategyHost::Pending{in.self, id, pf, cmd, std::move(fut)});
            }
            in.host->reap_cv_.notify_one();
            return id;
        } catch (...) {
            return -static_cast<int64_t>(AlgoStatus::INVALID);
        }
    }
    static void deliver(StrategyHost::Instance& in, int64_t id, int32_t pf, AlgoCmd cmd, const Reply& r) {
        AlgoCmdResult res;
        res.job_id = id; res.user = static_cast<int32_t>(in.user); res.pf = pf; res.cmd = cmd; res.status = statusOf(r.status);
        std::string detail = r.ok ? std::string() : r.status;
        if (auto it = r.data.find("detail"); it != r.data.end()) detail = it->second;
        std::strncpy(res.detail, detail.c_str(), sizeof(res.detail) - 1);
        auto self = in.self.lock();
        if (self) in.host->post(self, [self, res] { if (self->s) self->s->onCommandResult(res); });
    }
    static int64_t subscribe(void* c, int32_t pf, int32_t pf_token, const AlgoParams* p) noexcept {
        Payload pl = payloadOf(I(c), p);
        return send(c, pf, AlgoCmd::SUBSCRIBE, [&](NatsService& n, int64_t u, const std::string& cl) { return n.subscribe(pf, pf_token, pl, u, cl); });
    }
    static int64_t apply(void* c, int32_t pf, const AlgoParams* p) noexcept {
        Payload pl = payloadOf(I(c), p);
        return send(c, pf, AlgoCmd::APPLY, [&](NatsService& n, int64_t u, const std::string& cl) { return n.apply(pf, pl, u, cl); });
    }
    static int64_t pause(void* c, int32_t pf) noexcept {
        return send(c, pf, AlgoCmd::PAUSE, [&](NatsService& n, int64_t u, const std::string& cl) { return n.pause(pf, u, cl); });
    }
    static int64_t unpause(void* c, int32_t pf) noexcept {
        return send(c, pf, AlgoCmd::UNPAUSE, [&](NatsService& n, int64_t u, const std::string& cl) { return n.unpause(pf, u, cl); });
    }
    static int64_t squareup(void* c, int32_t pf) noexcept {
        return send(c, pf, AlgoCmd::SQUAREUP, [&](NatsService& n, int64_t u, const std::string& cl) { return n.squareup(pf, u, cl); });
    }
    static int64_t unsubscribe(void* c, int32_t pf, int32_t pf_token) noexcept {
        return send(c, pf, AlgoCmd::UNSUBSCRIBE, [&](NatsService& n, int64_t u, const std::string& cl) { return n.unsubscribe(pf, pf_token, {}, u, cl); });
    }
    static bool pfState(void* c, int32_t pf, AlgoPfState* out) noexcept {
        auto& in = I(c);
        if (!in.host->d_.nats || !out) return false;
        auto st = in.host->d_.nats->pfState(pf, in.user);
        if (!st) return false;
        fillState(in, in.user, pf, *st, *out);
        return true;
    }
    static void fillState(const StrategyHost::Instance& in, int64_t user, int64_t pf, const PfState& st, AlgoPfState& out) {
        out = AlgoPfState{};
        out.user = static_cast<int32_t>(user); out.pf = static_cast<int32_t>(pf);
        out.pf_token = st.pf_token ? static_cast<int32_t>(*st.pf_token) : 0;
        out.subscribed = st.subscribed; out.paused = st.paused; out.squared = st.squared;
        out.by_operator = st.by != in.name;
        out.at_ns = static_cast<int64_t>(st.at * 1e9);
        out.cmd = cmdOf(st.cmd, st.paused);
        std::strncpy(out.by, st.by.c_str(), sizeof(out.by) - 1);
    }

    // ---- control and context ----
    static bool sending(void* c) noexcept { auto& in = I(c); return in.host->d_.control->algoSending(in.name); }
    static bool sendOn(void* c) noexcept { auto& in = I(c); try { return in.host->d_.control->algoSendOn(in.name); } catch (...) { return false; } }
    static void stopSelf(void* c, bool unsubscribe, bool pause) noexcept {
        auto& in = I(c);
        auto self = in.self.lock();
        if (!self || self->destroying) return;
        StrategyHost* h = in.host;
        h->control([h, self, unsubscribe, pause] {
            // its last commands (a release, an exit) are still on their lanes: let them go out before the stop switches it
            // OFF, which would refuse them -- the Python scripts wait for those futures before they stop
            h->drainPending(self, 10.0);
            try { h->d_.control->algoStop(self->name, unsubscribe, 10.0, pause); } catch (...) {}
            h->destroy(self);
        });
    }
    static void closeDone(void* c) noexcept {
        auto& in = I(c);
        { std::lock_guard<std::mutex> g(in.close_mu); in.close_done = true; }
        in.close_cv.notify_all();
    }
    static void timer(void* c, int32_t ms) noexcept {
        auto& in = I(c);
        { std::lock_guard<std::mutex> g(in.mu); in.timer_due_ns = steadyNs() + static_cast<int64_t>(ms < 1 ? 1 : ms) * 1000000; }
        in.cv.notify_one();
    }
    static void log(void* c, AlgoLogLevel lv, const char* msg, int32_t len) noexcept {
        auto& in = I(c);
        static const char* lvl[] = {"DEBUG", "INFO", "WARN", "ERROR"};
        const std::string line = in.name + " " + lvl[static_cast<int>(lv) & 3] + ": " + std::string(msg ? msg : "", msg ? static_cast<size_t>(len) : 0);
        if (in.host->d_.log) in.host->d_.log(line); else std::fprintf(stderr, "%s\n", line.c_str());
    }
    static void event(void* c, const char* msg, int32_t len) noexcept {
        auto& in = I(c);
        in.host->out(std::string(msg ? msg : "", msg ? static_cast<size_t>(len) : 0));
    }
    static void setVar(void* c, const char* k, const char* v) noexcept { auto& in = I(c); if (k && v) in.vars[k] = v; }
    static int64_t clockNs(void*) noexcept { return steadyNs(); }
    static int32_t secondsOfDay(void* c) noexcept {
        auto& in = I(c);
        if (in.host->d_.seconds_of_day) return in.host->d_.seconds_of_day();
        const std::time_t t = std::time(nullptr);
        std::tm tm{};
        localtime_r(&t, &tm);
        return tm.tm_hour * 3600 + tm.tm_min * 60 + tm.tm_sec;
    }
    static int32_t minuteOfDay(void* c) noexcept { const int32_t s = secondsOfDay(c); return s < 0 ? -1 : s / 60; }
    static int32_t today(void* c) noexcept {
        auto& in = I(c);
        if (in.host->d_.today) return in.host->d_.today();
        const std::time_t t = std::time(nullptr);
        std::tm tm{};
        localtime_r(&t, &tm);
        return (tm.tm_year + 1900) * 10000 + (tm.tm_mon + 1) * 100 + tm.tm_mday;
    }
    static int32_t user(void* c) noexcept { return static_cast<int32_t>(I(c).user); }
    static void name(void* c, char* buf, int32_t len) noexcept {
        if (!buf || len <= 0) return;
        const std::string& n = I(c).name;
        const size_t k = std::min(n.size(), static_cast<size_t>(len - 1));
        std::memcpy(buf, n.data(), k);
        buf[k] = '\0';
    }
};

// =====================================================================================================================
// StrategyHost
// =====================================================================================================================
StrategyHost::StrategyHost(Deps deps) : d_(std::move(deps)) {
    api_.api_version = ALGO_SDK_API_VERSION;
    api_.struct_size = sizeof(AlgoHostAPI);
    wireContracts(api_);
    api_.quote = HostFns::quote; api_.bars = HostFns::bars; api_.day_bars = HostFns::dayBars; api_.watch_quotes = HostFns::watchQuotes;
    api_.want = HostFns::want; api_.analytics = HostFns::analytics; api_.absolute = HostFns::absolute; api_.relative = HostFns::relative;
    api_.basket = HostFns::basket;
    api_.track = HostFns::track; api_.assign = HostFns::assign; api_.activate = HostFns::activate; api_.leg = HostFns::leg;
    api_.mark = HostFns::mark; api_.allowed = HostFns::allowed; api_.cooling = HostFns::cooling; api_.new_pf = HostFns::newPf;
    api_.subscribe = HostFns::subscribe; api_.apply = HostFns::apply; api_.pause = HostFns::pause; api_.unpause = HostFns::unpause;
    api_.squareup = HostFns::squareup; api_.unsubscribe = HostFns::unsubscribe; api_.pf_state = HostFns::pfState;
    api_.sending = HostFns::sending; api_.send_on = HostFns::sendOn; api_.stop_self = HostFns::stopSelf; api_.close_done = HostFns::closeDone;
    api_.timer = HostFns::timer; api_.log = HostFns::log; api_.event = HostFns::event; api_.set_var = HostFns::setVar;
    api_.clock_ns = HostFns::clockNs; api_.minute_of_day = HostFns::minuteOfDay; api_.seconds_of_day = HostFns::secondsOfDay;
    api_.today = HostFns::today; api_.user = HostFns::user; api_.name = HostFns::name;

    ctl_thread_ = std::thread([this] { controlLoop(); });
    reap_thread_ = std::thread([this] { reapLoop(); });
    if (d_.nats) {
        pf_listener_ = d_.nats->states().onChange([this](int64_t user, int64_t pf, const PfState& st) {
            std::vector<std::shared_ptr<Instance>> all;
            { std::lock_guard<std::mutex> g(mu_); for (auto& [n, i] : running_) all.push_back(i); }
            for (auto& inst : all) {
                if (inst->user != user || inst->destroying) continue;
                bool mine;
                { std::lock_guard<std::mutex> g(inst->own_mu); mine = inst->own_pfs.count(pf) != 0; }
                if (!mine) if (Portfolios* b = d_.control->book(inst->name)) {
                    const auto pfs = b->allPfs();                     // locked copy (the book is shared with the bridge)
                    mine = std::find(pfs.begin(), pfs.end(), pf) != pfs.end();
                }
                if (!mine) continue;
                AlgoPfState s;
                HostFns::fillState(*inst, user, pf, st, s);
                post(inst, [inst, s] { if (inst->s) inst->s->onPfState(s); });
            }
        });
    }
}

StrategyHost::~StrategyHost() {
    std::vector<std::shared_ptr<Instance>> all;
    { std::lock_guard<std::mutex> g(mu_); for (auto& [n, i] : running_) all.push_back(i); }
    for (auto& inst : all) destroy(inst);
    if (d_.nats && pf_listener_) d_.nats->states().removeListener(pf_listener_);
    { std::lock_guard<std::mutex> g(ctl_mu_); ctl_quit_ = true; }
    ctl_cv_.notify_all();
    if (ctl_thread_.joinable()) ctl_thread_.join();
    { std::lock_guard<std::mutex> g(reap_mu_); reap_quit_ = true; }
    reap_cv_.notify_all();
    if (reap_thread_.joinable()) reap_thread_.join();
    for (void* h : libs_) dlclose(h);
}

void StrategyHost::out(const std::string& text) const {
    if (d_.say) d_.say(text);
    else std::printf("%s\n", text.c_str());
}

// ---- classes ----------------------------------------------------------------------------------------------------------
bool StrategyHost::loadPlugin(const std::string& path) {
    void* h = dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!h) { out(std::string("cannot load ") + path + ": " + dlerror()); return false; }
    auto info = reinterpret_cast<const AlgoPluginInfo* (*)()>(dlsym(h, "algoGetInfo"));
    auto create = reinterpret_cast<Create>(dlsym(h, "algoCreate"));
    auto destroy = reinterpret_cast<Destroy>(dlsym(h, "algoDestroy"));
    if (!info || !create || !destroy) { out(path + ": not a strategy plugin (algoGetInfo / algoCreate / algoDestroy missing)"); dlclose(h); return false; }
    const AlgoPluginInfo* pi = info();
    if (!pi || pi->api_version != ALGO_SDK_API_VERSION) {
        out(path + ": built for SDK version " + std::to_string(pi ? pi->api_version : 0) + ", algod is " + std::to_string(ALGO_SDK_API_VERSION) + ": rebuild it");
        dlclose(h);
        return false;
    }
    {
        std::lock_guard<std::mutex> g(mu_);
        libs_.push_back(h);
    }
    for (uint32_t k = 0; k < pi->class_count; ++k) {
        const std::string market = (pi->class_markets && pi->class_markets[k]) ? pi->class_markets[k] : "";
        registerClass(pi->class_names[k], market, create, destroy, dirOf(path));
        std::lock_guard<std::mutex> g(mu_);
        classes_[pi->class_names[k]].plugin = path;
    }
    return true;
}

void StrategyHost::registerClass(const std::string& section, const std::string& market, Create create, Destroy destroy,
                                 const std::string& params_hint) {
    std::lock_guard<std::mutex> g(mu_);
    classes_[section] = Class{section, market, "", params_hint, create, destroy};
}

std::vector<StrategyHost::ClassInfo> StrategyHost::classes() const {
    std::lock_guard<std::mutex> g(mu_);
    std::vector<ClassInfo> v;
    for (const auto& [n, c] : classes_) v.push_back({c.section, c.market, c.plugin, c.params_hint});
    return v;
}

// ---- threads ----------------------------------------------------------------------------------------------------------
void StrategyHost::post(const std::shared_ptr<Instance>& inst, std::function<void()> fn) {
    { std::lock_guard<std::mutex> g(inst->mu); if (inst->quit) return; inst->q.push_back(std::move(fn)); }
    inst->cv.notify_one();
}

template <typename T>
T StrategyHost::call(const std::shared_ptr<Instance>& inst, std::function<T()> fn, T dflt) {
    if (std::this_thread::get_id() == inst->worker.get_id()) return fn();
    auto p = std::make_shared<std::promise<T>>();
    auto f = p->get_future();
    post(inst, [p, fn] { try { p->set_value(fn()); } catch (...) { p->set_exception(std::current_exception()); } });
    if (f.wait_for(std::chrono::seconds(30)) != std::future_status::ready) return dflt;
    try { return f.get(); } catch (...) { return dflt; }
}

void StrategyHost::control(std::function<void()> fn) {
    { std::lock_guard<std::mutex> g(ctl_mu_); ctl_q_.push_back(std::move(fn)); }
    ctl_cv_.notify_one();
}

void StrategyHost::controlLoop() {
    for (;;) {
        std::function<void()> fn;
        {
            std::unique_lock<std::mutex> l(ctl_mu_);
            ctl_cv_.wait(l, [this] { return ctl_quit_ || !ctl_q_.empty(); });
            if (ctl_q_.empty()) return;
            fn = std::move(ctl_q_.front());
            ctl_q_.pop_front();
        }
        try { fn(); } catch (...) {}
    }
}

void StrategyHost::reapLoop() {
    for (;;) {
        std::vector<Pending> ready;
        {
            std::unique_lock<std::mutex> l(reap_mu_);
            reap_cv_.wait_for(l, std::chrono::milliseconds(pending_.empty() ? 200 : 2));
            if (reap_quit_) return;
            for (auto it = pending_.begin(); it != pending_.end();) {
                if (it->fut.wait_for(std::chrono::seconds(0)) == std::future_status::ready) { ready.push_back(std::move(*it)); it = pending_.erase(it); }
                else ++it;
            }
        }
        for (auto& p : ready) {
            auto inst = p.inst.lock();
            Reply r;
            try { r = p.fut.get(); } catch (...) { r.status = "error"; }
            if (inst && !inst->destroying) HostFns::deliver(*inst, p.job, p.pf, p.cmd, r);
        }
    }
}

bool StrategyHost::drainPending(const std::shared_ptr<Instance>& inst, double seconds) {
    const auto end = std::chrono::steady_clock::now() + std::chrono::duration<double>(seconds);
    for (;;) {
        bool any = false;
        {
            std::lock_guard<std::mutex> g(reap_mu_);
            for (const auto& p : pending_) if (p.inst.lock() == inst) { any = true; break; }
        }
        if (!any) return true;
        if (std::chrono::steady_clock::now() >= end) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
}

void StrategyHost::destroy(const std::shared_ptr<Instance>& inst) {
    if (inst->destroying.exchange(true)) { waitGone(inst, d_.stop_timeout_s); return; }
    if (inst->remove_close) { try { inst->remove_close(); } catch (...) {} inst->remove_close = nullptr; }
    {
        std::lock_guard<std::mutex> g(inst->mu);
        inst->q.push_back([inst] { if (inst->s) inst->s->onStop(); });
        inst->quit = true;
        inst->timer_due_ns = 0;
    }
    inst->cv.notify_all();
    if (inst->worker.joinable()) inst->worker.join();
    if (inst->s && inst->destroy_fn) inst->destroy_fn(inst->s);
    inst->s = nullptr;
    {
        std::lock_guard<std::mutex> g(mu_);
        auto it = running_.find(inst->name);
        if (it != running_.end() && it->second == inst) running_.erase(it);
        inst->gone = true;
    }
    { std::lock_guard<std::mutex> g(inst->close_mu); inst->close_done = true; }   // nobody waits on a gone strategy
    inst->close_cv.notify_all();
    gone_cv_.notify_all();
}

bool StrategyHost::waitGone(const std::shared_ptr<Instance>& inst, double seconds) {
    std::unique_lock<std::mutex> l(mu_);
    return gone_cv_.wait_for(l, std::chrono::duration<double>(seconds), [&] { return inst->gone.load(); });
}

std::shared_ptr<StrategyHost::Instance> StrategyHost::find(const std::string& name) const {
    if (name.empty()) return nullptr;
    std::lock_guard<std::mutex> g(mu_);
    if (auto it = running_.find(name); it != running_.end()) return it->second;
    for (const auto& [n, i] : running_) if (i->section == name) return i;
    return nullptr;
}

bool StrategyHost::running(const std::string& name) const { return find(name) != nullptr; }

std::vector<std::string> StrategyHost::runningNames() const {
    std::lock_guard<std::mutex> g(mu_);
    std::vector<std::string> v;
    for (const auto& [n, i] : running_) v.push_back(n);
    return v;
}

std::string StrategyHost::report(const std::shared_ptr<Instance>& inst, int32_t what) {
    return call<std::string>(inst, [inst, what]() -> std::string {
        if (!inst->s) return std::string();
        std::string buf(4096, '\0');
        uint32_t n = inst->s->onReport(what, buf.data(), static_cast<uint32_t>(buf.size()));
        if (n >= buf.size()) { buf.assign(n + 1, '\0'); n = inst->s->onReport(what, buf.data(), static_cast<uint32_t>(buf.size())); }
        buf.resize(std::min<size_t>(n, buf.size() - 1));
        return buf;
    }, std::string());
}

// ---- algo_start ---------------------------------------------------------------------------------------------------------
std::vector<std::string> StrategyHost::algoStartList() const {
    std::vector<std::string> lines;
    std::lock_guard<std::mutex> g(mu_);
    if (classes_.empty()) lines.push_back("no strategy loaded: load a strategy plugin first");
    for (const auto& [n, c] : classes_) {
        bool run = false;
        for (const auto& [rn, i] : running_) if (i->section == n) run = true;
        char b[160];
        std::snprintf(b, sizeof b, "  %-24s %-5s %s%s", n.c_str(), c.market.c_str(), c.plugin.empty() ? "(built in)" : c.plugin.c_str(), run ? "  RUNNING" : "");
        lines.push_back(b);
    }
    return lines;
}

bool StrategyHost::algoStart(const std::string& name, const Overrides& overrides, bool send, const std::string& params_path) {
    if (name.empty()) { for (const auto& l : algoStartList()) out(l); return false; }
    Class cls;
    {
        std::lock_guard<std::mutex> g(mu_);
        auto it = classes_.find(name);
        if (it == classes_.end()) {
            std::string have;
            for (const auto& [n, c] : classes_) have += (have.empty() ? "'" : ", '") + n + "'";
            out("no strategy '" + name + "'; loaded: [" + have + "]");
            return false;
        }
        cls = it->second;
    }
    std::vector<std::string> tried;
    const std::string path = findParams(cls.market, params_path.empty() ? cls.params_hint : params_path, d_.repo_root, &tried);
    if (path.empty()) {
        std::string t;
        for (const auto& p : tried) if (!p.empty()) t += (t.empty() ? "'" : ", '") + p + "'";
        out("params.ini not found: looked at [" + t + "]");
        return false;
    }
    Params P;
    std::string err;
    if (!P.load(path, name, err)) { out(err); return false; }
    out(name + ": " + std::to_string(P.items().size()) + " parameters from " + path);
    for (const auto& [k, v] : overrides) P.override(k, v);

    const PyValue* sv = P.get("STRATEGY");
    const std::string strategy = (sv && sv->kind == PyValue::Kind::Str && !sv->s.empty()) ? sv->s : name;
    auto old = find(strategy);
    if (!old) old = find(name);
    if (old) {
        out(old->name + ": already running; stopping it first");
        stopInstance(old);
    }

    const PyValue* uv = P.get("USER");
    if (!uv || uv->kind != PyValue::Kind::Int || uv->i <= 0) { out(name + ": params.ini has no USER (a whole number above 0)"); return false; }
    int64_t pf_start = kFirstPf;
    if (const PyValue* pv = P.get("PF_START"); pv && pv->kind == PyValue::Kind::Int) pf_start = pv->i;
    BridgeConfig bc;                                                       // algo_start(user, name, **options)
    if (const PyValue* av = P.get("ADD_QTY"); av && av->kind == PyValue::Kind::Int) bc.add_qty = av->i;
    if (const PyValue* v = P.get("SQUAREUP_SETTLE_S"); v && (v->kind == PyValue::Kind::Int || v->kind == PyValue::Kind::Float))
        bc.squareup_settle_s = v->kind == PyValue::Kind::Int ? static_cast<double>(v->i) : v->f;
    if (const PyValue* v = P.get("UNSUBSCRIBE_ON_RETIRE"); v && v->kind == PyValue::Kind::Bool) bc.unsubscribe_on_retire = v->b;
    if (const PyValue* v = P.get("SQUAREUP_ON_REPOINT"); v && v->kind == PyValue::Kind::Bool) bc.squareup_on_repoint = v->b;
    try {
        if (!d_.control->algoStart(uv->i, strategy, pf_start, bc)) return false;
    } catch (const std::exception& e) {
        out(std::string("algo_start: ") + e.what());
        return false;
    }

    auto inst = std::make_shared<Instance>();
    inst->self = inst;
    inst->host = this;
    inst->contracts = d_.contracts;
    inst->section = name;
    inst->name = strategy;
    inst->market = cls.market;
    inst->user = uv->i;
    inst->params = std::move(P);
    inst->destroy_fn = cls.destroy;
    inst->s = cls.create(name.c_str(), strategy.c_str());
    if (!inst->s) { out(name + ": the plugin could not create it"); return false; }
    inst->s->_algo_init(&api_, static_cast<HostCtx*>(inst.get()));
    inst->worker = std::thread([inst] { inst->run(); });
    { std::lock_guard<std::mutex> g(mu_); running_[strategy] = inst; }

    inst->lifecycle = call<uint32_t>(inst, [inst] { return inst->s->lifecycle(); }, 0u);
    if (inst->lifecycle == 2 || inst->lifecycle == 3) {                    // its own close replaces the engine's squareup
        std::weak_ptr<Instance> w = inst;
        const double wait = inst->params.get("CLOSE_WAIT_S") && inst->params.get("CLOSE_WAIT_S")->kind != PyValue::Kind::Text
                                ? std::atof(inst->params.get("CLOSE_WAIT_S")->text().c_str()) : 120.0;
        inst->remove_close = d_.control->algoOnClose(strategy, [this, w, wait] {
            auto i = w.lock();
            if (!i || i->destroying) return;
            { std::lock_guard<std::mutex> g(i->close_mu); i->close_done = false; }
            post(i, [i] { if (i->s) i->s->onCloseAll(); });
            if (std::this_thread::get_id() == i->worker.get_id()) return;     // never wait on our own thread
            std::unique_lock<std::mutex> l(i->close_mu);
            if (!i->close_cv.wait_for(l, std::chrono::duration<double>(wait * 2 + 60), [&] { return i->close_done; }))
                out(i->name + ": its close did not report back in time; carrying on");
        });
        if (inst->lifecycle == 2)
            if (Bridge* br = d_.control->bridge(strategy))
                br->onHalt([this, w] { if (auto i = w.lock()) post(i, [i] { if (i->s) i->s->onHaltRequest(); }); });
    }

    AlgoSettings settings;
    settings._ctx = inst.get();
    settings._lookup = HostFns::lookup;
    settings._fill = HostFns::fill;
    const std::string failed = call<std::string>(inst, [inst, settings]() -> std::string {
        try { inst->s->onStart(settings); return {}; }
        catch (const std::exception& e) { return e.what(); }
        catch (...) { return "an exception"; }
    }, std::string("onStart did not finish in 30 s"));
    if (!failed.empty()) {
        out(strategy + ": could not be built (" + failed + "); not started");
        destroy(inst);
        return false;
    }
    if (send) {
        if (!d_.control->algoSendOn(strategy)) out(strategy + ": started, but sending could not be switched ON");
    } else {
        out(strategy + ": started with sending OFF; algo_resume('" + strategy + "') switches it on");
    }
    return true;
}

// ---- stop / reload ------------------------------------------------------------------------------------------------------
void StrategyHost::stopInstance(const std::shared_ptr<Instance>& inst) {
    if (inst->lifecycle == 0) {                                            // a bare automation: stopped as before
        d_.control->algoStop(inst->name);
        destroy(inst);
        return;
    }
    post(inst, [inst] { if (inst->s) inst->s->onStopRequest(); });
    if (!waitGone(inst, d_.stop_timeout_s))
        out(inst->name + ": still stopping after " + std::to_string(static_cast<int>(d_.stop_timeout_s)) + " s; watch the log");
}

void StrategyHost::algoStop(const std::string& name, bool unsubscribe, double wait_s, bool pause) {
    if (name.empty()) {
        std::vector<std::shared_ptr<Instance>> all;
        { std::lock_guard<std::mutex> g(mu_); for (auto& [n, i] : running_) all.push_back(i); }
        for (auto& i : all) stopInstance(i);
        return;
    }
    if (auto inst = find(name)) { stopInstance(inst); return; }
    d_.control->algoStop(name, unsubscribe, wait_s, pause);              // a bare automation (no strategy class)
}

bool StrategyHost::algoReload(const std::string& name, const Overrides& overrides) {
    auto inst = find(name);
    if (!inst) { out("algo_reload: '" + name + "' is not running"); return false; }
    return algoStart(inst->section, overrides);
}

// ---- the per-strategy commands ------------------------------------------------------------------------------------------
void StrategyHost::algoExit(const std::string& name, const std::string& underlying, bool pause) {
    auto inst = find(name);
    if (inst && !underlying.empty()) {
        post(inst, [inst, underlying] { if (inst->s) inst->s->onExitRequest(underlying.c_str()); });
        return;
    }
    d_.control->algoExit(inst ? inst->name : name, pause);               // square-up-all: its own close where it has one
}

void StrategyHost::algoPause(const std::string& name) {
    auto inst = find(name);
    if (inst && inst->lifecycle) { post(inst, [inst] { if (inst->s) inst->s->onPauseRequest(); }); return; }
    d_.control->algoPause(inst ? inst->name : name);
}

void StrategyHost::algoResume(const std::string& name) {
    auto inst = find(name);
    if (inst && inst->lifecycle) { post(inst, [inst] { if (inst->s) inst->s->onResumeRequest(); }); return; }
    d_.control->algoUnpause(inst ? inst->name : name);
}

std::vector<std::string> StrategyHost::algoList() {
    std::vector<std::shared_ptr<Instance>> all;
    { std::lock_guard<std::mutex> g(mu_); for (auto& [n, i] : running_) all.push_back(i); }
    std::vector<std::string> names;
    if (all.empty()) {
        std::string loaded;
        for (const auto& c : classes()) loaded += (loaded.empty() ? "" : ", ") + c.section;
        out("no strategy running" + (loaded.empty() ? std::string() : "; loaded: " + loaded));
    }
    for (auto& i : all) { out(report(i, 0)); names.push_back(i->name); }
    return names;
}

void StrategyHost::algoStatus(const std::string& name) {
    if (name.empty()) {
        std::vector<std::shared_ptr<Instance>> all;
        { std::lock_guard<std::mutex> g(mu_); for (auto& [n, i] : running_) all.push_back(i); }
        std::set<std::string> classed;
        if (!all.empty()) out("strategies:");
        for (auto& i : all) { out("  " + report(i, 0)); classed.insert(i->name); }
        bool header = false;
        for (const auto& n : d_.control->algoList()) {
            if (classed.count(n)) continue;
            if (!header) { out("automations:"); header = true; }
            out("  " + n + ": " + d_.control->describe(n));
        }
        if (all.empty() && !header) out("nothing running");
        return;
    }
    auto inst = find(name);
    if (!inst) { out("algo_status: no strategy '" + name + "' running"); return; }
    out(report(inst, 1));
}

void StrategyHost::algoPfs(const std::string& name) {
    if (name.empty()) {
        std::vector<std::shared_ptr<Instance>> all;
        { std::lock_guard<std::mutex> g(mu_); for (auto& [n, i] : running_) all.push_back(i); }
        bool any = false;
        for (auto& i : all) {
            if (call<int32_t>(i, [i] { return i->s ? i->s->openPositions() : 0; }, 0) == 0) continue;
            any = true;
            const std::string r = report(i, 2);
            size_t a = 0;
            while (a <= r.size()) {
                const size_t e = r.find('\n', a);
                out(i->name + "  " + r.substr(a, e == std::string::npos ? std::string::npos : e - a));
                if (e == std::string::npos) break;
                a = e + 1;
            }
        }
        if (!any) out("no portfolios held by any running strategy");
        return;
    }
    if (auto inst = find(name)) { out(report(inst, 2)); return; }
    for (const auto& r : d_.control->algoPortfolios(name)) {                // a bare automation: its book
        char b[256];
        std::snprintf(b, sizeof b, "  pf %lld  instrument %lld  slot %d  option %s  leg %s  cap %lld  %s  %s  %s",
                      static_cast<long long>(r.pf), static_cast<long long>(r.instrument), r.slot,
                      r.option ? std::to_string(*r.option).c_str() : "-", r.leg ? r.leg->c_str() : "-",
                      static_cast<long long>(r.cap), r.paused ? "paused" : "", r.name.c_str(), r.algo.c_str());
        out(b);
    }
}

void StrategyHost::algoOrders(const std::string& name) {
    auto inst = find(name);
    if (!inst) { out("algo_orders: no strategy '" + name + "' running"); return; }
    out(report(inst, 3));
}

void StrategyHost::algoCounts(const std::string& name) {
    auto inst = find(name);
    if (!inst) { out("algo_counts: no strategy '" + name + "' running"); return; }
    const std::string r = report(inst, 4);
    if (!r.empty()) out(r);
}

std::optional<std::vector<std::pair<std::string, std::string>>> StrategyHost::algoParams(const std::string& name, const Overrides& changes) {
    auto inst = find(name);
    if (!inst) { out("algo_params: no strategy '" + name + "' running"); return std::nullopt; }
    std::vector<std::pair<std::string, std::string>> items;
    for (const auto& [k, v] : inst->params.items()) items.emplace_back(k, v.repr());
    if (changes.empty()) {
        for (const auto& [k, v] : items) {
            char b[64];
            std::snprintf(b, sizeof b, "  %-24s ", k.c_str());
            out(b + v);
        }
        return items;
    }
    std::string unknown;
    for (const auto& [k, v] : changes) if (!inst->params.has(k)) unknown += (unknown.empty() ? "" : ", ") + k;
    if (!unknown.empty()) { out("algo_params: " + inst->name + " has no parameter " + unknown); return std::nullopt; }
    const int32_t open = call<int32_t>(inst, [inst] { return inst->s ? inst->s->openPositions() : 0; }, 0);
    if (open) {
        out("algo_params: " + inst->name + " has " + std::to_string(open) + " open position(s); a change restarts it, which would close them. "
            "Exit them first (algo_exit) or edit params.ini and algo_reload later.");
        return std::nullopt;
    }
    if (!algoStart(inst->section, changes)) return std::nullopt;
    auto now = find(inst->name);
    if (!now) return std::nullopt;
    items.clear();
    for (const auto& [k, v] : now->params.items()) items.emplace_back(k, v.repr());
    return items;
}

// ---- feeds --------------------------------------------------------------------------------------------------------------
void StrategyHost::deliverBars(const AlgoBar* bars, uint32_t n, uint32_t bar_seconds, int32_t start_minute) {
    auto copy = std::make_shared<std::vector<AlgoBar>>(bars, bars + n);
    std::vector<std::shared_ptr<Instance>> all;
    { std::lock_guard<std::mutex> g(mu_); for (auto& [k, i] : running_) all.push_back(i); }
    for (auto& i : all) {
        post(i, [i, copy, bar_seconds, start_minute] {
            if (!i->s || i->destroying) return;
            AlgoBarBatch b;
            b.bars = copy->data(); b.count = static_cast<uint32_t>(copy->size()); b.bar_seconds = bar_seconds; b.start_minute = start_minute;
            i->s->onBars(b);
        });
    }
}

}  // namespace algo
