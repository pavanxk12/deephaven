#include "strategy/algo_control.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <stdexcept>

#include "comms/nats_service.h"
#include "core/limits.h"
#include "strategy/registry.h"

namespace algo {

namespace {
std::string trim(const std::string& s) {
    const auto a = s.find_first_not_of(" \t\r\n");
    if (a == std::string::npos) return {};
    return s.substr(a, s.find_last_not_of(" \t\r\n") - a + 1);
}
}  // namespace

AlgoControl::AlgoControl(NatsService* nats, Registry* registry, Limits* limits, StateDB* db, Say say)
    : nats_(nats), registry_(registry), limits_(limits), db_(db), say_(std::move(say)) {}

AlgoControl::~AlgoControl() {
    std::vector<std::string> names;
    { std::lock_guard<std::recursive_mutex> g(mu_); for (auto& [n, r] : runs_) names.push_back(n); }
    for (const auto& n : names) stopRun(n);
}

void AlgoControl::out(const std::string& text) const {
    if (say_) say_(text);
    else std::printf("%s\n", text.c_str());
}

AlgoControl::Run* AlgoControl::find(const std::string& strategy) const {
    std::lock_guard<std::recursive_mutex> g(mu_);
    auto it = runs_.find(trim(strategy));
    return it == runs_.end() ? nullptr : it->second.get();
}

AlgoControl::Run* AlgoControl::need(const std::string& strategy, const char* what) const {
    Run* r = find(strategy);
    if (!r) out(std::string(what) + ": no automation called '" + strategy + "' is started. Call algo_start(user, '" + strategy + "') first.");
    return r;
}

// ---- start / stop ---------------------------------------------------------------------------------------------------
bool AlgoControl::algoStart(int64_t user, const std::string& strategy_in, int64_t pf_start, BridgeConfig options,
                            const std::string& map_book, const std::string& sub_book) {
    if (user <= 0) throw std::invalid_argument("user must be a whole number above 0, like 3, got " + std::to_string(user));
    const std::string strategy = trim(strategy_in);
    if (strategy.empty()) throw std::invalid_argument("strategy must be a name, like \"stocks\"");
    if (!registry_) { out("algo_start: the portfolio registry is not running. Start it once with registry_start()."); return false; }

    std::lock_guard<std::recursive_mutex> g(mu_);
    if (Run* old = find(strategy)) {
        if (old->user != user)
            out("algo_start: '" + strategy + "' was running for user " + std::to_string(old->user) + "; it is replaced and now runs for user " +
                std::to_string(user) + " (its portfolios stay with user " + std::to_string(old->user) +
                "). To run the same logic for two users, give each its own strategy name.");
        stopRun(strategy);                                     // a restart: stopped as it is, nothing sent
    }

    // its book: <strategy>_book, the same files / Postgres keys as the Python Book plugin, reused across restarts
    const std::string owner = strategy + "_book";
    const std::string mb = map_book.empty() ? "pf_map_" + owner + ".json" : map_book;
    const std::string sb = sub_book.empty() ? "pf_sub_" + owner + ".json" : sub_book;
    const std::string key = mb + "|" + sb + "|" + std::to_string(user);
    auto& slot = books_[key];
    if (!slot) slot = std::make_unique<Portfolios>(mb, sb, pf_start, registry_, user, owner, db_);
    for (const auto& c : slot->claimExisting())
        out(strategy + ": CLASH: user " + std::to_string(c.user) + " portfolio " + std::to_string(c.pf) + " is held by " + c.held_by +
            ". This book still uses it; one of the two must change");

    auto run = std::make_unique<Run>();
    run->user = user;
    run->name = strategy;
    run->book = slot.get();
    options.user = user;
    run->bridge = std::make_unique<Bridge>(options, strategy);
    run->bridge->bind(nats_, run->book);                       // every start begins OFF
    if (nats_ && nats_->state() != "service_down") {
        const auto& users = nats_->cfg().users;
        if (!users.empty() && std::find(users.begin(), users.end(), user) == users.end())
            out(strategy + ": user " + std::to_string(user) + " is not one of the NATS service's users: commands will be refused (nats_add_user(" +
                std::to_string(user) + "))");
    }
    runs_[strategy] = std::move(run);
    out(strategy + ": started as user " + std::to_string(user) + "; sending OFF (switch on with nats_send(True, client='" + strategy + "'))");
    return true;
}

void AlgoControl::stopRun(const std::string& strategy) {
    std::unique_ptr<Run> run;
    {
        std::lock_guard<std::recursive_mutex> g(mu_);
        auto it = runs_.find(strategy);
        if (it == runs_.end()) return;
        run = std::move(it->second);
        runs_.erase(it);
    }
    for (auto it = run->on_stop.rbegin(); it != run->on_stop.rend(); ++it) {
        try { (*it)(); } catch (...) { out(strategy + ": a stop step failed"); }
    }
    run->bridge->unbind();                                     // OFF, no more pf-state updates
    std::lock_guard<std::recursive_mutex> g(mu_);
    retired_.push_back(std::move(run->bridge));                // its queued commands may still reference it
}

bool AlgoControl::algoStop(const std::string& strategy, bool unsubscribe, double wait_s, bool pause) {
    Run* run = find(strategy);
    if (!run) return false;                                    // the Python: nothing running, nothing to stop
    const std::string name = run->name;
    if (unsubscribe) {
        Bridge& br = *run->bridge;
        if (!br.dryRun() && run->book && !run->book->currentPfs().empty()) {
            auto futures = br.unsubscribeAll(pause);
            if (futures.empty()) {                             // refused before anything was sent
                out(name + ": NOT stopped: its portfolios could not be unsubscribed (sending is OFF or the NATS service is down). Switch it ON and "
                    "call algo_stop again, or algo_stop('" + name + "', unsubscribe=False) to stop it as it is, with its portfolios still subscribed");
                return false;
            }
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::duration<double>(wait_s > 0 ? wait_s : 0);
            size_t pending = 0;
            for (auto& f : futures)
                if (f.wait_until(deadline) != std::future_status::ready) ++pending;
            if (pending)
                out(name + ": " + std::to_string(pending) + " of " + std::to_string(futures.size()) +
                    " portfolio(s) are closing: the squareup is sent and the unsubscribe follows after the settle time (squareup_settle_s, a minute) "
                    "in the background; stopping the automation now, watch the log");
        }
    }
    stopRun(name);
    return true;
}

// ---- sending --------------------------------------------------------------------------------------------------------
bool AlgoControl::algoSendOn(const std::string& strategy) {
    Run* run = need(strategy, "nats_send");
    if (!run) return false;
    const std::string why = limits_ ? limits_->blocked(run->name) : std::string();
    if (!why.empty()) { out(run->name + ": cannot switch ON: " + why); return false; }
    return run->bridge->sendOn();
}

void AlgoControl::algoSendOff(const std::string& strategy) {
    if (Run* run = need(strategy, "nats_send")) run->bridge->sendOff();
}

bool AlgoControl::algoSending(const std::string& strategy) const {
    Run* run = find(strategy);
    return run && run->bridge->sending();
}

// ---- every portfolio of the strategy -------------------------------------------------------------------------------
void AlgoControl::algoPause(const std::string& strategy) {
    if (Run* run = need(strategy, "algo_pause")) run->bridge->pauseAll();
}
void AlgoControl::algoUnpause(const std::string& strategy) {
    if (Run* run = need(strategy, "algo_unpause")) run->bridge->unpauseAll();
}
void AlgoControl::algoExit(const std::string& strategy, bool pause) {
    if (Run* run = need(strategy, "algo_exit")) run->bridge->exitAll(pause);
}
void AlgoControl::algoUnsubscribe(const std::string& strategy, bool pause) {
    if (Run* run = need(strategy, "algo_unsubscribe")) run->bridge->unsubscribeAll(pause);
}

// ---- strategies that close their own positions ---------------------------------------------------------------------
std::function<void()> AlgoControl::algoOnClose(const std::string& strategy, std::function<void()> callback) {
    Run* run = find(strategy);
    if (!run) { out("algo_on_close: no automation '" + strategy + "' is running; nothing registered"); return [] {}; }
    Bridge* br = run->bridge.get();
    const Bridge::Token t = br->onClose(std::move(callback));
    return [br, t] { br->removeClose(t); };                    // the bridge outlives the run (retired_), so this stays safe
}

std::function<void()> AlgoControl::algoClosesItself(const std::string& strategy, std::function<void(bool)> close,
                                                    std::function<void()> halt) {
    Run* run = find(strategy);
    if (!run) { out("algo_closes_itself: no automation '" + strategy + "' is running; nothing registered"); return [] {}; }
    const std::string name = run->name;
    auto stopping = std::make_shared<bool>(false);
    run->bridge->onHalt([this, name, stopping, halt] {
        *stopping = true;
        if (halt) { try { halt(); } catch (const std::exception& e) { out(name + ": halt failed (" + e.what() + ")"); }
                    catch (...) { out(name + ": halt failed"); } }
    });
    run->bridge->onClose([this, name, stopping, close] {
        try { close(*stopping); }
        catch (const std::exception& e) { out(name + ": closing failed (" + e.what() + ") -- CHECK THE ENGINE, positions may be open"); }
        catch (...) { out(name + ": closing failed -- CHECK THE ENGINE, positions may be open"); }
    });
    return [this, name] { algoStop(name); out(name + ": stopped"); };
}

void AlgoControl::onStop(const std::string& strategy, std::function<void()> fn) {
    std::lock_guard<std::recursive_mutex> g(mu_);
    if (Run* run = find(strategy)) run->on_stop.push_back(std::move(fn));
}

// ---- the book ---------------------------------------------------------------------------------------------------------
int64_t AlgoControl::bookKey(int64_t instrument, int slot) {
    if (slot < 0 || slot >= kSlotStep)
        throw std::invalid_argument("slot must be 0 to " + std::to_string(kSlotStep - 1) + ", got " + std::to_string(slot));
    return slot == 0 ? instrument : instrument * kSlotStep + slot;
}

int64_t AlgoControl::trackId(Run& run, int64_t instrument, int slot) {
    const int64_t id = bookKey(instrument, slot);
    if (run.ids.emplace(id, std::make_pair(instrument, slot)).second) run.book->track({id});
    return id;
}

void AlgoControl::pfTrack(const std::string& strategy, const std::vector<int64_t>& instruments, int slots) {
    std::lock_guard<std::recursive_mutex> g(mu_);
    Run* run = need(strategy, "pf_track");
    if (!run) return;
    for (int64_t i : instruments)
        for (int k = 0; k < slots; ++k) trackId(*run, i, k);
}

std::optional<PfAssignment> AlgoControl::pfAssign(const std::string& strategy, int64_t instrument, int64_t option,
                                                  const std::string& name, int slot) {
    std::lock_guard<std::recursive_mutex> g(mu_);
    Run* run = need(strategy, "pf_assign");
    if (!run) return std::nullopt;
    if (!run->bridge->sending()) return std::nullopt;                       // [OFF]: no number is used up
    const int64_t id = trackId(*run, instrument, slot);
    if (auto it = run->book->allow.find(id); it != run->book->allow.end() && !it->second) return std::nullopt;   // unticked
    auto a = run->book->assign(id, option, name.empty() ? std::to_string(instrument) : name, run->name);
    return PfAssignment{run->name, a.pf, instrument, option, slot, a.old_pf, a.created};
}

bool AlgoControl::pfActivate(const PfAssignment& a, const std::string& leg, const Payload& params) {
    std::lock_guard<std::recursive_mutex> g(mu_);
    Run* run = need(a.strategy, "pf_activate");
    if (!run) return false;
    const int64_t id = bookKey(a.instrument, a.slot);
    Portfolios& st = *run->book;
    std::optional<std::string> prev_leg;
    std::optional<int64_t> prev_opt;
    if (auto it = st.live.find(id); it != st.live.end()) prev_leg = it->second;
    if (auto it = st.pf_token_of.find(id); it != st.pf_token_of.end()) prev_opt = it->second;
    st.setLive(id, leg, a.option);                                             // marked now so the same thing is not queued twice
    const bool queued = run->bridge->swap(a.pf, id, a.option, params, prev_leg, prev_opt, a.old_pf);
    if (!queued) st.setLive(id, prev_leg, prev_opt);
    return queued;
}

std::optional<std::string> AlgoControl::pfLeg(const std::string& strategy, int64_t instrument, int slot) {
    std::lock_guard<std::recursive_mutex> g(mu_);
    Run* run = need(strategy, "pf_leg");
    if (!run) return std::nullopt;
    auto it = run->book->live.find(trackId(*run, instrument, slot));
    return it == run->book->live.end() ? std::nullopt : it->second;
}

void AlgoControl::pfMark(const std::string& strategy, int64_t instrument, std::optional<std::string> leg,
                         std::optional<int64_t> option, int slot) {
    std::lock_guard<std::recursive_mutex> g(mu_);
    if (Run* run = need(strategy, "pf_mark")) run->book->setLive(trackId(*run, instrument, slot), std::move(leg), option);
}

bool AlgoControl::pfAllowed(const std::string& strategy, int64_t instrument, int slot) const {
    std::lock_guard<std::recursive_mutex> g(mu_);
    Run* run = need(strategy, "pf_allowed");
    if (!run) return true;
    auto it = run->book->allow.find(bookKey(instrument, slot));
    return it == run->book->allow.end() || it->second;
}

bool AlgoControl::pfCooling(const std::string& strategy, int64_t instrument, double seconds, int slot) {
    std::lock_guard<std::recursive_mutex> g(mu_);
    Run* run = need(strategy, "pf_cooling");
    if (!run || seconds == 0) return false;
    const double now = clock_ ? clock_() : std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
    auto it = run->book->last_fail.find(trackId(*run, instrument, slot));
    return now - (it == run->book->last_fail.end() ? 0.0 : it->second) < seconds;
}

std::vector<PfRow> AlgoControl::algoPortfolios(const std::string& strategy) const {
    std::lock_guard<std::recursive_mutex> g(mu_);
    std::vector<PfRow> rows;
    Run* run = need(strategy, "algo_portfolios");
    if (!run) return rows;
    const Portfolios& st = *run->book;
    for (const auto& [id, pf] : st.currentPfMap()) {
        auto known = run->ids.find(id);
        if (known == run->ids.end()) continue;                                 // only the ids this run follows
        PfRow r;
        r.pf = pf; r.instrument = known->second.first; r.slot = known->second.second;
        if (auto it = st.subscribed.find(pf); it != st.subscribed.end()) r.option = it->second;
        if (auto it = st.live.find(id); it != st.live.end()) r.leg = it->second;
        if (auto it = st.caps.find(pf); it != st.caps.end()) r.cap = it->second;
        r.paused = st.paused.count(pf) != 0;
        if (registry_) if (auto rec = registry_->get(run->user, pf)) { r.name = rec->name; r.algo = rec->algo; }
        rows.push_back(std::move(r));
    }
    std::sort(rows.begin(), rows.end(), [](const PfRow& a, const PfRow& b) { return a.pf < b.pf; });
    if (rows.empty()) out(strategy + ": no portfolios yet");
    return rows;
}

// ---- lookups --------------------------------------------------------------------------------------------------------
bool AlgoControl::running(const std::string& strategy) const { return find(strategy) != nullptr; }

std::vector<std::string> AlgoControl::algoList() const {
    std::lock_guard<std::recursive_mutex> g(mu_);
    std::vector<std::string> v;
    for (auto& [n, r] : runs_) v.push_back(n);
    return v;
}

std::string AlgoControl::describe(const std::string& strategy) const {
    Run* run = find(strategy);
    if (!run) return {};
    return "user " + std::to_string(run->user) + ", " + std::to_string(run->book ? run->book->allPfs().size() : 0) +
           " portfolios, sending " + run->bridge->state();
}

Bridge* AlgoControl::bridge(const std::string& strategy) const {
    Run* run = find(strategy);
    return run ? run->bridge.get() : nullptr;
}

Portfolios* AlgoControl::book(const std::string& strategy) const {
    Run* run = find(strategy);
    return run ? run->book : nullptr;
}

}  // namespace algo
