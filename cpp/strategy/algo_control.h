// The per-strategy operator commands of algo/automation.py, on top of the Book and the Bridge:
//
//   algoStart(3, "stocks", 1001)     its own book (numbers unique for the user, kept across restarts) and its own
//                                    sending switch, which starts OFF. Again = restart: OFF again, portfolios kept.
//   algoSendOn / algoSendOff         nats_send(True/False, client=...); ON is refused while a limit is breached
//   algoSending                      may it send right now (quick, says nothing)
//   algoPause / algoUnpause          every portfolio / every CURRENT portfolio (a retired one stays paused)
//   algoExit(pause)                  square up every portfolio it touched (or hand over to its onClose)
//   algoUnsubscribe(pause)           stop its signals, square up and unsubscribe every current portfolio
//   algoStop(...)                    algoUnsubscribe, wait for it (up to wait_s), THEN stop the strategy; refused (nothing
//                                    stopped) when its portfolios cannot be unsubscribed: sending OFF or no NATS service
//   algoOnClose / algoClosesItself   a strategy that closes its OWN positions (the US limit-order exits)
//   pfTrack / pfAssign / pfActivate  the book and the swap sequence (pf_track / pf_assign / pf_activate), and
//   pfLeg / pfMark / pfAllowed / pfCooling / algoPortfolios   the rest of the automation's pf_* functions
//
// Nothing here throws because a service is down or a name is unknown: it says so through `say` and returns false /
// nothing, like the Python prints. Only a bad argument to algoStart throws (std::invalid_argument), as the Python raises.
// A stopped or replaced strategy's Bridge is kept alive (inert, unbound) until this object is destroyed, because
// commands it queued (an unsubscribe after the settle time) may still be running on the NATS service's lanes. Stop the
// NatsService before destroying this object.
#pragma once
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "strategy/bridge.h"

namespace algo {

class NatsService;
class Registry;
class Limits;
class StateDB;

inline constexpr int kSlotStep = 100;   // slot k of instrument I is the book id I * 100 + k (slot 0 is I itself)

// What pfAssign answered: the portfolio to use for (instrument, option, slot), and the one it replaces.
struct PfAssignment {
    std::string            strategy;
    int64_t                pf = 0;
    int64_t                instrument = 0;
    int64_t                option = 0;          // the token the portfolio trades
    int                    slot = 0;
    std::optional<int64_t> old_pf;              // activating it pauses, squares up and unsubscribes this one first
    bool                   created = false;     // a new portfolio number was taken
};

// One row of algoPortfolios (automation.py Portfolio).
struct PfRow {
    int64_t                     pf = 0, instrument = 0;
    int                         slot = 0;
    std::optional<int64_t>      option;         // the token it is subscribed to
    std::optional<std::string>  leg;            // "CALL" / "PUT" / none
    int64_t                     cap = 0;        // cumulative maxqty sent
    bool                        paused = false;
    std::string                 name, algo;     // as recorded in the registry
};

class AlgoControl {
public:
    using Say = std::function<void(const std::string&)>;
    using Clock = std::function<double()>;      // seconds (pfCooling); defaults to the wall clock

    // `registry` is required by algoStart (as the Python needs registry_start()); `limits` and `db` are optional.
    AlgoControl(NatsService* nats, Registry* registry, Limits* limits = nullptr, StateDB* db = nullptr, Say say = {});
    ~AlgoControl();

    bool algoStart(int64_t user, const std::string& strategy, int64_t pf_start = kFirstPf, BridgeConfig options = {},
                   const std::string& map_book = "", const std::string& sub_book = "");
    bool algoStop(const std::string& strategy, bool unsubscribe = true, double wait_s = 10.0, bool pause = true);

    bool algoSendOn(const std::string& strategy);
    void algoSendOff(const std::string& strategy);
    bool algoSending(const std::string& strategy) const;

    void algoPause(const std::string& strategy);
    void algoUnpause(const std::string& strategy);
    void algoExit(const std::string& strategy, bool pause = true);
    void algoUnsubscribe(const std::string& strategy, bool pause = true);

    // Returns a function that unregisters it (a no-op when no such strategy is running).
    std::function<void()> algoOnClose(const std::string& strategy, std::function<void()> callback);
    // For a strategy that subscribes its portfolios itself: halt() (optional) = no new entries; close(stopping) = square
    // up, wait, unsubscribe its portfolios, and with stopping=true also stop its own threads. Wired as:
    //   algoStop / algoUnsubscribe -> halt() then close(true);   algoExit / square-up-all -> close(false).
    // Returns stop(): the same as algoStop(strategy).
    std::function<void()> algoClosesItself(const std::string& strategy, std::function<void(bool stopping)> close,
                                           std::function<void()> halt = {});

    // ---- the book (automation.py _Book / _Nats and the pf_* functions) -----------------------------------------
    static int64_t bookKey(int64_t instrument, int slot);            // throws std::invalid_argument for a slot outside 0..99
    void pfTrack(const std::string& strategy, const std::vector<int64_t>& instruments, int slots = 1);
    // None while the strategy is not sending (no number is used up) or the slot is unticked on the console.
    std::optional<PfAssignment> pfAssign(const std::string& strategy, int64_t instrument, int64_t option,
                                         const std::string& name = "", int slot = 0);
    // [retire old] subscribe if new, pause, apply (maxqty = cap + add_qty), unpause. Returns at once; false (nothing
    // marked) if it could not be queued.
    bool pfActivate(const PfAssignment& a, const std::string& leg, const Payload& params);
    std::optional<std::string> pfLeg(const std::string& strategy, int64_t instrument, int slot = 0);
    void pfMark(const std::string& strategy, int64_t instrument, std::optional<std::string> leg,
                std::optional<int64_t> option = std::nullopt, int slot = 0);
    bool pfAllowed(const std::string& strategy, int64_t instrument, int slot = 0) const;
    bool pfCooling(const std::string& strategy, int64_t instrument, double seconds = 30, int slot = 0);
    std::vector<PfRow> algoPortfolios(const std::string& strategy) const;   // sorted by pf
    void setClock(Clock c) { clock_ = std::move(c); }

    // Run when the strategy stops (its candle listeners, its .so's onStop). Called in reverse order of registration.
    void onStop(const std::string& strategy, std::function<void()> fn);

    bool                     running(const std::string& strategy) const;
    std::vector<std::string> algoList() const;                       // the running strategies, sorted
    std::string              describe(const std::string& strategy) const;   // "user 3, 4 portfolios, sending off"
    Bridge*                  bridge(const std::string& strategy) const;     // nullptr when not running (for the Guard)
    Portfolios*              book(const std::string& strategy) const;

private:
    struct Run {
        int64_t                            user = 0;
        std::string                        name;
        Portfolios*                        book = nullptr;          // owned by books_ (kept across restarts)
        std::unique_ptr<Bridge>            bridge;
        std::vector<std::function<void()>> on_stop;
        std::map<int64_t, std::pair<int64_t, int>> ids;             // book id -> (instrument, slot)
    };
    int64_t trackId(Run& run, int64_t instrument, int slot);

    Run* find(const std::string& strategy) const;                    // nullptr if not running
    Run* need(const std::string& strategy, const char* what) const;   // the same, and says so
    void stopRun(const std::string& strategy);                       // run its on_stop hooks, unbind, keep the bridge
    void out(const std::string& text) const;

    NatsService*                                            nats_;
    Registry*                                               registry_;
    Limits*                                                 limits_;
    StateDB*                                                db_;
    Say                                                     say_;
    Clock                                                   clock_;
    mutable std::recursive_mutex                            mu_;     // callbacks may call back in (close -> algoStop)
    std::map<std::string, std::unique_ptr<Run>>             runs_;
    std::map<std::string, std::unique_ptr<Portfolios>>      books_;  // "map|sub|user" -> its book, reused on restart
    std::vector<std::unique_ptr<Bridge>>                    retired_;
};

}  // namespace algo
