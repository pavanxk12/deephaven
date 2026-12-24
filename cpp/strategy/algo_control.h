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

class AlgoControl {
public:
    using Say = std::function<void(const std::string&)>;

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
    };

    Run* find(const std::string& strategy) const;                    // nullptr if not running
    Run* need(const std::string& strategy, const char* what) const;   // the same, and says so
    void stopRun(const std::string& strategy);                       // run its on_stop hooks, unbind, keep the bridge
    void out(const std::string& text) const;

    NatsService*                                            nats_;
    Registry*                                               registry_;
    Limits*                                                 limits_;
    StateDB*                                                db_;
    Say                                                     say_;
    mutable std::recursive_mutex                            mu_;     // callbacks may call back in (close -> algoStop)
    std::map<std::string, std::unique_ptr<Run>>             runs_;
    std::map<std::string, std::unique_ptr<Portfolios>>      books_;  // "map|sub|user" -> its book, reused on restart
    std::vector<std::unique_ptr<Bridge>>                    retired_;
};

}  // namespace algo
