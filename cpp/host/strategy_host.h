// The strategies of algod: loads strategy classes (.so plugins built on sdk/AlgoStrategies.h), starts them by their
// params.ini section and runs the operator's commands on them. The C++ port of the session functions of
// algo/strategies.py, on top of AlgoControl (algo/automation.py):
//
//   algoStart("nifty_bull_put_spread", {{"USER", "4"}})   read [section] of params.ini (+ [engine], + overrides), its book and
//                                                        sending switch (USER / STRATEGY / PF_START / ADD_QTY), build it,
//                                                        start it, switch it ON (send=false: OFF). A running copy is stopped first.
//   algoStop(name) / algoStop()                          stop one with its own close (or every one); a bare automation as before
//   algoReload / algoExit / algoPause / algoResume / algoUnpause / algoList / algoStatus / algoPfs / algoOrders /
//   algoCounts / algoParams                              as their Python namesakes
//
// Threads: every strategy instance has its own worker thread; all its callbacks (onStart, onBars, onTimer, the operator
// hooks ...) run there, one at a time. The algo_* functions are called from the operator's thread (the API) and wait,
// as the Python does; a strategy's own stopSelf() is carried out on a host control thread. The host functions a
// strategy calls (AlgoHostAPI) return at once.
//
// Not wired yet (they answer "none"): bars() / day_bars() history, watch_quotes, analytics (want / analytics / absolute /
// relative) and baskets -- the series layer is not ported. Closed bars reach every strategy through deliverBars().
#pragma once
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "comms/nats_service.h"
#include "core/params.h"
#include "host/contract_api.h"
#include "sdk/AlgoSDK.h"

namespace algo {

class AlgoControl;
class NatsService;
class Registry;
class QuoteTable;
class TokenIds;

class StrategyHost {
public:
    using Say = std::function<void(const std::string&)>;
    using Overrides = std::vector<std::pair<std::string, std::string>>;   // KEY -> a Python literal ("4", "'NIFTY'", "[1, 2]")

    struct Deps {
        AlgoControl*        control = nullptr;          // required
        NatsService*        nats = nullptr;
        Registry*           registry = nullptr;
        const ContractApi*  contracts = nullptr;
        const QuoteTable*   quotes = nullptr;
        const TokenIds*     ids = nullptr;
        double              price_div = 100;            // AlgoParams::setPrice: minor units -> currency
        std::string         repo_root;                  // findParams: <repo>/examples/live/<market>/params.ini
        Say                 say;                        // the operator's console (default: stdout)
        Say                 log;                        // strategy log lines (default: stderr)
        std::function<int32_t()> seconds_of_day;        // exchange clock (default: local time)
        std::function<int32_t()> today;                 // yyyymmdd (default: local date)
        double              stop_timeout_s = 600;       // the longest algoStop waits for a strategy's own close
    };

    explicit StrategyHost(Deps deps);
    ~StrategyHost();                                    // stops every instance as it is (no close), then unloads

    // ---- strategy classes -----------------------------------------------------------------------------------------
    using Create = AlgoStrategy* (*)(const char* cls, const char* instance);
    using Destroy = void (*)(AlgoStrategy*);
    bool loadPlugin(const std::string& path);           // dlopen + version check; registers every class it holds
    void registerClass(const std::string& section, const std::string& market, Create create, Destroy destroy,
                       const std::string& params_hint = "");
    struct ClassInfo { std::string section, market, plugin, params_hint; };
    std::vector<ClassInfo> classes() const;

    // ---- the session functions (strategies.py) ----------------------------------------------------------------------
    bool algoStart(const std::string& name, const Overrides& overrides = {}, bool send = true, const std::string& params = "");
    std::vector<std::string> algoStartList() const;     // algo_start() with no name: what can be started
    void algoStop(const std::string& name = "", bool unsubscribe = true, double wait_s = 10.0, bool pause = true);
    bool algoReload(const std::string& name, const Overrides& overrides = {});
    void algoExit(const std::string& name, const std::string& underlying = "", bool pause = true);
    void algoPause(const std::string& name);
    void algoResume(const std::string& name);
    void algoUnpause(const std::string& name) { algoResume(name); }
    std::vector<std::string> algoList();
    void algoStatus(const std::string& name = "");
    void algoPfs(const std::string& name = "");
    void algoOrders(const std::string& name);
    void algoCounts(const std::string& name);
    // No changes: prints and returns the parameters. With changes: restarts it with them, only while it is flat.
    std::optional<std::vector<std::pair<std::string, std::string>>> algoParams(const std::string& name, const Overrides& changes = {});

    bool running(const std::string& name) const;
    std::vector<std::string> runningNames() const;

    // ---- feeds from algod ---------------------------------------------------------------------------------------------
    void deliverBars(const AlgoBar* bars, uint32_t n, uint32_t bar_seconds, int32_t start_minute);

    struct Instance;                                    // internal (public for the C callbacks)

private:
    struct Class { std::string section, market, plugin, params_hint; Create create; Destroy destroy; };

    std::shared_ptr<Instance> find(const std::string& name) const;     // by strategy name, else by section
    void   post(const std::shared_ptr<Instance>& inst, std::function<void()> fn);
    template <typename T> T call(const std::shared_ptr<Instance>& inst, std::function<T()> fn, T dflt);
    void   destroy(const std::shared_ptr<Instance>& inst);               // onStop, join, algoDestroy, forget
    bool   drainPending(const std::shared_ptr<Instance>& inst, double seconds);   // its direct commands still in flight
    bool   waitGone(const std::shared_ptr<Instance>& inst, double seconds);
    void   stopInstance(const std::shared_ptr<Instance>& inst);          // its own close, waits until it is gone
    std::string report(const std::shared_ptr<Instance>& inst, int32_t what);
    void   out(const std::string& text) const;
    void   control(std::function<void()> fn);                            // run on the host control thread
    void   controlLoop();
    void   reapLoop();

    friend struct HostFns;

    Deps                                            d_;
    AlgoHostAPI                                     api_{};
    mutable std::mutex                              mu_;
    std::map<std::string, Class>                    classes_;
    std::vector<void*>                              libs_;
    std::map<std::string, std::shared_ptr<Instance>> running_;          // strategy name -> instance
    std::condition_variable                         gone_cv_;
    uint64_t                                        pf_listener_ = 0;

    std::mutex                                      ctl_mu_;
    std::condition_variable                         ctl_cv_;
    std::deque<std::function<void()>>               ctl_q_;
    bool                                            ctl_quit_ = false;
    std::thread                                     ctl_thread_;

    struct Pending { std::weak_ptr<Instance> inst; int64_t job; int32_t pf; AlgoCmd cmd; std::future<Reply> fut; };
    std::mutex                                      reap_mu_;
    std::condition_variable                         reap_cv_;
    std::vector<Pending>                            pending_;
    bool                                            reap_quit_ = false;
    std::thread                                     reap_thread_;
    std::atomic<int64_t>                            job_seq_{0};
};

}  // namespace algo
