// End-to-end tests of the strategy class layer: params.ini -> StrategyHost::algoStart -> the three demo strategies of
// build/libLifecycleStrategies.so (IndiaStrategy, IndiaSelfClosing, UsStrategy) -> the commands they send through a fake
// NATS wire, and every algo_* command on them (status, pfs, params, pause / resume, exit, stop, the time exit).
//
//   make -C cpp test-strategies          (or: test_strategies <path of libLifecycleStrategies.so>)
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "comms/nats_service.h"
#include "core/params.h"
#include "host/strategy_host.h"
#include "strategy/algo_control.h"
#include "strategy/registry.h"

using namespace algo;

static int g_fail = 0, g_pass = 0;
#define CHECK(c) do { if (c) ++g_pass; else { ++g_fail; std::printf("  FAIL %s:%d  %s\n", __FILE__, __LINE__, #c); } } while (0)
#define SECTION(name) std::printf("%s\n", name)

namespace {

struct FakeWire : Transport {
    struct Rec { std::string subject, cmd, label; Payload payload; };
    mutable std::mutex m;
    std::vector<Rec> sent;
    bool isConnected() const override { return true; }
    Response request(const std::string& subject, const std::string& cmd, const Payload& payload, double) override {
        std::string label = cmd;
        auto it = payload.find("Action");
        if (it != payload.end() && std::holds_alternative<std::string>(it->second)) label += ":" + std::get<std::string>(it->second);
        std::lock_guard<std::mutex> g(m);
        sent.push_back({subject, cmd, label, payload});
        return Response{"ok", {}};
    }
    std::vector<std::string> seq(int64_t pf) const {
        std::lock_guard<std::mutex> g(m);
        std::vector<std::string> out;
        for (const auto& r : sent) if (r.subject == "cmd.hft." + std::to_string(pf)) out.push_back(r.label);
        return out;
    }
    std::optional<Payload> last(int64_t pf, const std::string& cmd) const {
        std::lock_guard<std::mutex> g(m);
        for (auto it = sent.rbegin(); it != sent.rend(); ++it)
            if (it->subject == "cmd.hft." + std::to_string(pf) && it->cmd == cmd) return it->payload;
        return std::nullopt;
    }
    int64_t pfWithT1(int64_t t1) const {                                    // the portfolio subscribed to this token
        std::lock_guard<std::mutex> g(m);
        for (const auto& r : sent) {
            auto it = r.payload.find("T1");
            if (r.cmd == "subscribe" && it != r.payload.end() && std::holds_alternative<int64_t>(it->second) && std::get<int64_t>(it->second) == t1)
                return std::stoll(r.subject.substr(r.subject.rfind('.') + 1));
        }
        return 0;
    }
    int64_t firstPf(const std::string& cmd, int64_t from) const {          // the portfolio of the first such command
        std::lock_guard<std::mutex> g(m);
        for (const auto& r : sent) {
            if (r.cmd != cmd) continue;
            const int64_t pf = std::stoll(r.subject.substr(r.subject.rfind('.') + 1));
            if (pf >= from) return pf;
        }
        return 0;
    }
};

template <class F> bool waitUntil(F pred, double secs = 5.0) {
    const auto end = std::chrono::steady_clock::now() + std::chrono::duration<double>(secs);
    while (std::chrono::steady_clock::now() < end) { if (pred()) return true; std::this_thread::sleep_for(std::chrono::milliseconds(2)); }
    return pred();
}

const char* kParams = R"(# the demo strategies of sdk/examples/Lifecycle
[engine]
SERVERCODE = 26286
ALGOID = "34500"

[demo_india]
USER = 3
STRATEGY = "demo_india"
PF_START = 1001
ADD_QTY = 7
SQUAREUP_SETTLE_S = 0
TOKEN = 500
PF_TOKEN = 900
WINDOW_START = 09:20
WINDOW_END   = 15:20
APPLY = {"maxloss": -2000, "target": 6000.5,
  "PRNT": True}

[demo_self]
USER = 3
STRATEGY = "demo_self"
PF_START = 2001
SQUAREUP_SETTLE_S = 0
TOKEN = 600
PF_TOKEN = 950
CLOSE_WAIT_S = 5

[demo_us]
USER = 3
STRATEGY = "demo_us"
PF_START = 3001
TOKEN = 700
PF_TOKEN = 980
CLOSE_WAIT_S = 10
EXIT_PUMPS = 2
EXIT_AT = 10:00:03
)";

struct World {
    std::unique_ptr<NatsService> svc;
    FakeWire*                    wire = nullptr;
    Registry                     reg;
    std::unique_ptr<AlgoControl> ctl;
    std::unique_ptr<StrategyHost> host;
    std::mutex                   said_mu;
    std::vector<std::string>     said;
    std::atomic<int32_t>         sod{10 * 3600};                         // the exchange clock: 10:00:00

    World() {
        NatsConfig cfg; cfg.send_on = true;
        auto w = std::make_unique<FakeWire>();
        wire = w.get();
        auto holder = std::make_shared<std::unique_ptr<Transport>>(std::move(w));
        svc = std::make_unique<NatsService>(std::move(cfg), [holder] { return std::move(*holder); });
        svc->connect();
        auto say = [this](const std::string& t) { std::lock_guard<std::mutex> g(said_mu); said.push_back(t); };
        ctl = std::make_unique<AlgoControl>(svc.get(), &reg, nullptr, nullptr, say);
        StrategyHost::Deps d;
        d.control = ctl.get(); d.nats = svc.get(); d.registry = &reg;
        d.say = say;
        d.log = [](const std::string&) {};
        d.seconds_of_day = [this] { return sod.load(); };
        d.today = [] { return 20261224; };
        d.stop_timeout_s = 30;
        host = std::make_unique<StrategyHost>(d);
    }
    ~World() { host.reset(); svc->stop(); }
    bool saidHas(const std::string& part) {
        std::lock_guard<std::mutex> g(said_mu);
        for (const auto& t : said) if (t.find(part) != std::string::npos) return true;
        return false;
    }
    std::string lastSaid() { std::lock_guard<std::mutex> g(said_mu); return said.empty() ? "" : said.back(); }
    void bar(int32_t token) {
        AlgoBar b; b.token = token; b.close = 10000; b.minute_of_day = 600;
        host->deliverBars(&b, 1, 60, 0);
    }
};

}  // namespace

static void testParamsReader() {
    SECTION("params.ini reader (strategies.py load_params)");
    Params p;
    std::string err;
    CHECK(p.loadText(kParams, "t.ini", "demo_india", err));
    CHECK(p.get("USER")->kind == PyValue::Kind::Int && p.get("USER")->i == 3);
    CHECK(p.get("STRATEGY")->kind == PyValue::Kind::Str && p.get("STRATEGY")->text() == "demo_india");
    CHECK(p.get("WINDOW_START")->kind == PyValue::Kind::Text && p.get("WINDOW_START")->text() == "09:20");   // not a literal
    CHECK(p.get("APPLY")->kind == PyValue::Kind::Dict && p.get("APPLY.target")->f == 6000.5 && p.get("APPLY.PRNT")->b);
    // [engine] merged under ENGINE (the strategy's own keys first, they win)
    CHECK(p.get("ENGINE.SERVERCODE") && p.get("ENGINE.SERVERCODE")->i == 26286 && p.get("ENGINE.ALGOID")->text() == "34500");
    CHECK(p.items().back().first == "ENGINE");
    p.override("USER", "4");
    p.override("NEW", "[1, (2, 3)]");
    CHECK(p.get("USER")->i == 4 && p.get("NEW")->text() == "1,(2, 3)");
    CHECK(!p.loadText(kParams, "t.ini", "nope", err) && err.find("no section [nope]") != std::string::npos);
    CHECK(!p.loadText("[a]\nX = 1\nX = 2\n", "d.ini", "a", err) && err.find("already exists") != std::string::npos);
    PyValue v;
    CHECK(parsePyLiteral("dict(a=1, b='x')", v) && v.repr() == "{'a': 1, 'b': 'x'}");
    CHECK(!parsePyLiteral("09:20", v) && pyValueOf(" 09:20 ").text() == "09:20");
    CHECK(pyValueOf("1e-05").repr() == "1e-05" && pyValueOf("0.1").repr() == "0.1" && pyValueOf("1e16").repr() == "1e+16");
}

static void testIndia(World& w, const std::string& params) {
    SECTION("IndiaStrategy: algo_start by name, the book's sequence, status / pfs / params, pause / resume, stop");
    CHECK(!w.host->algoStart("nope", {}, true, params) && w.saidHas("no strategy 'nope'; loaded: ['demo_india', 'demo_self', 'demo_us']"));
    CHECK(w.host->algoStart("demo_india", {}, true, params));
    CHECK(w.host->running("demo_india") && w.ctl->algoSending("demo_india"));
    CHECK(w.saidHas("demo_india: 11 parameters from"));
    w.host->algoStatus("demo_india");
    CHECK(w.lastSaid().find("demo_india: sending ON, 0 open position(s)") == 0);
    CHECK(w.lastSaid().find("signals: built 1") != std::string::npos);

    w.bar(500);
    CHECK(waitUntil([&] { return w.wire->seq(1001).size() == 4; }));
    CHECK((w.wire->seq(1001) == std::vector<std::string>{"subscribe", "pause_unpause:Pause", "apply", "pause_unpause:UnPause"}));
    auto ap = w.wire->last(1001, "apply");
    CHECK(ap && std::get<int64_t>(ap->at("maxqty")) == 7 && std::get<int64_t>(ap->at("maxloss")) == -2000 &&
          std::get<double>(ap->at("target")) == 6000.5 && std::get<int64_t>(ap->at("PRNT")) == 1);
    w.host->algoPfs("demo_india");
    CHECK(w.lastSaid() == "DEMO  pf 1001  qty 1  CALL");

    w.host->algoPause("demo_india");
    CHECK(waitUntil([&] { return w.saidHas("demo_india: PAUSED -- no new entries"); }));
    w.host->algoList();
    CHECK(w.lastSaid().find("[PAUSED]") != std::string::npos && w.lastSaid().find("1 open position(s)") != std::string::npos);
    w.host->algoResume("demo_india");
    CHECK(waitUntil([&] { return w.saidHas("demo_india: entries allowed again"); }));

    auto items = w.host->algoParams("demo_india");
    CHECK(items && items->size() == 11);
    CHECK(!w.host->algoParams("demo_india", {{"NOPE", "1"}}) && w.saidHas("demo_india has no parameter NOPE"));
    CHECK(!w.host->algoParams("demo_india", {{"ADD_QTY", "9"}}) && w.saidHas("has 1 open position(s); a change restarts it"));

    w.host->algoStop("demo_india");                                       // algo_stop(strategy, pause=False)
    CHECK(!w.host->running("demo_india") && !w.ctl->running("demo_india"));
    CHECK(waitUntil([&] { return w.wire->seq(1001).size() == 6; }));
    CHECK((w.wire->seq(1001) == std::vector<std::string>{"subscribe", "pause_unpause:Pause", "apply", "pause_unpause:UnPause",
                                                         "squareup", "unsubscribe"}));
}

static void testSelfClosing(World& w, const std::string& params) {
    SECTION("IndiaSelfClosing: square-up-all hands over to closeAll (flat -> release); algo_stop closes the same way");
    CHECK(w.host->algoStart("demo_self", {}, true, params));
    w.bar(600);
    int64_t pf = 0;
    CHECK(waitUntil([&] { return (pf = w.wire->pfWithT1(950)) != 0; }));
    w.host->algoExit("demo_self");                                       // the console's square-up-all: waits for its close
    CHECK((w.wire->seq(pf) == std::vector<std::string>{"subscribe", "squareup", "unsubscribe"}));
    CHECK(w.host->running("demo_self"));
    w.host->algoCounts("demo_self");
    CHECK(w.lastSaid().find("released") != std::string::npos && w.lastSaid().find("seen flat") != std::string::npos);

    // a new position, then algo_stop: halt -> closeAll(halted) -> the book's unsubscribe finds it released already
    w.host->algoStop("demo_self");
    CHECK(!w.host->running("demo_self"));
    CHECK(w.wire->seq(pf).size() == 3);                                   // nothing more: already flat and released

    CHECK(w.host->algoStart("demo_self", {{"TOKEN", "601"}, {"PF_TOKEN", "951"}}, true, params));
    w.bar(601);
    int64_t pf2 = 0;
    CHECK(waitUntil([&] { return (pf2 = w.wire->pfWithT1(951)) != 0; }));
    const auto t0 = std::chrono::steady_clock::now();
    w.host->algoStop("demo_self");
    CHECK(!w.host->running("demo_self") && !w.ctl->running("demo_self"));
    CHECK((w.wire->seq(pf2) == std::vector<std::string>{"subscribe", "squareup", "unsubscribe"}));   // no pause, no second squareup
    CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::seconds(15));
}

static void testUs(World& w, const std::string& params) {
    SECTION("UsStrategy: square-up-all = its own limit exits (no squareup); EXIT_AT stops it with unsubscribe=False");
    CHECK(w.host->algoStart("demo_us", {}, true, params));
    w.bar(700);
    int64_t pf = 0;
    CHECK(waitUntil([&] { return (pf = w.wire->pfWithT1(980)) != 0; }));
    w.host->algoExit("demo_us");                                         // closeOut("square up all"): 2 pumps, then flat
    w.host->algoCounts("demo_us");
    CHECK(w.lastSaid().find("exit armed: square up all") != std::string::npos && w.lastSaid().find("exit filled") != std::string::npos);
    CHECK((w.wire->seq(pf) == std::vector<std::string>{"subscribe"}));    // never the engine's squareup
    w.sod = 10 * 3600 + 3;                                                // the exchange clock reaches EXIT_AT (the timer fires too)
    CHECK(waitUntil([&] { return !w.host->running("demo_us"); }, 10.0));
    CHECK(w.saidHas("demo_us: time exit 10:00:03: closing every position, then stopping"));
    CHECK(waitUntil([&] { return w.wire->seq(pf).size() >= 2; }));       // its unsubscribe is queued on the lane: let it land
    CHECK((w.wire->seq(pf) == std::vector<std::string>{"subscribe", "unsubscribe"}));   // releaseRemaining, nothing squared up
    CHECK(!w.ctl->running("demo_us"));
}

static void testBare(World& w) {
    SECTION("names that are not strategy classes fall through to the bare automation, as in Python");
    CHECK(w.ctl->algoStart(3, "bare", 5001));
    w.host->algoPause("bare");                                            // engine pause of its (empty) book: nothing to send
    w.host->algoStop("bare");
    CHECK(!w.ctl->running("bare"));
    w.host->algoStatus("ghost");
    CHECK(w.lastSaid() == "algo_status: no strategy 'ghost' running");
}

int main(int argc, char** argv) {
    const std::string plugin = argc > 1 ? argv[1] : "build/libLifecycleStrategies.so";
    const std::string params = (std::filesystem::temp_directory_path() / "test_strategies_params.ini").string();
    { std::ofstream f(params); f << kParams; }
    testParamsReader();
    {
        World w;
        CHECK(w.host->loadPlugin(plugin));
        CHECK(w.host->classes().size() == 3);
        testIndia(w, params);
        testSelfClosing(w, params);
        testUs(w, params);
        testBare(w);
    }
    std::remove(params.c_str());
    std::printf("%d passed, %d failed\n", g_pass, g_fail);
    return g_fail ? 1 : 0;
}
