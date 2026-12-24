// Each strategy's whole-day Turnover and M2M from the engine's fills, fed to the Guard so the turnover / M2M limits are
// enforced on the server whether or not any UI is open. A port of the limit side of algo/strategy/monitor.py and the
// queries it runs (algo/strategy/tables.py: dedup_fills, strategy_map + tag, with_divisor, with_lots, strategy_totals).
//
//   fills    one row per fill, keyed (wire pf, order number, fill number): a fill the engine publishes twice counts once,
//            the later copy replacing the earlier (Deephaven last_by)
//   strategy the wire PF is user * kPfPerUser + portfolio; the registry's `algo` for that portfolio is its strategy,
//            looked up at evaluate() time, so a fill registered a moment later is tagged as soon as the registry knows
//   money    Div   = the contract's own divisor from the master, else the market's price_div
//            Mult  = lot size on a market whose fills come back in LOTS (the US), else 1 (India: exchange quantity);
//                    a token with no usable lot (an equity) counts 1
//            BuyVal / SellVal = qty * Mult * price / Div;  Turnover = BuyVal + SellVal
//            GrossM2M (per token) = SellVal - BuyVal + NetQty * Mult * ltp / Div, unknown while the token has no ltp
//            Expense (per token)  = BuyVal * buy rate + SellVal * sell rate of its Kind, rupees per crore (none in the US)
//            M2M (per token)      = GrossM2M - Expense; the strategy's M2M sums the tokens that have one (none: unknown)
// Control-plane: fills arrive on one thread, evaluate() may run on another (a timer); both take the same lock.
#pragma once
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

namespace algo {

class MasterData;
class Registry;
class Guard;
struct Market;

inline constexpr int64_t kPfPerUser = 10000;   // algo/core/config.py PF_PER_USER: wire PF 31147 = user 3, portfolio 1147

struct Fill {
    int64_t     pf = 0;                 // the wire PF (user * kPfPerUser + portfolio)
    std::string order;                  // response_order_number
    int64_t     fill_number = 0;
    int64_t     token = 0;
    int32_t     buy_sell = 0;           // 1 buy, 2 sell
    int64_t     quantity = 0;           // fill_quantity (lots on the US market, exchange quantity in India)
    double      price = 0;              // fill_price, raw feed units
};

struct StrategyTotal {
    std::string           strategy;
    double                turnover = 0;
    std::optional<double> m2m, gross_m2m;
    double                expense = 0;
};

class StrategyTotals {
public:
    using LtpOf = std::function<std::optional<double>(int64_t token)>;    // raw feed units; nullopt = no price yet

    // `lots_in_fills`: true on a market whose fills are in LOTS (the US). `master` gives Kind / Divisor / Lot per token
    // (nullptr: every token uses price_div, Mult 1, no Kind so no expense).
    StrategyTotals(const MasterData* master, const Market& market, bool lots_in_fills, Registry* registry, LtpOf ltp_of,
                   int64_t pf_per_user = kPfPerUser);

    void onFill(const Fill& f);                                    // a new fill, or a repeat of one (replaces it)

    std::vector<StrategyTotal> totals() const;                     // every strategy that has fills, sorted by name

    // Recompute and hand each strategy whose (turnover, m2m) changed since the last call to guard.on_values. Returns how
    // many strategies were reported. The first call reports them all (Python listens with do_replay=True).
    int evaluate(Guard& guard);

private:
    struct Leg { int64_t buy_qty = 0, sell_qty = 0; double buy_val = 0, sell_val = 0; };
    using Key = std::tuple<int64_t, std::string, int64_t>;          // (wire pf, order, fill number)

    double div(int64_t token) const;
    double mult(int64_t token) const;
    void   apply(const Fill& f, int sign);                         // add (+1) or take back (-1) one fill
    std::string strategyOf(int64_t wire_pf) const;

    const MasterData*                         master_;
    double                                    price_div_;
    std::map<std::string, std::pair<double, double>> rates_;       // Kind text -> (buy, sell) per crore
    bool                                      lots_in_fills_;
    Registry*                                 registry_;
    LtpOf                                     ltp_of_;
    int64_t                                   per_user_;
    std::unordered_map<int64_t, std::string>  kind_;               // token -> "EQ" / "FUT" / "OPT"
    std::unordered_map<int64_t, double>       lot_;                // token -> lot size (options and futures, >= 1)

    mutable std::mutex                        mu_;
    std::map<Key, Fill>                       fills_;              // the latest copy of every fill
    std::map<std::pair<int64_t, int64_t>, Leg> legs_;              // (wire pf, token) -> its sums
    std::map<std::string, std::pair<std::optional<double>, std::optional<double>>> reported_;
};

}  // namespace algo
