#include "strategy/totals.h"

#include <cmath>

#include "core/market.h"
#include "data/master.h"
#include "strategy/guard.h"
#include "strategy/registry.h"

namespace algo {

StrategyTotals::StrategyTotals(const MasterData* master, const Market& market, bool lots_in_fills, Registry* registry,
                               LtpOf ltp_of, int64_t pf_per_user)
    : master_(master), price_div_(market.price_div), lots_in_fills_(lots_in_fills), registry_(registry),
      ltp_of_(std::move(ltp_of)), per_user_(pf_per_user) {
    for (const auto& [kind, e] : market.expense) rates_[kind] = {e.buy_per_crore, e.sell_per_crore};
    if (!master_) return;
    // symbols.kind_of_tokens: equities, then futures, then options (a later list wins, as the Python dict does)
    for (const auto& c : master_->eqs) kind_[c.token] = "EQ";
    for (const auto& c : master_->futs) kind_[c.token] = "FUT";
    for (const auto& c : master_->opt) kind_[c.token] = "OPT";
    // symbols.lots_of_tokens: options, then futures; only a usable lot (>= 1)
    for (const auto* list : {&master_->opt, &master_->futs})
        for (const auto& c : *list)
            if (std::isfinite(c.lot) && c.lot >= 1) lot_[c.token] = c.lot;
}

double StrategyTotals::div(int64_t token) const {
    if (master_)
        if (auto d = master_->divisorOf(token); d && *d != 0) return *d;
    return price_div_;
}

double StrategyTotals::mult(int64_t token) const {
    if (!lots_in_fills_) return 1.0;
    auto it = lot_.find(token);
    return it == lot_.end() ? 1.0 : it->second;
}

void StrategyTotals::apply(const Fill& f, int sign) {
    if (f.quantity <= 0 || (f.buy_sell != 1 && f.buy_sell != 2)) return;     // fill_quantity > 0; neither side adds nothing
    Leg& l = legs_[{f.pf, f.token}];
    const double val = static_cast<double>(f.quantity) * mult(f.token) * f.price / div(f.token);
    if (f.buy_sell == 1) { l.buy_qty += sign * f.quantity; l.buy_val += sign * val; }
    else                 { l.sell_qty += sign * f.quantity; l.sell_val += sign * val; }
}

void StrategyTotals::onFill(const Fill& f) {
    std::lock_guard<std::mutex> g(mu_);
    Key k{f.pf, f.order, f.fill_number};
    auto it = fills_.find(k);
    if (it != fills_.end()) { apply(it->second, -1); it->second = f; }      // the engine published it again: last copy wins
    else fills_.emplace(std::move(k), f);
    apply(f, +1);
}

std::string StrategyTotals::strategyOf(int64_t wire_pf) const {
    if (!registry_ || per_user_ <= 0) return {};
    auto rec = registry_->get(wire_pf / per_user_, wire_pf % per_user_);
    return rec ? rec->algo : std::string();
}

std::vector<StrategyTotal> StrategyTotals::totals() const {
    std::lock_guard<std::mutex> g(mu_);
    // per (Strategy, token) first, as the Python does, then per Strategy
    std::map<std::pair<std::string, int64_t>, Leg> per_token;
    for (const auto& [key, l] : legs_) {
        std::string s = strategyOf(key.first);
        if (s.empty()) continue;                                             // an untagged portfolio counts for nobody
        Leg& t = per_token[{s, key.second}];
        t.buy_qty += l.buy_qty; t.sell_qty += l.sell_qty; t.buy_val += l.buy_val; t.sell_val += l.sell_val;
    }
    std::map<std::string, StrategyTotal> out;
    for (const auto& [key, l] : per_token) {
        const auto& [s, token] = key;
        StrategyTotal& t = out[s];
        t.strategy = s;
        t.turnover += l.buy_val + l.sell_val;
        double expense = 0;
        if (!rates_.empty()) {
            auto k = kind_.find(token);
            if (k != kind_.end())
                if (auto r = rates_.find(k->second); r != rates_.end())
                    expense = l.buy_val * (r->second.first / 1.0e7) + l.sell_val * (r->second.second / 1.0e7);
        }
        t.expense += expense;
        const auto ltp = ltp_of_ ? ltp_of_(token) : std::nullopt;
        if (ltp) {
            const double gross = l.sell_val - l.buy_val + static_cast<double>(l.buy_qty - l.sell_qty) * mult(token) * (*ltp / div(token));
            t.gross_m2m = t.gross_m2m.value_or(0) + gross;
            t.m2m = t.m2m.value_or(0) + (gross - expense);
        }
    }
    std::vector<StrategyTotal> v;
    v.reserve(out.size());
    for (auto& [s, t] : out) v.push_back(std::move(t));
    return v;
}

int StrategyTotals::evaluate(Guard& guard) {
    int n = 0;
    for (const auto& t : totals()) {
        std::pair<std::optional<double>, std::optional<double>> now{t.turnover, t.m2m};
        {
            std::lock_guard<std::mutex> g(mu_);
            auto it = reported_.find(t.strategy);
            if (it != reported_.end() && it->second == now) continue;
            reported_[t.strategy] = now;
        }
        guard.on_values(t.strategy, now.first, now.second);                  // outside the lock: it may send commands
        ++n;
    }
    return n;
}

}  // namespace algo
