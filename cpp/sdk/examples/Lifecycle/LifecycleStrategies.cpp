// Three small strategies, one per base class of AlgoStrategies.h, to show (and test) the shared lifecycle:
//
//   demo_india  IndiaStrategy     a book portfolio per signal through assign() / activate(); the engine's plugin closes it,
//                                 so algo_stop squares up and unsubscribes the book (pause=False).
//   demo_self   IndiaSelfClosing  takes a book portfolio (assign) but subscribes it itself, leaves with a squareup, is seen flat
//                                 on the confirmed squareup, releaseAll() unsubscribes it.
//   demo_us     UsStrategy        "limit-order" exits: leave() arms an exit that pump() works for EXIT_PUMPS passes, then it
//                                 is flat; releaseRemaining() unsubscribes.
//
// Each enters once on the first closed bar of TOKEN while mayEnter() && inWindow(). params.ini keys: USER, STRATEGY, PF_START,
// TOKEN, PF_TOKEN, WINDOW_START / WINDOW_END, EXIT_AT, CLOSE_WAIT_S, EXIT_PUMPS, APPLY = {...}.
#include <map>
#include <string>
#include <vector>

#include "AlgoStrategies.h"

using namespace algo_sdk;

namespace {

// ---- India, plugin-managed ------------------------------------------------------------------------------------------
class DemoIndia final : public IndiaStrategy {
public:
    void build() override {
        token_ = static_cast<int32_t>(P().getInt("TOKEN"));
        pf_token_ = static_cast<int32_t>(P().getInt("PF_TOKEN"));
        track(&token_, 1);
        P().toParams("APPLY", apply_);
        count("built");
    }
    void onBars(const AlgoBarBatch& b) override {
        for (uint32_t k = 0; k < b.count; ++k) {
            if (b.bars[k].token != token_ || entered_) continue;
            if (!mayEnter() || !inWindow()) { count("skipped: paused / window"); continue; }
            AlgoAssignment a;
            if (assign(token_, pf_token_, "DEMO", 0, a) != AlgoStatus::OK) { count("skipped: no portfolio"); continue; }
            if (activate(a, AlgoLeg::CALL, apply_) > 0) { entered_ = true; pf_ = a.pf; count("entered"); }
        }
    }
    void positions(std::vector<Key>& out) const override { if (entered_) out.push_back(token_); }
    void leave(Key, const char*) override { if (pf_) squareup(pf_); entered_ = false; }
    std::string label(Key) const override { return "DEMO"; }
    bool positionInfo(Key, PfLine& l) const override { l.pf = pf_; l.qty = 1; l.state = "CALL"; return true; }

private:
    int32_t    token_ = 0, pf_token_ = 0, pf_ = 0;
    bool       entered_ = false;
    AlgoParams apply_{};
};

// ---- India, self-closing ----------------------------------------------------------------------------------------------
class DemoSelf final : public IndiaSelfClosing {
public:
    void build() override {
        token_ = static_cast<int32_t>(P().getInt("TOKEN"));
        pf_token_ = static_cast<int32_t>(P().getInt("PF_TOKEN"));
        onTeardown([this] { count("torn down"); });
    }
    void onBars(const AlgoBarBatch& b) override {
        for (uint32_t k = 0; k < b.count; ++k) {
            if (b.bars[k].token != token_ || pf_ || !mayEnter() || !inWindow() || !sending()) continue;
            AlgoAssignment a;
            if (assign(token_, pf_token_, "DEMO", 0, a) != AlgoStatus::OK) continue;
            pf_ = a.pf;
            AlgoParams p{};
            p.setStr("strategyname", "Churning");
            subscribe(pf_, pf_token_, p);
            open_ = subscribed_ = true;
            count("entered");
        }
    }
    void onPfState(const AlgoPfState& s) override {
        if (s.pf == pf_ && s.squared && closing_) { open_ = false; closing_ = false; count("seen flat"); }
    }
    void positions(std::vector<Key>& out) const override { if (open_) out.push_back(token_); }
    void leave(Key, const char*) override { if (pf_ && !closing_) { closing_ = true; squareup(pf_); } }
    void drop(Key) override { open_ = false; count("dropped"); }
    void releaseAll() override { if (subscribed_) { subscribed_ = false; unsubscribe(pf_, pf_token_); count("released"); } }
    std::string label(Key) const override { return "DEMO"; }

private:
    int32_t token_ = 0, pf_token_ = 0, pf_ = 0;
    bool    open_ = false, closing_ = false, subscribed_ = false;
};

// ---- US, its own limit-order exits ------------------------------------------------------------------------------------
class DemoUs final : public UsStrategy {
public:
    void build() override {
        token_ = static_cast<int32_t>(P().getInt("TOKEN"));
        pf_token_ = static_cast<int32_t>(P().getInt("PF_TOKEN"));
        pumps_needed_ = static_cast<int>(P().getInt("EXIT_PUMPS", 2));
    }
    void onBars(const AlgoBarBatch& b) override {
        for (uint32_t k = 0; k < b.count; ++k) {
            if (b.bars[k].token != token_ || pf_ || !mayEnter() || !inWindow() || !sending()) continue;
            pf_ = newPf("DEMO");
            if (!pf_) continue;
            subscribe(pf_, pf_token_, AlgoParams{});
            open_ = true;
            count("entered");
        }
    }
    void positions(std::vector<Key>& out) const override { if (open_) out.push_back(token_); }
    void leave(Key, const char* why) override { if (open_ && !exiting_) { exiting_ = true; pumps_ = 0; why_ = why; count(std::string("exit armed: ") + why); } }
    size_t pendingExits() const override { return exiting_ ? 1 : 0; }
    void pump() override {
        if (!exiting_) return;
        if (++pumps_ >= pumps_needed_) { exiting_ = false; open_ = false; count("exit filled"); }
    }
    void releaseRemaining() override { if (pf_) { unsubscribe(pf_, pf_token_); count("released"); } }
    void orders(std::vector<std::string>& lines) const override { if (exiting_) lines.push_back("DEMO exit (" + why_ + ")"); }
    std::string label(Key) const override { return "DEMO"; }
    std::string headline() const override { return "pumps " + std::to_string(pumps_); }

private:
    int32_t     token_ = 0, pf_token_ = 0, pf_ = 0;
    bool        open_ = false, exiting_ = false;
    int         pumps_ = 0, pumps_needed_ = 2;
    std::string why_;
};

}  // namespace

ALGO_STRATEGIES(ALGO_CLASS(DemoIndia, "demo_india", "india"),
                ALGO_CLASS(DemoSelf, "demo_self", "india"),
                ALGO_CLASS(DemoUs, "demo_us", "us"))
