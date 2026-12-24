# Local build without cmake:  make -C cpp test   (CMakeLists.txt is the build for the Linux servers)
CXX      ?= clang++
CXXFLAGS ?= -std=c++20 -O2 -Wall -Wextra -Wno-unused-parameter -pthread
INC      := -I.
B        := build

CORE := core/ini.cpp core/tz.cpp core/market.cpp core/mirror_ring.cpp core/process_config.cpp core/event_bus.cpp core/plugin.cpp core/app.cpp core/sql.cpp core/statedb.cpp core/pfstate.cpp core/limits.cpp core/params.cpp
DATA := data/ltt_parser.cpp data/token_index.cpp data/candle_aggregator.cpp data/quote_table.cpp data/token_ids.cpp data/master.cpp data/master_service.cpp
# the feed path (adapter -> token index -> quote table -> candles) needs no Postgres / SQLite: builds anywhere
FEED := core/tz.cpp data/ltt_parser.cpp data/token_index.cpp data/token_ids.cpp data/candle_aggregator.cpp data/quote_table.cpp
COMMS := comms/nats_service.cpp
HOST := host/contract_api.cpp
STRATEGY := strategy/registry.cpp strategy/book.cpp strategy/bridge.cpp strategy/guard.cpp strategy/totals.cpp strategy/algo_control.cpp
# libpq's header lives under a "postgresql" subdir on Debian/Ubuntu (/usr/include/postgresql/libpq-fe.h), not on the
# plain include path; sqlite3.h usually is on the plain path already, so only the extra -I is needed here.
# macOS: Homebrew's keg-only libpq (brew install libpq) is found automatically when present.
PG_PREFIX   := $(shell brew --prefix libpq 2>/dev/null)
MASTER_INC  := -I/usr/include/postgresql -I/usr/local/include/postgresql $(if $(PG_PREFIX),-I$(PG_PREFIX)/include)
MASTER_LIBS := $(if $(PG_PREFIX),-L$(PG_PREFIX)/lib) -lsqlite3 -lpq

.PHONY: all test test-feed test-strategies parity master-parity params-parity tsan tsan-feed sdk sdk-test sdk-check clean
all: $(B)/test_core $(B)/test_feed $(B)/test_strategies $(B)/candles_replay $(B)/master_dump $(B)/master_build $(B)/params_dump sdk

# strategy plugins: C++17, hidden visibility, no algod code linked (the SDK's build rules)
SO_FLAGS := -std=c++17 -O3 -fPIC -fvisibility=hidden -fvisibility-inlines-hidden -Wall -Wextra -Wno-unused-parameter -shared -Isdk
sdk: $(B)/libNiftySmaCross.so $(B)/libBasketRsiSingle.so $(B)/libLifecycleStrategies.so $(B)/mock_host

$(B)/libNiftySmaCross.so: sdk/examples/NiftySmaCross/NiftySmaCross.cpp sdk/AlgoSDK.h sdk/AlgoUtil.h | $(B)
	$(CXX) $(SO_FLAGS) $< -o $@

$(B)/libBasketRsiSingle.so: sdk/examples/BasketRsiSingle/BasketRsiSingle.cpp sdk/AlgoSDK.h sdk/AlgoUtil.h | $(B)
	$(CXX) $(SO_FLAGS) $< -o $@

$(B)/libLifecycleStrategies.so: sdk/examples/Lifecycle/LifecycleStrategies.cpp sdk/AlgoSDK.h sdk/AlgoStrategies.h | $(B)
	$(CXX) $(SO_FLAGS) $< -o $@

$(B)/mock_host: sdk/tests/mock_host.cpp core/ini.cpp sdk/AlgoSDK.h | $(B)
	$(CXX) $(CXXFLAGS) $(INC) -Isdk core/ini.cpp sdk/tests/mock_host.cpp -o $@

sdk-test: sdk sdk-check
	./$(B)/mock_host $(B)/libNiftySmaCross.so sdk/examples/NiftySmaCross/nifty_sma.ini

# every strategy .so: exactly the three factory exports, and no writable global data (all state must be per instance)
sdk-check: $(B)/libNiftySmaCross.so $(B)/libBasketRsiSingle.so $(B)/libLifecycleStrategies.so
	./tools/check_plugin.sh $^

$(B):
	mkdir -p $(B)

$(B)/test_core: $(CORE) $(DATA) $(HOST) $(STRATEGY) $(COMMS) tests/test_core.cpp $(wildcard core/*.h data/*.h host/*.h strategy/*.h comms/*.h sdk/*.h) | $(B)
	$(CXX) $(CXXFLAGS) $(INC) $(MASTER_INC) $(CORE) $(DATA) $(HOST) $(STRATEGY) $(COMMS) tests/test_core.cpp $(MASTER_LIBS) -o $@

# the strategy class layer end to end: the host + the demo plugin (sdk/examples/Lifecycle)
$(B)/test_strategies: $(CORE) $(DATA) $(HOST) host/strategy_host.cpp $(STRATEGY) $(COMMS) tests/test_strategies.cpp $(wildcard core/*.h host/*.h strategy/*.h comms/*.h sdk/*.h) $(B)/libLifecycleStrategies.so | $(B)
	$(CXX) $(CXXFLAGS) $(INC) $(MASTER_INC) $(CORE) $(DATA) $(HOST) host/strategy_host.cpp $(STRATEGY) $(COMMS) tests/test_strategies.cpp $(MASTER_LIBS) -ldl -o $@

$(B)/test_strategies_tsan: $(CORE) $(DATA) $(HOST) host/strategy_host.cpp $(STRATEGY) $(COMMS) tests/test_strategies.cpp $(B)/libLifecycleStrategies.so | $(B)
	$(CXX) -std=c++20 -O1 -g -pthread -fsanitize=thread $(INC) $(MASTER_INC) $(CORE) $(DATA) $(HOST) host/strategy_host.cpp $(STRATEGY) $(COMMS) tests/test_strategies.cpp $(MASTER_LIBS) -ldl -o $@

test-strategies: $(B)/test_strategies
	./$(B)/test_strategies

$(B)/candles_replay: $(FEED) tools/candles_replay.cpp $(wildcard core/*.h data/*.h) | $(B)
	$(CXX) $(CXXFLAGS) $(INC) $(FEED) tools/candles_replay.cpp -o $@

$(B)/test_feed: $(FEED) tests/test_feed.cpp $(wildcard core/*.h data/*.h) | $(B)
	$(CXX) $(CXXFLAGS) $(INC) $(FEED) tests/test_feed.cpp -o $@

$(B)/test_feed_tsan: $(FEED) tests/test_feed.cpp | $(B)
	$(CXX) -std=c++20 -O1 -g -pthread -fsanitize=thread $(INC) $(FEED) tests/test_feed.cpp -o $@

$(B)/master_dump: $(CORE) $(DATA) tools/master_dump.cpp $(wildcard core/*.h data/*.h) | $(B)
	$(CXX) $(CXXFLAGS) $(INC) $(MASTER_INC) $(CORE) $(DATA) tools/master_dump.cpp $(MASTER_LIBS) -o $@

$(B)/params_dump: core/params.cpp core/params.h tools/params_dump.cpp | $(B)
	$(CXX) $(CXXFLAGS) $(INC) core/params.cpp tools/params_dump.cpp -o $@

$(B)/master_build: $(CORE) $(DATA) tools/master_build.cpp $(wildcard core/*.h data/*.h) | $(B)
	$(CXX) $(CXXFLAGS) $(INC) $(MASTER_INC) $(CORE) $(DATA) tools/master_build.cpp $(MASTER_LIBS) -o $@

$(B)/test_core_tsan: $(CORE) $(DATA) $(HOST) $(STRATEGY) $(COMMS) tests/test_core.cpp | $(B)
	$(CXX) -std=c++20 -O1 -g -pthread -fsanitize=thread $(INC) $(MASTER_INC) $(CORE) $(DATA) $(HOST) $(STRATEGY) $(COMMS) tests/test_core.cpp $(MASTER_LIBS) -o $@

test: $(B)/test_core $(B)/test_feed $(B)/test_strategies
	./$(B)/test_core
	./$(B)/test_feed
	./$(B)/test_strategies

test-feed: $(B)/test_feed
	./$(B)/test_feed

tsan-feed: $(B)/test_feed_tsan
	./$(B)/test_feed_tsan

parity: $(B)/candles_replay
	cd .. && python3 cpp/tests/parity/candles_parity.py --bin cpp/$(B)/candles_replay

master-parity: $(B)/master_dump
	cd .. && python3 cpp/tests/parity/master_parity.py --bin cpp/$(B)/master_dump

params-parity: $(B)/params_dump
	cd .. && python3 cpp/tests/parity/params_parity.py --bin cpp/$(B)/params_dump

tsan: $(B)/test_core_tsan
	./$(B)/test_core_tsan

clean:
	rm -rf $(B)
