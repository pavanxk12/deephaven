cmake_minimum_required(VERSION 3.20)
project(algod CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -march=native")
add_compile_options(-Wall -Wextra -Wno-unused-parameter)

option(ALGO_TSAN "Build with ThreadSanitizer" OFF)
if(ALGO_TSAN)
  add_compile_options(-fsanitize=thread -g)
  add_link_options(-fsanitize=thread)
endif()

find_package(SQLite3 REQUIRED)
find_package(PostgreSQL REQUIRED)

# core knows nothing of the others; data uses core (the import rules of the Python package, enforced by link deps).
# core now owns the SQL seam (sql.cpp) and the state store (statedb.cpp), so it links sqlite3 + libpq; PUBLIC so data
# (master.cpp) and the executables get them too.
add_library(algo_core STATIC core/ini.cpp core/tz.cpp core/market.cpp core/mirror_ring.cpp core/process_config.cpp
                             core/event_bus.cpp core/plugin.cpp core/app.cpp core/sql.cpp core/statedb.cpp
                             core/pfstate.cpp core/limits.cpp core/params.cpp)
target_include_directories(algo_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(algo_core PUBLIC SQLite::SQLite3 PostgreSQL::PostgreSQL)
if(UNIX AND NOT APPLE)
  target_link_libraries(algo_core PUBLIC rt pthread)
endif()

add_library(algo_data STATIC data/ltt_parser.cpp data/token_index.cpp data/candle_aggregator.cpp data/quote_table.cpp data/token_ids.cpp data/master.cpp
                             data/master_service.cpp)
target_link_libraries(algo_data PUBLIC algo_core)

# comms layer: the NATS service; links only core
add_library(algo_comms STATIC comms/nats_service.cpp)
target_link_libraries(algo_comms PUBLIC algo_core)

# strategy layer: registry/book/bridge/guard. registry+book link only core; bridge+guard also use comms (the send
# service), as the Python package's imports do.
add_library(algo_strategy STATIC strategy/registry.cpp strategy/book.cpp strategy/bridge.cpp strategy/guard.cpp strategy/totals.cpp strategy/algo_control.cpp)
target_link_libraries(algo_strategy PUBLIC algo_core algo_comms)

# host layer: the SDK's services answered for strategies (contracts, book, commands, quotes) and the strategy classes'
# lifecycle (strategy_host: algo_start / algo_stop ... by params.ini section, the strategies.py port)
add_library(algo_host STATIC host/contract_api.cpp host/strategy_host.cpp)
target_link_libraries(algo_host PUBLIC algo_data algo_strategy algo_comms ${CMAKE_DL_LIBS})

# the demo strategies of the class layer: one per base (IndiaStrategy, IndiaSelfClosing, UsStrategy)
add_library(LifecycleStrategies SHARED sdk/examples/Lifecycle/LifecycleStrategies.cpp)
target_include_directories(LifecycleStrategies PRIVATE sdk)
set_target_properties(LifecycleStrategies PROPERTIES CXX_STANDARD 17 CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)

add_executable(params_dump tools/params_dump.cpp)
target_link_libraries(params_dump PRIVATE algo_core)

add_executable(candles_replay tools/candles_replay.cpp)
target_link_libraries(candles_replay PRIVATE algo_data)

add_executable(master_dump tools/master_dump.cpp)
target_link_libraries(master_dump PRIVATE algo_data)

add_executable(master_build tools/master_build.cpp)
target_link_libraries(master_build PRIVATE algo_data)

enable_testing()
add_executable(test_core tests/test_core.cpp)
target_link_libraries(test_core PRIVATE algo_data algo_host algo_strategy algo_comms)
add_test(NAME test_core COMMAND test_core WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
add_executable(test_strategies tests/test_strategies.cpp)
target_link_libraries(test_strategies PRIVATE algo_host)
add_dependencies(test_strategies LifecycleStrategies)
add_test(NAME test_strategies COMMAND test_strategies $<TARGET_FILE:LifecycleStrategies> WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
add_test(NAME params_parity
         COMMAND python3 ${CMAKE_CURRENT_SOURCE_DIR}/tests/parity/params_parity.py --bin $<TARGET_FILE:params_dump>
         WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/..)
add_executable(test_feed tests/test_feed.cpp)
target_link_libraries(test_feed PRIVATE algo_data)
add_test(NAME test_feed COMMAND test_feed WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
add_test(NAME candles_parity
         COMMAND python3 ${CMAKE_CURRENT_SOURCE_DIR}/tests/parity/candles_parity.py --bin $<TARGET_FILE:candles_replay>
         WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/..)
add_test(NAME master_parity
         COMMAND python3 ${CMAKE_CURRENT_SOURCE_DIR}/tests/parity/master_parity.py --bin $<TARGET_FILE:master_dump>
         WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/..)
