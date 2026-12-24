// params.ini: one [section] per strategy plus the shared [engine], read exactly as algo/strategies.py load_params does.
//
//   File      configparser rules: keys keep their case; '#' / ';' start a comment LINE only (never inline); a value
//             continues on indented lines (joined with "\n"); "key = value" or "key: value"; a duplicate section or
//             key is an error.
//   Values    Python literals, as ast.literal-style _value_of reads them: None, True, False, ints (1_000 too), floats,
//             "strings" / 'strings', [lists], (tuples), {sets}, {"dicts": 1}, dict(a=1), unary +/-. Anything else (a
//             time like 09:20, a bare word, an expression) is kept as its text.
//   ENGINE    the [engine] section is merged under the strategy's own ENGINE dict (the strategy's keys win and come
//             first), exactly as merge_engine.
//
// A strategy reads the values through AlgoSettings (sdk/AlgoSDK.h): get("RSI_N") gives the value's text form
// (a string without its quotes, True/False, numbers as Python prints them, a list or tuple as "a,b,c" so that
// AlgoSettings::item() walks it), get("SIZING.ival_pct") reaches into a dict, and toParams("SUBSCRIBE") copies a dict
// into AlgoParams.
#pragma once
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace algo {

struct PyValue {
    enum class Kind : uint8_t { None, Bool, Int, Float, Str, List, Tuple, Set, Dict, Text };
    Kind                                          kind = Kind::None;
    bool                                          b = false;
    int64_t                                       i = 0;      // Int (Python ints are unbounded: a bigger one is kept as Text)
    double                                        f = 0;
    std::string                                   s;          // Str, Text
    std::vector<PyValue>                          items;      // List, Tuple, Set (Set in source order)
    std::vector<std::pair<PyValue, PyValue>>      dict;       // Dict, in source order (a repeated key: the last wins, first place kept)

    static PyValue none() { return {}; }
    static PyValue text(std::string t) { PyValue v; v.kind = Kind::Text; v.s = std::move(t); return v; }

    bool isScalar() const { return kind != Kind::List && kind != Kind::Tuple && kind != Kind::Set && kind != Kind::Dict; }
    // Python's repr(), for display and for the parity test ("{'a': 1, 'b': [1, 2.5]}").
    std::string repr() const;
    // The text a strategy reads through AlgoSettings::get (see the header comment).
    std::string text() const;
    const PyValue* member(const std::string& key) const;     // a Dict's value for a str key, or nullptr
};

// Parse one value as Python's ast would; false when it is not a literal (the caller keeps the text then).
bool parsePyLiteral(const std::string& source, PyValue& out);
// The value as load_params stores it: the literal, else its stripped text.
PyValue pyValueOf(const std::string& source);

class Params {
public:
    // Read [section] (and [engine]) from `path`. False with `error` set ("path: no section [x]; it has [...]").
    bool load(const std::string& path, const std::string& section, std::string& error);
    // The same from text (tests).
    bool loadText(const std::string& text, const std::string& name, const std::string& section, std::string& error);

    // algo_start(name, USER=4, ...): each value is parsed as a literal (else kept as text), added or replaced.
    void override(const std::string& key, const std::string& source);
    void set(const std::string& key, PyValue v);

    const PyValue* get(const std::string& key) const;          // "KEY" or "DICTKEY.member"
    bool           has(const std::string& key) const { return get(key) != nullptr; }
    const std::vector<std::pair<std::string, PyValue>>& items() const { return items_; }   // file order (+ ENGINE last if added)
    const std::string& path() const { return path_; }
    const std::string& section() const { return section_; }

    // Every section name of a params file, in order (algo_start() with no name lists what can be started).
    static bool sections(const std::string& path, std::vector<std::string>& out, std::string& error);

private:
    std::string                                    path_, section_;
    std::vector<std::pair<std::string, PyValue>>   items_;
};

// Where params.ini is, as params_path: $ALGO_PARAMS, the hint (a file or its folder), /app/scripts/strategies/,
// <repo>/examples/live/<market>/, the working directory. "" when none exists (`tried` lists them).
std::string findParams(const std::string& market, const std::string& hint, const std::string& repo_root, std::vector<std::string>* tried = nullptr);

}  // namespace algo
