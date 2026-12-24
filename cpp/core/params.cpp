#include "core/params.h"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <climits>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <set>
#include <sstream>
#include <sys/stat.h>

namespace algo {

// =====================================================================================================================
// PyValue
// =====================================================================================================================
namespace {

std::string floatRepr(double d) {                              // Python's repr(float): the shortest text that reads back
    if (std::isnan(d)) return "nan";
    if (std::isinf(d)) return d > 0 ? "inf" : "-inf";
    char buf[40];
    int prec = 1;
    for (; prec <= 17; ++prec) {
        std::snprintf(buf, sizeof buf, "%.*e", prec - 1, d);
        if (std::strtod(buf, nullptr) == d) break;
    }
    // buf = "-d.ddde+XX": split digits and exponent
    std::string s(buf);
    const bool neg = s[0] == '-';
    if (neg) s.erase(0, 1);
    const size_t e = s.find('e');
    std::string digits = s.substr(0, e);
    const int exp = std::atoi(s.c_str() + e + 1);
    digits.erase(std::remove(digits.begin(), digits.end(), '.'), digits.end());
    while (digits.size() > 1 && digits.back() == '0') digits.pop_back();
    std::string out;
    if (exp < -4 || exp >= 16) {                              // scientific, as repr: 1e-05, 1.5e+16
        out = digits.substr(0, 1);
        if (digits.size() > 1) out += "." + digits.substr(1);
        char eb[16];
        std::snprintf(eb, sizeof eb, "e%c%02d", exp < 0 ? '-' : '+', exp < 0 ? -exp : exp);
        out += eb;
    } else if (exp < 0) {
        out = "0." + std::string(static_cast<size_t>(-exp - 1), '0') + digits;
    } else {
        const size_t intlen = static_cast<size_t>(exp) + 1;
        if (digits.size() <= intlen) out = digits + std::string(intlen - digits.size(), '0') + ".0";
        else out = digits.substr(0, intlen) + "." + digits.substr(intlen);
    }
    return neg ? "-" + out : out;
}

std::string strRepr(const std::string& s) {                    // repr(str): single quotes unless the text has one and no "
    const bool dq = s.find('\'') != std::string::npos && s.find('"') == std::string::npos;
    const char q = dq ? '"' : '\'';
    std::string out(1, q);
    for (unsigned char c : s) {
        if (c == '\\') out += "\\\\";
        else if (c == static_cast<unsigned char>(q)) { out += '\\'; out += q; }
        else if (c == '\n') out += "\\n";
        else if (c == '\r') out += "\\r";
        else if (c == '\t') out += "\\t";
        else if (c < 0x20 || c == 0x7f) { char b[8]; std::snprintf(b, sizeof b, "\\x%02x", c); out += b; }
        else out += static_cast<char>(c);
    }
    return out + q;
}

bool numeric(const PyValue& v, double& d) {
    switch (v.kind) {
        case PyValue::Kind::Bool: d = v.b ? 1 : 0; return true;
        case PyValue::Kind::Int: d = static_cast<double>(v.i); return true;
        case PyValue::Kind::Float: d = v.f; return true;
        default: return false;
    }
}

bool sameKey(const PyValue& a, const PyValue& b) {            // dict key equality, as Python (1 == 1.0 == True)
    double x, y;
    if (numeric(a, x) && numeric(b, y)) return x == y;
    if (a.kind != b.kind) return false;
    switch (a.kind) {
        case PyValue::Kind::None: return true;
        case PyValue::Kind::Str: case PyValue::Kind::Text: return a.s == b.s;
        case PyValue::Kind::Tuple:
            if (a.items.size() != b.items.size()) return false;
            for (size_t i = 0; i < a.items.size(); ++i) if (!sameKey(a.items[i], b.items[i])) return false;
            return true;
        default: return false;                                // lists / dicts / sets are not hashable in Python
    }
}

}  // namespace

std::string PyValue::repr() const {
    switch (kind) {
        case Kind::None: return "None";
        case Kind::Bool: return b ? "True" : "False";
        case Kind::Int: return std::to_string(i);
        case Kind::Float: return floatRepr(f);
        case Kind::Str: return strRepr(s);
        case Kind::Text: return strRepr(s);
        case Kind::List: case Kind::Tuple: case Kind::Set: {
            if (kind == Kind::Set && items.empty()) return "set()";
            std::string o(1, kind == Kind::List ? '[' : kind == Kind::Tuple ? '(' : '{');
            for (size_t k = 0; k < items.size(); ++k) { if (k) o += ", "; o += items[k].repr(); }
            if (kind == Kind::Tuple && items.size() == 1) o += ",";
            return o + (kind == Kind::List ? ']' : kind == Kind::Tuple ? ')' : '}');
        }
        case Kind::Dict: {
            std::string o = "{";
            for (size_t k = 0; k < dict.size(); ++k) { if (k) o += ", "; o += dict[k].first.repr() + ": " + dict[k].second.repr(); }
            return o + "}";
        }
    }
    return {};
}

std::string PyValue::text() const {
    switch (kind) {
        case Kind::None: return "";
        case Kind::Str: case Kind::Text: return s;
        case Kind::List: case Kind::Tuple: case Kind::Set: {
            std::string o;
            for (size_t k = 0; k < items.size(); ++k) { if (k) o += ","; o += items[k].isScalar() ? items[k].text() : items[k].repr(); }
            return o;
        }
        default: return repr();
    }
}

const PyValue* PyValue::member(const std::string& key) const {
    if (kind != Kind::Dict) return nullptr;
    for (const auto& [k, v] : dict) if (k.kind == Kind::Str && k.s == key) return &v;
    return nullptr;
}

// =====================================================================================================================
// The literal parser: the expressions ast.parse(mode="eval") gives that _value_of accepts
// =====================================================================================================================
namespace {

class Lit {
public:
    explicit Lit(const std::string& s) : s_(s) {}

    bool parse(PyValue& out) {
        try {
            out = exprList(true);
            ws();
            return p_ == s_.size() && !min_abs_;
        } catch (const Fail&) {
            return false;
        }
    }

private:
    struct Fail {};
    [[noreturn]] static void fail() { throw Fail{}; }

    // whitespace: newlines only inside brackets; '#' comments to the end of the line; backslash-newline joins lines
    void ws() {
        for (;;) {
            if (p_ >= s_.size()) return;
            const char c = s_[p_];
            if (c == ' ' || c == '\t' || c == '\f') { ++p_; continue; }
            if (c == '\\' && p_ + 1 < s_.size() && (s_[p_ + 1] == '\n' || s_[p_ + 1] == '\r')) {
                p_ += 2; if (p_ < s_.size() && s_[p_ - 1] == '\r' && s_[p_] == '\n') ++p_; continue;
            }
            if (c == '#') { while (p_ < s_.size() && s_[p_] != '\n') ++p_; continue; }
            if (c == '\n' || c == '\r') { if (depth_ == 0) return; ++p_; continue; }
            return;
        }
    }
    bool peek(char c) { ws(); return p_ < s_.size() && s_[p_] == c; }
    bool eat(char c) { if (peek(c)) { ++p_; return true; } return false; }
    void need(char c) { if (!eat(c)) fail(); }

    // a,b,c (a tuple when there is a comma) -- the top level and the inside of ( )
    PyValue exprList(bool top) {
        PyValue first = unary();
        if (!peek(',')) return first;
        PyValue t; t.kind = PyValue::Kind::Tuple; t.items.push_back(std::move(first));
        while (eat(',')) {
            ws();
            if (p_ >= s_.size() || (!top && peek(')'))) break;            // a trailing comma
            if (top && (s_[p_] == '\n' || s_[p_] == '\r')) break;
            t.items.push_back(unary());
        }
        return t;
    }

    PyValue unary() {
        ws();
        if (p_ < s_.size() && (s_[p_] == '-' || s_[p_] == '+')) {
            const bool neg = s_[p_++] == '-';
            under_minus_ = neg;
            PyValue v = unary();
            if (min_abs_) {                                                  // 2**63 straight under this sign
                min_abs_ = false;
                if (!neg) fail();
                return v;                                                    // already INT64_MIN
            }
            if (v.kind == PyValue::Kind::Bool) { v.kind = PyValue::Kind::Int; v.i = v.b ? 1 : 0; }   // +True == 1
            if (v.kind == PyValue::Kind::Int) { if (neg) { if (v.i == INT64_MIN) fail(); v.i = -v.i; } }
            else if (v.kind == PyValue::Kind::Float) { if (neg) v.f = -v.f; }
            else fail();                                                     // -"a", -[1]: TypeError in Python -> text
            return v;
        }
        return primary();
    }

    static bool idStart(char c) { return std::isalpha(static_cast<unsigned char>(c)) || c == '_'; }
    static bool idChar(char c) { return std::isalnum(static_cast<unsigned char>(c)) || c == '_'; }

    PyValue primary() {
        if (min_abs_) fail();                                                // 2**63 not directly under a minus
        const bool um = under_minus_;
        under_minus_ = false;
        ws();
        if (p_ >= s_.size()) fail();
        const char c = s_[p_];
        if (std::isdigit(static_cast<unsigned char>(c)) || (c == '.' && p_ + 1 < s_.size() && std::isdigit(static_cast<unsigned char>(s_[p_ + 1])))) {
            PyValue n = number();
            if (min_abs_ && !um) fail();
            return n;
        }
        if (c == '[') {
            ++p_; ++depth_;
            PyValue v; v.kind = PyValue::Kind::List;
            while (!eat(']')) {
                v.items.push_back(unary());
                if (!eat(',')) { need(']'); break; }
            }
            --depth_;
            return v;
        }
        if (c == '(') {
            ++p_; ++depth_;
            if (eat(')')) { --depth_; PyValue t; t.kind = PyValue::Kind::Tuple; return t; }
            PyValue v = exprList(false);
            need(')');
            --depth_;
            return v;
        }
        if (c == '{') {
            ++p_; ++depth_;
            PyValue v; v.kind = PyValue::Kind::Dict;
            if (eat('}')) { --depth_; return v; }
            if (peek('*')) fail();                                           // {**x}
            PyValue first = unary();
            if (eat(':')) {
                putKey(v, std::move(first), unary());
                while (eat(',')) {
                    if (peek('}')) break;
                    if (peek('*')) fail();
                    PyValue k = unary();
                    need(':');
                    putKey(v, std::move(k), unary());
                }
                need('}');
            } else {
                v.kind = PyValue::Kind::Set;
                addSet(v, std::move(first));
                while (eat(',')) { if (peek('}')) break; addSet(v, unary()); }
                need('}');
            }
            --depth_;
            return v;
        }
        if (c == '"' || c == '\'' ) return strings("");
        if (idStart(c)) {
            size_t q = p_;
            while (q < s_.size() && idChar(s_[q])) ++q;
            const std::string id = s_.substr(p_, q - p_);
            // a string prefix directly followed by a quote
            if (q < s_.size() && (s_[q] == '"' || s_[q] == '\'') && id.size() <= 2) {
                std::string low; for (char ch : id) low += static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
                if (low == "r" || low == "u") { p_ = q; return strings(low); }
                fail();                                                      // b"" (bytes), f"" (not a literal), rb ...
            }
            p_ = q;
            if (id == "True") { PyValue v; v.kind = PyValue::Kind::Bool; v.b = true; return v; }
            if (id == "False") { PyValue v; v.kind = PyValue::Kind::Bool; v.b = false; return v; }
            if (id == "None") return PyValue::none();
            if (id == "dict" && peek('(')) return dictCall();
            fail();                                                          // a name: not a literal
        }
        fail();
    }

    void putKey(PyValue& d, PyValue k, PyValue v) {
        if (!k.isScalar() && k.kind != PyValue::Kind::Tuple) fail();         // unhashable: TypeError -> text
        for (auto& [ek, ev] : d.dict) if (sameKey(ek, k)) { ev = std::move(v); return; }
        d.dict.emplace_back(std::move(k), std::move(v));
    }
    void addSet(PyValue& s, PyValue v) {
        if (!v.isScalar() && v.kind != PyValue::Kind::Tuple) fail();
        for (auto& e : s.items) if (sameKey(e, v)) return;
        s.items.push_back(std::move(v));
    }

    PyValue dictCall() {                                                     // dict(a=1, b=2): keywords only
        need('('); ++depth_;
        PyValue v; v.kind = PyValue::Kind::Dict;
        while (!eat(')')) {
            ws();
            size_t q = p_;
            if (q >= s_.size() || !idStart(s_[q])) fail();
            while (q < s_.size() && idChar(s_[q])) ++q;
            std::string key = s_.substr(p_, q - p_);
            p_ = q;
            if (!eat('=') || (p_ < s_.size() && s_[p_] == '=')) fail();      // a positional argument or ==
            PyValue k; k.kind = PyValue::Kind::Str; k.s = key;
            putKey(v, std::move(k), unary());                                // a repeated keyword: the last one wins

            if (!eat(',')) { need(')'); break; }
        }
        --depth_;
        return v;
    }

    PyValue number() {
        size_t q = p_;
        auto digits = [&](auto ok) {                                          // digits with single underscores between them
            const size_t a = q;
            while (q < s_.size() && (ok(s_[q]) || (s_[q] == '_' && q > a && q + 1 < s_.size() && ok(s_[q + 1])))) ++q;
            return q > a;
        };
        auto dec = [](char ch) { return std::isdigit(static_cast<unsigned char>(ch)) != 0; };
        PyValue v;
        if (s_[q] == '0' && q + 1 < s_.size() && std::strchr("xXoObB", s_[q + 1])) {
            const char r = static_cast<char>(std::tolower(static_cast<unsigned char>(s_[q + 1])));
            q += 2;
            if (q < s_.size() && s_[q] == '_') ++q;
            const size_t a = q;
            auto ok = [r](char ch) {
                if (r == 'x') return std::isxdigit(static_cast<unsigned char>(ch)) != 0;
                if (r == 'o') return ch >= '0' && ch <= '7';
                return ch == '0' || ch == '1';
            };
            if (!digits(ok)) fail();
            std::string t;
            for (size_t k = a; k < q; ++k) if (s_[k] != '_') t += s_[k];
            errno = 0;
            const unsigned long long u = std::strtoull(t.c_str(), nullptr, r == 'x' ? 16 : r == 'o' ? 8 : 2);
            if (errno == ERANGE || u > static_cast<unsigned long long>(INT64_MAX)) fail();
            v.kind = PyValue::Kind::Int; v.i = static_cast<int64_t>(u);
        } else {
            const size_t a = q;
            bool is_float = false;
            if (s_[q] != '.') digits(dec);
            const size_t int_end = q;
            if (q < s_.size() && s_[q] == '.') { is_float = true; ++q; if (q < s_.size() && dec(s_[q])) digits(dec); }
            if (q < s_.size() && (s_[q] == 'e' || s_[q] == 'E')) {
                size_t e = q + 1;
                if (e < s_.size() && (s_[e] == '+' || s_[e] == '-')) ++e;
                if (e < s_.size() && dec(s_[e])) { q = e; digits(dec); is_float = true; }
                else fail();
            }
            std::string t;
            for (size_t k = a; k < q; ++k) if (s_[k] != '_') t += s_[k];
            if (q < s_.size() && (s_[q] == 'j' || s_[q] == 'J')) fail();    // complex
            if (is_float) {
                v.kind = PyValue::Kind::Float; v.f = std::strtod(t.c_str(), nullptr);
            } else {
                // a decimal int with a leading zero must be all zeros (09 is a SyntaxError)
                if (t.size() > 1 && t[0] == '0' && t.find_first_not_of('0') != std::string::npos) fail();
                (void)int_end;
                errno = 0;
                const long long n = std::strtoll(t.c_str(), nullptr, 10);
                if (errno == ERANGE) {
                    if (t != "9223372036854775808") fail();                  // a bigger int: kept as text here
                    v.kind = PyValue::Kind::Int; v.i = INT64_MIN; min_abs_ = true;   // valid only as -9223372036854775808
                } else {
                    v.kind = PyValue::Kind::Int; v.i = n;
                }
            }
        }
        if (q < s_.size() && idChar(s_[q])) fail();                           // 1abc, 09:20 is caught by the trailing ':'
        p_ = q;
        return v;
    }

    // one or more adjacent string literals ("a" "b" is "ab")
    PyValue strings(std::string prefix) {
        PyValue v; v.kind = PyValue::Kind::Str;
        for (bool firstOne = true;; firstOne = false) {
            if (!firstOne) {
                ws();
                if (p_ >= s_.size()) break;
                size_t q = p_;
                std::string pre;
                while (q < s_.size() && idChar(s_[q]) && q - p_ < 2) pre += static_cast<char>(std::tolower(static_cast<unsigned char>(s_[q++])));
                if (q >= s_.size() || (s_[q] != '"' && s_[q] != '\'')) break;
                if (!pre.empty() && pre != "r" && pre != "u") fail();
                p_ = q; prefix = pre;
            }
            v.s += one(prefix == "r");
        }
        return v;
    }

    std::string one(bool raw) {
        const char q = s_[p_];
        const bool triple = p_ + 2 < s_.size() && s_[p_ + 1] == q && s_[p_ + 2] == q;
        p_ += triple ? 3 : 1;
        std::string out;
        for (;;) {
            if (p_ >= s_.size()) fail();
            const char c = s_[p_];
            if (c == q) {
                if (!triple) { ++p_; return out; }
                if (p_ + 2 < s_.size() + 0 && s_[p_ + 1] == q && s_[p_ + 2] == q) { p_ += 3; return out; }
                out += c; ++p_; continue;
            }
            if ((c == '\n' || c == '\r') && !triple) fail();
            if (c != '\\') { out += c; ++p_; continue; }
            if (p_ + 1 >= s_.size()) fail();
            const char e = s_[p_ + 1];
            if (raw) { out += '\\'; out += e; p_ += 2; continue; }
            p_ += 2;
            switch (e) {
                case '\n': break;
                case '\\': out += '\\'; break;
                case '\'': out += '\''; break;
                case '"': out += '"'; break;
                case 'a': out += '\a'; break;
                case 'b': out += '\b'; break;
                case 'f': out += '\f'; break;
                case 'n': out += '\n'; break;
                case 'r': out += '\r'; break;
                case 't': out += '\t'; break;
                case 'v': out += '\v'; break;
                case 'x': case 'u': case 'U': {
                    const size_t n = e == 'x' ? 2 : e == 'u' ? 4 : 8;
                    if (p_ + n > s_.size()) fail();
                    uint32_t cp = 0;
                    for (size_t k = 0; k < n; ++k) {
                        const char h = s_[p_ + k];
                        if (!std::isxdigit(static_cast<unsigned char>(h))) fail();
                        cp = cp * 16 + static_cast<uint32_t>(std::isdigit(static_cast<unsigned char>(h)) ? h - '0' : (std::tolower(static_cast<unsigned char>(h)) - 'a' + 10));
                    }
                    p_ += n;
                    utf8(out, cp);
                    break;
                }
                case 'N': fail();
                default:
                    if (e >= '0' && e <= '7') {
                        uint32_t cp = static_cast<uint32_t>(e - '0');
                        for (int k = 0; k < 2 && p_ < s_.size() && s_[p_] >= '0' && s_[p_] <= '7'; ++k) cp = cp * 8 + static_cast<uint32_t>(s_[p_++] - '0');
                        utf8(out, cp);
                    } else {
                        out += '\\'; out += e;                                // an unknown escape is kept as written
                    }
            }
        }
    }

    static void utf8(std::string& o, uint32_t cp) {
        if (cp < 0x80) o += static_cast<char>(cp);
        else if (cp < 0x800) { o += static_cast<char>(0xC0 | (cp >> 6)); o += static_cast<char>(0x80 | (cp & 0x3F)); }
        else if (cp < 0x10000) { o += static_cast<char>(0xE0 | (cp >> 12)); o += static_cast<char>(0x80 | ((cp >> 6) & 0x3F)); o += static_cast<char>(0x80 | (cp & 0x3F)); }
        else if (cp < 0x110000) { o += static_cast<char>(0xF0 | (cp >> 18)); o += static_cast<char>(0x80 | ((cp >> 12) & 0x3F)); o += static_cast<char>(0x80 | ((cp >> 6) & 0x3F)); o += static_cast<char>(0x80 | (cp & 0x3F)); }
        else fail();
    }

    const std::string& s_;
    size_t             p_ = 0;
    int                depth_ = 0;
    bool               min_abs_ = false;      // the last number was 9223372036854775808 (only valid as -2**63)
    bool               under_minus_ = false;  // the number being read sits straight under a unary minus
};

std::string strip(const std::string& s) {                      // Python str.strip(): whitespace both ends
    const char* ws = " \t\r\n\f\v";
    const size_t a = s.find_first_not_of(ws);
    if (a == std::string::npos) return {};
    return s.substr(a, s.find_last_not_of(ws) - a + 1);
}

}  // namespace

bool parsePyLiteral(const std::string& source, PyValue& out) {
    const std::string t = strip(source);
    if (t.empty()) return false;
    Lit p(t);
    return p.parse(out);
}

PyValue pyValueOf(const std::string& source) {
    PyValue v;
    if (parsePyLiteral(source, v)) return v;
    return PyValue::text(strip(source));
}

// =====================================================================================================================
// The file: configparser (inline_comment_prefixes=None, interpolation=None, optionxform=str, strict)
// =====================================================================================================================
namespace {

struct Section { std::vector<std::pair<std::string, std::vector<std::string>>> opts; };

bool readConfig(const std::string& text, const std::string& name, std::vector<std::pair<std::string, Section>>& out,
                Section& defaults, std::string& error) {
    std::istringstream in(text);
    std::string line;
    int lineno = 0;
    Section* cur = nullptr;
    std::string cursect;
    std::vector<std::string>* opt = nullptr;                  // the value lines of the current option
    size_t indent_level = 0;
    std::set<std::string> sections_seen;
    std::set<std::pair<std::string, std::string>> opts_seen;
    const char* ws = " \t\r\n\f\v";
    while (std::getline(in, line)) {
        ++lineno;
        if (!line.empty() && line.back() == '\r') line.pop_back();
        const std::string stripped = strip(line);
        const bool comment = !stripped.empty() && (stripped[0] == '#' || stripped[0] == ';');
        const std::string value = comment ? std::string() : stripped;
        if (value.empty()) {
            if (!comment && cur && opt) opt->push_back("");   // an empty line belongs to the value (trimmed at the end)
            continue;
        }
        const size_t first = line.find_first_not_of(ws);
        const size_t cur_indent = first == std::string::npos ? 0 : first;
        if (cur && opt && cur_indent > indent_level) { opt->push_back(value); continue; }
        indent_level = cur_indent;
        if (value[0] == '[' && value.rfind(']') != std::string::npos && value.rfind(']') > 1) {
            const std::string sect = value.substr(1, value.rfind(']') - 1);
            if (sections_seen.count(sect)) { error = name + ":" + std::to_string(lineno) + ": section [" + sect + "] already exists"; return false; }
            sections_seen.insert(sect);
            if (sect == "DEFAULT") { cur = &defaults; }
            else { out.emplace_back(sect, Section{}); cur = &out.back().second; }
            cursect = sect;
            opt = nullptr;
            continue;
        }
        if (!cur) { error = name + ":" + std::to_string(lineno) + ": a line before any [section]"; return false; }
        const size_t d = value.find_first_of("=:");
        if (d == std::string::npos || d == 0) { error = name + ":" + std::to_string(lineno) + ": not a 'key = value' line: " + value; return false; }
        std::string key = value.substr(0, d);
        key = key.substr(0, key.find_last_not_of(ws) + 1);
        if (key.empty()) { error = name + ":" + std::to_string(lineno) + ": a value with no key"; return false; }
        if (!opts_seen.insert({cursect, key}).second) {
            error = name + ":" + std::to_string(lineno) + ": option " + key + " in section [" + cursect + "] already exists"; return false;
        }
        cur->opts.emplace_back(key, std::vector<std::string>{strip(value.substr(d + 1))});
        opt = &cur->opts.back().second;
    }
    return true;
}

std::string joined(const std::vector<std::string>& lines) {   // '\n'.join(val).rstrip()
    std::string s;
    for (size_t k = 0; k < lines.size(); ++k) { if (k) s += '\n'; s += lines[k]; }
    const size_t e = s.find_last_not_of(" \t\r\n\f\v");
    return e == std::string::npos ? std::string() : s.substr(0, e + 1);
}

// cfg.items(section): the DEFAULT keys first (overridden by the section's), then the section's own
std::vector<std::pair<std::string, std::string>> itemsOf(const Section& defaults, const Section& sec) {
    std::vector<std::pair<std::string, std::string>> out;
    for (const auto& [k, v] : defaults.opts) out.emplace_back(k, joined(v));
    for (const auto& [k, v] : sec.opts) {
        bool replaced = false;
        for (auto& [ok, ov] : out) if (ok == k) { ov = joined(v); replaced = true; break; }
        if (!replaced) out.emplace_back(k, joined(v));
    }
    return out;
}

bool readFile(const std::string& path, std::string& text) {
    std::ifstream f(path, std::ios::binary);
    if (!f) return false;
    std::ostringstream ss; ss << f.rdbuf();
    text = ss.str();
    if (text.size() >= 3 && static_cast<unsigned char>(text[0]) == 0xEF && static_cast<unsigned char>(text[1]) == 0xBB &&
        static_cast<unsigned char>(text[2]) == 0xBF) text.erase(0, 3);
    return true;
}

}  // namespace

bool Params::load(const std::string& path, const std::string& section, std::string& error) {
    std::string text;
    if (!readFile(path, text)) { error = path + ": cannot be read"; return false; }
    return loadText(text, path, section, error);
}

bool Params::loadText(const std::string& text, const std::string& name, const std::string& section, std::string& error) {
    std::vector<std::pair<std::string, Section>> secs;
    Section defaults;
    if (!readConfig(text, name, secs, defaults, error)) return false;
    const Section* mine = nullptr;
    const Section* engine = nullptr;
    for (const auto& [n, s] : secs) { if (n == section) mine = &s; if (n == "engine") engine = &s; }
    if (!mine) {
        std::string have;
        for (const auto& [n, s] : secs) have += (have.empty() ? "'" : ", '") + n + "'";
        error = name + ": no section [" + section + "]; it has [" + have + "]";
        return false;
    }
    path_ = name;
    section_ = section;
    items_.clear();
    for (const auto& [k, v] : itemsOf(defaults, *mine)) items_.emplace_back(k, pyValueOf(v));
    if (engine) {                                              // merge_engine: the strategy's own ENGINE keys win and come first
        PyValue merged; merged.kind = PyValue::Kind::Dict;
        PyValue* own = nullptr;
        for (auto& [k, v] : items_) if (k == "ENGINE") own = &v;
        if (own && own->kind == PyValue::Kind::Dict) merged.dict = own->dict;
        for (const auto& [k, v] : itemsOf(defaults, *engine)) {
            bool have = false;
            for (const auto& [mk, mv] : merged.dict) if (mk.kind == PyValue::Kind::Str && mk.s == k) { have = true; break; }
            if (!have) { PyValue key; key.kind = PyValue::Kind::Str; key.s = k; merged.dict.emplace_back(std::move(key), pyValueOf(v)); }
        }
        set("ENGINE", std::move(merged));
    }
    return true;
}

void Params::set(const std::string& key, PyValue v) {
    for (auto& [k, ov] : items_) if (k == key) { ov = std::move(v); return; }
    items_.emplace_back(key, std::move(v));
}

void Params::override(const std::string& key, const std::string& source) { set(key, pyValueOf(source)); }

const PyValue* Params::get(const std::string& key) const {
    for (const auto& [k, v] : items_) if (k == key) return &v;
    const size_t dot = key.find('.');
    if (dot == std::string::npos) return nullptr;
    const PyValue* outer = get(key.substr(0, dot));
    return outer ? outer->member(key.substr(dot + 1)) : nullptr;
}

bool Params::sections(const std::string& path, std::vector<std::string>& out, std::string& error) {
    std::string text;
    if (!readFile(path, text)) { error = path + ": cannot be read"; return false; }
    std::vector<std::pair<std::string, Section>> secs;
    Section defaults;
    if (!readConfig(text, path, secs, defaults, error)) return false;
    out.clear();
    for (const auto& [n, s] : secs) out.push_back(n);
    return true;
}

std::string findParams(const std::string& market, const std::string& hint, const std::string& repo_root, std::vector<std::string>* tried) {
    auto isFile = [](const std::string& p) { struct stat st{}; return !p.empty() && ::stat(p.c_str(), &st) == 0 && S_ISREG(st.st_mode); };
    auto isDir = [](const std::string& p) { struct stat st{}; return !p.empty() && ::stat(p.c_str(), &st) == 0 && S_ISDIR(st.st_mode); };
    std::vector<std::string> c;
    if (const char* env = std::getenv("ALGO_PARAMS")) c.push_back(env);
    if (!hint.empty()) c.push_back(isDir(hint) ? hint + "/params.ini" : hint);
    c.push_back("/app/scripts/strategies/params.ini");
    if (!repo_root.empty()) c.push_back(repo_root + "/examples/live/" + market + "/params.ini");
    c.push_back("params.ini");
    if (tried) *tried = c;
    for (const auto& p : c) if (isFile(p)) return p;
    return {};
}

}  // namespace algo
