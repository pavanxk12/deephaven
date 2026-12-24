// params_dump: the C++ params.ini reader's view of a section (or of single values), as tagged JSON, for the parity test
// against algo/strategies.py load_params.
//
//   params_dump <params.ini> <section>        {"items": [[key, value], ...]}     (ENGINE merged with [engine])
//   params_dump --literals <file>              one hex-encoded value per input line -> one JSON value per output line
//
// A value is {"t": "none"|"bool"|"int"|"float"|"str"|"list"|"tuple"|"set"|"dict", "v": ...}; a set's members are sorted
// by their repr (Python's set order is not the source order), a dict keeps its order as [[k, v], ...].
#include <algorithm>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include "core/params.h"

using namespace algo;

static std::string jstr(const std::string& s) {
    std::string o = "\"";
    for (unsigned char c : s) {
        if (c == '"') o += "\\\"";
        else if (c == '\\') o += "\\\\";
        else if (c < 0x20) { char b[8]; std::snprintf(b, sizeof b, "\\u%04x", c); o += b; }
        else o += static_cast<char>(c);
    }
    return o + "\"";
}

static std::string json(const PyValue& v) {
    using K = PyValue::Kind;
    switch (v.kind) {
        case K::None: return "{\"t\":\"none\"}";
        case K::Bool: return std::string("{\"t\":\"bool\",\"v\":") + (v.b ? "true" : "false") + "}";
        case K::Int: return "{\"t\":\"int\",\"v\":" + std::to_string(v.i) + "}";
        case K::Float: {
            char b[40];
            if (std::isnan(v.f)) return "{\"t\":\"float\",\"v\":NaN}";
            if (std::isinf(v.f)) return std::string("{\"t\":\"float\",\"v\":") + (v.f > 0 ? "Infinity" : "-Infinity") + "}";
            std::snprintf(b, sizeof b, "%.17g", v.f);
            return std::string("{\"t\":\"float\",\"v\":") + b + "}";
        }
        case K::Str: case K::Text: return "{\"t\":\"str\",\"v\":" + jstr(v.s) + "}";
        case K::List: case K::Tuple: case K::Set: {
            std::vector<const PyValue*> items;
            for (const auto& x : v.items) items.push_back(&x);
            if (v.kind == K::Set) std::sort(items.begin(), items.end(), [](const PyValue* a, const PyValue* b) { return a->repr() < b->repr(); });
            std::string o = std::string("{\"t\":\"") + (v.kind == K::List ? "list" : v.kind == K::Tuple ? "tuple" : "set") + "\",\"v\":[";
            for (size_t k = 0; k < items.size(); ++k) { if (k) o += ","; o += json(*items[k]); }
            return o + "]}";
        }
        case K::Dict: {
            std::string o = "{\"t\":\"dict\",\"v\":[";
            for (size_t k = 0; k < v.dict.size(); ++k) { if (k) o += ","; o += "[" + json(v.dict[k].first) + "," + json(v.dict[k].second) + "]"; }
            return o + "]}";
        }
    }
    return "null";
}

static std::string unhex(const std::string& h) {
    std::string o;
    for (size_t k = 0; k + 1 < h.size(); k += 2) o += static_cast<char>(std::stoi(h.substr(k, 2), nullptr, 16));
    return o;
}

int main(int argc, char** argv) {
    if (argc == 3 && std::string(argv[1]) == "--literals") {
        std::ifstream in(argv[2]);
        std::string line;
        while (std::getline(in, line)) std::printf("%s\n", json(pyValueOf(unhex(line))).c_str());
        return 0;
    }
    if (argc != 3) { std::fprintf(stderr, "usage: params_dump <params.ini> <section> | --literals <file>\n"); return 2; }
    Params p;
    std::string err;
    if (!p.load(argv[1], argv[2], err)) { std::fprintf(stderr, "%s\n", err.c_str()); return 1; }
    std::string o = "{\"items\":[";
    bool first = true;
    for (const auto& [k, v] : p.items()) { if (!first) o += ","; first = false; o += "[" + jstr(k) + "," + json(v) + "]"; }
    std::printf("%s]}\n", o.c_str());
    return 0;
}
