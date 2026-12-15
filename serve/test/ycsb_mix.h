#pragma once

#include <charconv>
#include <cstdint>
#include <string_view>
#include <vector>

namespace ycsb_mix {

inline bool parse_pct(std::string_view value, int& pct) {
    if (value.empty()) return false;
    int parsed = 0;
    const auto end = value.data() + value.size();
    const auto result = std::from_chars(value.data(), end, parsed);
    if (result.ec != std::errc{} || result.ptr != end || parsed < 0 || parsed > 100)
        return false;
    pct = parsed;
    return true;
}

// SplitMix64 of the client request ID: independent of the key generator,
// reproducible across workers, and stable when the same request is retried.
inline bool use_original(uint64_t id, int pct) {
    if (pct < 0 || pct == 100) return true;  // default workload or all eligible
    if (pct == 0) return false;
    id += 0x9e3779b97f4a7c15ULL;
    id = (id ^ (id >> 30)) * 0xbf58476d1ce4e5b9ULL;
    id = (id ^ (id >> 27)) * 0x94d049bb133111ebULL;
    return (id ^ (id >> 31)) % 100 < static_cast<uint64_t>(pct);
}

struct alignas(64) WorkerStats {
    // One tag per existing latency sample, in the same order.
    std::vector<uint8_t> original;
};

} // namespace ycsb_mix
