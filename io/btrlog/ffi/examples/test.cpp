#include "btrlog.hpp"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <vector>

int main() {
    using Clock = std::chrono::steady_clock;
    btrlog::Options opt;
    opt.servers = {"127.0.0.1", "127.0.1.1", "127.0.2.1"};
    opt.self_ip = "127.0.3.1";
    opt.stripes = 8;

    try {
        btrlog::Client log(opt);
        std::vector<char> buf(1 << 20, 'x');           // 1MB
        std::vector<double> lat;
        for (int i = 0; i < 100; ++i) {
            auto t = Clock::now();
            uint64_t seq = log.append(buf.data(), buf.size());
            log.wait(seq);
            lat.push_back(std::chrono::duration<double, std::micro>(Clock::now() - t).count());
        }
        std::sort(lat.begin(), lat.end());
        std::printf("durable_upto=%llu  p50=%.0fus  p99=%.0fus\n",
                    (unsigned long long)log.durable_upto(), lat[lat.size() / 2], lat[lat.size() * 99 / 100]);
        log.close(/*shutdown_servers=*/true);
    } catch (const btrlog::Error& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
}
