#include "btrlog.hpp"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <thread>
#include <vector>

int main() {
    using Clock = std::chrono::steady_clock;
    btrlog::Options opt;
    opt.servers = {"127.0.0.1", "127.0.1.1", "127.0.2.1"};
    opt.self_ip = "127.0.3.1";
    opt.stripes = 1;

    try {
        btrlog::Client cluster(opt);
        std::mutex print_mu;

        auto worker = [&](int id) {
          try {
            btrlog::Stream my = cluster.open_stream(/*journals=*/4);
            std::vector<char> buf(1 << 20, 'a' + id);               
            std::vector<double> lat;
            for (int i = 0; i < 20; ++i) {
                auto t = Clock::now();
                uint64_t seq = my.append(buf.data(), buf.size());
                my.wait(seq);
                lat.push_back(std::chrono::duration<double, std::micro>(Clock::now() - t).count());
            }
            std::sort(lat.begin(), lat.end());
            std::lock_guard<std::mutex> g(print_mu);
            std::printf("thread %d: durable_upto=%llu  p50=%.0fus  max=%.0fus\n", id,
                        (unsigned long long)my.durable_upto(), lat[lat.size() / 2], lat.back());
          } catch (const btrlog::Error& e) { 
            std::lock_guard<std::mutex> g(print_mu);
            std::fprintf(stderr, "thread %d error: %s\n", id, e.what());
          }
        };

        std::vector<std::thread> threads;
        for (int id = 0; id < 3; ++id) threads.emplace_back(worker, id);
        for (auto& t : threads) t.join();

        cluster.close(/*shutdown_servers=*/true);
    } catch (const btrlog::Error& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
}
