#pragma once
#include "btrlog.h"
#include <chrono>
#include <stdexcept>
#include <string>
#include <vector>

namespace btrlog {

struct Error : std::runtime_error {
    int code;
    Error(const std::string& w, int c) : std::runtime_error(w), code(c) {}
};

inline std::string last_error() {
    char buf[1024];
    btrlog_last_error(buf, sizeof(buf));
    return buf;
}

struct Options {
    std::vector<std::string> servers;
    std::string self_ip;
    uint16_t server_port = 0;
    uint32_t stripes = 0;
    uint32_t chunk_size = 0;
    uint32_t per_message_timeout_ms = 0;
    uint32_t per_message_retries = 0;
    uint32_t threads = 0;
};

class Stream {
public:
    explicit Stream(btrlog_stream* s) : s_(s) {}
    ~Stream() { if (s_) btrlog_stream_close(s_); }
    Stream(const Stream&) = delete;
    Stream& operator=(const Stream&) = delete;
    Stream(Stream&& o) noexcept : s_(o.s_) { o.s_ = nullptr; }

    uint64_t append(const void* data, size_t len) {
        uint64_t seq = 0;
        int rc = btrlog_stream_append(s_, data, len, &seq);
        if (rc != BTRLOG_OK) throw Error("btrlog_stream_append: " + last_error(), rc);
        return seq;
    }
    uint64_t durable_upto() const { return btrlog_stream_durable_upto(s_); }
    bool is_durable(uint64_t seq) const {
        int r = btrlog_stream_is_durable(s_, seq);
        if (r < 0) throw Error("btrlog failed: " + last_error(), r);
        return r == 1;
    }
    bool wait(uint64_t seq, std::chrono::microseconds timeout = std::chrono::microseconds{0}) const {
        int r = btrlog_stream_wait(s_, seq, (uint64_t)timeout.count());
        if (r == BTRLOG_OK) return true;
        if (r == BTRLOG_TIMEOUT) return false;
        throw Error("btrlog failed: " + last_error(), r);
    }

private:
    btrlog_stream* s_ = nullptr;
};

class Client {
public:
    explicit Client(const Options& o) {
        std::vector<const char*> ips;
        for (auto& s : o.servers) ips.push_back(s.c_str());
        btrlog_config cfg{};
        cfg.server_ips = ips.empty() ? nullptr : ips.data();
        cfg.server_count = ips.size();
        cfg.self_ip = o.self_ip.empty() ? nullptr : o.self_ip.c_str();
        cfg.server_port = o.server_port;
        cfg.stripes = o.stripes;
        cfg.chunk_size = o.chunk_size;
        cfg.per_message_timeout_ms = o.per_message_timeout_ms;
        cfg.per_message_retries = o.per_message_retries;
        cfg.threads = o.threads;
        c_ = btrlog_open(&cfg);
        if (!c_) throw Error("btrlog_open: " + last_error(), BTRLOG_EFAILED);
    }
    ~Client() { close(false); }
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    Stream open_stream(uint32_t journals = 0) {
        btrlog_stream* s = btrlog_stream_open(c_, journals);
        if (!s) throw Error("btrlog_stream_open: " + last_error(), BTRLOG_EFAILED);
        return Stream(s);
    }

    uint64_t append(const void* data, size_t len) {
        uint64_t seq = 0;
        int rc = btrlog_append(c_, data, len, &seq);
        if (rc != BTRLOG_OK) throw Error("btrlog_append: " + last_error(), rc);
        return seq;
    }
    
    uint64_t durable_upto() const { return btrlog_durable_upto(c_); }
    
    bool is_durable(uint64_t seq) const {
        int r = btrlog_is_durable(c_, seq);
        if (r < 0) throw Error("btrlog failed: " + last_error(), r);
        return r == 1;
    }
   
    bool wait(uint64_t seq, std::chrono::microseconds timeout = std::chrono::microseconds{0}) const {
        int r = btrlog_wait(c_, seq, (uint64_t)timeout.count());
        if (r == BTRLOG_OK) return true;
        if (r == BTRLOG_TIMEOUT) return false;
        throw Error("btrlog failed: " + last_error(), r);
    }
    bool failed() const { return btrlog_failed(c_) != 0; }
    void close(bool shutdown_servers) {
        if (c_) { btrlog_close(c_, shutdown_servers ? 1 : 0); c_ = nullptr; }
    }

private:
    btrlog_client* c_ = nullptr;
};

}  // namespace btrlog
