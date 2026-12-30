// BtrLog backend: log writes go to a BtrLog cluster through btrlog-ffi.
// Only compiled with -DWITH_BTRLOG=ON.
//
// Write-only: BtrLog (as exposed by btrlog-ffi) can append and report
// durability but cannot read back. So reads die, list() is empty and nothing
// can be reopened; recovery and cold-record reads are not supported.
//
// Each io::Context owns one BtrLog stream (its own journals and sequence
// numbers), i.e. one stream per tls_log. Streams are spread round-robin over
// the BtrLog client threads (-btrlog_threads). An append completes once BtrLog
// reports it durable; the stream's durability watermark is contiguous, so
// completions are delivered in append order.

#include <deque>

#include <glog/logging.h>

#include "../backends.h"
#include "btrlog.h"

namespace ermia {
namespace io {

namespace {

std::string last_error() {
  char buf[1024];
  btrlog_last_error(buf, sizeof(buf));
  return buf;
}

[[noreturn]] void no_reads() {
  LOG(FATAL) << "The btrlog backend is write-only: reads (cold records, "
                "recovery) are not supported";
  abort();
}

class BtrlogContext : public Context {
 public:
  BtrlogContext(btrlog_client *client, uint32_t journals)
      : stream_(btrlog_stream_open(client, journals)) {
    LOG_IF(FATAL, !stream_) << "btrlog_stream_open: " << last_error();
  }

  ~BtrlogContext() override { btrlog_stream_close(stream_); }

  // @offset is ignored: a stream is a sequence of appends. The data is not
  // copied: @buf must stay unchanged until this append completes.
  void append(File *file, const void *buf, uint64_t size, uint64_t offset,
              uint64_t tag) override {
    uint64_t seq = 0;
    int rc = btrlog_stream_append(stream_, buf, size, &seq);
    LOG_IF(FATAL, rc != BTRLOG_OK)
        << "btrlog_stream_append(" << file->name << "): " << last_error();
    pending_.push_back({seq, {tag, static_cast<int64_t>(size)}});
  }

  void read(File *, void *, uint64_t, uint64_t, uint64_t) override {
    no_reads();
  }

  bool peek(Completion &c) override {
    if (pending_.empty()) {
      return false;
    }
    int r = btrlog_stream_is_durable(stream_, pending_.front().seq);
    LOG_IF(FATAL, r < 0) << "BtrLog write failed: " << last_error();
    if (r == 0) {
      return false;
    }
    c = pending_.front().done;
    pending_.pop_front();
    return true;
  }

 private:
  struct Pending {
    uint64_t seq;
    Completion done;
  };

  btrlog_stream *stream_;
  std::deque<Pending> pending_;
};

class BtrlogBackend : public Backend {
 public:
  explicit BtrlogBackend(const Options &opts) : journals_(opts.btrlog_journals) {
    LOG_IF(FATAL, opts.btrlog_servers.empty())
        << "btrlog backend needs at least one server";
    LOG_IF(FATAL, opts.btrlog_self_ip.empty())
        << "btrlog backend needs the client's own IP (btrlog_self_ip)";
    std::vector<const char *> ips;
    for (auto &s : opts.btrlog_servers) {
      ips.push_back(s.c_str());
    }
    btrlog_config cfg{};
    cfg.server_ips = ips.data();
    cfg.server_count = ips.size();
    cfg.self_ip = opts.btrlog_self_ip.c_str();
    cfg.server_port = opts.btrlog_port;
    cfg.stripes = opts.btrlog_journals;
    cfg.threads = opts.btrlog_threads;
    client_ = btrlog_open(&cfg);
    LOG_IF(FATAL, !client_) << "btrlog_open: " << last_error();
  }

  ~BtrlogBackend() override { btrlog_close(client_, /*shutdown_servers=*/0); }

  const char *name() const override { return "btrlog"; }

  // Nothing written can be read back, so only newly created files exist
  File *open(const std::string &name, const OpenOptions &opts) override {
    return opts.create ? new File(name) : nullptr;
  }

  void close(File *file) override { delete file; }

  std::unique_ptr<Context> create_context(uint32_t depth) override {
    return std::make_unique<BtrlogContext>(client_, journals_);
  }

  int64_t read(File *, void *, uint64_t, uint64_t) override { no_reads(); }

  std::vector<ObjectInfo> list() override { return {}; }

  std::unique_ptr<std::istream> open_istream(const std::string &) override {
    return nullptr;
  }

  // Small durable records (the DDL log) go to the client's default stream
  void append(const std::string &name, const void *buf,
              uint64_t size) override {
    uint64_t seq = 0;
    int rc = btrlog_append(client_, buf, size, &seq);
    if (rc == BTRLOG_OK) {
      rc = btrlog_wait(client_, seq, /*timeout_us=*/0);
    }
    LOG_IF(FATAL, rc != BTRLOG_OK)
        << "btrlog append to " << name << ": " << last_error();
  }

 private:
  btrlog_client *client_ = nullptr;
  const uint32_t journals_;
};

}  // namespace

std::unique_ptr<Backend> make_btrlog_backend(const Options &opts) {
  return std::make_unique<BtrlogBackend>(opts);
}

}  // namespace io
}  // namespace ermia
