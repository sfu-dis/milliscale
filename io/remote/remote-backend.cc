#include "remote-backend.h"

#include <sched.h>

#include <atomic>
#include <cstdio>
#include <sstream>

#include <glog/logging.h>

#include "task.h"

namespace ermia {
namespace io {

namespace {

constexpr uint32_t kMaxPutRetries = 5;

struct RemoteFile : File {
  RemoteFile(std::string name, uint64_t chunk_size)
      : File(std::move(name)), chunk_size(chunk_size) {}
  const uint64_t chunk_size;  // 0 = one object for the whole file
};

// Map a file offset to the object holding it and the offset inside it.
void locate(File *file, uint64_t offset, std::string &key, uint64_t &obj_off) {
  auto *f = static_cast<RemoteFile *>(file);
  if (!f->chunk_size) {
    key = f->name;
    obj_off = offset;
    return;
  }
  char suffix[sizeof("-0123456789abcdef")];
  snprintf(suffix, sizeof(suffix), "-%08lx", offset / f->chunk_size);
  key = f->name + suffix;
  obj_off = offset % f->chunk_size;
}

// One request in flight on a helper thread
struct RemoteRequest {
  ObjectStore *store = nullptr;
  uint32_t bucket = 0;
  bool is_write = false;
  std::string key;
  char *buf = nullptr;
  uint64_t size = 0;
  uint64_t offset = 0;
};

// Body of the helper thread: one synchronous request.
void run_request(void *arg) {
  auto *r = static_cast<RemoteRequest *>(arg);
  if (r->is_write) {
    for (uint32_t n = 0;; ++n) {
      if (r->store->put(r->bucket, r->key, r->buf, r->size, r->offset)) {
        break;
      }
      LOG_IF(FATAL, n >= kMaxPutRetries)
          << "Failed to upload " << r->key << " to bucket #" << r->bucket
          << " after " << n + 1 << " attempts";
    }
  } else {
    int64_t n = r->store->get(r->bucket, r->key, r->buf, r->size, r->offset);
    LOG_IF(FATAL, n < 0) << "Failed to download " << r->key;
  }
}

class RemoteContext : public Context {
 public:
  RemoteContext(const RemoteConfig &cfg)
      : cfg_(cfg), store_(cfg.make_store()) {
    for (uint32_t i = 0; i < cfg_.num_buckets; ++i) {
      slots_.emplace_back(new Slot);
    }
  }

  ~RemoteContext() override {
    for (auto &s : slots_) {
      if (s->inited) {
        s->thread.close();
      }
    }
  }

  void append(File *file, const void *buf, uint64_t size, uint64_t offset,
              uint64_t tag) override {
    begin(tag, size);
    std::string key;
    uint64_t obj_off;
    locate(file, offset, key, obj_off);

    if (cfg_.mode == Options::RemoteMode::kNative) {
      native_left_.store(cfg_.num_buckets);
      native_failed_.store(false);
      for (uint32_t b = 0; b < cfg_.num_buckets; ++b) {
        bool ok = store_->put_async(b, key, static_cast<const char *>(buf),
                                    size, obj_off, [this](bool ok) {
                                      if (!ok) native_failed_.store(true);
                                      native_left_.fetch_sub(1);
                                    });
        LOG_IF(FATAL, !ok) << cfg_.name << " has no native async API";
      }
      return;
    }

    nactive_ = cfg_.num_buckets;
    for (uint32_t b = 0; b < cfg_.num_buckets; ++b) {
      Slot &s = slot(b, /*pin_here=*/false);
      s.req.is_write = true;
      start(s, b, key, const_cast<void *>(buf), size, obj_off);
    }
  }

  void read(File *file, void *buf, uint64_t size, uint64_t offset,
            uint64_t tag) override {
    begin(tag, size);
    std::string key;
    uint64_t obj_off;
    locate(file, offset, key, obj_off);
    // Reads go to the first bucket
    nactive_ = 1;
    Slot &s = slot(0, /*pin_here=*/true);
    s.req.is_write = false;
    start(s, 0, key, buf, size, obj_off);
  }

  bool peek(Completion &c) override {
    if (!busy_) {
      return false;
    }
    if (nactive_ == 0) {  // native
      if (native_left_.load() != 0) {
        return false;
      }
      LOG_IF(FATAL, native_failed_.load())
          << "Asynchronous upload to " << cfg_.name << " failed";
    } else {
      bool done = true;
      for (uint32_t i = 0; i < nactive_; ++i) {
        done &= (slots_[i]->thread.check() == TaskState::Finished);
      }
      if (!done) {
        return false;
      }
    }
    busy_ = false;
    c = result_;
    return true;
  }

  void set_affinity(uint32_t cpu) override {
    affinity_ = cpu;
    for (auto &s : slots_) {
      if (s->inited) {
        s->thread.set_affinity(cpu);
      }
    }
  }

 private:
  struct Slot {
    RemoteRequest req;
    ThreadTask thread;
    bool inited = false;
  };

  void begin(uint64_t tag, uint64_t size) {
    LOG_IF(FATAL, busy_) << cfg_.name
                         << ": one request at a time per io::Context";
    busy_ = true;
    nactive_ = 0;
    result_ = {tag, static_cast<int64_t>(size)};
  }

  Slot &slot(uint32_t i, bool pin_here) {
    Slot &s = *slots_[i];
    if (!s.inited) {
      s.req.store = store_.get();
      s.thread.init(run_request);
      int cpu = affinity_ >= 0 ? affinity_ : (pin_here ? sched_getcpu() : -1);
      if (cpu >= 0) {
        s.thread.set_affinity(cpu);
      }
      s.inited = true;
    }
    return s;
  }

  void start(Slot &s, uint32_t bucket, const std::string &key, void *buf,
             uint64_t size, uint64_t offset) {
    s.req.bucket = bucket;
    s.req.key = key;
    s.req.buf = static_cast<char *>(buf);
    s.req.size = size;
    s.req.offset = offset;
    s.thread.start(&s.req);
  }

  const RemoteConfig &cfg_;
  std::unique_ptr<ObjectStore> store_;
  std::vector<std::unique_ptr<Slot>> slots_;
  int affinity_ = -1;

  bool busy_ = false;
  uint32_t nactive_ = 0;  // helper threads running the current request
  Completion result_;

  std::atomic<uint32_t> native_left_{0};
  std::atomic<bool> native_failed_{false};
};

class RemoteBackend : public Backend {
 public:
  explicit RemoteBackend(RemoteConfig cfg)
      : cfg_(std::move(cfg)), store_(cfg_.make_store()) {}

  const char *name() const override { return cfg_.name.c_str(); }

  File *open(const std::string &name, const OpenOptions &opts) override {
    return new RemoteFile(name, cfg_.can_append ? 0 : opts.chunk_size);
  }

  void close(File *file) override { delete file; }

  std::unique_ptr<Context> create_context(uint32_t depth) override {
    return std::make_unique<RemoteContext>(cfg_);
  }

  int64_t read(File *file, void *buf, uint64_t size,
               uint64_t offset) override {
    std::string key;
    uint64_t obj_off;
    locate(file, offset, key, obj_off);
    return store_->get(0, key, static_cast<char *>(buf), size, obj_off);
  }

  std::vector<ObjectInfo> list() override { return store_->list(0); }

  std::unique_ptr<std::istream> open_istream(const std::string &name) override {
    std::string data;
    if (!store_->get_all(0, name, data)) {
      return nullptr;
    }
    return std::make_unique<std::istringstream>(std::move(data));
  }

  void append(const std::string &name, const void *buf,
              uint64_t size) override {
    // Read-modify-write: works on stores/buckets that cannot append
    for (uint32_t b = 0; b < cfg_.num_buckets; ++b) {
      std::string data;
      store_->get_all(b, name, data);
      data.append(static_cast<const char *>(buf), size);
      LOG_IF(FATAL, !store_->put(b, name, data.data(), data.size(), 0))
          << "Failed to write " << name << " to " << cfg_.name << " bucket #"
          << b;
    }
  }

 private:
  RemoteConfig cfg_;
  std::unique_ptr<ObjectStore> store_;  // for the synchronous helpers
};

}  // namespace

std::unique_ptr<Backend> make_remote_backend(RemoteConfig cfg) {
  return std::make_unique<RemoteBackend>(std::move(cfg));
}

}  // namespace io
}  // namespace ermia
