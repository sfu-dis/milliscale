// Backends that route log segments differently from other files:
//  - NullLog: log segments are discarded (--null_log_device).
//  - Mirror:  log segments are written to both a primary (remote) and a cache
//             (local) backend; a fraction of reads is served by the cache.
//             Everything else goes to the primary only.

#include <deque>
#include <functional>
#include <random>
#include <thread>
#include <unordered_map>

#include <glog/logging.h>

#include "backends.h"

namespace ermia {
namespace io {

namespace {

// ---------------------------------------------------------------- NullLog --

struct NullFile : File {
  using File::File;
};

struct PassFile : File {
  PassFile(File *inner) : File(inner->name), inner(inner) {}
  File *inner;
};

class NullLogContext : public Context {
 public:
  explicit NullLogContext(std::unique_ptr<Context> inner)
      : inner_(std::move(inner)) {}

  void append(File *file, const void *buf, uint64_t size, uint64_t offset,
              uint64_t tag) override {
    if (auto *p = dynamic_cast<PassFile *>(file)) {
      inner_->append(p->inner, buf, size, offset, tag);
    } else {
      done_.push_back({tag, static_cast<int64_t>(size)});
    }
  }

  void read(File *file, void *buf, uint64_t size, uint64_t offset,
            uint64_t tag) override {
    if (auto *p = dynamic_cast<PassFile *>(file)) {
      inner_->read(p->inner, buf, size, offset, tag);
    } else {
      done_.push_back({tag, static_cast<int64_t>(size)});
    }
  }

  bool peek(Completion &c) override {
    if (!done_.empty()) {
      c = done_.front();
      done_.pop_front();
      return true;
    }
    return inner_->peek(c);
  }

  void set_affinity(uint32_t cpu) override { inner_->set_affinity(cpu); }

 private:
  std::unique_ptr<Context> inner_;
  std::deque<Completion> done_;
};

class NullLogBackend : public Backend {
 public:
  explicit NullLogBackend(std::unique_ptr<Backend> inner)
      : inner_(std::move(inner)) {}

  const char *name() const override { return "null-log"; }

  File *open(const std::string &name, const OpenOptions &opts) override {
    if (opts.log_segment) {
      return new NullFile(name);
    }
    File *f = inner_->open(name, opts);
    return f ? new PassFile(f) : nullptr;
  }

  void close(File *file) override {
    if (auto *p = dynamic_cast<PassFile *>(file)) {
      inner_->close(p->inner);
    }
    delete file;
  }

  std::unique_ptr<Context> create_context(uint32_t depth) override {
    return std::make_unique<NullLogContext>(inner_->create_context(depth));
  }

  int64_t read(File *file, void *buf, uint64_t size,
               uint64_t offset) override {
    if (auto *p = dynamic_cast<PassFile *>(file)) {
      return inner_->read(p->inner, buf, size, offset);
    }
    return 0;
  }

  std::vector<ObjectInfo> list() override { return inner_->list(); }

  std::unique_ptr<std::istream> open_istream(const std::string &name) override {
    return inner_->open_istream(name);
  }

  void append(const std::string &name, const void *buf,
              uint64_t size) override {
    inner_->append(name, buf, size);
  }

 private:
  std::unique_ptr<Backend> inner_;
};

// ----------------------------------------------------------------- Mirror --

struct MirrorFile : File {
  MirrorFile(File *primary, File *cache)
      : File(primary->name), primary(primary), cache(cache) {}
  File *primary;
  File *cache;  // nullptr if not cached
};

inline MirrorFile *mf(File *f) { return static_cast<MirrorFile *>(f); }

class MirrorContext : public Context {
 public:
  MirrorContext(std::unique_ptr<Context> primary, std::unique_ptr<Context> cache,
                uint32_t hit_pct)
      : primary_(std::move(primary)), cache_(std::move(cache)),
        hit_pct_(hit_pct),
        rng_(std::hash<std::thread::id>{}(std::this_thread::get_id())) {}

  void append(File *file, const void *buf, uint64_t size, uint64_t offset,
              uint64_t tag) override {
    auto *f = mf(file);
    // Completes when both copies are durable; report the primary's result.
    Pending &p = pending_[tag];
    p.outstanding++;
    primary_->append(f->primary, buf, size, offset, tag);
    if (f->cache) {
      p.outstanding++;
      cache_->append(f->cache, buf, size, offset, tag);
    }
  }

  void read(File *file, void *buf, uint64_t size, uint64_t offset,
            uint64_t tag) override {
    auto *f = mf(file);
    if (f->cache && rng_() % 100 < hit_pct_) {
      cache_->read(f->cache, buf, size, offset, tag);
    } else {
      primary_->read(f->primary, buf, size, offset, tag);
    }
  }

  bool peek(Completion &c) override {
    return poll(primary_.get(), true, c) || poll(cache_.get(), false, c);
  }

  void set_affinity(uint32_t cpu) override {
    primary_->set_affinity(cpu);
    cache_->set_affinity(cpu);
  }

 private:
  struct Pending {
    uint32_t outstanding = 0;
    int64_t res = 0;
  };

  bool poll(Context *ctx, bool is_primary, Completion &c) {
    Completion got;
    if (!ctx->peek(got)) {
      return false;
    }
    auto it = pending_.find(got.tag);
    if (it == pending_.end()) {
      c = got;  // a read
      return true;
    }
    if (is_primary || got.res < 0) {
      it->second.res = got.res;
    }
    if (--it->second.outstanding) {
      return false;
    }
    c = {got.tag, it->second.res};
    pending_.erase(it);
    return true;
  }

  std::unique_ptr<Context> primary_;
  std::unique_ptr<Context> cache_;
  uint32_t hit_pct_;
  std::minstd_rand rng_;
  // In-flight appends by tag. Tags of concurrent appends must be distinct.
  std::unordered_map<uint64_t, Pending> pending_;
};

class MirrorBackend : public Backend {
 public:
  MirrorBackend(std::unique_ptr<Backend> primary, std::unique_ptr<Backend> cache,
                uint32_t hit_pct)
      : primary_(std::move(primary)), cache_(std::move(cache)),
        hit_pct_(hit_pct) {}

  const char *name() const override { return primary_->name(); }

  File *open(const std::string &name, const OpenOptions &opts) override {
    File *p = primary_->open(name, opts);
    if (!p) {
      return nullptr;
    }
    File *c = opts.log_segment ? cache_->open(name, opts) : nullptr;
    return new MirrorFile(p, c);
  }

  void close(File *file) override {
    auto *f = mf(file);
    primary_->close(f->primary);
    if (f->cache) {
      cache_->close(f->cache);
    }
    delete f;
  }

  std::unique_ptr<Context> create_context(uint32_t depth) override {
    return std::make_unique<MirrorContext>(primary_->create_context(depth),
                                           cache_->create_context(depth),
                                           hit_pct_);
  }

  int64_t read(File *file, void *buf, uint64_t size,
               uint64_t offset) override {
    return primary_->read(mf(file)->primary, buf, size, offset);
  }

  std::vector<ObjectInfo> list() override { return primary_->list(); }

  std::unique_ptr<std::istream> open_istream(const std::string &name) override {
    return primary_->open_istream(name);
  }

  void append(const std::string &name, const void *buf,
              uint64_t size) override {
    primary_->append(name, buf, size);
  }

 private:
  std::unique_ptr<Backend> primary_;
  std::unique_ptr<Backend> cache_;
  uint32_t hit_pct_;
};

}  // namespace

std::unique_ptr<Backend> make_null_log_backend(std::unique_ptr<Backend> inner) {
  return std::make_unique<NullLogBackend>(std::move(inner));
}

std::unique_ptr<Backend> make_mirror_backend(std::unique_ptr<Backend> primary,
                                             std::unique_ptr<Backend> cache,
                                             uint32_t hit_pct) {
  return std::make_unique<MirrorBackend>(std::move(primary), std::move(cache),
                                         hit_pct);
}

}  // namespace io
}  // namespace ermia
