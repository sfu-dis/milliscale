#pragma once

// Storage I/O abstraction.
//
// The rest of the system talks to storage only through this header. It does
// not pull in any backend headers (liburing, AWS SDK, ...), so backends can be
// compiled in or out (see io/CMakeLists.txt) without touching callers.
//
// Two levels of API:
//
//  * Backend: process-wide, thread-safe. Opens files/objects and offers
//    synchronous helpers for the cold paths (recovery, checkpoint, DDL log).
//
//  * Context: an asynchronous submission/completion queue owned by ONE user at
//    a time (e.g., one per log for flushing, one per worker thread for reads).
//    Not thread-safe. Submit with append()/read(), poll with peek()/wait().
//    Remote backends emulate asynchrony by running synchronous requests on a
//    helper thread or coroutine and may allow only one in-flight request per
//    Context; callers must poll a request to completion before submitting the
//    next one on the same Context.

#include <cstdint>
#include <istream>
#include <memory>
#include <string>
#include <vector>

namespace ermia {
namespace io {

// Handle to a file (local) or object (remote). Created by Backend::open() and
// released by Backend::close(). Concrete backends subclass it.
struct File {
  explicit File(std::string n) : name(std::move(n)) {}
  virtual ~File() = default;
  const std::string name;
};

struct OpenOptions {
  // Create (or truncate) the file; otherwise open an existing one.
  bool create = false;
  // Local files: use O_DIRECT (buffers/offsets/sizes must be aligned).
  bool direct_io = false;
  // This file is a log segment. Log segments are what the local cache tier
  // mirrors and what --null_log_device discards.
  bool log_segment = false;
  // Stores that cannot append to an existing object (e.g., S3 general
  // purpose buckets) keep each append as its own object "<name>-<index>",
  // index = offset / chunk_size. Appends must then be exactly chunk_size
  // bytes at chunk_size-aligned offsets. 0 = not chunked.
  uint64_t chunk_size = 0;
};

struct Completion {
  uint64_t tag = 0;
  // Bytes transferred, or -errno on failure.
  int64_t res = 0;
};

class Context {
 public:
  virtual ~Context() = default;

  // Write [buf, buf + size) at byte offset @offset of @file. Offsets passed to
  // successive appends must be the current end of the file.
  virtual void append(File *file, const void *buf, uint64_t size,
                      uint64_t offset, uint64_t tag) = 0;

  // Read @size bytes at @offset of @file into @buf.
  virtual void read(File *file, void *buf, uint64_t size, uint64_t offset,
                    uint64_t tag) = 0;

  // Non-blocking: if a request has completed, consume it into @c and return
  // true.
  virtual bool peek(Completion &c) = 0;

  // Spin until a request completes.
  Completion wait() {
    Completion c;
    while (!peek(c)) {
    }
    return c;
  }

  // Pin helper threads (if the backend uses any) to @cpu.
  virtual void set_affinity(uint32_t cpu) {}
};

struct ObjectInfo {
  std::string name;
  uint64_t size;
};

class Backend {
 public:
  virtual ~Backend() = default;

  virtual const char *name() const = 0;

  // Returns nullptr if !opts.create and the file does not exist (local) - remote
  // backends do not check existence.
  virtual File *open(const std::string &name, const OpenOptions &opts) = 0;
  virtual void close(File *file) = 0;

  // New asynchronous queue able to hold @depth in-flight requests.
  virtual std::unique_ptr<Context> create_context(uint32_t depth) = 0;

  // ---- Synchronous helpers; not meant for the hot path ----

  // Read up to @size bytes at @offset. Returns bytes read (0 at/after EOF) or
  // -1 on error.
  virtual int64_t read(File *file, void *buf, uint64_t size,
                       uint64_t offset) = 0;

  // All files/objects in the storage root (directory or first bucket).
  virtual std::vector<ObjectInfo> list() = 0;

  // Stream an entire file/object; nullptr if it does not exist.
  virtual std::unique_ptr<std::istream> open_istream(
      const std::string &name) = 0;

  // Durably append a small record to the end of @name, creating it if needed.
  virtual void append(const std::string &name, const void *buf,
                      uint64_t size) = 0;
};

struct Options {
  enum class Kind { kLocal, kS3, kBtrlog };
  Kind kind = Kind::kLocal;

  // Local storage directory. Also hosts the local cache tier of a remote
  // backend.
  std::string local_dir;

  // Local only: drop log segment writes (other files are still written).
  bool null_log = false;

  // Remote only: also write log segments to local_dir and serve this
  // percentage [0, 100] of log reads from there. 0 = no local tier.
  uint32_t local_cache_hit_pct = 0;

  // ---- Object store settings ----
  std::vector<std::string> buckets;  // writes go to all, reads to buckets[0]
  bool general_bucket = false;       // cannot append; see chunk_size

  enum class RemoteMode {
    kThread,  // issue sync requests from helper threads (one per bucket)
    kNative,  // use the store SDK's own async API for log writes
  };
  RemoteMode remote_mode = RemoteMode::kThread;

  // ---- BtrLog settings (write-only backend) ----
  std::vector<std::string> btrlog_servers;  // logger IPs
  std::string btrlog_self_ip;               // this node's IP in the cluster
  uint16_t btrlog_port = 0;                 // 0 = btrlog default (3000)
  uint32_t btrlog_journals = 0;             // journals per stream; 0 = default
  uint32_t btrlog_threads = 0;              // client threads; 0 = default (4)
};

// Create the process-wide backend. Must be called once before backend().
// Dies if @opts asks for a backend that was not compiled in.
void initialize(const Options &opts);

Backend *backend();

}  // namespace io
}  // namespace ermia
