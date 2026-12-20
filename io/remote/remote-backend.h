#pragma once

// Generic backend for cloud object stores (S3, and later GCS, ...).
//
// A store only has to implement the synchronous primitives of ObjectStore.
// RemoteBackend adds everything else on top: key naming for stores that
// cannot append (chunked objects), replication across several buckets, and
// asynchrony emulated by running the synchronous requests on helper threads
// (see Options::RemoteMode).

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "../io.h"

namespace ermia {
namespace io {

// A store's methods are called from helper threads, but each store instance
// is only used by one thread at a time.
class ObjectStore {
 public:
  virtual ~ObjectStore() = default;

  // Upload [buf, buf + size) as @key. If @offset > 0, append it to the
  // existing object at that offset instead. Returns false on failure.
  virtual bool put(uint32_t bucket, const std::string &key, const char *buf,
                   uint64_t size, uint64_t offset) = 0;

  // Ranged read. Returns bytes read, 0 if the range starts past the end of the
  // object, or -1 on failure.
  virtual int64_t get(uint32_t bucket, const std::string &key, char *buf,
                      uint64_t size, uint64_t offset) = 0;

  // Whole object. Returns false if it does not exist; dies on other errors.
  virtual bool get_all(uint32_t bucket, const std::string &key,
                       std::string &out) = 0;

  virtual std::vector<ObjectInfo> list(uint32_t bucket) = 0;

  // Optional native asynchronous put (RemoteMode::kNative). @done may run on
  // any thread. Return false if not supported.
  virtual bool put_async(uint32_t bucket, const std::string &key,
                         const char *buf, uint64_t size, uint64_t offset,
                         std::function<void(bool ok)> done) {
    return false;
  }
};

struct RemoteConfig {
  std::string name;  // for logging, e.g. "s3"
  uint32_t num_buckets = 1;
  bool can_append = true;  // false: honor OpenOptions::chunk_size
  Options::RemoteMode mode = Options::RemoteMode::kThread;
  // Creates a store with its own connections; called once for the backend's
  // synchronous helpers and once per Context.
  std::function<std::unique_ptr<ObjectStore>()> make_store;
};

std::unique_ptr<Backend> make_remote_backend(RemoteConfig cfg);

}  // namespace io
}  // namespace ermia
