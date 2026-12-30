#include "io.h"

#include <glog/logging.h>

#include "backends.h"

namespace ermia {
namespace io {

namespace {
std::unique_ptr<Backend> g_backend;
}  // namespace

static std::unique_ptr<Backend> make_remote(const Options &opts) {
  switch (opts.kind) {
    case Options::Kind::kS3:
#ifdef MILLISCALE_WITH_S3
      return make_s3_backend(opts);
#else
      LOG(FATAL) << "S3 support is not compiled in; reconfigure with "
                    "cmake -DWITH_S3=ON";
#endif
    case Options::Kind::kBtrlog:
#ifdef MILLISCALE_WITH_BTRLOG
      return make_btrlog_backend(opts);
#else
      LOG(FATAL) << "BtrLog support is not compiled in; reconfigure with "
                    "cmake -DWITH_BTRLOG=ON";
#endif
    default:
      LOG(FATAL) << "Unknown remote backend";
  }
  return nullptr;
}

void initialize(const Options &opts) {
  LOG_IF(FATAL, g_backend) << "io::initialize() called twice";

  std::unique_ptr<Backend> b;
  if (opts.kind == Options::Kind::kLocal) {
    b = make_local_backend(opts);
    if (opts.null_log) {
      b = make_null_log_backend(std::move(b));
    }
  } else {
    b = make_remote(opts);
    if (opts.local_cache_hit_pct > 0) {
      b = make_mirror_backend(std::move(b), make_local_backend(opts),
                              opts.local_cache_hit_pct);
    }
  }
  g_backend = std::move(b);
}

Backend *backend() {
  DCHECK(g_backend) << "io::initialize() not called";
  return g_backend.get();
}

}  // namespace io
}  // namespace ermia
