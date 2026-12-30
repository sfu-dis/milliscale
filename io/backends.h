#pragma once

// Internal to io/: factories of the concrete backends.

#include <memory>

#include "io.h"

namespace ermia {
namespace io {

// io_uring + POSIX files under opts.local_dir. Always available.
std::unique_ptr<Backend> make_local_backend(const Options &opts);

// Wraps @inner so that log segments go nowhere (--null_log_device).
std::unique_ptr<Backend> make_null_log_backend(std::unique_ptr<Backend> inner);

// Everything goes to @primary; log segments are also written to @cache, and
// hit_pct% of reads on them are served from @cache.
std::unique_ptr<Backend> make_mirror_backend(std::unique_ptr<Backend> primary,
                                             std::unique_ptr<Backend> cache,
                                             uint32_t hit_pct);

#ifdef MILLISCALE_WITH_S3
std::unique_ptr<Backend> make_s3_backend(const Options &opts);
#endif

#ifdef MILLISCALE_WITH_BTRLOG
std::unique_ptr<Backend> make_btrlog_backend(const Options &opts);
#endif

}  // namespace io
}  // namespace ermia
