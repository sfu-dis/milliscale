#pragma once

#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "dbcore/dlog-tx.h"
#include "io/io.h"

namespace ermia {
namespace recovery {

// An opened log segment, "tlog-<log_id>-<seg_num>" (both 8 hex digits).
// Owns the I/O handle and closes it on destruction.
struct LogFile {
  io::File *file = nullptr;
  std::string name;
  uint64_t size = 0;
  uint32_t log_id = 0;
  uint32_t seg_num = 0;

  LogFile() = default;
  LogFile(io::File *file, std::string name, uint64_t size, uint32_t log_id,
          uint32_t seg_num);
  LogFile(LogFile &&other) noexcept;
  LogFile &operator=(LogFile &&other) noexcept;
  LogFile(const LogFile &) = delete;
  LogFile &operator=(const LogFile &) = delete;
  ~LogFile();
};

// Called once per log record, with the block that contains it and the
// record's file offset (used to build the record's LSN).
using RecordFn = std::function<void(const dlog::log_block &block,
                                    const dlog::log_record &rec,
                                    uint64_t offset)>;

// Opens every log segment in the storage backend. The index of a file in the
// returned vector is its id in GroupBySegment's result.
std::vector<LogFile> DiscoverLogFiles();

// log_id -> [(seg_num, file index)], sorted by seg_num.
std::map<uint64_t, std::vector<std::pair<uint64_t, uint64_t>>> GroupBySegment(
    const std::vector<LogFile> &files);

// Reads up to page_size bytes at offset. Returns bytes read, <= 0 on EOF/error.
int64_t ReadPage(const LogFile &file, char *buf, uint64_t page_size,
                 uint64_t offset);

constexpr uint64_t kNoMaxCsn = std::numeric_limits<uint64_t>::max();

// Visits the records of one page read at page_offset, of which valid_bytes
// were actually read, skipping blocks whose CSN is below min_csn (0 visits
// everything). Returns false if it stopped early, and the rest of the log must
// then be ignored: at a block whose CSN is above max_csn (block CSNs increase
// within a log), or at a block that is cut off by the end of the data read or
// has no valid CSN (a torn last write). Returns true if the whole page was
// visited.
bool ForEachRecordInPage(const char *page, uint64_t page_offset,
                         uint64_t valid_bytes, uint64_t min_csn,
                         const RecordFn &fn, uint64_t max_csn = kNoMaxCsn);

// Visits the records of a whole file, skipping blocks whose CSN is below
// min_csn; starts from the last page whose first CSN is <= min_csn and stops
// at the first block whose CSN is above max_csn or that is torn.
void ForEachRecord(const LogFile &file, char *buf, uint64_t page_size,
                   uint64_t min_csn, const RecordFn &fn,
                   uint64_t max_csn = kNoMaxCsn);

}  // namespace recovery
}  // namespace ermia
