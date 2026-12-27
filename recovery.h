#pragma once

#include <cstdint>
#include <functional>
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

// Visits the records of one page read at page_offset, skipping blocks whose
// CSN is below min_csn (0 visits everything).
void ForEachRecordInPage(const char *page, uint64_t page_offset,
                         uint64_t min_csn, const RecordFn &fn);

// Visits the records of a whole file, skipping blocks whose CSN is below
// min_csn; starts from the last page whose first CSN is <= min_csn.
void ForEachRecord(const LogFile &file, char *buf, uint64_t page_size,
                   uint64_t min_csn, const RecordFn &fn);

}  // namespace recovery
}  // namespace ermia
