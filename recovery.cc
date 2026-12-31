#include "recovery.h"

#include <algorithm>
#include <regex>

namespace ermia {
namespace recovery {

namespace {

// Parses "tlog-XXXXXXXX-YYYYYYYY" (hex) into (log_id, seg_num).
bool ParseLogName(const std::string &name, uint32_t *log_id,
                  uint32_t *seg_num) {
  static const std::regex pattern("^tlog-([0-9a-fA-F]{8})-([0-9a-fA-F]{8})$");
  std::smatch m;
  if (!std::regex_match(name, m, pattern)) {
    return false;
  }
  *log_id = static_cast<uint32_t>(std::stoul(m[1].str(), nullptr, 16));
  *seg_num = static_cast<uint32_t>(std::stoul(m[2].str(), nullptr, 16));
  return true;
}

// Every page starts with the number of log blocks it holds, followed by the
// blocks back to back; each block occupies sizeof(log_block) + capacity.
inline uint64_t PageBlockCount(const char *page) {
  return *reinterpret_cast<const uint64_t *>(page);
}

inline const dlog::log_block *PageFirstBlock(const char *page) {
  return reinterpret_cast<const dlog::log_block *>(page + sizeof(uint64_t));
}

inline const dlog::log_block *NextBlock(const dlog::log_block *lb) {
  return reinterpret_cast<const dlog::log_block *>(lb->payload + lb->capacity);
}

// The last write to a log may be torn (e.g., the process was killed mid-write),
// leaving a page shorter than its header claims, possibly cutting a block, or
// a run of zeros. A block is usable only if it lies entirely within the bytes
// actually read and carries a real CSN; the first one that does not marks the
// end of the durable log. That write never completed, so none of its
// transactions were acknowledged.
bool BlockIsValid(const char *page, uint64_t valid_bytes,
                  const dlog::log_block *lb) {
  uint64_t start = reinterpret_cast<const char *>(lb) - page;
  if (start + sizeof(dlog::log_block) > valid_bytes) {
    return false;
  }
  if (lb->csn == 0 || lb->csn == dlog::INVALID_TLOG_CSN ||
      lb->payload_size > lb->capacity) {
    return false;
  }
  return start + sizeof(dlog::log_block) + lb->capacity <= valid_bytes;
}

uint64_t PageFirstCsn(const char *page, uint64_t valid_bytes) {
  if (valid_bytes < sizeof(uint64_t) || PageBlockCount(page) == 0) {
    return 0;
  }
  const dlog::log_block *lb = PageFirstBlock(page);
  return BlockIsValid(page, valid_bytes, lb) ? lb->csn : 0;
}

void ForEachRecordInBlock(const dlog::log_block *lb, uint64_t block_offset,
                          const RecordFn &fn) {
  uint32_t pos = 0;
  while (pos + sizeof(dlog::log_record) <= lb->payload_size) {
    auto *rec = reinterpret_cast<const dlog::log_record *>(lb->payload + pos);
    fn(*lb, *rec, block_offset + sizeof(dlog::log_record) + pos);
    pos += align_up(rec->size + sizeof(dlog::log_record));
  }
}

// Binary-searches for the last page whose first CSN is <= target_csn.
uint64_t FindFirstReplayPage(const LogFile &file, char *buf,
                             uint64_t page_size, uint64_t target_csn) {
  if (target_csn <= 1) {
    return 0;
  }

  uint64_t lo = 0;
  uint64_t hi = (file.size + page_size - 1) / page_size;
  uint64_t candidate = 0;
  while (lo < hi) {
    uint64_t mid = lo + (hi - lo) / 2;
    int64_t bytes = ReadPage(file, buf, page_size, mid * page_size);
    if (bytes <= 0) {
      hi = mid;
      continue;
    }
    uint64_t first_csn = PageFirstCsn(buf, bytes);
    if (first_csn && first_csn <= target_csn) {
      candidate = mid;
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return std::min(candidate * page_size, file.size);
}

}  // namespace

LogFile::LogFile(io::File *file, std::string name, uint64_t size,
                 uint32_t log_id, uint32_t seg_num)
    : file(file), name(std::move(name)), size(size), log_id(log_id),
      seg_num(seg_num) {}

LogFile::LogFile(LogFile &&other) noexcept
    : file(std::exchange(other.file, nullptr)), name(std::move(other.name)),
      size(other.size), log_id(other.log_id), seg_num(other.seg_num) {}

LogFile &LogFile::operator=(LogFile &&other) noexcept {
  if (this != &other) {
    if (file) {
      io::backend()->close(file);
    }
    file = std::exchange(other.file, nullptr);
    name = std::move(other.name);
    size = other.size;
    log_id = other.log_id;
    seg_num = other.seg_num;
  }
  return *this;
}

LogFile::~LogFile() {
  if (file) {
    io::backend()->close(file);
  }
}

std::vector<LogFile> DiscoverLogFiles() {
  std::vector<LogFile> files;
  auto *backend = io::backend();
  for (const auto &object : backend->list()) {
    uint32_t log_id, seg_num;
    if (!ParseLogName(object.name, &log_id, &seg_num)) {
      continue;
    }
    if (auto *file = backend->open(object.name, io::OpenOptions{})) {
      files.emplace_back(file, object.name, object.size, log_id, seg_num);
    }
  }
  return files;
}

std::map<uint64_t, std::vector<std::pair<uint64_t, uint64_t>>> GroupBySegment(
    const std::vector<LogFile> &files) {
  std::map<uint64_t, std::vector<std::pair<uint64_t, uint64_t>>> out;
  for (uint64_t i = 0; i < files.size(); ++i) {
    out[files[i].log_id].emplace_back(files[i].seg_num, i);
  }
  for (auto &kv : out) {
    std::sort(kv.second.begin(), kv.second.end());
  }
  return out;
}

int64_t ReadPage(const LogFile &file, char *buf, uint64_t page_size,
                 uint64_t offset) {
  return io::backend()->read(file.file, buf, page_size, offset);
}

bool ForEachRecordInPage(const char *page, uint64_t page_offset,
                         uint64_t valid_bytes, uint64_t min_csn,
                         const RecordFn &fn, uint64_t max_csn) {
  if (valid_bytes < sizeof(uint64_t)) {
    return false;
  }
  const dlog::log_block *lb = PageFirstBlock(page);
  for (uint64_t n = PageBlockCount(page); n > 0; --n, lb = NextBlock(lb)) {
    if (!BlockIsValid(page, valid_bytes, lb) || lb->csn > max_csn) {
      return false;
    }
    if (lb->csn < min_csn) {
      continue;
    }
    uint64_t block_offset =
        page_offset + (reinterpret_cast<const char *>(lb) - page);
    ForEachRecordInBlock(lb, block_offset, fn);
  }
  return true;
}

void ForEachRecord(const LogFile &file, char *buf, uint64_t page_size,
                   uint64_t min_csn, const RecordFn &fn, uint64_t max_csn) {
  uint64_t offset = FindFirstReplayPage(file, buf, page_size, min_csn);
  while (offset < file.size) {
    int64_t bytes = ReadPage(file, buf, page_size, offset);
    if (bytes <= 0) {
      break;
    }
    if (!ForEachRecordInPage(buf, offset, bytes, min_csn, fn, max_csn)) {
      break;
    }
    offset += bytes;
  }
}

}  // namespace recovery
}  // namespace ermia
