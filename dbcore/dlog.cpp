#include <atomic>
#include <dirent.h>
#include <vector>

#include <zstd.h>

#include "../engine.h"
#include "../macros.h"
#include "dlog.h"
#include "sm-common.h"
#include "sm-config.h"
#include "sm-thread.h"

namespace ermia {

namespace dlog {

// Segment file name template: tlog-id-segnum
#define SEGMENT_FILE_NAME_FMT "tlog-%08x-%08x"
#define SEGMENT_FILE_NAME_BUFSZ sizeof("tlog-01234567-01234567")

thread_local char segment_name_buf[SEGMENT_FILE_NAME_BUFSZ];

std::vector<tls_log *> tlogs;

std::atomic<uint32_t> log_count(0);

std::atomic<uint64_t> current_csn(1);

std::vector<uint64_t> thread_begin_csns;

std::mutex tls_log_lock;
std::mutex log_count_adjust_lock;

std::thread *pcommit_thread;
std::condition_variable pcommit_daemon_cond;
std::mutex pcommit_daemon_lock;
std::atomic<bool> pcommit_daemon_has_work(false);

uint64_t get_min_thread_begin_csn() {
  uint64_t min_global_csn = ~uint64_t{0};
  for (auto b : dlog::thread_begin_csns) {
    if (b > 0 && b < min_global_csn) {
      min_global_csn = b;
    }
  }
  return min_global_csn;
}

void flush_all() {
  // Flush rest blocks
  for (auto &tlog : tlogs) {
    tlog->last_flush();
  }
}

void dequeue_committed_xcts() {
  for (auto &tlog : tlogs) {
    tlog->dequeue_committed_xcts(true);
  }
}

void wakeup_commit_daemon() {
  pcommit_daemon_lock.lock();
  pcommit_daemon_has_work = true;
  pcommit_daemon_lock.unlock();
  pcommit_daemon_cond.notify_all();
}

void try_adjust_log_count(tls_log *completed_log) {
  if (!ermia::config::auto_detect) {
    return;
  }

  std::unique_lock<std::mutex> adjust_lg(log_count_adjust_lock,
                                         std::try_to_lock);
  if (!adjust_lg.owns_lock()) {
    return;
  }

  if (!completed_log->last_logbuf_fill_duration_us ||
      !completed_log->last_logbuf_io_duration_us) {
    return;
  }

  uint32_t old_count = log_count.load(std::memory_order_acquire);
  double fill_time_us =
      static_cast<double>(completed_log->last_logbuf_fill_duration_us);
  double io_time_us =
      static_cast<double>(completed_log->last_logbuf_io_duration_us);

  if (old_count > 1) {
    double new_fill_time_us =
        fill_time_us * static_cast<double>(old_count) /
        static_cast<double>(old_count - 1);
    if (new_fill_time_us > io_time_us * 1.8) {
      tls_log *inactive_log = tlogs[old_count - 1];
      std::unique_lock<std::mutex> inactive_lg(inactive_log->lock,
                                               std::try_to_lock);
      if (!inactive_lg.owns_lock()) {
        return;
      }
      if (inactive_log->iostate.load(std::memory_order_acquire) ==
          tls_log::IOState::Flushing) {
        if (inactive_log->poll_flush(true)) {
          inactive_log->iostate = tls_log::IOState::Idle;
        } else {
          return;
        }
      }
      inactive_log->active.store(false, std::memory_order_release);
      log_count.store(old_count - 1, std::memory_order_release);
      if (!inactive_log->nothing_in_logbuf()) {
        if (inactive_log->last_open_new_logbuf !=
            std::chrono::steady_clock::time_point{}) {
          auto end = std::chrono::steady_clock::now();
          inactive_log->last_logbuf_fill_duration_us =
              std::chrono::duration_cast<std::chrono::microseconds>(
                  end - inactive_log->last_open_new_logbuf)
                  .count();
          inactive_log->logbuf_fill_total_duration_us +=
              inactive_log->last_logbuf_fill_duration_us;
          ++inactive_log->logbuf_fill_count;
        }
        uint64_t aligned_size = inactive_log->logbuf_size;
        inactive_log->current_lsn +=
            (aligned_size - inactive_log->logbuf_offset);
        inactive_log->logbuf_offset = aligned_size;
        inactive_log->issue_flush(inactive_log->active_logbuf,
                                  inactive_log->logbuf_offset);
      }
      return;
    }
  }

  if (fill_time_us * 0.9 < io_time_us && old_count < tlogs.size()) {
    tls_log *active_log = tlogs[old_count];
    std::unique_lock<std::mutex> active_lg(active_log->lock, std::try_to_lock);
    if (!active_lg.owns_lock()) {
      return;
    }
    if (active_log->iostate.load(std::memory_order_acquire) ==
        tls_log::IOState::Flushing) {
      if (active_log->poll_flush(true)) {
        active_log->iostate = tls_log::IOState::Idle;
      } else {
        return;
      }
    }
    active_log->last_open_new_logbuf = std::chrono::steady_clock::now();
    active_log->active.store(true, std::memory_order_release);
    log_count.store(old_count + 1, std::memory_order_release);
  }
}

void commit_daemon() {
  auto timeout = std::chrono::milliseconds(ermia::config::pcommit_timeout_ms);
  while (!ermia::config::IsShutdown()) {
    if (pcommit_daemon_has_work) {
      dequeue_committed_xcts();
    } else {
      std::unique_lock<std::mutex> lock(pcommit_daemon_lock);
      pcommit_daemon_cond.wait_for(lock, timeout);
      pcommit_daemon_has_work = false;
    }
  }
}

void initialize() {
  uint32_t max_logs =
      std::max(ermia::config::loaders, ermia::config::worker_threads);
  ALWAYS_ASSERT(ermia::config::n_combine_log);
  log_count.store((max_logs + ermia::config::n_combine_log - 1) /
                      ermia::config::n_combine_log,
                  std::memory_order_release);

  for (uint32_t i = 0; i < max_logs; i++) {
    dlog::tls_log *tlog = new dlog::tls_log();
    dlog::tlogs.push_back(tlog);
    tlog->initialize(dlog::tlogs.size() - 1, numa_node_of_cpu(sched_getcpu()),
                     config::log_buffer_kb, config::log_segment_mb);
    dlog::thread_begin_csns.push_back(0);
    tlog->tcommitter.set_tls_non_durable_csn(INVALID_CSN);
  }

  if (ermia::config::pcommit_thread) {
    pcommit_thread = new std::thread(commit_daemon);
  }
}

void uninitialize() {
  if (ermia::config::pcommit_thread) {
    pcommit_thread->join();
    delete pcommit_thread;
  }
}

void tls_log::initialize(uint32_t log_id, uint32_t node, uint64_t logbuf_kb,
                         uint64_t max_segment_mb) {
  std::lock_guard<std::mutex> lock(tls_log_lock);
  id = log_id;
  numa_node = node;
  iostate = IOState::Idle;
  active.store(log_id < log_count.load(std::memory_order_acquire),
               std::memory_order_release);
  logbuf_size = logbuf_kb * ermia::config::KB;
  int pmret = posix_memalign((void **)&logbuf[0], PAGE_SIZE, logbuf_size * 3);
  LOG_IF(FATAL, pmret) << "Unable to allocate log buffers";
  logbuf[1] = logbuf[0] + logbuf_size;
  logbuf[2] = logbuf[1] + logbuf_size;

  segment_size = max_segment_mb * ermia::config::MB;
  LOG_IF(FATAL, segment_size > SEGMENT_MAX_SIZE)
      << "Unable to allocate log buffer";
  holes = 0;
  active_logbuf = logbuf[0];
  ((io_block*) active_logbuf)->num = 0;
  logbuf_offset = sizeof(io_block);

  durable_lsn = 0;
  current_lsn = 0;
  flush_count = 0;
  last_open_new_logbuf = std::chrono::steady_clock::now();
  last_logbuf_fill_duration_us = 0;
  logbuf_fill_total_duration_us = 0;
  logbuf_fill_count = 0;
  current_io_start = std::chrono::steady_clock::time_point{};
  last_logbuf_io_duration_us = 0;
  logbuf_io_total_duration_us = 0;
  logbuf_io_count = 0;
  lock_acquire_count = 0;
  failed_lock_acquire_count = 0;
  lock_contention_ewma = 0;

  // Create a new segment
  segments.reserve(
      16); // Each log will have at most 16 segments (base on fat_ptr)
  if (!ermia::config::recovery) {
    create_segment();
    current_segment()->start_offset = current_lsn;
  }
  DLOG(INFO) << "Log " << id << ": new segment " << segments.size() - 1
             << ", start lsn " << current_lsn;

  // At most one flush is in flight at any time
  io_ctx = io::backend()->create_context(2);

  // Initialize committer
  tcommitter.initialize(log_id);
}

void tls_log::uninitialize() {
  std::lock_guard<std::mutex> lg(lock);
  if (!nothing_in_logbuf()) {
    if (last_open_new_logbuf != std::chrono::steady_clock::time_point{}) {
      auto end = std::chrono::steady_clock::now();
      last_logbuf_fill_duration_us =
          std::chrono::duration_cast<std::chrono::microseconds>(
              end - last_open_new_logbuf)
              .count();
      logbuf_fill_total_duration_us += last_logbuf_fill_duration_us;
      ++logbuf_fill_count;
    }
    uint64_t aligned_size = logbuf_size;
    current_lsn += (aligned_size - logbuf_offset);
    logbuf_offset = aligned_size;
    issue_flush(active_logbuf, logbuf_offset);
    poll_flush();
  }
  io_ctx.reset();
}

void tls_log::enqueue_flush() {
  std::lock_guard<std::mutex> lg(lock);
  if (iostate == IOState::Flushing) {
    poll_flush();
    iostate = IOState::Idle;
  }

  if (!nothing_in_logbuf()) {
    if (last_open_new_logbuf != std::chrono::steady_clock::time_point{}) {
      auto end = std::chrono::steady_clock::now();
      last_logbuf_fill_duration_us =
          std::chrono::duration_cast<std::chrono::microseconds>(
              end - last_open_new_logbuf)
              .count();
      logbuf_fill_total_duration_us += last_logbuf_fill_duration_us;
      ++logbuf_fill_count;
    }
    uint64_t aligned_size = logbuf_size;
    current_lsn += (aligned_size - logbuf_offset);
    logbuf_offset = aligned_size;
    issue_flush(active_logbuf, logbuf_offset);
    last_open_new_logbuf = std::chrono::steady_clock::now();
    if (ermia::config::sync_io) {
      poll_flush();
      iostate = IOState::Idle;
    }
  }
}

void tls_log::last_flush() {
  std::lock_guard<std::mutex> lg(lock);
  if (iostate == IOState::Flushing) {
    poll_flush();
    iostate = IOState::Idle;
  }

  if (!nothing_in_logbuf()) {
    if (last_open_new_logbuf != std::chrono::steady_clock::time_point{}) {
      auto end = std::chrono::steady_clock::now();
      last_logbuf_fill_duration_us =
          std::chrono::duration_cast<std::chrono::microseconds>(
              end - last_open_new_logbuf)
              .count();
      logbuf_fill_total_duration_us += last_logbuf_fill_duration_us;
      ++logbuf_fill_count;
    }
    uint64_t aligned_size = logbuf_size;
    current_lsn += (aligned_size - logbuf_offset);
    logbuf_offset = aligned_size;
    issue_flush(active_logbuf, logbuf_offset);
    poll_flush();
    iostate = IOState::Idle;
  } else { // increase csn if no write transactions in the buffer
    tcommitter.set_tls_durable_csn(current_csn - 1);
    tcommitter.set_tls_non_durable_csn(INVALID_CSN);
  }
  if (ermia::config::is_general_bucket) {
    create_segment();
    current_segment()->start_offset = current_lsn;
  }
}

// Per-thread queue for reading log segments
static io::Context *tls_read_ctx() {
  thread_local std::unique_ptr<io::Context> ctx;
  if (unlikely(!ctx)) {
    ctx = io::backend()->create_context(1024);
  }
  return ctx.get();
}

// Completions that arrived while the thread was waiting for another tag
thread_local std::vector<io::Completion> tls_read_stash;

void issue_read(segment *seg, char *buf, uint64_t size, uint64_t offset,
                void *user_data) {
  tls_read_ctx()->read(seg->file, buf, size, offset,
                       static_cast<uint64_t>(*(int *)user_data));
}

bool peek_read(void *user_data, uint32_t read_size) {
  uint64_t tag = static_cast<uint64_t>(*(int *)user_data);
  io::Completion c;
  auto it = std::find_if(tls_read_stash.begin(), tls_read_stash.end(),
                         [tag](const io::Completion &x) { return x.tag == tag; });
  if (it != tls_read_stash.end()) {
    c = *it;
    tls_read_stash.erase(it);
  } else if (!tls_read_ctx()->peek(c)) {
    // Nothing yet - caller should retry later
    return false;
  } else if (c.tag != tag) {
    tls_read_stash.push_back(c);
    return false;
  }
  LOG_IF(FATAL, c.res != read_size)
      << "Log read returned " << c.res << ", expected " << read_size;
  return true;
}

void tls_log::issue_flush(const char *buf, uint64_t size) {
  if (iostate == IOState::Flushing) {
    poll_flush();
    iostate = IOState::Idle;
  }

  iostate = IOState::Flushing;
  last_flush_size = size;
  last_segment = current_segment();

  if (ermia::config::log_compress) {
    size = align_up(ZSTD_compress(logbuf[2], logbuf_size, buf, size, 1),
                    PAGE_SIZE);
    buf = logbuf[2];
  }

  // wait for others to populate log block
  while (holes) {
  };

  current_io_start = std::chrono::steady_clock::now();
  // Issue an async I/O to flush the buffer into the current open segment.
  // Encode data size which is useful upon completion (to add to durable_lsn)
  io_ctx->append(current_segment()->file, buf, size, current_segment()->size,
                 size);

  current_segment()->append_count.fetch_add(1 + segment::DIRTY_BIT,
                                            std::memory_order_release);
  current_segment()->expected_size += size;
  switch_log_buffers();
  current_segment()->append_count.fetch_add(segment::DIRTY_BIT,
                                            std::memory_order_release);
  flush_count ++;
}

bool tls_log::poll_flush(bool peek_once) {
  io::Completion c;
  if (peek_once) {
    if (!io_ctx->peek(c)) {
      return false;
    }
  } else {
    c = io_ctx->wait();
  }
  LOG_IF(FATAL, c.res < 0) << "Error in async operation: " << strerror(-c.res);

  durable_lsn += last_flush_size;
  last_segment->size.fetch_add(last_flush_size, std::memory_order_release);
  if (current_io_start != std::chrono::steady_clock::time_point{}) {
    auto io_end = std::chrono::steady_clock::now();
    last_logbuf_io_duration_us =
        std::chrono::duration_cast<std::chrono::microseconds>(
            io_end - current_io_start)
            .count();
    logbuf_io_total_duration_us += last_logbuf_io_duration_us;
    ++logbuf_io_count;
    current_io_start = std::chrono::steady_clock::time_point{};
  }

  constexpr double kLockContentionEwmaAlpha = 0.1;
  double lock_contention_sample =
      lock_acquire_count
          ? static_cast<double>(failed_lock_acquire_count) /
                static_cast<double>(lock_acquire_count)
          : 0;
  lock_contention_ewma =
      kLockContentionEwmaAlpha * lock_contention_sample +
      (1 - kLockContentionEwmaAlpha) * lock_contention_ewma;
  lock_acquire_count = 0;
  failed_lock_acquire_count = 0;
  try_adjust_log_count(this);

  // get last tls durable csn
  uint64_t last_tls_durable_csn =
      (active_logbuf == logbuf[0]) ? last_csns[1] : last_csns[0];

  // Get the current non durable csn (or INVALID CSN)
  uint64_t current_non_durable_csn =
      (active_logbuf == logbuf[0]) ? first_csns[0] : first_csns[1];

  // Set the tls non-durable csn and durable csn
  tcommitter.set_tls_durable_csn(last_tls_durable_csn);
  tcommitter.set_tls_non_durable_csn(current_non_durable_csn);

  if (ermia::config::pcommit_thread) {
    dlog::wakeup_commit_daemon();
  } else {
    dlog::dequeue_committed_xcts();
  }
  return true;
}

void tls_log::create_segment() {
  snprintf(segment_name_buf, sizeof(segment_name_buf), SEGMENT_FILE_NAME_FMT,
           id, (unsigned int)segments.size());
  segments.push_back(new segment(segment_name_buf, true, logbuf_size));
}

uint64_t tls_log::align_up_flush_size(uint64_t size) {
  if (ermia::config::is_general_bucket) {
    return logbuf_size;
  }
  // Pad to PAGE_SIZE boundary if dio is enabled
  if (ermia::config::log_direct_io) {
    size = align_up(size, PAGE_SIZE);
    LOG_IF(FATAL, size > logbuf_size)
        << "Aligned log buffer data size > log buffer size";
  }
  return size;
}

log_block *tls_log::allocate_log_block(uint32_t payload_size,
                                       uint64_t *out_cur_lsn,
                                       uint64_t *out_seg_num,
                                       transaction *txn,
                                       bool &retry) {
  retry = false;
  uint32_t alloc_size = payload_size + sizeof(log_block);
  LOG_IF(FATAL, alloc_size > logbuf_size) << "Total size too big";
  txn->xc->logid = id;
  // Read only, enqueue csn
  // We can assume this is already durable
  // So it's end csn is useless, just make sure all it's dependency is committed
  if (payload_size == 0) {
    txn->xc->end = txn->xc->begin - 1;
    if (ermia::config::pcommit) {
      std::unique_lock<std::mutex> lg(lock, std::defer_lock);
      bool try_lock_failed = !lg.try_lock();
      if (try_lock_failed) {
        lg.lock();
      }
      ++lock_acquire_count;
      if (try_lock_failed) {
        ++failed_lock_acquire_count;
      }
      if (!active.load(std::memory_order_acquire)) {
        retry = true;
        return nullptr;
      }
      enqueue_committed_xct(txn->xc->end, txn->max_dependent_csn, txn->is_local_log);
    }
    return nullptr;
  }

  std::unique_lock<std::mutex> lg(lock, std::defer_lock);
  bool try_lock_failed = !lg.try_lock();
  if (try_lock_failed) {
    lg.lock();
  }
  ++lock_acquire_count;
  if (try_lock_failed) {
    ++failed_lock_acquire_count;
  }
  if (!active.load(std::memory_order_acquire)) {
    retry = true;
    return nullptr;
  }

  bool is_first_txn = is_buffer_head(payload_size);
  if (tcommitter.is_empty() && is_first_txn) {
    tcommitter.set_dirty_flag();
    txn->xc->end = dlog::current_csn.fetch_add(1);
    enqueue_committed_xct(txn->xc->end, txn->max_dependent_csn, txn->is_local_log);
    tcommitter.set_tls_non_durable_csn(txn->xc->end);
  } else {
    txn->xc->end = dlog::current_csn.fetch_add(1);
    enqueue_committed_xct(txn->xc->end, txn->max_dependent_csn, txn->is_local_log);
  }
  auto block_csn = txn->xc->end;

  // If this allocated log block would span across segments, we need a new
  // segment.
  bool create_new_segment = false;
  if (alloc_size + logbuf_offset + current_segment()->expected_size >
      segment_size) {
    create_new_segment = true;
  }

  // If the allocated size exceeds the available space in the active logbuf,
  // or we need to create a new segment for this log block,
  // flush the active logbuf, and switch to the other logbuf.
  if (alloc_size + logbuf_offset > logbuf_size || create_new_segment) {
    if (!nothing_in_logbuf()) {
      if (last_open_new_logbuf != std::chrono::steady_clock::time_point{}) {
        auto end = std::chrono::steady_clock::now();
        last_logbuf_fill_duration_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                end - last_open_new_logbuf)
                .count();
        logbuf_fill_total_duration_us += last_logbuf_fill_duration_us;
        ++logbuf_fill_count;
      }
      // Pad to 4K boundary if dio is enabled
      uint64_t aligned_size = logbuf_size;
      current_lsn += (aligned_size - logbuf_offset);
      logbuf_offset = aligned_size;
      issue_flush(active_logbuf, logbuf_offset);
      // after flush, we will switch log buffer, which will reset current first
      // csn
      set_first_csn(block_csn); // set first csn
      if (ermia::config::sync_io) {
        poll_flush();
        iostate = IOState::Idle;
      }
      last_open_new_logbuf = std::chrono::steady_clock::now();
    }
    if (create_new_segment ||
        (!ermia::config::is_general_bucket && // for onezone bucket, need to
                                              // create new segment
         current_segment()->append_count >= ermia::config::max_appends)) {
      create_segment();
      current_segment()->start_offset = current_lsn;
    }
  }
  ((io_block*) active_logbuf)->num ++;

  log_block *lb = (log_block *)(active_logbuf + logbuf_offset);
  logbuf_offset += alloc_size;
  if (out_cur_lsn) {
    *out_cur_lsn = current_lsn;
  }
  current_lsn += alloc_size;

  if (out_seg_num) {
    *out_seg_num = segments.size() - 1;
  }

  new (lb) log_block(payload_size);

  if (iostate == IOState::Flushing) {
    if (poll_flush(true)) {
      iostate = IOState::Idle;
    }
  }

  set_last_csn(block_csn);
  // CSN must be made available here - after this the caller will start to
  // use the block to populate individual log records into the block, and
  // each log record needs to carry a CSN so that during recovery/read op
  // the newly instantiated record can directly be filled out with its CSN
  lb->csn = block_csn;
  holes ++;
  return lb;
}

void tls_log::enqueue_committed_xct(uint64_t csn, uint64_t max_dependent_csn, bool is_local_log) {
  tcommitter._commit_queue->push_back(csn, max_dependent_csn, is_local_log);
}

segment::segment(const char *segname, bool create, uint64_t chunk_size)
    : size(0), expected_size(0), append_count(0) {
  io::OpenOptions opts;
  opts.create = create;
  opts.direct_io = ermia::config::log_direct_io;
  opts.log_segment = true;
  opts.chunk_size = chunk_size;
  file = io::backend()->open(segname, opts);
  LOG_IF(FATAL, !file) << "Failed to open log segment " << segname;
  strcpy(name, segname);
}

segment::~segment() { io::backend()->close(file); }

} // namespace dlog

} // namespace ermia
