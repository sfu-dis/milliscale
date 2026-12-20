#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include <glog/logging.h>

#include "io/io.h"

namespace ermia {

class CheckpointManager;

extern CheckpointManager* chkptmgr;

class CheckpointManager {
public:
  explicit CheckpointManager(size_t buffer_size)
      : buffer_size_(buffer_size),
        io_ctx_(io::backend()->create_context(1)),
        counter_(next_checkpoint_id()), current_buffer_idx_(0),
        buffer_offset_(0), current_file_(nullptr), file_offset_(0),
        has_last_io_(false) {
    buffers_[0].resize(buffer_size);
    buffers_[1].resize(buffer_size);
  }

  ~CheckpointManager() {
    if (buffer_offset_ > 0) {
      flush_current_buffer();
    }
    wait_last_io();
    close_current_file();
  }

  static void create(uint64_t buff_size) {
    chkptmgr = new CheckpointManager(buff_size);
  }

  void write_buffer(const void *data, uint32_t size) {
    const uint8_t *src = static_cast<const uint8_t *>(data);
    uint32_t remaining_size = size;

    while (remaining_size > 0) {
      size_t available_space = buffer_size_ - buffer_offset_;

      if (available_space == 0) {
        flush_current_buffer();
        available_space = buffer_size_;
      }

      size_t to_copy =
          std::min(static_cast<size_t>(remaining_size), available_space);
      std::memcpy(buffers_[current_buffer_idx_].data() + buffer_offset_, src,
                  to_copy);

      buffer_offset_ += to_copy;
      src += to_copy;
      remaining_size -= to_copy;
    }
  }

  void sync_buffer() {
    flush_current_buffer();
    wait_last_io();
    close_current_file();
  }

private:
  static bool parse_checkpoint_key(const std::string &key, uint64_t &id) {
    std::filesystem::path path(key);
    if (path.extension() != ".chkpt") {
      return false;
    }
    try {
      id = std::stoull(path.stem().string());
    } catch (...) {
      return false;
    }
    return true;
  }

  // One past the highest existing checkpoint id, so older checkpoints are
  // never overwritten.
  static uint64_t next_checkpoint_id() {
    uint64_t next = 0;
    for (const auto &object : io::backend()->list()) {
      uint64_t id = 0;
      if (parse_checkpoint_key(object.name, id)) {
        next = std::max(next, id + 1);
      }
    }
    return next;
  }

  void flush_current_buffer() {
    wait_last_io();

    if (buffer_offset_ > 0) {
      if (!current_file_) {
        io::OpenOptions opts;
        opts.create = true;
        current_file_ =
            io::backend()->open(std::to_string(counter_) + ".chkpt", opts);
        file_offset_ = 0;
      }

      io_ctx_->append(current_file_, buffers_[current_buffer_idx_].data(),
                      buffer_offset_, file_offset_, 0);
      has_last_io_ = true;

      file_offset_ += buffer_offset_;
    }

    // switch buffer idx
    current_buffer_idx_ = 1 - current_buffer_idx_;
    buffer_offset_ = 0;
  }

  void wait_last_io() {
    if (!has_last_io_)
      return;

    io::Completion c = io_ctx_->wait();
    LOG_IF(FATAL, c.res < 0) << "Checkpoint write failed: " << strerror(-c.res);
    has_last_io_ = false;
  }

  void close_current_file() {
    if (current_file_) {
      io::backend()->close(current_file_);
      current_file_ = nullptr;
      file_offset_ = 0;
      counter_++;
    }
  }

private:
  size_t buffer_size_;
  std::unique_ptr<io::Context> io_ctx_;
  uint64_t counter_;

  std::vector<uint8_t> buffers_[2];
  int current_buffer_idx_;
  size_t buffer_offset_;

  io::File *current_file_;
  uint64_t file_offset_;

  // Tracking async IO
  bool has_last_io_;
};

}
