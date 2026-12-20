// Local storage: POSIX files under a directory, async I/O through io_uring.

#include <fcntl.h>
#include <liburing.h>
#include <string.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>

#include <glog/logging.h>

#include "../backends.h"

namespace ermia {
namespace io {

namespace {

struct LocalFile : File {
  LocalFile(std::string name, int fd) : File(std::move(name)), fd(fd) {}
  ~LocalFile() override {
    if (fd >= 0) {
      ::close(fd);
    }
  }
  int fd;
};

inline int fd_of(File *f) { return static_cast<LocalFile *>(f)->fd; }

class UringContext : public Context {
 public:
  explicit UringContext(uint32_t depth) {
    int ret = io_uring_queue_init(depth, &ring_, 0);
    LOG_IF(FATAL, ret != 0) << "Error setting up io_uring: " << strerror(-ret);
  }
  ~UringContext() override { io_uring_queue_exit(&ring_); }

  void append(File *file, const void *buf, uint64_t size, uint64_t offset,
              uint64_t tag) override {
    io_uring_sqe *sqe = get_sqe();
    io_uring_prep_write(sqe, fd_of(file), buf, size, offset);
    submit(sqe, tag);
  }

  void read(File *file, void *buf, uint64_t size, uint64_t offset,
            uint64_t tag) override {
    io_uring_sqe *sqe = get_sqe();
    io_uring_prep_read(sqe, fd_of(file), buf, size, offset);
    submit(sqe, tag);
  }

  bool peek(Completion &c) override {
    io_uring_cqe *cqe = nullptr;
    int ret = io_uring_peek_cqe(&ring_, &cqe);
    if (ret == -EAGAIN) {
      return false;
    }
    LOG_IF(FATAL, ret < 0) << "io_uring_peek_cqe: " << strerror(-ret);
    c.tag = cqe->user_data;
    c.res = cqe->res;
    io_uring_cqe_seen(&ring_, cqe);
    return true;
  }

 private:
  io_uring_sqe *get_sqe() {
    io_uring_sqe *sqe = io_uring_get_sqe(&ring_);
    LOG_IF(FATAL, !sqe) << "io_uring submission queue full";
    return sqe;
  }

  void submit(io_uring_sqe *sqe, uint64_t tag) {
    // Must be set after io_uring_prep_* (which resets user_data)
    sqe->user_data = tag;
    int nsubmitted = io_uring_submit(&ring_);
    LOG_IF(FATAL, nsubmitted != 1)
        << "io_uring_submit: " << strerror(-nsubmitted);
  }

  io_uring ring_;
};

class LocalBackend : public Backend {
 public:
  explicit LocalBackend(std::string dir) : dir_(std::move(dir)) {}

  const char *name() const override { return "local"; }

  File *open(const std::string &name, const OpenOptions &opts) override {
    std::string path = this->path(name);
    int flags;
    if (opts.create) {
      flags = O_RDWR | O_CREAT | O_TRUNC;
      if (opts.direct_io) {
        flags |= O_DIRECT;
      } else if (opts.log_segment) {
        flags |= O_SYNC;
      }
    } else {
      flags = O_RDONLY | (opts.direct_io ? O_DIRECT : 0);
    }
    int fd = ::open(path.c_str(), flags, 0644);
    if (fd < 0 && !opts.create && errno == ENOENT) {
      return nullptr;
    }
    LOG_IF(FATAL, fd < 0) << "Failed to open " << path << ": "
                          << strerror(errno);
    return new LocalFile(name, fd);
  }

  void close(File *file) override { delete file; }

  std::unique_ptr<Context> create_context(uint32_t depth) override {
    return std::make_unique<UringContext>(depth);
  }

  int64_t read(File *file, void *buf, uint64_t size,
               uint64_t offset) override {
    ssize_t n = ::pread(fd_of(file), buf, size, offset);
    if (n < 0) {
      LOG(ERROR) << "pread " << file->name << " @" << offset << ": "
                 << strerror(errno);
      return -1;
    }
    return n;
  }

  std::vector<ObjectInfo> list() override {
    namespace fs = std::filesystem;
    std::vector<ObjectInfo> out;
    std::error_code ec;
    for (const auto &entry : fs::directory_iterator(dir_, ec)) {
      if (entry.is_regular_file(ec)) {
        out.push_back({entry.path().filename().string(),
                       static_cast<uint64_t>(entry.file_size(ec))});
      }
    }
    LOG_IF(ERROR, ec) << "Failed to list " << dir_ << ": " << ec.message();
    return out;
  }

  std::unique_ptr<std::istream> open_istream(const std::string &name) override {
    auto in = std::make_unique<std::ifstream>(path(name), std::ios::binary);
    if (!*in) {
      return nullptr;
    }
    return in;
  }

  void append(const std::string &name, const void *buf,
              uint64_t size) override {
    std::string path = this->path(name);
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_SYNC, 0644);
    LOG_IF(FATAL, fd < 0) << "Failed to open " << path << ": "
                          << strerror(errno);
    const char *p = static_cast<const char *>(buf);
    while (size > 0) {
      ssize_t n = ::write(fd, p, size);
      LOG_IF(FATAL, n < 0) << "Failed to append to " << path << ": "
                           << strerror(errno);
      p += n;
      size -= n;
    }
    ::close(fd);
  }

 private:
  std::string path(const std::string &name) const {
    return (std::filesystem::path(dir_) / name).string();
  }

  std::string dir_;
};

}  // namespace

std::unique_ptr<Backend> make_local_backend(const Options &opts) {
  return std::make_unique<LocalBackend>(opts.local_dir);
}

}  // namespace io
}  // namespace ermia
