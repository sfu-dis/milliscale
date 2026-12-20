#include <stdexcept>
#include <thread>
#include "task.h"

ThreadTask::ThreadTask()
    : arg_(nullptr), state_(TaskState::Ready), t_(nullptr), stop_(false) {}

void ThreadTask::init(std::function<void(void *)> func) {
  func_ = func;
  t_ = new std::thread([this]{
    std::unique_lock<std::mutex> lock(mtx_);
    while (!stop_) {
      // wait blocking until start()
      // while (state_ != TaskState::Running) {
      //   std::this_thread::yield();
      //   continue;
      // }
      cv_.wait(lock, [this]{ return state_ == TaskState::Running || stop_; });
      if (stop_) break;
      lock.unlock();
      func_(arg_);
      arg_ = nullptr;
      lock.lock();
      state_ = TaskState::Finished;
    }
  });
}

TaskState ThreadTask::start(void *arg) {
  std::unique_lock<std::mutex> lock(mtx_);
  arg_ = arg;
  if (state_ == TaskState::Running) {
    throw std::runtime_error(
        "start() can only be called when state is Ready or Finished");
  }
  // run the actural function
  state_.store(TaskState::Running);
  cv_.notify_one();
  return state_;
}

TaskState ThreadTask::check() {
  return state_;
}

void ThreadTask::close() {
  {
    std::lock_guard<std::mutex> lock(mtx_);
    stop_ = true;
    cv_.notify_one();
  }
  if (t_ && t_->joinable()) t_->join();
  delete t_;
  t_ = nullptr;
}

void ThreadTask::set_affinity(uint32_t cpu) {
  if (!t_) return;
  pthread_t handle = t_->native_handle();
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(cpu, &cpuset);
  int rc = pthread_setaffinity_np(handle, sizeof(cpu_set_t), &cpuset);
}
