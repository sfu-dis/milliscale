#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <sched.h>
#include <pthread.h>
#include <condition_variable>

enum class TaskState { Ready, Running, Finished };

struct ThreadTask {
  ThreadTask();

  void init(std::function<void(void *)> func);
  TaskState start(void *arg);
  TaskState check();
  void close();
  void set_affinity(uint32_t cpu);

  void *arg_;
  std::function<void(void *)> func_;
  std::atomic<TaskState> state_;
  std::thread *t_;
  std::atomic<bool> stop_;

private:
  std::mutex mtx_;
  std::condition_variable cv_;
};
