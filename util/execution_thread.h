// Copyright (c) Meta Platforms, Inc. and affiliates.
// Licensed under the GPLv2 or Apache 2.0 license (see COPYING and
// LICENSE.Apache).
#pragma once

#include <cassert>
#include <functional>
#include <memory>
#include <utility>

#include "port/port.h"
#include "rocksdb/execution.h"

namespace ROCKSDB_NAMESPACE {

// Same join obligation as port::Thread. No process-wide executor selection.
class ExecutionThread {
 public:
  template <typename Fn, typename... Args>
  ExecutionThread(const rocksdb_execution_t* exec, Fn&& fn, Args&&... args)
      : exec_(exec) {
    if (exec) {
      auto* work = new std::function<void()>(
          std::bind(std::forward<Fn>(fn), std::forward<Args>(args)...));
      handle_ = exec->spawn(
          [](void* arg) {
            std::unique_ptr<std::function<void()>> run(
                static_cast<std::function<void()>*>(arg));
            (*run)();
          },
          work);
    } else {
      thread_ = port::Thread(std::forward<Fn>(fn), std::forward<Args>(args)...);
    }
  }

  ExecutionThread(ExecutionThread&& other) noexcept
      : exec_(other.exec_),
        handle_(std::exchange(other.handle_, nullptr)),
        thread_(std::move(other.thread_)) {}

  ~ExecutionThread() { assert(!handle_); }

  void join() {
    if (exec_) {
      exec_->join(std::exchange(handle_, nullptr));
    } else {
      thread_.join();
    }
  }

 private:
  const rocksdb_execution_t* exec_;
  void* handle_ = nullptr;
  port::Thread thread_;
};
}  // namespace ROCKSDB_NAMESPACE
