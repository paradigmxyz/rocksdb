// Copyright (c) Meta Platforms, Inc. and affiliates.
// Licensed under the GPLv2 or Apache 2.0 license (see COPYING and
// LICENSE.Apache).
#pragma once

#include <algorithm>
#include <array>
#include <deque>
#include <memory>
#include <vector>

#include "monitoring/instrumented_mutex.h"
#include "rocksdb/env.h"
#include "rocksdb/system_clock.h"

namespace ROCKSDB_NAMESPACE {

class ExecutionClock final : public SystemClockWrapper {
 public:
  explicit ExecutionClock(const rocksdb_execution_t* exec)
      : SystemClockWrapper(SystemClock::Default()), exec_(exec) {}
  const char* Name() const override { return "ExecutionClock"; }
  uint64_t NowMicros() override { return exec_->now_micros(); }
  uint64_t NowNanos() override { return NowMicros() * 1000; }
  uint64_t CPUMicros() override { return 0; }
  uint64_t CPUNanos() override { return 0; }
  void SleepForMicroseconds(int us) override { exec_->sleep_micros(us); }
  Status GetCurrentTime(int64_t* seconds) override {
    *seconds = static_cast<int64_t>(NowMicros() / 1000000);
    return Status::OK();
  }

 private:
  const rocksdb_execution_t* exec_;
};

// Preserve the filesystem and logger, but keep the queues, workers and
// clock local to this environment. Idle workers exit instead of parking.
class ExecutionEnv final : public EnvWrapper {
 public:
  explicit ExecutionEnv(const rocksdb_execution_t* exec)
      : EnvWrapper(Env::Default()), exec_(exec), threads_mu_(exec, nullptr) {
    system_clock_ = std::make_shared<ExecutionClock>(exec);
    for (auto& pool : pools_) pool = std::make_shared<Pool>(exec);
  }

  ~ExecutionEnv() override { WaitForJoin(); }
  const rocksdb_execution_t* GetExecution() const override { return exec_; }
  uint64_t GetThreadID() const override { return exec_->thread_id(); }
  uint64_t NowMicros() override { return system_clock_->NowMicros(); }
  uint64_t NowNanos() override { return system_clock_->NowNanos(); }
  uint64_t NowCPUNanos() override { return 0; }
  Status GetCurrentTime(int64_t* seconds) override {
    return system_clock_->GetCurrentTime(seconds);
  }
  void SleepForMicroseconds(int us) override { exec_->sleep_micros(us); }

  void StartThread(void (*fn)(void*), void* arg) override {
    InstrumentedMutexLock lock(&threads_mu_);
    threads_.push_back(exec_->spawn(fn, arg));
  }

  void WaitForJoin() override {
    std::vector<void*> threads;
    {
      InstrumentedMutexLock lock(&threads_mu_);
      threads.swap(threads_);
    }
    for (auto thread : threads) exec_->join(thread);
  }

  void Schedule(void (*fn)(void*), void* arg, Priority pri, void* tag,
                void (*cancel)(void*)) override {
    auto pool = pools_[pri];
    InstrumentedMutexLock lock(&pool->mu);
    pool->queue.push_back({fn, arg, tag, cancel});
    Dispatch(pool);
  }

  int UnSchedule(void* tag, Priority pri) override {
    auto pool = pools_[pri];
    std::vector<Job> removed;
    {
      InstrumentedMutexLock lock(&pool->mu);
      auto& queue = pool->queue;
      for (auto it = queue.begin(); it != queue.end();) {
        if (it->tag == tag) {
          removed.push_back(*it);
          it = queue.erase(it);
        } else {
          ++it;
        }
      }
    }
    for (const auto& job : removed) {
      if (job.cancel) job.cancel(job.arg);
    }
    return static_cast<int>(removed.size());
  }

  unsigned int GetThreadPoolQueueLen(Priority pri) const override {
    InstrumentedMutexLock lock(&pools_[pri]->mu);
    return static_cast<unsigned int>(pools_[pri]->queue.size());
  }

  int GetBackgroundThreads(Priority pri) override {
    InstrumentedMutexLock lock(&pools_[pri]->mu);
    return pools_[pri]->limit;
  }

  void SetBackgroundThreads(int n, Priority pri) override {
    InstrumentedMutexLock lock(&pools_[pri]->mu);
    pools_[pri]->limit = std::max(0, n);
    Dispatch(pools_[pri]);
  }

  void IncBackgroundThreadsIfNeeded(int n, Priority pri) override {
    InstrumentedMutexLock lock(&pools_[pri]->mu);
    pools_[pri]->limit = std::max(n, pools_[pri]->limit);
    Dispatch(pools_[pri]);
  }

 private:
  struct Job {
    void (*fn)(void*);
    void* arg;
    void* tag;
    void (*cancel)(void*);
  };

  struct Pool {
    explicit Pool(const rocksdb_execution_t* exec) : mu(exec, nullptr) {}
    InstrumentedMutex mu;
    std::deque<Job> queue;
    int limit = 0;
    int workers = 0;
  };

  // Workers can outlive the last job's DB. Only retain the queue, not the Env.
  static void Work(void* arg) {
    std::unique_ptr<std::shared_ptr<Pool>> owner(
        static_cast<std::shared_ptr<Pool>*>(arg));
    auto& pool = **owner;
    for (;;) {
      Job job;
      {
        InstrumentedMutexLock lock(&pool.mu);
        if (pool.queue.empty() || pool.workers > pool.limit) {
          --pool.workers;
          return;
        }
        job = pool.queue.front();
        pool.queue.pop_front();
      }
      job.fn(job.arg);
    }
  }

  void Dispatch(const std::shared_ptr<Pool>& pool) {
    for (size_t i = 0; i < pool->queue.size() && pool->workers < pool->limit;
         ++i) {
      ++pool->workers;
      exec_->detach(exec_->spawn(Work, new std::shared_ptr<Pool>(pool)));
    }
  }

  const rocksdb_execution_t* exec_;
  std::array<std::shared_ptr<Pool>, TOTAL> pools_;
  InstrumentedMutex threads_mu_;
  std::vector<void*> threads_;
};
}  // namespace ROCKSDB_NAMESPACE
