// Copyright (c) Meta Platforms, Inc. and affiliates.
// Licensed under the GPLv2 or Apache 2.0 license (see COPYING and
// LICENSE.Apache).
#pragma once

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Optional execution primitives for an Env. All entries are required and the
// table must outlive the Env. Callbacks must not unwind through RocksDB.
// Mutex and condition constructors must not suspend or re-enter the DB.
// Shared lock buckets and write buffer managers must stay in one execution
// context. Handles are non-null; the executor must drain detached work.
// spawn runs fn(arg) exactly once. join consumes its handle; detach releases
// the handle without waiting. wait atomically releases the supplied mutex and
// reacquires it on return. Deadlines use now_micros; UINT64_MAX means no
// deadline. Return nonzero only on timeout. signal wakes one or all waiters.
typedef struct rocksdb_execution_t {
  void* (*spawn)(void (*fn)(void*), void* arg);
  void (*join)(void*);
  void (*detach)(void*);
  uint64_t (*thread_id)(void);
  uint64_t (*now_micros)(void);
  void (*sleep_micros)(int);
  void* (*new_mutex)(void);
  void (*delete_mutex)(void*);
  void (*lock)(void*);
  void (*unlock)(void*);
  void* (*new_cond)(void);
  void (*delete_cond)(void*);
  int (*wait)(void* cond, void* mutex, uint64_t deadline);
  void (*signal)(void* cond, int all);
} rocksdb_execution_t;

struct rocksdb_env_t* rocksdb_create_execution_env(const rocksdb_execution_t*);

#ifdef __cplusplus
}
#endif
