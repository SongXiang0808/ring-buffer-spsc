// ringbuffer_spsc.h
#pragma once
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdalign.h>
#include <stdlib.h>
#include <string.h>

#ifndef CACHELINE_SIZE
#define CACHELINE_SIZE 64
#endif

typedef struct {
  size_t capacity;   // 必须为 2 的幂（元素个数）
  size_t mask;
  size_t elem_size;
  void* buffer;

  // consumer 写 head; producer 只读 head
  alignas(CACHELINE_SIZE) atomic_size_t head;
  char _pad1[CACHELINE_SIZE - sizeof(atomic_size_t)];

  // producer 写 tail; consumer 只读 tail
  alignas(CACHELINE_SIZE) atomic_size_t tail;
  char _pad2[CACHELINE_SIZE - sizeof(atomic_size_t)];
} ring_spsc_t;

static inline int ring_is_power_of_two(size_t n) {
  return n && ((n & (n - 1)) == 0);
}

static inline int ring_spsc_init(ring_spsc_t* r, size_t capacity, size_t elem_size) {
  if (!ring_is_power_of_two(capacity) || capacity < 2 || elem_size == 0) return 0;

  r->capacity = capacity;
  r->mask = capacity - 1;
  r->elem_size = elem_size;

  size_t bytes = capacity * elem_size;
#if __STDC_VERSION__ >= 201112L
  r->buffer = aligned_alloc(CACHELINE_SIZE,
    (bytes + CACHELINE_SIZE - 1) & ~(CACHELINE_SIZE - 1));
#else
  r->buffer = malloc(bytes);
#endif
  if (!r->buffer) return 0;

  atomic_init(&r->head, 0);
  atomic_init(&r->tail, 0);
  return 1;
}

static inline void ring_spsc_destroy(ring_spsc_t* r) {
  free(r->buffer);
  r->buffer = NULL;
}

// 近似 size（用于调试/统计）
static inline size_t ring_spsc_size(const ring_spsc_t* r) {
  size_t h = atomic_load_explicit(&r->head, memory_order_relaxed);
  size_t t = atomic_load_explicit(&r->tail, memory_order_relaxed);
  return t - h;
}

// producer push：成功=1 满=0
static inline int ring_spsc_push(ring_spsc_t* r, const void* elem) {
  size_t t = atomic_load_explicit(&r->tail, memory_order_relaxed);
  size_t h = atomic_load_explicit(&r->head, memory_order_acquire);

  if (t - h == r->capacity) return 0; // full

  size_t idx = t & r->mask;
  void* dst = (char*)r->buffer + idx * r->elem_size;
  memcpy(dst, elem, r->elem_size);

  atomic_store_explicit(&r->tail, t + 1, memory_order_release);
  return 1;
}

// consumer pop：成功=1 空=0
static inline int ring_spsc_pop(ring_spsc_t* r, void* out_elem) {
  size_t h = atomic_load_explicit(&r->head, memory_order_relaxed);
  size_t t = atomic_load_explicit(&r->tail, memory_order_acquire);

  if (t == h) return 0; // empty

  size_t idx = h & r->mask;
  void* src = (char*)r->buffer + idx * r->elem_size;
  memcpy(out_elem, src, r->elem_size);

  atomic_store_explicit(&r->head, h + 1, memory_order_release);
  return 1;
}
