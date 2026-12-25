use bytes::Bytes;
use parking_lot::Mutex;
use std::alloc::{AllocError, Allocator, Global, Layout};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Cached raw memory slab owned by [`SlabAllocator`].
struct SlabEntry {
    ptr: NonNull<u8>,
    layout: Layout,
}

// Safety: Each cached slab is exclusively owned by the pool while in the free list
// and no references exist to its backing allocation.
unsafe impl Send for SlabEntry {}

struct SlabPoolInner {
    slab_size: usize,
    min_pool_size: usize,
    max_pool_size: usize,
    max_cached: usize,
    free_list: Mutex<Vec<SlabEntry>>,
    hits: AtomicU64,
    misses: AtomicU64,
    recycled: AtomicU64,
}

impl Drop for SlabPoolInner {
    fn drop(&mut self) {
        let entries = self.free_list.get_mut();
        for entry in entries.drain(..) {
            // Safety: Every entry in `free_list` was allocated via `Global.allocate(entry.layout)`.
            unsafe {
                Global.deallocate(entry.ptr, entry.layout);
            }
        }
    }
}

/// Snapshot of [`SlabAllocator`] pool statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlabAllocatorStats {
    pub hits: u64,
    pub misses: u64,
    pub recycled: u64,
    pub cached_slabs: usize,
}

/// Reusable slab memory allocator implementing Rust 1.100's stabilized [`std::alloc::Allocator`].
///
/// Designed for `Vec<u8, SlabAllocator>` multipart upload/download/tar-stream buffers so large
/// 5–64 MiB slabs are recycled across transfers instead of repeatedly faulting pages through
/// `mmap`/`munmap` in the global allocator.
#[derive(Clone)]
pub struct SlabAllocator {
    inner: Arc<SlabPoolInner>,
}

impl SlabAllocator {
    pub fn new(slab_size: usize, max_cached: usize) -> Self {
        let slab_size = slab_size.max(4096);
        let max_cached = max_cached.clamp(1, 128);
        Self {
            inner: Arc::new(SlabPoolInner {
                slab_size,
                min_pool_size: 4096,
                max_pool_size: slab_size.saturating_mul(8).max(64 * 1024 * 1024),
                max_cached,
                free_list: Mutex::new(Vec::with_capacity(max_cached.min(64))),
                hits: AtomicU64::new(0),
                misses: AtomicU64::new(0),
                recycled: AtomicU64::new(0),
            }),
        }
    }

    /// Rounds a requested buffer size up to a canonical pooled slab capacity so similarly-sized
    /// parts (including smaller tail chunks) reuse the exact same [`Layout`] in the free list.
    #[inline]
    pub fn slab_capacity_for(&self, size: usize) -> usize {
        if size <= self.inner.slab_size {
            self.inner.slab_size
        } else {
            size.div_ceil(self.inner.slab_size) * self.inner.slab_size
        }
    }

    #[inline]
    pub fn slab_size(&self) -> usize {
        self.inner.slab_size
    }

    pub fn stats(&self) -> SlabAllocatorStats {
        SlabAllocatorStats {
            hits: self.inner.hits.load(Ordering::Relaxed),
            misses: self.inner.misses.load(Ordering::Relaxed),
            recycled: self.inner.recycled.load(Ordering::Relaxed),
            cached_slabs: self.inner.free_list.lock().len(),
        }
    }

    #[inline]
    fn is_poolable(&self, layout: Layout) -> bool {
        layout.size() >= self.inner.min_pool_size && layout.size() <= self.inner.max_pool_size
    }

    #[optimize(speed)]
    fn pop_matching(&self, layout: Layout) -> Option<NonNull<u8>> {
        let mut list = self.inner.free_list.lock();
        if let Some(pos) = list.iter().rposition(|e| e.layout == layout) {
            let entry = list.swap_remove(pos);
            self.inner.hits.fetch_add(1, Ordering::Relaxed);
            return Some(entry.ptr);
        }
        None
    }
}

// Safety:
// - `allocate` returns either a cached block previously obtained from `Global.allocate(layout)`
//   with the exact same `layout`, or a fresh block from `Global.allocate(layout)`, always with
//   slice length equal to `layout.size()`.
// - `deallocate` therefore always receives the exact `layout` originally passed to `Global`,
//   so recycling or forwarding to `Global.deallocate(ptr, layout)` is sound.
// - Cloning `SlabAllocator` shares the same underlying `Arc<SlabPoolInner>`, so blocks allocated
//   by one clone may safely be deallocated by any clone.
unsafe impl Allocator for SlabAllocator {
    #[optimize(speed)]
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 {
            return Global.allocate(layout);
        }
        if self.is_poolable(layout) {
            if let Some(ptr) = self.pop_matching(layout) {
                return Ok(NonNull::slice_from_raw_parts(ptr, layout.size()));
            }
            self.inner.misses.fetch_add(1, Ordering::Relaxed);
        }
        let block = Global.allocate(layout)?;
        Ok(NonNull::slice_from_raw_parts(
            block.cast::<u8>(),
            layout.size(),
        ))
    }

    #[optimize(speed)]
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 {
            return Global.allocate_zeroed(layout);
        }
        if self.is_poolable(layout) {
            if let Some(ptr) = self.pop_matching(layout) {
                // Safety: `ptr` is valid for writes of `layout.size()` bytes.
                unsafe {
                    ptr.as_ptr().write_bytes(0, layout.size());
                }
                return Ok(NonNull::slice_from_raw_parts(ptr, layout.size()));
            }
            self.inner.misses.fetch_add(1, Ordering::Relaxed);
        }
        let block = Global.allocate_zeroed(layout)?;
        Ok(NonNull::slice_from_raw_parts(
            block.cast::<u8>(),
            layout.size(),
        ))
    }

    #[optimize(speed)]
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() == 0 {
            return;
        }
        if self.is_poolable(layout) {
            let mut list = self.inner.free_list.lock();
            if list.len() < self.inner.max_cached {
                list.push(SlabEntry { ptr, layout });
                self.inner.recycled.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        // Safety: Block was originally allocated via `Global.allocate(layout)`.
        unsafe {
            Global.deallocate(ptr, layout);
        }
    }
}

/// Bounded-concurrency slab buffer pool backed by [`SlabAllocator`].
#[derive(Clone)]
pub struct BufferPool {
    allocator: SlabAllocator,
    semaphore: Arc<Semaphore>,
}

/// A pooled slab buffer holding both its semaphore backpressure permit and a
/// `Vec<u8, SlabAllocator>`.
///
/// Implements [`AsRef<[u8]>`], allowing zero-copy conversion via [`PooledBuffer::into_bytes`]
/// (`Bytes::from_owner`) so the slab and backpressure permit are automatically returned to the
/// pool as soon as the HTTP transport finishes transmitting the chunk.
pub struct PooledBuffer {
    buf: Vec<u8, SlabAllocator>,
    _permit: OwnedSemaphorePermit,
}

impl BufferPool {
    pub fn new(slab_size: usize, max_slabs: usize) -> Self {
        let max_slabs = max_slabs.max(1);
        Self {
            allocator: SlabAllocator::new(slab_size, max_slabs.min(128)),
            semaphore: Arc::new(Semaphore::new(max_slabs)),
        }
    }

    /// Returns a clone of the underlying [`SlabAllocator`] for direct use with
    /// `Vec::with_capacity_in` and `Box::new_in`.
    #[inline]
    pub fn allocator(&self) -> SlabAllocator {
        self.allocator.clone()
    }

    #[inline]
    pub fn slab_size(&self) -> usize {
        self.allocator.slab_size()
    }

    #[inline]
    pub fn slab_capacity_for(&self, size: usize) -> usize {
        self.allocator.slab_capacity_for(size)
    }

    pub fn stats(&self) -> SlabAllocatorStats {
        self.allocator.stats()
    }

    /// Acquires a zero-initialized [`PooledBuffer`] of length `size`.
    #[optimize(speed)]
    #[inline]
    pub async fn acquire(&self, size: usize) -> PooledBuffer {
        let mut pooled = self.acquire_uninit(size).await;
        pooled.buf.resize(size, 0);
        pooled
    }

    /// Acquires an empty [`PooledBuffer`] whose backing slab already has capacity >= `size`,
    /// avoiding a redundant `memset(0)` before `pread` or streaming writes.
    #[optimize(speed)]
    #[inline]
    pub async fn acquire_uninit(&self, size: usize) -> PooledBuffer {
        let permit = self
            .semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("BufferPool semaphore never closes");
        let cap = self.allocator.slab_capacity_for(size);
        let buf = Vec::with_capacity_in(cap, self.allocator.clone());
        PooledBuffer {
            buf,
            _permit: permit,
        }
    }

    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }
}

impl PooledBuffer {
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buf.as_mut_slice()
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        self.buf.as_slice()
    }

    #[inline]
    pub fn as_mut_vec(&mut self) -> &mut Vec<u8, SlabAllocator> {
        &mut self.buf
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// Zero-copy conversion into [`Bytes`]. The underlying slab and semaphore permit are
    /// automatically released back to the [`BufferPool`] when the last [`Bytes`] handle drops.
    #[inline]
    pub fn into_bytes(self) -> Bytes {
        Bytes::from_owner(self)
    }
}

impl AsRef<[u8]> for PooledBuffer {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.buf.as_slice()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_buffer_pool_reuse() {
        let pool = BufferPool::new(4096, 4);
        assert_eq!(pool.available_permits(), 4);
        {
            let mut b1 = pool.acquire(1024).await;
            b1.as_mut_slice()[0] = 42;
            assert_eq!(pool.available_permits(), 3);
        }
        assert_eq!(pool.available_permits(), 4);
        let b2 = pool.acquire(2048).await;
        assert_eq!(b2.as_slice().len(), 2048);
        assert!(pool.stats().hits >= 1);
    }

    #[tokio::test]
    async fn test_slab_allocator_zero_copy_bytes_and_box_in() {
        let pool = BufferPool::new(8192, 2);
        let alloc = pool.allocator();

        // Direct Rust 1.100 `Vec::with_capacity_in` and `Box::new_in`
        let boxed: Box<[u8; 4], SlabAllocator> = Box::new_in([1, 2, 3, 4], alloc.clone());
        assert_eq!(*boxed, [1, 2, 3, 4]);

        let mut pooled = pool.acquire_uninit(4096).await;
        pooled.as_mut_vec().extend_from_slice(b"turbo-slab");
        let bytes = pooled.into_bytes();
        assert_eq!(&bytes[..], b"turbo-slab");
        assert_eq!(pool.available_permits(), 1);
        drop(bytes);

        // Dropping Bytes returns both the semaphore permit and the slab to SlabAllocator
        assert_eq!(pool.available_permits(), 2);
        assert_eq!(pool.stats().recycled, 1);

        let reused = pool.acquire_uninit(4096).await;
        assert_eq!(pool.stats().hits, 1);
        assert!(reused.capacity() >= 8192);
    }
}
