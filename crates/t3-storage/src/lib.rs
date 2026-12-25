#[cfg(not(unix))]
compile_error!("t3 only supports *nix operating systems (Linux, macOS, BSD).");

pub mod buffer_pool;
pub mod local_fs;

pub use buffer_pool::{BufferPool, PooledBuffer, SlabAllocator, SlabAllocatorStats};
pub use local_fs::{
    DEFAULT_SINGLE_PUT_THRESHOLD, DirCache, LocalFileEntry, MAX_S3_PARTS, MIN_S3_PART_SIZE,
    PartResumeMeta, PositionalReader, PreallocatedWriter, ResumeTracker, StorageError,
    compute_adaptive_part_size, read_file_bytes, safe_join, sanitize_relative_path,
    walk_local_files,
};
