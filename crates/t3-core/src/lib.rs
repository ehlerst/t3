pub mod engine;
pub mod filter;
pub mod lister;
pub mod run_parser;
pub mod select;
pub mod tar_stream;
pub mod uri;

pub use engine::{
    CopyOptions, DuOptions, LsOptions, RmOptions, SyncOptions, T3Engine, T3ExitCode,
    classify_error_exit_code, parse_duration_secs,
};
pub use filter::{FilterError, GlobFilter};
pub use lister::{MatchedS3Object, compute_rel_key, stream_matching_s3_objects};
pub use run_parser::parse_run_line;
pub use select::SelectQuery;
pub use tar_stream::TarCompression;
pub use uri::{StorageLocation, compute_destination_key, contains_glob_meta, split_wildcard};

pub fn sanitize_url_for_bench(s: &str) -> bool {
    StorageLocation::parse(s).is_ok()
}
