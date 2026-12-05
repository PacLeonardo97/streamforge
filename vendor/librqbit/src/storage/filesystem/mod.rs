mod fs;
mod opened_file;
mod sparse;

pub use fs::{FilesystemStorage, FilesystemStorageFactory};
pub use opened_file::OurFileExt;

#[cfg(test)]
pub(crate) use fs::progressive_failure;
