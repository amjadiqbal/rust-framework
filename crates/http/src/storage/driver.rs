//! Disks whose files a package's driver stores. A driver implements [`DiskDriver`], and
//! [`custom`](super::custom) turns it into a disk configuration.

use std::{fmt, sync::Arc, time::SystemTime};

use futures_util::future::BoxFuture;
use futures_util::stream::StreamExt;

use super::{ByteStream, EntryStream, Metadata, NotFound, ReadFile, SignedRequest, error};
use crate::{Error, Result};

/// The bytes of a file that a ranged read selects: `length` bytes from `start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    /// The first byte.
    pub start: u64,
    /// How many bytes, at least one.
    pub length: u64,
}

/// What a signed URL lets its holder do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Signing<'a> {
    /// Download the file, with these response headers when they're set.
    Download {
        /// The response's `Content-Disposition`.
        disposition: Option<&'a str>,
        /// The response's `Content-Type`.
        content_type: Option<&'a str>,
    },
    /// Upload the file with `PUT`, with this `Content-Type` when it's set.
    Upload(Option<&'a str>),
}

/// A storage backend for a [custom disk](crate::config::filesystems::CustomDisk).
///
/// The disk validates and normalizes paths before calling the driver, so a driver sees relative
/// `/`-separated paths with no `.` or `..` segments, and an empty path for the disk's root. A
/// missing file fails [`read`](Self::read) and [`metadata`](Self::metadata) with
/// [`NotFound`](super::NotFound), and [`delete`](Self::delete) of a missing file succeeds.
///
/// Implement the required methods. Override the others when the service does better than the
/// default, such as a server-side copy or a batch delete.
pub trait DiskDriver: fmt::Debug + Send + Sync + 'static {
    /// Opens a file, or the `range` of it, for streaming. The metadata describes the whole file.
    fn read<'a>(&'a self, path: &'a str, range: Option<ByteRange>) -> BoxFuture<'a, Result<ReadFile>>;

    /// Writes a file from a stream, replacing any file at the path. A write that fails leaves no
    /// partial file.
    fn write<'a>(&'a self, path: &'a str, contents: ByteStream) -> BoxFuture<'a, Result<()>>;

    /// Returns a file's metadata.
    fn metadata<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Metadata>>;

    /// Deletes a file.
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Lists the files, or with `directories` the directories, in `directory` (and below it
    /// when `recursive`). Paths are relative to the disk's root, with no trailing `/`.
    fn list(&self, directory: String, recursive: bool, directories: bool) -> EntryStream;

    /// Deletes a directory and everything in it.
    fn delete_directory<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Deletes several files, and returns the ones that failed.
    fn delete_many<'a>(&'a self, paths: &'a [String]) -> BoxFuture<'a, Vec<(String, Error)>> {
        Box::pin(async move {
            let mut failed = Vec::new();
            for path in paths {
                if let Err(error) = self.delete(path).await {
                    failed.push((path.clone(), error));
                }
            }
            failed
        })
    }

    /// Creates a directory. By default it does nothing, as on an object store, where a directory
    /// exists while files are in it.
    fn make_directory<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>> {
        let _ = path;
        Box::pin(async { Ok(()) })
    }

    /// Whether a directory exists. By default, whether it contains a file or a directory.
    fn directory_exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            for directories in [false, true] {
                let mut entries = self.list(path.to_owned(), true, directories);
                if entries.next().await.transpose()?.is_some() {
                    return Ok(true);
                }
            }
            Ok(path.is_empty())
        })
    }

    /// Copies a file within the disk on the service's side and returns `true`, or returns `false`
    /// to have the disk stream the bytes instead, which is the default.
    fn copy<'a>(&'a self, path: &'a str, destination: &'a str) -> BoxFuture<'a, Result<bool>> {
        let _ = (path, destination);
        Box::pin(async { Ok(false) })
    }

    /// The base URL of the disk's public files, or `None` when they have no public URL, which is
    /// the default.
    fn public_url(&self) -> Option<String> {
        None
    }

    /// Signs a request for a [temporary URL](super::Disk::temporary_url) or a
    /// [temporary upload URL](super::Disk::temporary_upload_url), or returns `None` when the
    /// service can't sign one, which is the default.
    fn sign<'a>(
        &'a self,
        path: &'a str,
        expires: SystemTime,
        signing: Signing<'a>,
    ) -> BoxFuture<'a, Result<Option<SignedRequest>>> {
        let _ = (path, expires, signing);
        Box::pin(async { Ok(None) })
    }
}

/// A custom disk's driver, with the methods that the disk's store dispatch calls.
#[derive(Clone, Debug)]
pub(crate) struct Custom(pub(crate) Arc<dyn DiskDriver>);

impl Custom {
    pub(super) async fn read_range(&self, path: &str, range: Option<&str>) -> Result<ReadFile> {
        let Some(range) = range else {
            return self.0.read(path, None).await;
        };
        let metadata = self.0.metadata(path).await?;
        match super::web::byte_range(Some(range), metadata.size) {
            Ok(Some((start, length))) => self.0.read(path, Some(ByteRange { start, length })).await,
            Ok(None) => self.0.read(path, None).await,
            Err(()) => Ok(ReadFile::new(metadata, Box::pin(futures_util::stream::empty()))),
        }
    }

    pub(super) async fn write(&self, path: &str, stream: ByteStream) -> Result<()> {
        self.0.write(path, stream).await
    }

    pub(super) async fn metadata(&self, path: &str) -> Result<Metadata> {
        self.0.metadata(path).await
    }

    pub(super) async fn delete(&self, path: &str) -> Result<()> {
        self.0.delete(path).await
    }

    pub(super) async fn delete_many(&self, paths: &[String]) -> Vec<(String, Error)> {
        self.0.delete_many(paths).await
    }

    pub(super) async fn make_directory(&self, path: &str) -> Result<()> {
        self.0.make_directory(path).await
    }

    pub(super) async fn directory_exists(&self, path: &str) -> Result<bool> {
        self.0.directory_exists(path).await
    }

    pub(super) async fn delete_directory(&self, path: &str) -> Result<()> {
        self.0.delete_directory(path).await
    }

    pub(super) fn list(self, path: String, recursive: bool, directories: bool) -> EntryStream {
        self.0.list(path, recursive, directories)
    }
}

/// Returns a disk configuration that stores files with `driver`. Add it in
/// `src/config/filesystems.rs`:
///
/// ```ignore
/// filesystems.add_disk("gcs", laravel::storage::custom(GcsDriver::new(bucket)));
/// ```
pub fn custom(driver: impl DiskDriver) -> crate::config::filesystems::CustomDisk {
    let driver: Arc<dyn DiskDriver> = Arc::new(driver);
    crate::config::custom_disk(crate::config::driver_settings(driver))
}

/// Reads a custom disk's driver back from its configuration.
pub(super) fn open(disk: &crate::config::filesystems::CustomDisk) -> Result<Custom> {
    let driver = crate::config::DriverSettings::downcast::<Arc<dyn DiskDriver>>(
        Some(crate::config::custom_disk_driver(disk)),
        "custom disk",
    )
    .map_err(|_| error::config("a custom disk's driver must come from `storage::custom`"))?;
    Ok(Custom(Arc::clone(driver)))
}

impl NotFound {
    /// The error for a missing file at `path`, for a [`DiskDriver`] to return.
    #[must_use]
    pub fn new(path: impl Into<String>) -> Self {
        Self { path: path.into() }
    }
}
