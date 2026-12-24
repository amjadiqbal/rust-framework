//! Custom disks: a package's `DiskDriver` behind `storage::disk(..)`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::{Bytes, BytesMut};
use futures_util::future::BoxFuture;
use futures_util::{StreamExt, TryStreamExt, stream};
use laravel::config::filesystems::{Filesystems, LocalDisk, ReadThroughDisk};
use laravel::http::{HeaderMap, Method};
use laravel::storage::{
    self, ByteRange, ByteStream, DiskDriver, EntryStream, Metadata, NotFound, ReadFile, SignedRequest, Signing,
    StorageManager,
};

/// A driver that keeps files in a map, as a package's driver for a remote service would.
#[derive(Debug, Default, Clone)]
struct MapDriver {
    files: Arc<Mutex<BTreeMap<String, Bytes>>>,
    copies: Arc<AtomicUsize>,
    signs: bool,
}

impl DiskDriver for MapDriver {
    fn read<'a>(&'a self, path: &'a str, range: Option<ByteRange>) -> BoxFuture<'a, laravel::Result<ReadFile>> {
        Box::pin(async move {
            let bytes = self.files.lock().unwrap().get(path).cloned();
            let bytes = bytes.ok_or_else(|| NotFound::new(path))?;
            let metadata = Metadata::new(bytes.len() as u64, Some("text/plain".into()), Some(SystemTime::now()));
            let body = match range {
                Some(ByteRange { start, length }) => bytes.slice(start as usize..(start + length) as usize),
                None => bytes,
            };
            Ok(ReadFile::new(metadata, Box::pin(stream::once(async { Ok(body) }))))
        })
    }

    fn write<'a>(&'a self, path: &'a str, mut contents: ByteStream) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            let mut buffer = BytesMut::new();
            while let Some(chunk) = contents.next().await {
                buffer.extend_from_slice(&chunk?);
            }
            self.files.lock().unwrap().insert(path.to_owned(), buffer.freeze());
            Ok(())
        })
    }

    fn metadata<'a>(&'a self, path: &'a str) -> BoxFuture<'a, laravel::Result<Metadata>> {
        Box::pin(async move {
            let size = self.files.lock().unwrap().get(path).map(Bytes::len);
            let size = size.ok_or_else(|| NotFound::new(path))?;
            Ok(Metadata::new(size as u64, Some("text/plain".into()), None))
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            self.files.lock().unwrap().remove(path);
            Ok(())
        })
    }

    fn list(&self, directory: String, recursive: bool, directories: bool) -> EntryStream {
        let prefix = if directory.is_empty() {
            directory
        } else {
            format!("{directory}/")
        };
        let mut entries = std::collections::BTreeSet::new();
        for path in self.files.lock().unwrap().keys() {
            let Some(rest) = path.strip_prefix(&prefix) else {
                continue;
            };
            let parts: Vec<_> = rest.split('/').collect();
            if directories {
                let depth = if recursive {
                    parts.len() - 1
                } else {
                    1.min(parts.len() - 1)
                };
                for end in 1..=depth {
                    entries.insert(format!("{prefix}{}", parts[..end].join("/")));
                }
            } else if recursive || parts.len() == 1 {
                entries.insert(path.clone());
            }
        }
        Box::pin(stream::iter(entries.into_iter().map(Ok)))
    }

    fn delete_directory<'a>(&'a self, path: &'a str) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            let prefix = format!("{path}/");
            self.files.lock().unwrap().retain(|key, _| !key.starts_with(&prefix));
            Ok(())
        })
    }

    fn copy<'a>(&'a self, path: &'a str, destination: &'a str) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(async move {
            let bytes = self.files.lock().unwrap().get(path).cloned();
            let bytes = bytes.ok_or_else(|| NotFound::new(path))?;
            self.files.lock().unwrap().insert(destination.to_owned(), bytes);
            self.copies.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        })
    }

    fn public_url(&self) -> Option<String> {
        Some("https://files.example.com".into())
    }

    fn sign<'a>(
        &'a self,
        path: &'a str,
        _expires: SystemTime,
        signing: Signing<'a>,
    ) -> BoxFuture<'a, laravel::Result<Option<SignedRequest>>> {
        Box::pin(async move {
            if !self.signs {
                return Ok(None);
            }
            let method = match signing {
                Signing::Upload(_) => Method::PUT,
                _ => Method::GET,
            };
            Ok(Some(SignedRequest::new(
                format!("https://files.example.com/{path}?signature=test"),
                method,
                HeaderMap::new(),
            )))
        })
    }
}

fn application() -> laravel::Application {
    laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .create()
}

fn manager(driver: MapDriver) -> (tempfile::TempDir, StorageManager) {
    let root = tempfile::tempdir().unwrap();
    let mut config = Filesystems::default();
    config.add_disk("remote", storage::custom(driver));
    config.add_disk("plain", storage::custom(MapDriver::default()));
    config.add_disk("primary", LocalDisk::new("primary"));
    config.add_disk("cached", ReadThroughDisk::new("primary", "remote"));
    let manager = StorageManager::new(&config, root.path());
    (root, manager)
}

#[laravel::test(app = crate::storage_custom::application)]
async fn custom_disks_read_write_and_list() {
    let driver = MapDriver {
        signs: true,
        ..MapDriver::default()
    };
    let (_root, manager) = manager(driver.clone());
    let disk = manager.disk("remote").unwrap();

    disk.put("reports/2026/may.csv", "name,total\n").await.unwrap();
    disk.put("reports/june.csv", "a").await.unwrap();
    assert_eq!(disk.get("reports/2026/may.csv").await.unwrap(), "name,total\n");
    assert!(disk.exists("reports/june.csv").await.unwrap());
    assert!(disk.missing("nope.txt").await.unwrap());
    assert!(disk.get("nope.txt").await.unwrap_err().is::<NotFound>());
    assert_eq!(disk.size("reports/june.csv").await.unwrap(), 1);

    let files: Vec<String> = disk.files("reports").try_collect().await.unwrap();
    assert_eq!(files, ["reports/june.csv"]);
    let all: Vec<String> = disk.all_files("").try_collect().await.unwrap();
    assert_eq!(all, ["reports/2026/may.csv", "reports/june.csv"]);
    let directories: Vec<String> = disk.directories("reports").try_collect().await.unwrap();
    assert_eq!(directories, ["reports/2026"]);
    assert!(disk.directory_exists("reports").await.unwrap());

    disk.copy("reports/june.csv", "archive/june.csv").await.unwrap();
    assert_eq!(
        driver.copies.load(Ordering::SeqCst),
        1,
        "the driver's native copy is used"
    );
    disk.move_to("archive/june.csv", "archive/old.csv").await.unwrap();
    assert!(disk.missing("archive/june.csv").await.unwrap());

    disk.delete_directory("reports").await.unwrap();
    assert!(disk.missing("reports/2026/may.csv").await.unwrap());
}

#[laravel::test(app = crate::storage_custom::application)]
async fn custom_disks_have_urls() {
    let (_root, manager) = manager(MapDriver {
        signs: true,
        ..MapDriver::default()
    });
    let disk = manager.disk("remote").unwrap();
    disk.put("a b.txt", "x").await.unwrap();
    assert_eq!(
        disk.url("a b.txt").await.unwrap(),
        "https://files.example.com/a%20b.txt"
    );
    let link = disk.temporary_url("a b.txt", Duration::from_secs(60)).await.unwrap();
    assert!(link.ends_with("?signature=test"), "{link}");
    let upload = disk
        .temporary_upload_url("up.txt", Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(upload.method, Method::PUT);

    let plain = manager.disk("plain").unwrap();
    plain.put("a.txt", "x").await.unwrap();
    assert!(plain.temporary_url("a.txt", Duration::from_secs(60)).await.is_err());
}

#[laravel::test(app = crate::storage_custom::application)]
async fn custom_disks_work_with_local_disks() {
    let (_root, manager) = manager(MapDriver::default());
    let remote = manager.disk("remote").unwrap();
    let primary = manager.disk("primary").unwrap();

    remote.put("avatars/1.png", "png").await.unwrap();
    let cached = manager.disk("cached").unwrap();
    assert_eq!(cached.get("avatars/1.png").await.unwrap(), "png");
    assert_eq!(
        primary.get("avatars/1.png").await.unwrap(),
        "png",
        "read-through promoted the file"
    );

    primary.put("exports/x.csv", "1").await.unwrap();
    primary.copy_to_disk(&remote, "exports/x.csv").await.unwrap();
    assert_eq!(remote.get("exports/x.csv").await.unwrap(), "1");
}
