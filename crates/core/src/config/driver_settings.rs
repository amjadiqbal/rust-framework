//! Settings of a type that a driver defines, for a driver that several stores or connections use
//! with different options.

use std::any::{Any, type_name};
use std::fmt;
use std::sync::Arc;

use crate::Result;

/// A custom driver's settings, stored as a type that the driver defines.
///
/// Give a custom store, mailer, or queue connection its settings with its `settings` method, such
/// as [`CustomStore::settings`](crate::config::cache::CustomStore::settings). The driver's factory
/// reads the settings back as their original type. Clones of a `DriverSettings` share the same
/// settings.
///
/// Two `DriverSettings` are equal only when one is a clone of the other. Settings that merely
/// hold equal values aren't equal, because the settings' type doesn't have to implement
/// `PartialEq`.
#[derive(Clone)]
pub struct DriverSettings {
    value: Arc<dyn Settings>,
    type_name: &'static str,
}

/// Settings that can be read back as their own type, and shown in debug output.
trait Settings: Any + fmt::Debug + Send + Sync {}

impl<T: Any + fmt::Debug + Send + Sync> Settings for T {}

/// Settings of a type that a driver defines, for the framework crates whose configuration lives
/// outside this crate, such as the search engines'. `laravel` doesn't export it.
pub fn driver_settings<T: fmt::Debug + Send + Sync + 'static>(settings: T) -> DriverSettings {
    DriverSettings::new(settings)
}

/// A custom disk holding a storage driver, for the storage module, which builds beside this
/// crate. `laravel` doesn't export it.
pub fn custom_disk(driver: DriverSettings) -> super::filesystems::CustomDisk {
    super::filesystems::CustomDisk { driver }
}

/// A custom disk's driver, for the storage module. `laravel` doesn't export it.
#[must_use]
pub fn custom_disk_driver(disk: &super::filesystems::CustomDisk) -> &DriverSettings {
    &disk.driver
}

impl DriverSettings {
    pub(crate) fn new<T: fmt::Debug + Send + Sync + 'static>(settings: T) -> Self {
        Self {
            value: Arc::new(settings),
            type_name: type_name::<T>(),
        }
    }

    /// Returns the settings as the driver's own type. Error messages use `owner` to name whose
    /// settings they are, such as ``cache store `files` ``.
    ///
    /// # Errors
    ///
    /// Returns an error when there are no settings, or when the settings are of another type.
    #[doc(hidden)]
    pub fn downcast<T: 'static>(settings: Option<&Self>, owner: impl fmt::Display) -> Result<&T> {
        let expected = type_name::<T>();
        let Some(settings) = settings else {
            return Err(crate::error::fail(format!(
                "{owner} has no settings, but its driver expects `{expected}`"
            )));
        };
        let value: &dyn Any = &*settings.value;

        value.downcast_ref().ok_or_else(|| {
            crate::error::fail(format!(
                "{owner} has settings of type `{}`, but its driver expects `{expected}`",
                settings.type_name,
            ))
        })
    }
}

impl fmt::Debug for DriverSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.value.fmt(f)
    }
}

impl PartialEq for DriverSettings {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.value, &other.value)
    }
}

impl Eq for DriverSettings {}
