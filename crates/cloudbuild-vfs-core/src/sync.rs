#[cfg(loom)]
pub use loom::sync::Arc;
#[cfg(loom)]
pub use loom::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

#[cfg(not(loom))]
pub use std::sync::Arc;
#[cfg(not(loom))]
pub use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

pub struct Mutex<T> {
    #[cfg(loom)]
    inner: loom::sync::Mutex<T>,
    #[cfg(not(loom))]
    inner: parking_lot::Mutex<T>,
}

impl<T> std::fmt::Debug for Mutex<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mutex").finish_non_exhaustive()
    }
}

impl<T> Mutex<T> {
    pub fn new(v: T) -> Self {
        #[cfg(loom)]
        {
            Self {
                inner: loom::sync::Mutex::new(v),
            }
        }
        #[cfg(not(loom))]
        {
            Self {
                inner: parking_lot::Mutex::new(v),
            }
        }
    }

    #[cfg(loom)]
    pub fn lock(&self) -> loom::sync::MutexGuard<'_, T> {
        self.inner.lock().expect("loom mutex poisoned")
    }

    #[cfg(not(loom))]
    pub fn lock(&self) -> parking_lot::MutexGuard<'_, T> {
        self.inner.lock()
    }
}

pub struct RwLock<T> {
    #[cfg(loom)]
    inner: loom::sync::RwLock<T>,
    #[cfg(not(loom))]
    inner: parking_lot::RwLock<T>,
}

impl<T> std::fmt::Debug for RwLock<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RwLock").finish_non_exhaustive()
    }
}

impl<T> RwLock<T> {
    pub fn new(v: T) -> Self {
        #[cfg(loom)]
        {
            Self {
                inner: loom::sync::RwLock::new(v),
            }
        }
        #[cfg(not(loom))]
        {
            Self {
                inner: parking_lot::RwLock::new(v),
            }
        }
    }

    #[cfg(loom)]
    pub fn read(&self) -> loom::sync::RwLockReadGuard<'_, T> {
        self.inner.read().expect("loom rwlock read poisoned")
    }

    #[cfg(not(loom))]
    pub fn read(&self) -> parking_lot::RwLockReadGuard<'_, T> {
        self.inner.read()
    }

    #[cfg(loom)]
    pub fn write(&self) -> loom::sync::RwLockWriteGuard<'_, T> {
        self.inner.write().expect("loom rwlock write poisoned")
    }

    #[cfg(not(loom))]
    pub fn write(&self) -> parking_lot::RwLockWriteGuard<'_, T> {
        self.inner.write()
    }
}
