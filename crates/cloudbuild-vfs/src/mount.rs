use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use nfsserve::tcp::{NFSTcp, NFSTcpListener};
use tokio::task::JoinHandle;

use crate::blob_store::BlobStore;
use crate::manifest::Manifest;
use crate::vfs::{CloudCacheFs, FsStatsSnapshot};

/// How file locks behave on an NFS mount (FUSE mounts always lock locally).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum NfsLocking {
    /// The kernel handles flock/fcntl locally, which tools like cargo need.
    Local,
    /// Locking calls fail; the default for mounts no tool locks files on.
    Off,
}

pub struct MountedTree {
    pub mountpoint: PathBuf,
    dirty_dir: PathBuf,
    fs: CloudCacheFs,
    backend: MountBackend,
}

impl std::fmt::Debug for MountedTree {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MountedTree")
            .field("mountpoint", &self.mountpoint)
            .field("dirty_dir", &self.dirty_dir)
            .finish_non_exhaustive()
    }
}

enum MountBackend {
    Nfs {
        server_handle: JoinHandle<()>,
    },
    #[cfg(target_os = "linux")]
    Fuse {
        _session: fuser::BackgroundSession,
    },
}

impl MountedTree {
    /// Mount `manifest` at `mountpoint` using the platform's rootless VFS backend:
    /// - macOS: rootless loopback NFSv3 (`nfsserve` + `/sbin/mount_nfs`).
    /// - Linux: rootless FUSE (`fuser`), falling back to loopback NFSv3 if `/dev/fuse` is absent.
    pub async fn mount(
        manifest: Manifest,
        blobs: Arc<BlobStore>,
        mountpoint: PathBuf,
        dirty_dir: PathBuf,
        locking: NfsLocking,
    ) -> Result<Self> {
        std::fs::create_dir_all(&mountpoint)
            .with_context(|| format!("create mountpoint {}", mountpoint.display()))?;
        std::fs::create_dir_all(&dirty_dir)
            .with_context(|| format!("create dirty dir {}", dirty_dir.display()))?;

        let fs = CloudCacheFs::from_manifest(manifest.clone(), blobs.clone(), dirty_dir.clone())?;

        #[cfg(target_os = "linux")]
        if Path::new("/dev/fuse").exists() {
            let handle = tokio::runtime::Handle::current();
            let session = crate::fuse_vfs::mount_fuse(
                manifest,
                blobs,
                dirty_dir.clone(),
                &mountpoint,
                handle,
                fs.stats.clone(),
            )?;
            return Ok(Self {
                mountpoint,
                dirty_dir,
                fs,
                backend: MountBackend::Fuse { _session: session },
            });
        }

        let listener = NFSTcpListener::bind("127.0.0.1:0", fs.clone())
            .await
            .context("bind loopback NFSv3 listener")?;
        let port = listener.get_listen_port();
        let server_handle = tokio::spawn(async move {
            let _ = listener.handle_forever().await;
        });

        let locks = match locking {
            NfsLocking::Local => "locallocks",
            NfsLocking::Off => "nolocks",
        };
        let opts = format!("{locks},vers=3,tcp,port={port},mountport={port}");

        let mount_cmd = if cfg!(target_os = "macos") {
            "/sbin/mount_nfs"
        } else {
            "mount"
        };
        let mut cmd = tokio::process::Command::new(mount_cmd);
        if !cfg!(target_os = "macos") {
            cmd.args(["-t", "nfs"]);
        }
        let out = cmd
            .args(["-o", &opts, "127.0.0.1:/"])
            .arg(&mountpoint)
            .output()
            .await
            .with_context(|| format!("spawn {mount_cmd}"))?;
        if !out.status.success() {
            server_handle.abort();
            bail!(
                "mount failed ({:?}) for {}: {}",
                out.status.code(),
                mountpoint.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }

        Ok(Self {
            mountpoint,
            dirty_dir,
            fs,
            backend: MountBackend::Nfs { server_handle },
        })
    }

    pub fn fs(&self) -> &CloudCacheFs {
        &self.fs
    }

    pub fn stats(&self) -> FsStatsSnapshot {
        self.fs.stats.snapshot()
    }

    pub fn unmount(self) -> Result<()> {
        match self.backend {
            MountBackend::Nfs { server_handle } => {
                unmount_path(&self.mountpoint)?;
                server_handle.abort();
            }
            #[cfg(target_os = "linux")]
            MountBackend::Fuse { _session } => {
                // Dropping an auto-unmount session only asks a helper to unmount later. Unmount
                // first, so the mountpoint is free once this returns.
                unmount_path(&self.mountpoint)?;
                drop(_session);
            }
        }
        let _ = std::fs::remove_dir_all(&self.dirty_dir);
        Ok(())
    }
}

/// Unmounts synchronously. On Linux, FUSE mounts go through `fusermount3 -u`, which works
/// without root; anything else falls back to `umount`.
#[cfg(target_os = "linux")]
pub fn unmount_path(mountpoint: &Path) -> Result<()> {
    for (bin, args) in [
        ("fusermount3", &["-u"][..]),
        ("fusermount", &["-u"][..]),
        ("umount", &[][..]),
    ] {
        if let Ok(status) = Command::new(bin)
            .args(args)
            .arg(mountpoint)
            .stderr(std::process::Stdio::null())
            .status()
            && status.success()
        {
            return Ok(());
        }
    }
    let _ = Command::new("umount").arg("-l").arg(mountpoint).status();
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn unmount_path(mountpoint: &Path) -> Result<()> {
    let umount_bin = if cfg!(target_os = "macos") {
        "/sbin/umount"
    } else {
        "umount"
    };
    let status = Command::new(umount_bin)
        .arg(mountpoint)
        .status()
        .with_context(|| format!("spawn {umount_bin}"))?;
    if !status.success() {
        let _ = Command::new(umount_bin).arg("-f").arg(mountpoint).status();
    }
    Ok(())
}
