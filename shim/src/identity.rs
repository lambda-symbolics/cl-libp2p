//! File-backed Ed25519 identities. Only paths cross the ABI.
#![forbid(unsafe_code)]

use crate::{Error, Result};
use libp2p::identity::{KeyType, Keypair};
use rustix::{
    fs::{self, AtFlags, Mode, OFlags, RenameFlags},
    io::Errno,
    process::geteuid,
};
use std::{
    ffi::OsStr,
    fs::File,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};
use zeroize::Zeroizing;

// Protobuf type and data headers, followed by the Ed25519 keypair.
const KEY_BYTES: usize = 4 + 64;

struct Location<'a> {
    dir: File,
    name: &'a OsStr,
}

impl<'a> Location<'a> {
    fn new(path: &'a str) -> Result<Self> {
        if path.ends_with('/') || path.ends_with("/.") {
            return Err(Error::Invalid);
        }
        let path = Path::new(path);
        if !path.is_absolute() {
            return Err(Error::Invalid);
        }
        let name = path.file_name().ok_or(Error::Invalid)?;
        let parent = path.parent().ok_or(Error::Invalid)?;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        let dir = File::from(fs::open(parent, flags, Mode::empty()).map_err(|_| Error::Io)?);
        let meta = dir.metadata().map_err(|_| Error::Io)?;
        if meta.uid() != geteuid().as_raw() || meta.mode() & 0o022 != 0 {
            return Err(Error::Invalid);
        }
        Ok(Self { dir, name })
    }

    fn load(&self) -> Result<Option<Keypair>> {
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
        let mut file = match fs::openat(&self.dir, self.name, flags, Mode::empty()) {
            Ok(fd) => File::from(fd),
            Err(Errno::NOENT) => return Ok(None),
            Err(_) => return Err(Error::Io),
        };
        let meta = file.metadata().map_err(|_| Error::Io)?;
        if !meta.is_file()
            || meta.uid() != geteuid().as_raw()
            || meta.nlink() != 1
            || meta.mode() & 0o7777 != 0o600
            || meta.len() != KEY_BYTES as u64
        {
            return Err(Error::Invalid);
        }
        let mut bytes = Zeroizing::new([0; KEY_BYTES]);
        file.read_exact(&mut *bytes).map_err(|_| Error::Io)?;
        let key = Keypair::from_protobuf_encoding(&*bytes).map_err(|_| Error::Invalid)?;
        if key.key_type() != KeyType::Ed25519 {
            return Err(Error::Invalid);
        }
        Ok(Some(key))
    }

    // Publish a fully synced key without replacing a competing creator's file.
    fn publish(&self, key: &Keypair) -> Result<bool> {
        let bytes = Zeroizing::new(key.to_protobuf_encoding().map_err(|_| Error::Invalid)?);
        let temp = format!(".identity-{}", libp2p::PeerId::random());
        let flags = OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::CLOEXEC;
        let mode = Mode::RUSR | Mode::WUSR;
        let fd = fs::openat(&self.dir, &temp, flags, mode).map_err(|_| Error::Io)?;
        let mut file = File::from(fd);
        let result = (|| {
            fs::fchmod(&file, mode)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::renameat_with(
                &self.dir,
                &temp,
                &self.dir,
                self.name,
                RenameFlags::NOREPLACE,
            )?;
            Ok::<_, std::io::Error>(())
        })();
        if let Err(error) = result {
            fs::unlinkat(&self.dir, &temp, AtFlags::empty()).map_err(|_| Error::Io)?;
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                return Ok(false);
            }
            return Err(Error::Io);
        }
        fs::fsync(&self.dir).map_err(|_| Error::Io)?;
        Ok(true)
    }
}

pub fn load_or_create(path: &str) -> Result<Keypair> {
    let dest = Location::new(path)?;
    if let Some(key) = dest.load()? {
        return Ok(key);
    }
    let key = Keypair::generate_ed25519();
    if dest.publish(&key)? {
        Ok(key)
    } else {
        dest.load()?.ok_or(Error::Io)
    }
}

pub fn generate(path: &str) -> Result<()> {
    let dest = Location::new(path)?;
    dest.publish(&Keypair::generate_ed25519())?
        .then_some(())
        .ok_or(Error::Io)
}

pub fn copy(source: &str, destination: &str) -> Result<()> {
    let key = Location::new(source)?.load()?.ok_or(Error::Io)?;
    Location::new(destination)?
        .publish(&key)?
        .then_some(())
        .ok_or(Error::Io)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink, thread};

    fn private_dir() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        super::fs::fchmod(File::open(dir.path()).unwrap(), Mode::RWXU).unwrap();
        dir
    }

    #[test]
    fn competing_creators_use_the_same_identity() {
        let dir = private_dir();
        let path = dir.path().join("node");
        let path = path.to_str().unwrap();
        thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| load_or_create(path).unwrap().public()))
                .collect();
            let key = load_or_create(path).unwrap().public();
            for worker in workers {
                assert_eq!(worker.join().unwrap(), key);
            }
        });
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, 0o600);
    }

    #[test]
    fn reject_links_insecure_modes_and_malformed_files() {
        let dir = private_dir();
        let path = dir.path().join("key");
        let path = path.to_str().unwrap();
        let alias = dir.path().join("alias");
        let alias = alias.to_str().unwrap();
        generate(path).unwrap();
        symlink(path, alias).unwrap();
        assert!(load_or_create(alias).is_err());
        assert!(generate(alias).is_err());
        fs::remove_file(alias).unwrap();
        fs::hard_link(path, alias).unwrap();
        assert!(load_or_create(path).is_err());
        fs::remove_file(alias).unwrap();
        let file = File::options().write(true).open(path).unwrap();
        file.set_len(0).unwrap();
        file.set_len(KEY_BYTES as u64).unwrap();
        assert!(load_or_create(path).is_err());
        assert!(copy(path, alias).is_err());
        assert!(!Path::new(alias).exists());
        fs::remove_file(path).unwrap();
        generate(path).unwrap();
        fs::rename(path, alias).unwrap();
        let file = File::open(alias).unwrap();
        super::fs::fchmod(&file, Mode::RUSR | Mode::WUSR | Mode::RGRP).unwrap();
        assert!(load_or_create(alias).is_err());
        super::fs::fchmod(&file, Mode::RUSR | Mode::WUSR).unwrap();
        super::fs::fchmod(File::open(dir.path()).unwrap(), Mode::RWXU | Mode::WGRP).unwrap();
        assert!(load_or_create(alias).is_err());
        assert!(generate(path).is_err());
    }
}
