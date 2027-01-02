//! File operations relative to a journal `current` directory fd.
//!
//! The fd is the one `flock` holds. Names are looked up with `openat` and
//! the other `*at` calls. Nothing here stores a path and opens it later.

use std::fs::File;
use std::io::{Read, Write};

use hdfs_proto::HdfsError;
use rustix::fs::{
    fsync, mkdirat, openat, renameat, statat, unlinkat, AtFlags, Dir, FileType, Mode, OFlags,
};

use crate::storage::io_err;

const FILE_MODE: u32 = 0o600;

/// A borrowed view of the held `current` directory descriptor.
pub(crate) struct JournalDir<'a> {
    file: &'a File,
    label: &'a str,
}

impl<'a> JournalDir<'a> {
    pub(crate) fn new(file: &'a File, label: &'a str) -> Self {
        Self { file, label }
    }

    pub(crate) fn label(&self) -> &str {
        self.label
    }

    pub(crate) fn try_clone_fd(&self) -> Result<File, HdfsError> {
        self.file.try_clone().map_err(|err| self.err(&err))
    }

    pub(crate) fn sync(&self) -> Result<(), HdfsError> {
        fsync(self.file).map_err(|err| self.err(&std::io::Error::from(err)))
    }

    pub(crate) fn exists(&self, name: &str) -> bool {
        self.stat(name).is_ok()
    }

    pub(crate) fn is_file(&self, name: &str) -> bool {
        self.stat(name)
            .is_ok_and(|stat| FileType::from_raw_mode(stat.st_mode).is_file())
    }

    pub(crate) fn is_dir(&self, name: &str) -> bool {
        self.stat(name)
            .is_ok_and(|stat| FileType::from_raw_mode(stat.st_mode).is_dir())
    }

    pub(crate) fn file_size(&self, name: &str) -> u64 {
        self.stat(name)
            .ok()
            .and_then(|stat| u64::try_from(stat.st_size).ok())
            .unwrap_or(0)
    }

    pub(crate) fn read(&self, name: &str) -> Result<Vec<u8>, HdfsError> {
        let mut file = self.open(name, OFlags::RDONLY, Mode::empty())?;
        let mut body = Vec::new();
        file.read_to_end(&mut body)
            .map_err(|err| self.named_err(name, &err))?;
        Ok(body)
    }

    pub(crate) fn read_string(&self, name: &str) -> Result<String, HdfsError> {
        let bytes = self.read(name)?;
        String::from_utf8(bytes)
            .map_err(|_| HdfsError::Protocol(format!("{} {name} is not utf-8", self.label)))
    }

    pub(crate) fn write_new(&self, name: &str) -> Result<File, HdfsError> {
        self.open(
            name,
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::from_raw_mode(FILE_MODE),
        )
    }

    pub(crate) fn open_ro(&self, name: &str) -> Result<File, HdfsError> {
        self.open(
            name,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
    }

    pub(crate) fn open_rw(&self, name: &str) -> Result<File, HdfsError> {
        self.open(
            name,
            OFlags::RDWR | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
    }

    /// Open `name` for in-place writes, creating it when it is missing.
    pub(crate) fn open_rw_create(&self, name: &str) -> Result<File, HdfsError> {
        self.open(
            name,
            OFlags::RDWR | OFlags::CREATE | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::from_raw_mode(FILE_MODE),
        )
    }

    /// Write `name` by creating a temp file, fsyncing it, renaming it into
    /// place, then fsyncing this directory fd.
    pub(crate) fn write_atomic(&self, name: &str, body: &[u8]) -> Result<(), HdfsError> {
        let tmp = match name.rsplit_once('/') {
            Some((parent, base)) => format!("{parent}/.{base}.tmp"),
            None => format!(".{name}.tmp"),
        };
        {
            let mut file = self.open(
                &tmp,
                OFlags::RDWR | OFlags::CREATE | OFlags::TRUNC | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::from_raw_mode(FILE_MODE),
            )?;
            file.write_all(body)
                .map_err(|err| self.named_err(&tmp, &err))?;
            file.sync_all().map_err(|err| self.named_err(&tmp, &err))?;
        }
        self.rename(&tmp, name)?;
        self.sync()
    }

    pub(crate) fn rename(&self, from: &str, to: &str) -> Result<(), HdfsError> {
        renameat(self.file, from, self.file, to).map_err(|err| {
            HdfsError::Protocol(format!(
                "cannot rename {from} to {to} in {}: {}",
                self.label,
                std::io::Error::from(err)
            ))
        })
    }

    pub(crate) fn unlink(&self, name: &str) -> Result<(), HdfsError> {
        unlinkat(self.file, name, AtFlags::empty())
            .map_err(|err| self.err(&std::io::Error::from(err)))
    }

    pub(crate) fn unlink_dir(&self, name: &str) -> Result<(), HdfsError> {
        unlinkat(self.file, name, AtFlags::REMOVEDIR)
            .map_err(|err| self.err(&std::io::Error::from(err)))
    }

    /// `StorageDirectory.clearDirectory`: delete every child through this fd.
    /// The directory itself stays. Listings use a fresh descriptor.
    pub(crate) fn clear_contents(&self) -> Result<(), HdfsError> {
        let names = self.entry_names()?;
        for name in names {
            self.remove_child(&name)?;
        }
        self.sync()
    }

    fn remove_child(&self, name: &str) -> Result<(), HdfsError> {
        let stat = match self.stat(name) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => return Ok(()),
            Err(err) => return Err(self.err(&std::io::Error::from(err))),
        };
        let kind = FileType::from_raw_mode(stat.st_mode);
        if kind.is_symlink() || !kind.is_dir() {
            return self.unlink(name);
        }
        let sub = self.open_dir(name)?;
        let child = JournalDir::new(&sub, name);
        child.clear_contents()?;
        self.unlink_dir(name)
    }

    fn entry_names(&self) -> Result<Vec<String>, HdfsError> {
        let listing = openat(
            self.file,
            ".",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(|err| self.err(&std::io::Error::from(err)))?;
        let mut dir =
            Dir::read_from(listing).map_err(|err| self.err(&std::io::Error::from(err)))?;
        let mut names = Vec::new();
        loop {
            match dir.read() {
                None => break,
                Some(Err(err)) => return Err(self.err(&std::io::Error::from(err))),
                Some(Ok(entry)) => {
                    let name = entry.file_name().to_string_lossy();
                    if name == "." || name == ".." {
                        continue;
                    }
                    names.push(name.into_owned());
                }
            }
        }
        Ok(names)
    }

    pub(crate) fn open_dir(&self, name: &str) -> Result<File, HdfsError> {
        self.open(
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
    }

    pub(crate) fn mkdir(&self, name: &str) -> Result<(), HdfsError> {
        match mkdirat(self.file, name, Mode::from_raw_mode(0o700)) {
            Ok(()) => Ok(()),
            Err(rustix::io::Errno::EXIST) => Ok(()),
            Err(err) => Err(self.err(&std::io::Error::from(err))),
        }
    }

    /// A new directory stream. `dup` would share this fd's offset, so the next
    /// listing could start in the middle. `openat` of `.` is a new description.
    pub(crate) fn file_names(&self) -> Result<Vec<String>, HdfsError> {
        let listing = openat(
            self.file,
            ".",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(|err| self.err(&std::io::Error::from(err)))?;
        let mut dir =
            Dir::read_from(listing).map_err(|err| self.err(&std::io::Error::from(err)))?;
        let mut names = Vec::new();
        loop {
            match dir.read() {
                None => break,
                Some(Err(err)) => return Err(self.err(&std::io::Error::from(err))),
                Some(Ok(entry)) => {
                    let name = entry.file_name().to_string_lossy();
                    if name == "." || name == ".." {
                        continue;
                    }
                    if self.include_file(&name, entry.file_type())? {
                        names.push(name.into_owned());
                    }
                }
            }
        }
        Ok(names)
    }

    fn include_file(&self, name: &str, kind: FileType) -> Result<bool, HdfsError> {
        match kind {
            FileType::RegularFile => Ok(true),
            FileType::Unknown => match self.stat(name) {
                Ok(stat) => Ok(FileType::from_raw_mode(stat.st_mode).is_file()),
                Err(rustix::io::Errno::NOENT) => Ok(false),
                Err(err) => Err(self.err(&std::io::Error::from(err))),
            },
            FileType::Directory
            | FileType::Symlink
            | FileType::Fifo
            | FileType::Socket
            | FileType::CharacterDevice
            | FileType::BlockDevice => Ok(false),
        }
    }

    fn stat(&self, name: &str) -> Result<rustix::fs::Stat, rustix::io::Errno> {
        statat(self.file, name, AtFlags::SYMLINK_NOFOLLOW)
    }

    fn open(&self, name: &str, flags: OFlags, mode: Mode) -> Result<File, HdfsError> {
        openat(self.file, name, flags, mode)
            .map(File::from)
            .map_err(|err| self.named_err(name, &std::io::Error::from(err)))
    }

    fn err(&self, err: &std::io::Error) -> HdfsError {
        io_err(std::path::Path::new(self.label), err)
    }

    fn named_err(&self, name: &str, err: &std::io::Error) -> HdfsError {
        HdfsError::Protocol(format!("{} {name}: {err}", self.label))
    }
}

/// `flock` is already held on `file`. This type only borrows it.
pub(crate) fn borrow_dir<'a>(file: &'a File, label: &'a str) -> JournalDir<'a> {
    JournalDir::new(file, label)
}
