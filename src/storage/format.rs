use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write, Seek, SeekFrom};
use std::path::Path;

use crc32fast::Hasher;
use serde::{Serialize, Deserialize};

pub const MAGIC: [u8; 4] = *b"TBAD";
pub const FORMAT_VERSION: u32 = 1;
pub const HEADER_SIZE: usize = 128;
pub const FOOTER_SIZE: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[repr(C)]
pub struct FileHeader {
    pub magic: [u8; 4],
    pub version: u32,
    pub page_size: u32,
    pub page_count: u64,
    pub free_list_page: u64,
    pub catalog_root_page: u64,
    pub checkpoint_lsn: u64,
    pub next_txn_id: u64,
    pub next_row_group_id: u64,
    pub flags: u64,
    pub created_at: u64,
    pub checksum: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[repr(C)]
pub struct FileFooter {
    pub magic: [u8; 4],
    pub catalog_root_page: u64,
    pub page_count: u64,
    pub checkpoint_lsn: u64,
    pub checksum: u32,
}

impl FileHeader {
    pub fn new(page_size: u32) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let mut header = Self {
            magic: MAGIC,
            version: FORMAT_VERSION,
            page_size,
            page_count: 0,
            free_list_page: 0,
            catalog_root_page: 0,
            checkpoint_lsn: 0,
            next_txn_id: 1,
            next_row_group_id: 1,
            flags: 0,
            created_at: now,
            checksum: 0,
        };
        header.checksum = header.compute_checksum();
        header
    }

    fn compute_checksum(&self) -> u32 {
        let mut hasher = Hasher::new();
        hasher.update(&self.magic);
        hasher.update(&self.version.to_le_bytes());
        hasher.update(&self.page_size.to_le_bytes());
        hasher.update(&self.page_count.to_le_bytes());
        hasher.update(&self.free_list_page.to_le_bytes());
        hasher.update(&self.catalog_root_page.to_le_bytes());
        hasher.update(&self.checkpoint_lsn.to_le_bytes());
        hasher.update(&self.next_txn_id.to_le_bytes());
        hasher.update(&self.next_row_group_id.to_le_bytes());
        hasher.update(&self.flags.to_le_bytes());
        hasher.update(&self.created_at.to_le_bytes());
        hasher.finalize()
    }

    pub fn validate(&self) -> Result<(), FormatError> {
        if self.magic != MAGIC {
            return Err(FormatError::InvalidMagic(self.magic));
        }
        if self.version > FORMAT_VERSION {
            return Err(FormatError::VersionMismatch {
                file_version: self.version,
                max_supported: FORMAT_VERSION,
            });
        }
        let expected = self.compute_checksum();
        if self.checksum != expected {
            return Err(FormatError::ChecksumMismatch {
                expected,
                actual: self.checksum,
            });
        }
        Ok(())
    }

    pub fn write_to(&self, file: &mut File) -> io::Result<()> {
        file.seek(SeekFrom::Start(0))?;
        let mut buf = [0u8; HEADER_SIZE];
        let mut pos = 0;

        buf[pos..pos + 4].copy_from_slice(&self.magic);
        pos += 4;
        buf[pos..pos + 4].copy_from_slice(&self.version.to_le_bytes());
        pos += 4;
        buf[pos..pos + 4].copy_from_slice(&self.page_size.to_le_bytes());
        pos += 4;
        buf[pos..pos + 8].copy_from_slice(&self.page_count.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.free_list_page.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.catalog_root_page.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.checkpoint_lsn.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.next_txn_id.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.next_row_group_id.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.flags.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.created_at.to_le_bytes());
        pos += 8;
        buf[pos..pos + 4].copy_from_slice(&self.checksum.to_le_bytes());

        file.write_all(&buf)?;
        Ok(())
    }

    pub fn read_from(file: &mut File) -> Result<Self, FormatError> {
        file.seek(SeekFrom::Start(0)).map_err(FormatError::Io)?;
        let mut buf = [0u8; HEADER_SIZE];
        file.read_exact(&mut buf).map_err(FormatError::Io)?;
        let mut pos = 0;

        let mut magic = [0u8; 4];
        magic.copy_from_slice(&buf[pos..pos + 4]);
        pos += 4;
        let version = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let page_size = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let page_count = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let free_list_page = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let catalog_root_page = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let checkpoint_lsn = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let next_txn_id = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let next_row_group_id = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let flags = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let created_at = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let checksum = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());

        Ok(Self {
            magic, version, page_size, page_count, free_list_page,
            catalog_root_page, checkpoint_lsn, next_txn_id,
            next_row_group_id, flags, created_at, checksum,
        })
    }

    pub fn update_checksum(&mut self) {
        self.checksum = self.compute_checksum();
    }
}

impl FileFooter {
    pub fn from_header(header: &FileHeader) -> Self {
        let mut footer = Self {
            magic: MAGIC,
            catalog_root_page: header.catalog_root_page,
            page_count: header.page_count,
            checkpoint_lsn: header.checkpoint_lsn,
            checksum: 0,
        };
        footer.checksum = footer.compute_checksum();
        footer
    }

    fn compute_checksum(&self) -> u32 {
        let mut hasher = Hasher::new();
        hasher.update(&self.magic);
        hasher.update(&self.catalog_root_page.to_le_bytes());
        hasher.update(&self.page_count.to_le_bytes());
        hasher.update(&self.checkpoint_lsn.to_le_bytes());
        hasher.finalize()
    }

    pub fn write_to(&self, file: &mut File, offset: u64) -> io::Result<()> {
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = [0u8; FOOTER_SIZE];
        let mut pos = 0;

        buf[pos..pos + 4].copy_from_slice(&self.magic);
        pos += 4;
        buf[pos..pos + 8].copy_from_slice(&self.catalog_root_page.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.page_count.to_le_bytes());
        pos += 8;
        buf[pos..pos + 8].copy_from_slice(&self.checkpoint_lsn.to_le_bytes());
        pos += 8;
        buf[pos..pos + 4].copy_from_slice(&self.checksum.to_le_bytes());

        file.write_all(&buf)?;
        Ok(())
    }

    pub fn read_from(file: &mut File, file_size: u64) -> Result<Self, FormatError> {
        if file_size < FOOTER_SIZE as u64 {
            return Err(FormatError::FileTooSmall);
        }
        file.seek(SeekFrom::Start(file_size - FOOTER_SIZE as u64)).map_err(FormatError::Io)?;
        let mut buf = [0u8; FOOTER_SIZE];
        file.read_exact(&mut buf).map_err(FormatError::Io)?;
        let mut pos = 0;

        let mut magic = [0u8; 4];
        magic.copy_from_slice(&buf[pos..pos + 4]);
        pos += 4;
        let catalog_root_page = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let page_count = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let checkpoint_lsn = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let checksum = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());

        Ok(Self { magic, catalog_root_page, page_count, checkpoint_lsn, checksum })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FormatError {
    #[error("invalid magic bytes: {0:?}, expected TBAD")]
    InvalidMagic([u8; 4]),
    #[error("format version {file_version} exceeds supported version {max_supported}")]
    VersionMismatch { file_version: u32, max_supported: u32 },
    #[error("header checksum mismatch: expected {expected:#x}, got {actual:#x}")]
    ChecksumMismatch { expected: u32, actual: u32 },
    #[error("file too small for footer")]
    FileTooSmall,
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

pub fn create_database(path: &Path, page_size: u32) -> Result<(File, FileHeader), FormatError> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;

    let initial_pages: u64 = 16;
    let file_size = initial_pages as u64 * page_size as u64;

    file.set_len(file_size)?;

    let mut header = FileHeader::new(page_size);
    header.page_count = initial_pages;
    header.free_list_page = 1;
    header.catalog_root_page = 2;
    header.update_checksum();
    header.write_to(&mut file)?;

    let footer = FileFooter::from_header(&header);
    footer.write_to(&mut file, file_size - FOOTER_SIZE as u64)?;

    file.sync_all()?;

    Ok((file, header))
}

pub fn open_database(path: &Path) -> Result<(File, FileHeader), FormatError> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)?;

    let header = FileHeader::read_from(&mut file)?;

    if let Err(e) = header.validate() {
        let file_size = file.seek(SeekFrom::End(0))?;
        let footer = FileFooter::read_from(&mut file, file_size)?;
        if footer.magic != MAGIC {
            return Err(e);
        }
        let mut recovered = header;
        recovered.catalog_root_page = footer.catalog_root_page;
        recovered.page_count = footer.page_count;
        recovered.checkpoint_lsn = footer.checkpoint_lsn;
        recovered.update_checksum();
        return Ok((file, recovered));
    }

    Ok((file, header))
}

pub fn open_or_create(path: &Path, page_size: u32) -> Result<(File, FileHeader), FormatError> {
    if path.exists() {
        open_database(path)
    } else {
        create_database(path, page_size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn test_header_roundtrip() {
        let header = FileHeader::new(262144);
        assert_eq!(header.magic, MAGIC);
        assert_eq!(header.version, FORMAT_VERSION);
        assert_eq!(header.page_size, 262144);
        assert!(header.validate().is_ok());
    }

    #[test]
    fn test_header_checksum_detects_corruption() {
        let mut header = FileHeader::new(262144);
        header.page_count = 999;
        assert!(header.validate().is_err());
    }

    #[test]
    fn test_create_and_open() {
        let dir = std::env::temp_dir().join("tba_test_format");
        let _ = std::fs::remove_file(&dir);
        let path = dir.with_extension("tba");

        let (_, header) = create_database(&path, 262144).unwrap();
        assert_eq!(header.page_count, 16);

        let (_, reopened) = open_database(&path).unwrap();
        assert_eq!(reopened.page_size, 262144);
        assert_eq!(reopened.page_count, 16);

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn test_open_or_create() {
        let path = std::env::temp_dir().join("tba_test_ooc.tba");
        let _ = std::fs::remove_file(&path);

        let (_, h1) = open_or_create(&path, 262144).unwrap();
        assert_eq!(h1.page_count, 16);

        let (_, h2) = open_or_create(&path, 262144).unwrap();
        assert_eq!(h2.page_count, h1.page_count);

        std::fs::remove_file(&path).ok();
    }
}
