use std::fs::File;
use std::io::{self, Read, Write, Seek, SeekFrom};

use crc32fast::Hasher;
use roaring::RoaringBitmap;
use serde::{Serialize, Deserialize};

pub type PageId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum PageType {
    Header = 0,
    FreeList = 1,
    Catalog = 2,
    ColumnData = 3,
    ColumnIndex = 4,
    RowGroupMeta = 5,
    DeletionVector = 6,
    SparseIndex = 7,
    Overflow = 8,
    Temp = 9,
}

impl TryFrom<u8> for PageType {
    type Error = PageError;
    fn try_from(v: u8) -> Result<Self, PageError> {
        match v {
            0 => Ok(Self::Header),
            1 => Ok(Self::FreeList),
            2 => Ok(Self::Catalog),
            3 => Ok(Self::ColumnData),
            4 => Ok(Self::ColumnIndex),
            5 => Ok(Self::RowGroupMeta),
            6 => Ok(Self::DeletionVector),
            7 => Ok(Self::SparseIndex),
            8 => Ok(Self::Overflow),
            9 => Ok(Self::Temp),
            _ => Err(PageError::InvalidPageType(v)),
        }
    }
}

pub const PAGE_HEADER_SIZE: usize = 24;

#[derive(Debug, Clone)]
#[repr(C)]
pub struct PageHeader {
    pub page_id: PageId,
    pub page_type: PageType,
    pub flags: u8,
    pub item_count: u16,
    pub free_space_offset: u16,
    pub checksum: u32,
}

impl PageHeader {
    pub fn new(page_id: PageId, page_type: PageType) -> Self {
        Self {
            page_id,
            page_type,
            flags: 0,
            item_count: 0,
            free_space_offset: 0,
            checksum: 0,
        }
    }

    pub fn serialize(&self, buf: &mut [u8]) {
        assert!(buf.len() >= PAGE_HEADER_SIZE);
        buf[0..8].copy_from_slice(&self.page_id.to_le_bytes());
        buf[8] = self.page_type as u8;
        buf[9] = self.flags;
        buf[10..12].copy_from_slice(&self.item_count.to_le_bytes());
        buf[12..14].copy_from_slice(&self.free_space_offset.to_le_bytes());
        buf[14..18].copy_from_slice(&self.checksum.to_le_bytes());
        buf[18..24].fill(0);
    }

    pub fn deserialize(buf: &[u8]) -> Result<Self, PageError> {
        if buf.len() < PAGE_HEADER_SIZE {
            return Err(PageError::BufferTooSmall);
        }
        let page_id = u64::from_le_bytes(buf[0..8].try_into().unwrap());
        let page_type = PageType::try_from(buf[8])?;
        let flags = buf[9];
        let item_count = u16::from_le_bytes(buf[10..12].try_into().unwrap());
        let free_space_offset = u16::from_le_bytes(buf[12..14].try_into().unwrap());
        let checksum = u32::from_le_bytes(buf[14..18].try_into().unwrap());

        Ok(Self { page_id, page_type, flags, item_count, free_space_offset, checksum })
    }
}

#[derive(Debug, Clone)]
pub struct RawPage {
    pub header: PageHeader,
    pub data: Vec<u8>,
}

impl RawPage {
    pub fn new(page_id: PageId, page_type: PageType, page_size: u32) -> Self {
        let data_size = page_size as usize - PAGE_HEADER_SIZE;
        Self {
            header: PageHeader::new(page_id, page_type),
            data: vec![0u8; data_size],
        }
    }

    pub fn data_capacity(&self) -> usize {
        self.data.len()
    }
}

pub struct PageAllocator {
    file: File,
    pub page_size: u32,
    pub page_count: u64,
    free_bitmap: RoaringBitmap,
    free_list_pages: Vec<PageId>,
}

impl PageAllocator {
    pub fn new(file: File, page_size: u32, page_count: u64) -> Self {
        Self {
            file,
            page_size,
            page_count,
            free_bitmap: RoaringBitmap::new(),
            free_list_pages: Vec::new(),
        }
    }

    pub fn initialize_free_list(&mut self, reserved_pages: &[PageId]) {
        self.free_bitmap.clear();
        for page_id in 0..self.page_count {
            if !reserved_pages.contains(&page_id) {
                self.free_bitmap.insert(page_id as u32);
            }
        }
    }

    pub fn load_free_list(&mut self) -> Result<(), PageError> {
        if self.free_list_pages.is_empty() {
            return Ok(());
        }
        let page_ids: Vec<PageId> = self.free_list_pages.clone();
        let mut serialized = Vec::new();
        for &page_id in &page_ids {
            let page = self.read_page(page_id)?;
            serialized.extend_from_slice(&page.data);
        }
        self.free_bitmap = RoaringBitmap::deserialize_from(&serialized[..])
            .map_err(|e| PageError::Io(io::Error::new(io::ErrorKind::InvalidData, e)))?;
        Ok(())
    }

    pub fn allocate(&mut self) -> Result<PageId, PageError> {
        if let Some(page_id) = self.free_bitmap.iter().next() {
            self.free_bitmap.remove(page_id);
            return Ok(page_id as PageId);
        }
        self.extend_file(256)?;
        self.allocate()
    }

    pub fn allocate_contiguous(&mut self, count: u64) -> Result<PageId, PageError> {
        let mut run_start = 0u32;
        let mut run_len = 0u64;
        for page_id in self.free_bitmap.iter() {
            if run_len == 0 || page_id == run_start + run_len as u32 {
                if run_len == 0 {
                    run_start = page_id;
                }
                run_len += 1;
                if run_len == count {
                    for i in 0..count {
                        self.free_bitmap.remove(run_start + i as u32);
                    }
                    return Ok(run_start as PageId);
                }
            } else {
                run_start = page_id;
                run_len = 1;
            }
        }
        let start = self.page_count;
        self.extend_file(count.max(256))?;
        for i in 0..count {
            self.free_bitmap.remove((start + i) as u32);
        }
        Ok(start)
    }

    pub fn free(&mut self, page_id: PageId) {
        self.free_bitmap.insert(page_id as u32);
    }

    pub fn free_batch(&mut self, page_ids: &[PageId]) {
        for &id in page_ids {
            self.free_bitmap.insert(id as u32);
        }
    }

    pub fn flush_free_list(&mut self) -> Result<(), PageError> {
        let mut serialized = Vec::new();
        self.free_bitmap.serialize_into(&mut serialized)
            .map_err(|e| PageError::Io(io::Error::new(io::ErrorKind::Other, e)))?;

        let data_per_page = self.page_size as usize - PAGE_HEADER_SIZE;
        let pages_needed = (serialized.len() + data_per_page - 1) / data_per_page;

        while self.free_list_pages.len() < pages_needed {
            let new_page = self.allocate()?;
            self.free_list_pages.push(new_page);
        }

        for (i, chunk) in serialized.chunks(data_per_page).enumerate() {
            let page_id = self.free_list_pages[i];
            let mut page = RawPage::new(page_id, PageType::FreeList, self.page_size);
            page.data[..chunk.len()].copy_from_slice(chunk);
            page.header.item_count = chunk.len() as u16;
            self.write_page(&page)?;
        }
        Ok(())
    }

    pub fn extend_file(&mut self, additional: u64) -> Result<(), PageError> {
        let new_count = self.page_count + additional;
        let new_size = new_count * self.page_size as u64;
        self.file.set_len(new_size).map_err(PageError::Io)?;
        for i in self.page_count..new_count {
            self.free_bitmap.insert(i as u32);
        }
        self.page_count = new_count;
        Ok(())
    }

    pub fn read_page(&mut self, page_id: PageId) -> Result<RawPage, PageError> {
        if page_id >= self.page_count {
            return Err(PageError::OutOfBounds { page_id, max: self.page_count });
        }
        let offset = page_id * self.page_size as u64;
        self.file.seek(SeekFrom::Start(offset)).map_err(PageError::Io)?;

        let mut buf = vec![0u8; self.page_size as usize];
        self.file.read_exact(&mut buf).map_err(PageError::Io)?;

        let header = PageHeader::deserialize(&buf[..PAGE_HEADER_SIZE])?;

        let stored_checksum = header.checksum;
        if stored_checksum != 0 {
            let computed = compute_page_checksum(&buf[PAGE_HEADER_SIZE..]);
            if computed != stored_checksum {
                return Err(PageError::Corrupted {
                    page_id,
                    expected: stored_checksum,
                    actual: computed,
                });
            }
        }

        let data = buf[PAGE_HEADER_SIZE..].to_vec();
        Ok(RawPage { header, data })
    }

    pub fn write_page(&mut self, page: &RawPage) -> Result<(), PageError> {
        let page_id = page.header.page_id;
        let offset = page_id * self.page_size as u64;

        let checksum = compute_page_checksum(&page.data);

        let mut buf = vec![0u8; self.page_size as usize];
        let mut hdr = page.header.clone();
        hdr.checksum = checksum;
        hdr.serialize(&mut buf[..PAGE_HEADER_SIZE]);
        buf[PAGE_HEADER_SIZE..].copy_from_slice(&page.data);

        self.file.seek(SeekFrom::Start(offset)).map_err(PageError::Io)?;
        self.file.write_all(&buf).map_err(PageError::Io)?;
        Ok(())
    }

    pub fn total_pages(&self) -> u64 {
        self.page_count
    }

    pub fn free_pages(&self) -> u64 {
        self.free_bitmap.len()
    }

    pub fn used_pages(&self) -> u64 {
        self.page_count - self.free_pages()
    }

    pub fn fragmentation_ratio(&self) -> f64 {
        if self.page_count == 0 {
            return 0.0;
        }
        self.free_pages() as f64 / self.page_count as f64
    }

    pub fn file_mut(&mut self) -> &mut File {
        &mut self.file
    }
}

fn compute_page_checksum(data: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

#[derive(Debug, thiserror::Error)]
pub enum PageError {
    #[error("page {page_id} out of bounds (max {max})")]
    OutOfBounds { page_id: PageId, max: u64 },
    #[error("page {page_id} corrupted: expected CRC {expected:#x}, got {actual:#x}")]
    Corrupted { page_id: PageId, expected: u32, actual: u32 },
    #[error("invalid page type: {0}")]
    InvalidPageType(u8),
    #[error("buffer too small for page header")]
    BufferTooSmall,
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_allocator(name: &str) -> PageAllocator {
        let path = std::env::temp_dir().join(format!("tba_page_{name}.tba"));
        let _ = std::fs::remove_file(&path);
        let file = File::options().read(true).write(true).create(true).truncate(true).open(&path).unwrap();
        let page_size = 4096u32;
        let page_count = 64u64;
        file.set_len(page_count * page_size as u64).unwrap();
        let mut alloc = PageAllocator::new(file, page_size, page_count);
        alloc.initialize_free_list(&[0, 1, 2]);
        alloc
    }

    #[test]
    fn test_allocate_and_free() {
        let mut alloc = temp_allocator("alloc_free");
        let initial_free = alloc.free_pages();
        let p = alloc.allocate().unwrap();
        assert_eq!(alloc.free_pages(), initial_free - 1);
        alloc.free(p);
        assert_eq!(alloc.free_pages(), initial_free);
    }

    #[test]
    fn test_write_read_page() {
        let mut alloc = temp_allocator("write_read");
        let pid = alloc.allocate().unwrap();
        let mut page = RawPage::new(pid, PageType::ColumnData, 4096);
        page.data[0..5].copy_from_slice(b"hello");
        alloc.write_page(&page).unwrap();

        let read_back = alloc.read_page(pid).unwrap();
        assert_eq!(&read_back.data[0..5], b"hello");
        assert_eq!(read_back.header.page_type, PageType::ColumnData);
    }

    #[test]
    fn test_extend_file() {
        let mut alloc = temp_allocator("extend");
        let before = alloc.total_pages();
        alloc.extend_file(32).unwrap();
        assert_eq!(alloc.total_pages(), before + 32);
    }

    #[test]
    fn test_allocate_contiguous() {
        let mut alloc = temp_allocator("contiguous");
        let start = alloc.allocate_contiguous(4).unwrap();
        for i in 0..4 {
            assert!(!alloc.free_bitmap.contains((start + i) as u32));
        }
    }
}
