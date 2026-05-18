use std::collections::HashMap;

use super::page::{PageId, PageType, RawPage, PageAllocator, PageError};

#[derive(Debug)]
struct BufferFrame {
    page: RawPage,
    page_id: PageId,
    pin_count: u32,
    is_dirty: bool,
    access_bit: bool,
}

#[derive(Debug, Default)]
pub struct BufferStats {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub pages_written: u64,
    pub pages_read: u64,
    pub evictions: u64,
}

impl BufferStats {
    pub fn hit_rate(&self) -> f64 {
        let total = self.cache_hits + self.cache_misses;
        if total == 0 { 0.0 } else { self.cache_hits as f64 / total as f64 }
    }
}

pub struct BufferManager {
    allocator: PageAllocator,
    frames: HashMap<PageId, usize>,
    frame_pool: Vec<Option<BufferFrame>>,
    max_frames: usize,
    clock_hand: usize,
    stats: BufferStats,
}

impl BufferManager {
    pub fn new(allocator: PageAllocator, pool_size_bytes: usize) -> Self {
        let page_size = allocator.page_size as usize;
        let max_frames = (pool_size_bytes / page_size).max(16);
        let mut frame_pool = Vec::with_capacity(max_frames);
        frame_pool.resize_with(max_frames, || None);

        Self {
            allocator,
            frames: HashMap::new(),
            frame_pool,
            max_frames,
            clock_hand: 0,
            stats: BufferStats::default(),
        }
    }

    pub fn fetch_page(&mut self, page_id: PageId) -> Result<&RawPage, PageError> {
        if let Some(&frame_idx) = self.frames.get(&page_id) {
            self.stats.cache_hits += 1;
            let frame = self.frame_pool[frame_idx].as_mut().unwrap();
            frame.pin_count += 1;
            frame.access_bit = true;
            let frame_ref = self.frame_pool[frame_idx].as_ref().unwrap();
            return Ok(&frame_ref.page);
        }

        self.stats.cache_misses += 1;
        let frame_idx = self.find_or_evict_frame()?;

        let page = self.allocator.read_page(page_id)?;
        self.stats.pages_read += 1;

        self.frame_pool[frame_idx] = Some(BufferFrame {
            page,
            page_id,
            pin_count: 1,
            is_dirty: false,
            access_bit: true,
        });
        self.frames.insert(page_id, frame_idx);

        Ok(&self.frame_pool[frame_idx].as_ref().unwrap().page)
    }

    pub fn fetch_page_mut(&mut self, page_id: PageId) -> Result<&mut RawPage, PageError> {
        if let Some(&frame_idx) = self.frames.get(&page_id) {
            self.stats.cache_hits += 1;
            let frame = self.frame_pool[frame_idx].as_mut().unwrap();
            frame.pin_count += 1;
            frame.access_bit = true;
            frame.is_dirty = true;
            return Ok(&mut self.frame_pool[frame_idx].as_mut().unwrap().page);
        }

        self.stats.cache_misses += 1;
        let frame_idx = self.find_or_evict_frame()?;

        let page = self.allocator.read_page(page_id)?;
        self.stats.pages_read += 1;

        self.frame_pool[frame_idx] = Some(BufferFrame {
            page,
            page_id,
            pin_count: 1,
            is_dirty: true,
            access_bit: true,
        });
        self.frames.insert(page_id, frame_idx);

        Ok(&mut self.frame_pool[frame_idx].as_mut().unwrap().page)
    }

    pub fn new_page(&mut self, page_type: PageType) -> Result<PageId, PageError> {
        let page_id = self.allocator.allocate()?;
        let frame_idx = self.find_or_evict_frame()?;
        let page = RawPage::new(page_id, page_type, self.allocator.page_size);

        self.frame_pool[frame_idx] = Some(BufferFrame {
            page,
            page_id,
            pin_count: 1,
            is_dirty: true,
            access_bit: true,
        });
        self.frames.insert(page_id, frame_idx);

        Ok(page_id)
    }

    pub fn unpin(&mut self, page_id: PageId) {
        if let Some(&frame_idx) = self.frames.get(&page_id) {
            if let Some(frame) = self.frame_pool[frame_idx].as_mut() {
                if frame.pin_count > 0 {
                    frame.pin_count -= 1;
                }
            }
        }
    }

    pub fn mark_dirty(&mut self, page_id: PageId) {
        if let Some(&frame_idx) = self.frames.get(&page_id) {
            if let Some(frame) = self.frame_pool[frame_idx].as_mut() {
                frame.is_dirty = true;
            }
        }
    }

    pub fn flush_page(&mut self, page_id: PageId) -> Result<(), PageError> {
        if let Some(&frame_idx) = self.frames.get(&page_id) {
            let frame = self.frame_pool[frame_idx].as_mut().unwrap();
            if frame.is_dirty {
                self.allocator.write_page(&frame.page)?;
                frame.is_dirty = false;
                self.stats.pages_written += 1;
            }
        }
        Ok(())
    }

    pub fn flush_all(&mut self) -> Result<(), PageError> {
        for i in 0..self.max_frames {
            if let Some(frame) = self.frame_pool[i].as_mut() {
                if frame.is_dirty {
                    self.allocator.write_page(&frame.page)?;
                    frame.is_dirty = false;
                    self.stats.pages_written += 1;
                }
            }
        }
        Ok(())
    }

    pub fn free_page(&mut self, page_id: PageId) {
        if let Some(frame_idx) = self.frames.remove(&page_id) {
            self.frame_pool[frame_idx] = None;
        }
        self.allocator.free(page_id);
    }

    pub fn stats(&self) -> &BufferStats {
        &self.stats
    }

    pub fn allocator(&self) -> &PageAllocator {
        &self.allocator
    }

    pub fn allocator_mut(&mut self) -> &mut PageAllocator {
        &mut self.allocator
    }

    fn find_or_evict_frame(&mut self) -> Result<usize, PageError> {
        for i in 0..self.max_frames {
            if self.frame_pool[i].is_none() {
                return Ok(i);
            }
        }

        let max_sweeps = self.max_frames * 2;
        for _ in 0..max_sweeps {
            let idx = self.clock_hand;
            self.clock_hand = (self.clock_hand + 1) % self.max_frames;

            let frame = self.frame_pool[idx].as_mut().unwrap();
            if frame.pin_count > 0 {
                continue;
            }
            if frame.access_bit {
                frame.access_bit = false;
                continue;
            }

            if frame.is_dirty {
                self.allocator.write_page(&frame.page)?;
                self.stats.pages_written += 1;
            }

            let old_page_id = frame.page_id;
            self.frames.remove(&old_page_id);
            self.frame_pool[idx] = None;
            self.stats.evictions += 1;

            return Ok(idx);
        }

        Err(PageError::Io(std::io::Error::new(
            std::io::ErrorKind::OutOfMemory,
            "all buffer frames are pinned, cannot evict",
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_buffer_manager(name: &str) -> BufferManager {
        let path = std::env::temp_dir().join(format!("tba_buf_{name}.tba"));
        let _ = std::fs::remove_file(&path);
        let file = std::fs::File::options()
            .read(true).write(true).create(true).truncate(true)
            .open(&path).unwrap();
        let page_size = 4096u32;
        let page_count = 64u64;
        file.set_len(page_count * page_size as u64).unwrap();
        let mut alloc = PageAllocator::new(file, page_size, page_count);
        alloc.initialize_free_list(&[0, 1, 2]);
        BufferManager::new(alloc, 4096 * 8)
    }

    #[test]
    fn test_new_page_and_fetch() {
        let mut bm = temp_buffer_manager("new_fetch");
        let pid = bm.new_page(PageType::ColumnData).unwrap();

        {
            let page = bm.fetch_page_mut(pid).unwrap();
            page.data[0..4].copy_from_slice(b"test");
        }
        bm.unpin(pid);
        bm.unpin(pid);

        bm.flush_page(pid).unwrap();

        let page = bm.fetch_page(pid).unwrap();
        assert_eq!(&page.data[0..4], b"test");
    }

    #[test]
    fn test_eviction() {
        let mut bm = temp_buffer_manager("evict");
        let mut pids = Vec::new();
        for _ in 0..bm.max_frames {
            let pid = bm.new_page(PageType::ColumnData).unwrap();
            bm.unpin(pid);
            pids.push(pid);
        }
        assert_eq!(bm.stats().cache_misses, 0);

        let extra_pid = bm.new_page(PageType::ColumnData).unwrap();
        bm.unpin(extra_pid);
        assert!(bm.stats().evictions > 0);
    }

    #[test]
    fn test_flush_all() {
        let mut bm = temp_buffer_manager("flush_all");
        let p1 = bm.new_page(PageType::ColumnData).unwrap();
        let p2 = bm.new_page(PageType::ColumnData).unwrap();
        bm.unpin(p1);
        bm.unpin(p2);
        bm.flush_all().unwrap();
        assert!(bm.stats().pages_written >= 2);
    }
}
