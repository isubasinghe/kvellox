use std::alloc::{Layout, alloc, dealloc};
use std::cell::Cell;
use std::ptr::NonNull;
use std::rc::Rc;

use crate::cache::S3Fifo;
use crate::storage::pool::{PAGE_SIZE, PagePool};

/// Soft capacity limit. Dirty pages and pages with outstanding handles
/// stay resident until a later lookup, insertion or trim can reclaim them.
pub struct PageCacheManager<const N: usize> {
    pages: S3Fifo<i64, Page<N>>,
}

enum PageBacking {
    Pool { slot: u16, pool: Rc<PagePool> },
    Heap,
}

pub struct PageDescriptor<const N: usize> {
    pub buffer: NonNull<u8>,
    backing: PageBacking,
    pub is_dirty: Cell<bool>,
    readers: [Cell<u8>; N],
    writers: Cell<u64>,
}

impl<const N: usize> PageDescriptor<N> {
    fn from_parts(buffer: NonNull<u8>, backing: PageBacking) -> Self {
        Self {
            buffer,
            backing,
            is_dirty: Cell::new(false),
            readers: [const { Cell::new(0) }; N],
            writers: Cell::new(0),
        }
    }

    /// Allocate a descriptor. Uses a pool slot if available, otherwise falls
    /// back to a heap allocation so the caller is never stalled.
    fn new(pool: &Rc<PagePool>) -> Self {
        if let Some((slot, ptr)) = pool.alloc() {
            return Self::from_parts(
                NonNull::new(ptr).expect("pool returned null"),
                PageBacking::Pool {
                    slot,
                    pool: Rc::clone(pool),
                },
            );
        }
        let layout = Layout::from_size_align(PAGE_SIZE, PAGE_SIZE).unwrap();
        let ptr = unsafe { alloc(layout) };
        Self::from_parts(
            NonNull::new(ptr).expect("heap alloc failed"),
            PageBacking::Heap,
        )
    }
}

impl<const N: usize> Drop for PageDescriptor<N> {
    fn drop(&mut self) {
        match &self.backing {
            PageBacking::Pool { slot, pool } => pool.free(*slot),
            PageBacking::Heap => {
                let layout = Layout::from_size_align(PAGE_SIZE, PAGE_SIZE).unwrap();
                unsafe { dealloc(self.buffer.as_ptr(), layout) };
            }
        }
    }
}

/// A cached page stays resident while any handle outside the cache exists.
/// The last handle returns the buffer to its pool or frees its heap allocation.
/// Each pool-backed descriptor keeps its mapping alive until its last handle drops.
#[derive(Clone)]
pub struct Page<const N: usize>(Rc<PageDescriptor<N>>);

impl<const N: usize> Page<N> {
    pub fn new(pool: &Rc<PagePool>) -> Self {
        Page(Rc::new(PageDescriptor::new(pool)))
    }

    pub(super) fn readers(&self, slot: usize) -> &Cell<u8> {
        &self.0.readers[slot]
    }

    pub(super) fn writers(&self) -> &Cell<u64> {
        &self.0.writers
    }

    pub fn heap_backing(&self) -> bool {
        match self.0.backing {
            PageBacking::Heap => true,
            _ => false,
        }
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.0.buffer.as_ptr()
    }

    /// View the entire page buffer without copying.
    ///
    /// # Safety
    /// The backing buffer must stay alive and all bytes must be initialized.
    /// Neither another page handle nor in-flight I/O may modify the buffer
    /// while the returned slice is live.
    pub unsafe fn bytes(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.as_ptr(), PAGE_SIZE) }
    }

    pub fn as_mut_ptr(&self) -> *mut u8 {
        self.0.buffer.as_ptr()
    }

    /// # Safety
    /// The source must be readable, non-overlapping, and fit at the page offset.
    /// No live slot access or in-flight I/O may conflict with this write.
    pub unsafe fn write_bytes(&self, offset: u64, data: *const u8, len: usize) {
        unsafe {
            std::ptr::copy_nonoverlapping(data, self.0.buffer.as_ptr().add(offset as usize), len);
        }
        self.0.is_dirty.set(true);
    }

    pub fn is_dirty(&self) -> bool {
        self.0.is_dirty.get()
    }

    pub fn mark_clean(&self) {
        self.0.is_dirty.set(false);
    }

    pub fn mark_dirty(&self) {
        self.0.is_dirty.set(true);
    }

    /// Number of live handles, including the cache entry if resident.
    pub fn ref_count(&self) -> usize {
        Rc::strong_count(&self.0)
    }
}

impl<const N: usize> PageCacheManager<N> {
    pub(crate) fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    pub fn new(num_pages: usize) -> Self {
        let pages_cache = S3Fifo::new(num_pages);
        PageCacheManager { pages: pages_cache }
    }

    /// Acquire the handle before trimming so the requested page stays resident.
    pub fn get_page(&mut self, page_number: i64) -> Option<Page<N>> {
        let page = self.pages.get(&page_number).cloned();
        self.trim();
        page
    }

    /// Return the resident page, preserving its identity and any dirty data
    /// if the index is already cached.
    pub fn insert(&mut self, page_idx: i64, page: Page<N>) -> Page<N> {
        if let Some(existing) = self.pages.get(&page_idx).cloned() {
            self.trim();
            return existing;
        }

        self.pages.put_with(page_idx, page.clone(), Self::can_evict);
        page
    }

    /// Reclaim overflow after releasing handles or completing dirty-page writes.
    pub fn trim(&mut self) {
        self.pages.trim_with(Self::can_evict);
    }

    fn can_evict(page: &Page<N>) -> bool {
        page.ref_count() == 1 && !page.is_dirty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Heap-backed pages exercise cache ownership without requiring mlock or
    // io_uring privileges, and do not depend on a separate pool's lifetime.
    fn page() -> Page<8> {
        let layout = Layout::from_size_align(PAGE_SIZE, PAGE_SIZE).unwrap();
        let buffer = NonNull::new(unsafe { alloc(layout) }).unwrap();
        Page(Rc::new(PageDescriptor::from_parts(
            buffer,
            PageBacking::Heap,
        )))
    }

    #[test]
    fn insert_evicts_an_eligible_page_and_protects_the_new_page() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let supplied = page();
        let original = supplied.as_ptr();
        let handle = cache.insert(1, supplied);
        assert_eq!(handle.as_ptr(), original);
        assert_eq!(cache.pages.len(), 1);
        assert!(cache.get_page(0).is_none());

        cache.insert(2, page());
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert_eq!(cache.get_page(1).unwrap().as_ptr(), original);
        assert!(cache.get_page(2).is_none());
    }

    #[test]
    fn insert_allows_overflow_until_the_last_clone_is_dropped() {
        let mut cache = PageCacheManager::new(1);
        let first = cache.insert(0, page());
        let second = cache.insert(1, page());
        let clone = first.clone();
        cache.trim();
        assert_eq!(cache.pages.len(), 2);

        drop(first);
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        drop(clone);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert!(cache.get_page(0).is_none());
        assert_eq!(cache.get_page(1).unwrap().as_ptr(), second.as_ptr());
    }

    #[test]
    fn insert_protects_an_existing_overflow_entry_before_trimming() {
        let mut cache = PageCacheManager::new(1);
        let _first = cache.insert(0, page());
        let original = cache.insert(1, page()).as_ptr();
        assert_eq!(cache.pages.len(), 2);

        // Entry 1 is the only eviction candidate until insert acquires it.
        let handle = cache.insert(1, page());
        assert_eq!(handle.as_ptr(), original);
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        assert_eq!(cache.get_page(1).unwrap().as_ptr(), original);
    }

    #[test]
    fn handle_keeps_page_resident_through_cache_churn() {
        let mut cache = PageCacheManager::new(2);
        cache.insert(0, page());
        cache.insert(1, page());
        let handle = cache.get_page(0).unwrap();
        let original = handle.as_ptr();

        for key in 2..20 {
            cache.insert(key, page());
            assert_eq!(cache.get_page(0).unwrap().as_ptr(), original);
            assert_eq!(cache.pages.len(), 2);
        }
    }

    #[test]
    fn handle_cloned_before_insertion_also_prevents_eviction() {
        let mut cache = PageCacheManager::new(1);
        let handle = page();
        cache.insert(0, handle.clone());
        let _other = cache.insert(1, page());
        cache.trim();
        assert_eq!(handle.ref_count(), 2);
        assert_eq!(cache.get_page(0).unwrap().as_ptr(), handle.as_ptr());

        drop(handle);
        cache.trim();
        assert!(!cache.pages.contains(&0));
    }

    #[test]
    fn lookup_acquires_the_only_evictable_page_before_trimming() {
        let mut cache = PageCacheManager::new(1);
        let _first = cache.insert(0, page());
        let original = cache.insert(1, page()).as_ptr();
        let second = cache.get_page(1).unwrap();
        assert_eq!(second.as_ptr(), original);
        assert_eq!(cache.pages.len(), 2);

        drop(second);
        cache.trim();
        assert!(!cache.pages.contains(&1));
    }

    #[test]
    fn separate_lookups_each_keep_the_page_resident() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let first = cache.get_page(0).unwrap();
        let second = cache.get_page(0).unwrap();
        let _other = cache.insert(1, page());
        drop(first);
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        drop(second);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert!(cache.get_page(0).is_none());
    }

    #[test]
    fn duplicate_insert_preserves_identity_with_and_without_handles() {
        let mut cache = PageCacheManager::new(1);
        let handle = cache.insert(0, page());
        let original = handle.as_ptr();
        assert_eq!(cache.insert(0, page()).as_ptr(), original);
        drop(handle);
        assert_eq!(cache.insert(0, page()).as_ptr(), original);
        assert_eq!(cache.pages.len(), 1);
    }

    #[test]
    fn dirty_page_stays_resident_without_handles_until_clean() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let handle = cache.get_page(0).unwrap();
        let data = [42u8];
        unsafe { handle.write_bytes(0, data.as_ptr(), data.len()) };
        drop(handle);

        let _other = cache.insert(1, page());
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        let handle = cache.get_page(0).unwrap();
        assert_eq!(unsafe { *handle.as_ptr() }, 42);
        handle.mark_clean();
        drop(handle);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert!(cache.get_page(0).is_none());
    }

    #[test]
    fn lookup_trims_overflow_after_handles_are_released() {
        let mut cache = PageCacheManager::new(1);
        let first = cache.insert(0, page());
        let _second = cache.insert(1, page());
        assert_eq!(cache.pages.len(), 2);

        drop(first);
        assert!(cache.get_page(1).is_some());
        assert_eq!(cache.pages.len(), 1);
        assert!(!cache.pages.contains(&0));
    }

    #[test]
    fn insertion_reclaims_multiple_overflow_entries() {
        let mut cache = PageCacheManager::new(2);
        let mut handles = Vec::new();
        for key in 0..8 {
            handles.push(cache.insert(key, page()));
        }
        assert_eq!(cache.pages.len(), 8);
        let retained = handles.pop().unwrap();
        drop(handles);

        let inserted = cache.insert(8, page());
        assert_eq!(cache.pages.len(), 2);
        assert_eq!(cache.get_page(7).unwrap().as_ptr(), retained.as_ptr());
        assert_eq!(cache.get_page(8).unwrap().as_ptr(), inserted.as_ptr());
    }

    #[test]
    fn explicit_trim_reclaims_only_eligible_overflow() {
        let mut cache = PageCacheManager::new(1);
        let mut handles = Vec::new();
        for key in 0..5 {
            handles.push(cache.insert(key, page()));
        }
        assert_eq!(cache.pages.len(), 5);
        drop(handles.pop());
        drop(handles.pop());
        cache.trim();
        assert_eq!(cache.pages.len(), 3);

        drop(handles);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
    }
}
