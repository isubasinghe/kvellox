use std::alloc::{alloc, dealloc, Layout};
use std::cell::Cell;
use std::ops::Deref;
use std::ptr::NonNull;
use std::rc::Rc;

use crate::cache::S3Fifo;
use crate::storage::pool::{PagePool, PAGE_SIZE};

/// Page cache with a soft capacity limit. Pinned or dirty pages can cause
/// temporary overflow. Lookups, insertions and `trim` reclaim eligible entries.
pub struct PageCacheManager {
    pages: S3Fifo<i64, Rc<CachedPage>>,
}

struct CachedPage {
    page: Page,
}

/// Explicit guard against eviction or replacement of a cache entry.
/// Cloning this guard extends the pin; dropping the last guard releases it.
/// Ordinary `Page` handles do not extend the pin.
/// Dropping the guard makes the entry eligible for the next cache trim.
/// This does not keep the cache or the backing pool alive.
#[must_use = "dropping the guard releases the cache pin"]
#[derive(Clone)]
pub struct PagePin(Rc<CachedPage>);

impl Deref for PagePin {
    type Target = Page;

    fn deref(&self) -> &Page {
        &self.0.page
    }
}

enum PageBacking {
    Pool { slot: u16, pool: *mut PagePool },
    Heap,
}

pub struct PageDescriptor {
    pub buffer: NonNull<u8>,
    backing: PageBacking,
    pub is_dirty: Cell<bool>,
    generation: Cell<u64>,
}

impl PageDescriptor {
    /// Allocate a descriptor. Uses a pool slot if available, otherwise falls
    /// back to a heap allocation so the caller is never stalled.
    fn new(pool: *mut PagePool) -> Self {
        if let Some((slot, ptr)) = unsafe { (*pool).alloc() } {
            return PageDescriptor {
                buffer: NonNull::new(ptr).expect("pool returned null"),
                backing: PageBacking::Pool { slot, pool },
                is_dirty: Cell::new(false),
                generation: Cell::new(0),
            };
        }
        let layout = Layout::from_size_align(PAGE_SIZE, PAGE_SIZE).unwrap();
        let ptr = unsafe { alloc(layout) };
        PageDescriptor {
            buffer: NonNull::new(ptr).expect("heap alloc failed"),
            backing: PageBacking::Heap,
            is_dirty: Cell::new(false),
            generation: Cell::new(0),
        }
    }
}

impl Drop for PageDescriptor {
    fn drop(&mut self) {
        match self.backing {
            PageBacking::Pool { slot, pool } => unsafe { (*pool).free(slot) },
            PageBacking::Heap => {
                let layout = Layout::from_size_align(PAGE_SIZE, PAGE_SIZE).unwrap();
                unsafe { dealloc(self.buffer.as_ptr(), layout) };
            }
        }
    }
}

/// Reference-counted handle to a PageDescriptor. Cloning increments the
/// count; when the last handle drops, the backing buffer is returned to the
/// pool (or freed if heap-allocated). This keeps the buffer alive but does not
/// pin its cache entry. Use `PageCacheManager::pin_page` to prevent eviction.
/// Pool-backed handles must be dropped before their owning pool is destroyed.
#[derive(Clone)]
pub struct Page(Rc<PageDescriptor>);

impl Page {
    pub fn new(pool: *mut PagePool) -> Page {
        Page(Rc::new(PageDescriptor::new(pool)))
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.0.buffer.as_ptr()
    }

    pub fn as_mut_ptr(&self) -> *mut u8 {
        self.0.buffer.as_ptr()
    }

    pub fn write_bytes(&self, offset: u64, data: *const u8, len: usize) {
        unsafe {
            std::ptr::copy_nonoverlapping(
                data,
                self.0.buffer.as_ptr().add(offset as usize),
                len,
            );
        }
        self.0.is_dirty.set(true);
        self.0.generation.set(self.0.generation.get().wrapping_add(1));
    }

    pub fn is_dirty(&self) -> bool {
        self.0.is_dirty.get()
    }

    pub fn mark_clean(&self) {
        self.0.is_dirty.set(false);
    }

    /// Number of live handles to this buffer, independent of cache pinning.
    pub fn ref_count(&self) -> usize {
        Rc::strong_count(&self.0)
    }

    pub fn generation(&self) -> u64 {
        self.0.generation.get()
    }
}

/// Pack a page index and generation into a single u64 for use as io_uring
/// user_data. page_idx occupies the upper 32 bits, generation (truncated to
/// u32) the lower 32 bits. Wrapping of the generation counter is fine — it
/// only needs to detect staleness within the lifetime of a single in-flight
/// operation, not across restarts.
pub fn encode_token(page_idx: u32, generation: u64) -> u64 {
    ((page_idx as u64) << 32) | (generation as u32 as u64)
}

pub fn decode_token(token: u64) -> (u32, u32) {
    let page_idx = (token >> 32) as u32;
    let generation = (token & 0xFFFF_FFFF) as u32;
    (page_idx, generation)
}

impl PageCacheManager {
    pub fn new(num_pages: usize) -> PageCacheManager {
        let pages_cache = S3Fifo::new(num_pages);
        PageCacheManager { pages: pages_cache }
    }

    /// Get a page handle that keeps the buffer alive without pinning the cache entry.
    pub fn get_page(&mut self, page_number: i64) -> Option<Page> {
        let page = self.pages.get(&page_number).map(|entry| entry.page.clone());
        self.trim();
        page
    }

    /// Pin an existing page against eviction and replacement.
    /// Only `PagePin` guards extend the pin; ordinary `Page` clones do not.
    /// This does not keep the cache or the backing pool alive.
    pub fn pin_page(&mut self, page_number: i64) -> Option<PagePin> {
        // Acquire the pin before trimming so the requested entry is protected.
        let pin = self.pages.get(&page_number).cloned().map(PagePin);
        self.trim();
        pin
    }

    /// Insert a page, growing beyond capacity if eviction is blocked.
    /// If the index is already present, retain and return the existing page
    /// rather than replacing it underneath callers or discarding dirty data.
    /// The returned handle keeps the buffer alive but does not pin the entry.
    pub fn insert(&mut self, page_idx: i64, page: Page) -> Page {
        if let Some(existing) = self.pages.get(&page_idx).map(|entry| entry.page.clone()) {
            self.trim();
            return existing;
        }

        let resident = page.clone();
        self.pages.put_with(page_idx, Rc::new(CachedPage { page }), Self::can_evict);
        resident
    }

    /// Insert and return an explicit cache pin, allowing overflow if necessary.
    /// If this index is already cached, pin the existing page instead. The pin
    /// is acquired before trimming so the resident page cannot be evicted here.
    pub fn insert_and_pin(&mut self, page_idx: i64, page: Page) -> PagePin {
        if let Some(pin) = self.pin_page(page_idx) {
            return pin;
        }

        let entry = Rc::new(CachedPage { page });
        let pin = PagePin(entry.clone());
        self.pages.put_with(page_idx, entry, Self::can_evict);
        pin
    }

    /// Reclaim overflow after releasing pins or completing dirty-page writes.
    /// Protected pages may keep the cache above its target capacity.
    pub fn trim(&mut self) {
        self.pages.trim_with(Self::can_evict);
    }

    fn can_evict(candidate: &Rc<CachedPage>) -> bool {
        // Only the cache and explicit PagePin guards own this Rc.
        Rc::strong_count(candidate) == 1 && !candidate.page.is_dirty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Heap-backed pages exercise cache ownership without requiring mlock or
    // io_uring privileges, and do not depend on a separate pool's lifetime.
    fn page() -> Page {
        let layout = Layout::from_size_align(PAGE_SIZE, PAGE_SIZE).unwrap();
        let buffer = NonNull::new(unsafe { alloc(layout) }).unwrap();
        Page(Rc::new(PageDescriptor {
            buffer,
            backing: PageBacking::Heap,
            is_dirty: Cell::new(false),
            generation: Cell::new(0),
        }))
    }

    #[test]
    fn insert_and_pin_evicts_an_eligible_page_and_protects_the_new_page() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let supplied = page();
        let original = supplied.as_ptr();
        let pin = cache.insert_and_pin(1, supplied);
        assert_eq!(pin.as_ptr(), original);
        assert_eq!(cache.pages.len(), 1);
        assert!(cache.get_page(0).is_none());

        cache.insert(2, page());
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert_eq!(cache.get_page(1).unwrap().as_ptr(), original);
        assert!(cache.get_page(2).is_none());
    }

    #[test]
    fn insert_and_pin_allows_overflow_until_the_last_guard_is_dropped() {
        let mut cache = PageCacheManager::new(1);
        let first = cache.insert_and_pin(0, page());
        let second = cache.insert_and_pin(1, page());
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
    fn insert_and_pin_protects_an_existing_overflow_entry_before_trimming() {
        let mut cache = PageCacheManager::new(1);
        let _first = cache.insert_and_pin(0, page());
        let existing = cache.insert(1, page());
        assert_eq!(cache.pages.len(), 2);

        // Entry 1 is currently the only eviction candidate. Calling ordinary
        // insert before pinning would trim it and lose its cache identity.
        let pin = cache.insert_and_pin(1, page());
        assert_eq!(pin.as_ptr(), existing.as_ptr());
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        assert_eq!(cache.get_page(1).unwrap().as_ptr(), existing.as_ptr());
    }

    #[test]
    fn pin_keeps_page_resident_through_cache_churn() {
        let mut cache = PageCacheManager::new(2);
        cache.insert(0, page());
        cache.insert(1, page());
        let pinned = cache.pin_page(0).unwrap();
        let original = pinned.as_ptr();

        for key in 2..20 {
            cache.insert(key, page());
            assert_eq!(cache.get_page(0).unwrap().as_ptr(), original);
            assert_eq!(cache.pages.len(), 2);
        }
    }

    #[test]
    fn last_pin_guard_releases_pin_even_with_live_page_handles() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let handle = cache.get_page(0).unwrap();
        let pinned = cache.pin_page(0).unwrap();
        let clone = pinned.clone();
        let inserted = cache.insert(1, page());
        let candidate_ptr = inserted.as_ptr();
        let _new_pin = cache.pin_page(1).unwrap();

        assert_eq!(cache.pages.len(), 2);
        drop(pinned);
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        assert!(cache.pages.contains(&0));

        drop(clone);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert!(!cache.pages.contains(&0));
        assert_eq!(handle.ref_count(), 1);
        assert_eq!(cache.get_page(1).unwrap().as_ptr(), candidate_ptr);
    }

    #[test]
    fn ordinary_page_handles_do_not_prevent_eviction() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let handle = cache.get_page(0).unwrap();
        let clone = handle.clone();
        let data = [42u8];
        handle.write_bytes(0, data.as_ptr(), data.len());
        handle.mark_clean();

        cache.insert(1, page());
        assert!(cache.get_page(0).is_none());
        assert_eq!(unsafe { *clone.as_ptr() }, 42);
        assert_eq!(handle.ref_count(), 2);
    }

    #[test]
    fn separate_pin_calls_each_require_their_guard_to_be_dropped() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let first = cache.pin_page(0).unwrap();
        let second = cache.pin_page(0).unwrap();
        cache.insert(1, page());
        let _new_pin = cache.pin_page(1).unwrap();
        drop(first);
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        drop(second);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert!(cache.pin_page(0).is_none());
    }

    #[test]
    fn pinned_entry_cannot_be_replaced_under_the_same_key() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let pinned = cache.pin_page(0).unwrap();
        let resident = cache.insert(0, page());
        assert_eq!(resident.as_ptr(), pinned.as_ptr());
        assert_eq!(cache.pages.len(), 1);

        drop(pinned);
        // Duplicate insertion also preserves identity after the pin is gone.
        assert_eq!(cache.insert(0, page()).as_ptr(), resident.as_ptr());
    }

    #[test]
    fn dirty_page_stays_resident_after_unpinning_until_clean() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let pinned = cache.pin_page(0).unwrap();
        let data = [42u8];
        pinned.write_bytes(0, data.as_ptr(), data.len());
        drop(pinned);

        cache.insert(1, page());
        let _new_pin = cache.pin_page(1).unwrap();
        cache.trim();
        assert_eq!(cache.pages.len(), 2);
        let pinned = cache.pin_page(0).unwrap();
        assert_eq!(unsafe { *pinned.as_ptr() }, 42);
        pinned.mark_clean();
        drop(pinned);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
        assert!(cache.get_page(0).is_none());
    }

    #[test]
    fn lookup_trims_overflow_after_pins_are_released() {
        let mut cache = PageCacheManager::new(1);
        cache.insert(0, page());
        let first = cache.pin_page(0).unwrap();
        cache.insert(1, page());
        let _second = cache.pin_page(1).unwrap();
        assert_eq!(cache.pages.len(), 2);

        drop(first);
        assert!(cache.get_page(1).is_some());
        assert_eq!(cache.pages.len(), 1);
        assert!(!cache.pages.contains(&0));
    }

    #[test]
    fn insertion_reclaims_multiple_overflow_entries() {
        let mut cache = PageCacheManager::new(2);
        let mut pins = Vec::new();
        for key in 0..8 {
            cache.insert(key, page());
            pins.push(cache.pin_page(key).unwrap());
        }
        assert_eq!(cache.pages.len(), 8);
        let retained = pins.pop().unwrap();
        drop(pins);

        let inserted = cache.insert(8, page());
        assert_eq!(cache.pages.len(), 2);
        assert_eq!(cache.get_page(7).unwrap().as_ptr(), retained.as_ptr());
        assert_eq!(cache.get_page(8).unwrap().as_ptr(), inserted.as_ptr());
    }

    #[test]
    fn explicit_trim_reclaims_only_eligible_overflow() {
        let mut cache = PageCacheManager::new(1);
        let mut pins = Vec::new();
        for key in 0..5 {
            cache.insert(key, page());
            pins.push(cache.pin_page(key).unwrap());
        }
        assert_eq!(cache.pages.len(), 5);
        drop(pins.pop());
        drop(pins.pop());
        cache.trim();
        assert_eq!(cache.pages.len(), 3);

        drop(pins);
        cache.trim();
        assert_eq!(cache.pages.len(), 1);
    }
}
