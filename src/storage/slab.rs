use libc::{self, fallocate, fallocate64};
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::io::Error as IoError;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::io::engine::*;
use crate::spsc::{ReaderQueue, SlabRingBuffer};
use crate::static_data::PAGE_SIZE;
use crate::storage::page::{Page, PageCacheManager};
use crate::storage::pool::PagePool;

const RING_DEPTH: usize = 256;

/// Byte range of one slot relative to the start of its page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotRange {
    offset: u64,
    len: u64,
}

pub struct SlotWriteGuard<'a> {
    page: Page,
    range: SlotRange,
    _borrow: PhantomData<&'a mut [u8]>,
}

impl<'a> SlotWriteGuard<'a> {
    pub fn bytes_mut() {}
}

pub enum PendingSlotAction {
    Read(SlotRange),
    Write(SlotRange),
}

pub enum SlotWriteAction<'a> {
    Wait,
    Pending(OpId, PendingSlotAction),
    Ready(SlotWriteGuard<'a>),
}

pub enum SlotReadAction {
    Wait,
    Pending(OpId, PendingSlotAction),
    Ready(Page, SlotRange),
}

/// Fixed-size request passed through the SPSC queue.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct SlabRequest {
    /// Caller-assigned token echoed back in the completion so the caller can
    /// correlate responses.
    pub token: u64,
    /// For writes: pointer to the source data. Null for reads.
    pub data: *const u8,
    /// Page index of concerned operation
    pub page_idx: u32,
    /// padding
    _padding: [u8; 5],
}

impl SlabRequest {
    #[inline]
    pub fn is_read(&self) -> bool {
        self.data.is_null()
    }
}

const _: () = assert!(
    std::mem::size_of::<SlabRequest>() == 32,
    "SlabRequest must be 32 bytes"
);

#[derive(Debug, Eq, PartialEq)]
enum OpKind {
    Read,
    Write,
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpId(u64);

struct OpContext {
    page_idx: u64,
    page: Page,
    kind: OpKind,
}

impl OpContext {
    pub fn new_read(page_idx: u64, page: Page) -> Self {
        OpContext {
            page_idx,
            page,
            kind: OpKind::Read,
        }
    }
}

pub enum Submission {
    Ready(Page),
    Pending(OpId),
    Wait,
    NoPage,
}

/// Fixed-size table of in-flight operation contexts. Slot indices are used
/// as io_uring user_data. The table stores its slots inline.
struct ContextTable {
    slots: [Option<OpContext>; RING_DEPTH],
    free: [u64; RING_DEPTH],
    free_top: u64,
}

impl ContextTable {
    fn new() -> Self {
        let mut free = [0u64; RING_DEPTH];
        for i in 0..RING_DEPTH {
            free[i] = i as u64;
        }
        ContextTable {
            slots: [const { None }; RING_DEPTH],
            free,
            free_top: RING_DEPTH as u64,
        }
    }

    /// Allocate a slot and store the context. Returns the slot index for
    /// use as io_uring user_data.
    fn alloc(&mut self, ctx: OpContext) -> Option<OpId> {
        if self.free_top == 0 {
            return None;
        }
        self.free_top -= 1;
        let idx = self.free[self.free_top as usize];
        self.slots[idx as usize] = Some(ctx);
        Some(OpId(idx))
    }

    /// Take the context out of a slot and return it to the free list.
    fn take(&mut self, idx: u64) -> OpContext {
        let ctx = self.slots[idx as usize]
            .take()
            .expect("completion has no operation context");
        self.free[self.free_top as usize] = idx;
        self.free_top += 1;
        ctx
    }
}

struct InflightPages {
    pages: Vec<u64>,
}

impl InflightPages {
    fn new() -> Self {
        Self {
            pages: Vec::with_capacity(RING_DEPTH),
        }
    }

    fn contains(&self, page_idx: u64) -> bool {
        self.pages.binary_search(&page_idx).is_ok()
    }

    fn insert(&mut self, page_idx: u64) {
        if let Err(pos) = self.pages.binary_search(&page_idx) {
            self.pages.insert(pos, page_idx);
        }
    }

    fn remove(&mut self, page_idx: u64) {
        if let Ok(pos) = self.pages.binary_search(&page_idx) {
            self.pages.remove(pos);
        }
    }
}

pub struct Slab {
    engine: Engine,
    _file: File, // keeps the fd alive for the duration of the registration
    cache: PageCacheManager,
    contexts: ContextTable,
    pool: Box<PagePool>, // drop the cache and pending contexts before the pool
    inflight: InflightPages,
    slab_size: u64,
}

pub enum ReadAction {
    Wait,
    Work(WorkUnit, Page),
    /// Indicates that there is
    /// no work to be done since the page is in the cache
    Already(Page),
}

impl ReadAction {
    pub fn is_wait(&self) -> bool {
        if let ReadAction::Wait = self {
            true
        } else {
            false
        }
    }

    pub fn is_work(&self) -> bool {
        if let ReadAction::Work(_, _) = self {
            true
        } else {
            false
        }
    }

    pub fn is_already(&self) -> bool {
        if let ReadAction::Already(_) = self {
            true
        } else {
            false
        }
    }
}

pub enum WriteAction {
    NoPage,
    Wait,
    Work(WorkUnit, Page),
    Already(Page),
}

impl WriteAction {
    pub fn is_no_page(&self) -> bool {
        if let WriteAction::NoPage = self {
            true
        } else {
            false
        }
    }

    pub fn is_wait(&self) -> bool {
        if let WriteAction::Wait = self {
            true
        } else {
            false
        }
    }

    pub fn is_work(&self) -> bool {
        if let WriteAction::Work(_, _) = self {
            true
        } else {
            false
        }
    }

    pub fn is_already(&self) -> bool {
        if let WriteAction::Already(_) = self {
            true
        } else {
            false
        }
    }
}

#[inline]
pub fn offset_from_pgidx(page_idx: u64) -> u64 {
    page_idx * PAGE_SIZE
}

#[inline]
pub fn page_idx_from_offset(offset: u64) -> u64 {
    offset / PAGE_SIZE
}

#[inline]
pub fn offset_in_page(slot_idx: u64, page_size: u64, slab_size: u64) -> u64 {
    let num_slots_in_page = page_size / slab_size;
    let page_slot_idx = slot_idx % num_slots_in_page;
    page_slot_idx * slab_size
}

#[inline]
pub fn page_idx_from_slotidx(slot_idx: u64, page_size: u64, slab_size: u64) -> u64 {
    let num_slots_in_page = page_size / slab_size;
    slot_idx / num_slots_in_page
}

pub struct Completion {
    pub id: OpId,
    pub result: Result<Page, IoError>,
}

impl Slab {
    pub fn new(
        path: &Path,
        _slab_id: u64,
        slab_size: u64,
        pool_capacity: usize,
    ) -> Result<Slab, Box<dyn Error>> {
        if slab_size > PAGE_SIZE {
            panic!("slab size greater than PAGE_SIZE");
        }
        if slab_size == 0 {
            panic!("slab size is zero")
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        options.custom_flags(libc::O_DIRECT);

        let file_name = path.join(format!("db-size-{}.dbpart", slab_size));
        let file = options.open(file_name)?;
        let raw_fd = file.as_raw_fd();
        unsafe {
            fallocate64(raw_fd, 0, 0, (PAGE_SIZE * 2) as i64);
        }

        let pool = Box::new(PagePool::new(pool_capacity)?);

        let mut engine = Engine::new()?;
        engine.register_buffer(pool.base_ptr(), pool.total_size())?;
        engine.register_files(&[raw_fd])?;

        Ok(Slab {
            engine,
            _file: file,
            pool,
            cache: PageCacheManager::new(pool_capacity),
            contexts: ContextTable::new(),
            inflight: InflightPages::new(),
            slab_size,
        })
    }

    #[inline]
    pub fn handle_workunit(&mut self, task: WorkUnit, token: OpId) {
        self.engine.push(task, token.0);
    }

    pub fn submit_work(&mut self) -> Result<usize, Box<dyn Error>> {
        self.engine.submit()
    }

    /// Only full transfers publish a page or acknowledge a write. A short or
    /// failed transfer drops the success callback and leaves writes dirty.
    pub fn handle_completions(&mut self, mut consume: impl FnMut(Completion)) {
        self.engine.drain_cqes(|user_data, result, _| {
            let ctx = self.contexts.take(user_data);
            self.inflight.remove(ctx.page_idx);
            if result != PAGE_SIZE as i32 {
                return;
            }

            match ctx.kind {
                OpKind::Read => {
                    let page = self.cache.insert(ctx.page_idx as i64, ctx.page);
                    let completion = Completion {
                        id: OpId(user_data),
                        result: Ok(page.clone()),
                    };
                    consume(completion);
                }
                OpKind::Write => {
                    ctx.page.mark_clean();
                    self.cache.insert(ctx.page_idx as i64, ctx.page.clone());
                    let completion = Completion {
                        id: OpId(user_data),
                        result: Ok(ctx.page),
                    };
                    consume(completion);
                }
            }
        });
    }

    #[inline]
    pub fn read_page_inner(&mut self, idx: u64) -> ReadAction {
        if self.inflight.contains(idx) {
            return ReadAction::Wait;
        }

        let pg_maybe = self.cache.get_page(idx as i64);
        if let Some(pg) = pg_maybe {
            return ReadAction::Already(pg);
        }

        let pg = Page::new(self.pool.as_mut());
        let work = WorkUnit::ReadFile(ReadFile {
            buf_index: 0,
            buf: pg.as_mut_ptr(),
            offset: offset_from_pgidx(idx),
            file_index: 0,
            heap: pg.heap_backing(),
        });

        return ReadAction::Work(work, pg);
    }

    pub fn read_page(&mut self, idx: u64) -> Submission {
        let read_action = self.read_page_inner(idx);
        match read_action {
            ReadAction::Work(work_unit, page) => {
                let id = match self.contexts.alloc(OpContext::new_read(idx, page)) {
                    Some(id) => id,
                    None => return Submission::Wait,
                };
                self.inflight.insert(idx);
                self.handle_workunit(work_unit, id);
                Submission::Pending(id)
            }
            ReadAction::Wait => Submission::Wait,
            ReadAction::Already(page) => Submission::Ready(page),
        }
    }

    pub fn write_page_inner(&mut self, page_idx: u64) -> WriteAction {
        if self.inflight.contains(page_idx) {
            return WriteAction::Wait;
        }

        let pg_maybe = self.cache.get_page(page_idx as i64);
        if pg_maybe.is_none() {
            return WriteAction::NoPage;
        }

        let pg = pg_maybe.unwrap();
        if !pg.is_dirty() {
            return WriteAction::Already(pg);
        }

        let work = WorkUnit::WriteFile(WriteFile {
            file_index: 0,
            buf: pg.as_mut_ptr(),
            offset: offset_from_pgidx(page_idx),
            buf_index: 0,
            heap: pg.heap_backing(),
        });
        return WriteAction::Work(work, pg);
    }

    pub fn write_page(&mut self, page_idx: u64) -> Submission {
        let write_action = self.write_page_inner(page_idx);
        match write_action {
            WriteAction::Wait => Submission::Wait,
            WriteAction::NoPage => Submission::NoPage,
            WriteAction::Work(work, page) => {
                let ctx = OpContext {
                    page_idx,
                    page,
                    kind: OpKind::Write,
                };
                let id = match self.contexts.alloc(ctx) {
                    Some(id) => id,
                    None => {
                        return Submission::Wait;
                    }
                };
                self.inflight.insert(page_idx);
                self.handle_workunit(work, id);
                Submission::Pending(id)
            }
            WriteAction::Already(page) => Submission::Ready(page),
        }
    }

    fn read_slot_page(&mut self, slot_idx: u64) -> (Submission, SlotRange) {
        let page_idx = page_idx_from_slotidx(slot_idx, PAGE_SIZE, self.slab_size);
        let range = SlotRange {
            offset: offset_in_page(slot_idx, PAGE_SIZE, self.slab_size),
            len: self.slab_size,
        };
        (self.read_page(page_idx), range)
    }

    pub fn read_slot(&mut self, slot_idx: u64) -> SlotReadAction {
        let (submission, range) = self.read_slot_page(slot_idx);
        match submission {
            Submission::Wait | Submission::NoPage => SlotReadAction::Wait,
            Submission::Pending(id) => SlotReadAction::Pending(id, PendingSlotAction::Read(range)),
            Submission::Ready(page) => SlotReadAction::Ready(page, range),
        }
    }

    pub fn write_slot(&mut self, slot_idx: u32) -> SlotWriteAction<'_> {
        let (submission, range) = self.read_slot_page(u64::from(slot_idx));
        match submission {
            Submission::Wait | Submission::NoPage => SlotWriteAction::Wait,
            Submission::Pending(id) => {
                SlotWriteAction::Pending(id, PendingSlotAction::Write(range))
            }
            Submission::Ready(page) => SlotWriteAction::Ready(self.slot_guard(page, range)),
        }
    }

    fn slot_guard(&mut self, page: Page, range: SlotRange) -> SlotWriteGuard<'_> {
        SlotWriteGuard {
            page,
            range,
            _borrow: PhantomData,
        }
    }

    /// The caller must supply the page from the matching successful completion.
    pub fn resume_slot_write(
        &mut self,
        pending: PendingSlotAction,
        page: Page,
    ) -> Result<SlotWriteGuard<'_>, IoError> {
        let PendingSlotAction::Write(range) = pending else {
            return Err(std::io::ErrorKind::InvalidInput.into());
        };
        Ok(self.slot_guard(page, range))
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn slot_locations_at_page_boundaries() {
        // (slab size, slot index, expected page, expected offset)
        let cases = [
            (512, 0, 0, 0),
            (512, 7, 0, 3584),
            (512, 8, 1, 0),
            // Ten 400-byte slots fit per page, leaving 96 unused bytes.
            (400, 9, 0, 3600),
            (400, 10, 1, 0),
            (400, 11, 1, 400),
            (400, 20, 2, 0),
            (PAGE_SIZE, 1, 1, 0),
        ];

        for (slab_size, slot_idx, expected_page, expected_offset) in cases {
            let page_idx = page_idx_from_slotidx(slot_idx, PAGE_SIZE, slab_size);
            let offset = offset_in_page(slot_idx, PAGE_SIZE, slab_size);
            assert_eq!(
                (page_idx, offset),
                (expected_page, expected_offset),
                "slab size {slab_size}, slot {slot_idx}"
            );
        }
    }

    // These tests queue one operation at a time.
    fn await_completion(slab: &mut Slab, expected: OpId) -> Page {
        assert_eq!(slab.submit_work().expect("failed to submit I/O"), 1);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let mut completed = None;
            slab.handle_completions(|completion| {
                assert_eq!(completion.id, expected);
                assert!(completed.is_none(), "duplicate completion for {expected:?}");
                completed = Some(completion.result.expect("page I/O failed"));
            });
            if let Some(page) = completed {
                return page;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected:?}"
            );
            thread::sleep(Duration::from_millis(1));
            slab.submit_work().expect("failed to process pending I/O");
        }
    }

    #[test]
    fn write_pages() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 256, 256).expect("was unable to create slab");
        assert!(matches!(s.write_page(0), Submission::NoPage));
        let Submission::Pending(read_id) = s.read_page(0) else {
            panic!("expected a pending read on a cache miss");
        };
        assert!(matches!(s.read_page(0), Submission::Wait));
        let page = await_completion(&mut s, read_id);
        let Submission::Ready(cached) = s.read_page(0) else {
            panic!("expected a cache hit after the read completed");
        };
        assert_eq!(cached.as_ptr(), page.as_ptr());

        let data = [42u8; 128];
        page.write_bytes(0, data.as_ptr(), data.len());
        assert!(page.is_dirty());

        let Submission::Pending(write_id) = s.write_page(0) else {
            panic!("expected a pending write for a dirty page");
        };
        assert!(matches!(s.write_page(0), Submission::Wait));
        let written = await_completion(&mut s, write_id);
        assert_eq!(written.as_ptr(), page.as_ptr());
        assert!(!page.is_dirty());
        let Submission::Ready(clean) = s.write_page(0) else {
            panic!("expected a clean page to need no further I/O");
        };
        assert_eq!(clean.as_ptr(), page.as_ptr());
    }

    #[test]
    fn write_slot_waits_for_the_page_read() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 400, 2).expect("was unable to create slab");
        let Submission::Pending(id) = s.read_page(1) else {
            panic!("expected a pending read for page 1");
        };
        assert!(matches!(s.write_slot(11), SlotWriteAction::Wait));
        let page = await_completion(&mut s, id);
        let SlotWriteAction::Ready(slot) = s.write_slot(11) else {
            panic!("expected slot 11 to be ready after reading page 1");
        };
        assert_eq!(slot.page.as_ptr(), page.as_ptr());
        assert_eq!((slot.range.offset, slot.range.len), (400, 400));
    }

    #[test]
    fn read_slot_preserves_range_and_page_across_a_cache_miss() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 400, 2).unwrap();
        let SlotReadAction::Pending(id, PendingSlotAction::Read(range)) = s.read_slot(11) else {
            panic!("expected a pending read for slot 11");
        };
        assert_eq!((range.offset, range.len), (400, 400));
        assert!(matches!(s.read_slot(11), SlotReadAction::Wait));
        let page = await_completion(&mut s, id);

        let SlotReadAction::Ready(cached, cached_range) = s.read_slot(11) else {
            panic!("expected a cache hit for slot 11");
        };
        assert_eq!(cached.as_ptr(), page.as_ptr());
        assert_eq!(cached_range, range);
        assert!(matches!(
            s.resume_slot_write(PendingSlotAction::Read(range), page),
            Err(err) if err.kind() == std::io::ErrorKind::InvalidInput
        ));
    }

    #[test]
    fn resume_slot_write_uses_the_completed_page_and_pending_range() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 400, 2).unwrap();
        let SlotWriteAction::Pending(id, pending) = s.write_slot(11) else {
            panic!("expected a pending write for slot 11");
        };
        let page = await_completion(&mut s, id);
        let original = page.as_ptr();
        let slot = s.resume_slot_write(pending, page).unwrap();
        assert_eq!(slot.page.as_ptr(), original);
        assert_eq!((slot.range.offset, slot.range.len), (400, 400));
    }

    fn drain_until_idle(slab: &mut Slab) -> Vec<Completion> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut completions = Vec::new();
        while slab.engine.in_flight() > 0 {
            assert!(Instant::now() < deadline, "timed out draining I/O");
            slab.submit_work().expect("failed to submit I/O");
            slab.handle_completions(|completion| completions.push(completion));
        }
        completions
    }

    fn first_byte_on_disk(path: &Path) -> u8 {
        std::fs::read(path).expect("failed to read slab file")[0]
    }

    fn wait_for_first_byte_on_disk(path: &Path, expected: u8) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while first_byte_on_disk(path) != expected {
            assert!(Instant::now() < deadline, "write never reached the file");
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn short_read_reports_an_error_to_its_caller() {
        let page_past_end_of_file = 1_000_000;
        let mut s = Slab::new(Path::new("/tmp/"), 0, 2048, 2).unwrap();
        let Submission::Pending(id) = s.read_page(page_past_end_of_file) else {
            panic!("expected a pending read on a cache miss");
        };

        let completions = drain_until_idle(&mut s);

        assert_eq!(completions.len(), 1, "caller of {id:?} was never notified");
        assert_eq!(completions[0].id, id);
        assert!(completions[0].result.is_err());
    }

    #[test]
    fn page_modified_during_a_write_is_not_marked_clean_with_stale_disk_contents() {
        let file = Path::new("/tmp/db-size-1024.dbpart");
        let mut s = Slab::new(Path::new("/tmp/"), 0, 1024, 2).unwrap();
        let Submission::Pending(read_id) = s.read_page(0) else {
            panic!("expected a pending read on a cache miss");
        };
        let page = await_completion(&mut s, read_id);
        let submitted = unsafe { *page.as_ptr() }.wrapping_add(1);
        let modified = submitted.wrapping_add(1);

        page.write_bytes(0, &submitted, 1);
        assert!(matches!(s.write_page(0), Submission::Pending(_)));
        s.submit_work().expect("failed to submit I/O");
        wait_for_first_byte_on_disk(file, submitted);

        page.write_bytes(0, &modified, 1);
        drain_until_idle(&mut s);

        let in_memory = unsafe { *page.as_ptr() };
        assert!(
            page.is_dirty() || first_byte_on_disk(file) == in_memory,
            "page is clean but disk holds {} and memory holds {in_memory}",
            first_byte_on_disk(file),
        );
    }

    #[test]
    fn read_waits_when_the_context_table_is_full_and_can_be_retried() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 4096, 2).unwrap();
        let overflow_page = RING_DEPTH as u64;
        for page_idx in 0..overflow_page {
            assert!(matches!(s.read_page(page_idx), Submission::Pending(_)));
        }

        assert!(matches!(s.read_page(overflow_page), Submission::Wait));

        drain_until_idle(&mut s);
        assert!(matches!(s.read_page(overflow_page), Submission::Pending(_)));
    }

    #[test]
    fn write_slot_and_drop() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 256, 256).expect("was unable to create slab");
        let action = s.read_page_inner(0);
        assert!(action.is_work());
        drop(action);
        let action = s.read_page_inner(0);
        assert!(action.is_work());
    }
}
