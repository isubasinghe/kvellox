use libc::{self, fallocate, fallocate64};
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::io::Error as IoError;
use std::mem::MaybeUninit;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::ptr::null_mut;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::io::engine::*;
use crate::spsc::{ReaderQueue, SlabRingBuffer};
use crate::static_data::PAGE_SIZE;
use crate::storage::page::{Page, PageCacheManager};
use crate::storage::pool::PagePool;

pub(crate) const RING_DEPTH: usize = 256;

/// Byte range of one slot relative to the start of its page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotRange {
    slot_idx: u64,
    offset: u16,
    len: u16,
    slot: u8,
}

impl SlotRange {
    pub(crate) fn byte_range(self) -> std::ops::Range<usize> {
        self.offset as usize..self.offset as usize + self.len as usize
    }
}

pub struct SlotWriteGuard<const N: usize> {
    page: Page<N>,
    range: SlotRange,
}

pub struct SlotView<const N: usize> {
    page: Page<N>,
    range: SlotRange,
}

impl<const N: usize> Drop for SlotView<N> {
    fn drop(&mut self) {
        let readers = self.page.readers(self.range.slot as usize);
        readers.set(readers.get() - 1);
    }
}

impl<const N: usize> Drop for SlotWriteGuard<N> {
    fn drop(&mut self) {
        let writers = self.page.writers();
        writers.set(writers.get() & !(1u64 << self.range.slot));
    }
}

impl<const N: usize> SlotWriteGuard<N> {
    pub fn bytes_mut(&mut self) -> &mut [u8] {
        self.page.mark_dirty();
        unsafe {
            std::slice::from_raw_parts_mut(
                self.page.as_mut_ptr().add(self.range.offset as usize),
                self.range.len as usize,
            )
        }
    }
}

pub enum PendingSlotAction {
    Read(SlotRange),
    Write(SlotRange),
}

pub enum SlotWriteAction<const N: usize> {
    Wait,
    Pending(OpId, PendingSlotAction),
    Ready(SlotWriteGuard<N>),
    Full,
}

pub enum SlotReadAction<const N: usize> {
    Wait,
    Pending(OpId, PendingSlotAction),
    Ready(SlotView<N>),
    Full,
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

impl OpId {
    pub(crate) fn index(self) -> usize {
        self.0 as usize
    }
}

struct OpContext<const N: usize> {
    page_idx: u64,
    page: Page<N>,
    kind: OpKind,
}

impl<const N: usize> OpContext<N> {
    pub fn new_read(page_idx: u64, page: Page<N>) -> Self {
        OpContext {
            page_idx,
            page,
            kind: OpKind::Read,
        }
    }
    fn complete(self, id: OpId, result: i32, cache: &mut PageCacheManager<N>) -> Completion<N> {
        let result = if result < 0 {
            Err(IoError::from_raw_os_error(-result))
        } else if result != PAGE_SIZE as i32 {
            Err(match self.kind {
                OpKind::Read => std::io::ErrorKind::UnexpectedEof.into(),
                OpKind::Write => std::io::ErrorKind::WriteZero.into(),
            })
        } else {
            match self.kind {
                OpKind::Read => Ok(cache.insert(self.page_idx as i64, self.page)),
                OpKind::Write => {
                    self.page.mark_clean();
                    Ok(self.page)
                }
            }
        };
        Completion { id, result }
    }
}

pub enum Submission<const N: usize> {
    Ready(Page<N>),
    Pending(OpId),
    Wait,
    NoPage,
}

/// Fixed-size table of in-flight operation contexts. Slot indices are used
/// as io_uring user_data. The table stores its slots inline.
struct ContextTable<const N: usize> {
    slots: [Option<OpContext<N>>; RING_DEPTH],
    free: [u64; RING_DEPTH],
    free_top: u64,
}

impl<const N: usize> ContextTable<N> {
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
    fn alloc(&mut self, ctx: OpContext<N>) -> Option<OpId> {
        if self.free_top == 0 {
            return None;
        }
        self.free_top -= 1;
        let idx = self.free[self.free_top as usize];
        self.slots[idx as usize] = Some(ctx);
        Some(OpId(idx))
    }

    /// A completed operation can still have a result waiting for its consumer.
    fn take(&mut self, id: OpId) -> OpContext<N> {
        self.slots[id.index()]
            .take()
            .expect("completion has no operation context")
    }

    fn release(&mut self, id: OpId) {
        self.free[self.free_top as usize] = id.0;
        self.free_top += 1;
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

pub struct Slab<const SLOT_SIZE: u64, const N: usize> {
    engine: Engine,
    _file: File, // keeps the fd alive for the duration of the registration
    cache: PageCacheManager<N>,
    contexts: ContextTable<N>,
    pool: Rc<PagePool>,
    inflight: InflightPages,
}

pub enum ReadAction<const N: usize> {
    Wait,
    Work(WorkUnit, Page<N>),
    /// Indicates that there is
    /// no work to be done since the page is in the cache
    Already(Page<N>),
}

impl<const N: usize> ReadAction<N> {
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

pub enum WriteAction<const N: usize> {
    NoPage,
    Wait,
    Work(WorkUnit, Page<N>),
    Already(Page<N>),
}

impl<const N: usize> WriteAction<N> {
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

pub struct Completion<const N: usize> {
    pub id: OpId,
    pub result: Result<Page<N>, IoError>,
}

pub(crate) enum Recycle {
    Now,
    OnDelivery,
}

impl<const SLOT_SIZE: u64, const N: usize> Slab<SLOT_SIZE, N> {
    /// Slots never straddle a page. Any trailing bytes are unused.
    pub const SLOTS_PER_PAGE: u64 = {
        assert!(SLOT_SIZE > 0, "slab size is zero");
        assert!(SLOT_SIZE <= PAGE_SIZE, "slab size greater than PAGE_SIZE");
        let slots = PAGE_SIZE / SLOT_SIZE;
        assert!(
            N == slots as usize,
            "slot count must equal PAGE_SIZE / SLOT_SIZE"
        );
        assert!(
            N <= u64::BITS as usize,
            "slot count exceeds the writer mask"
        );
        slots
    };

    #[inline]
    pub const fn offset_in_page(slot_idx: u64) -> u64 {
        (slot_idx % Self::SLOTS_PER_PAGE) * SLOT_SIZE
    }

    #[inline]
    pub const fn page_idx_from_slotidx(slot_idx: u64) -> u64 {
        slot_idx / Self::SLOTS_PER_PAGE
    }

    pub(crate) fn is_fresh(&self) -> bool {
        self.engine.in_flight() == 0 && self.cache.is_empty()
    }

    pub fn new(path: &Path, _slab_id: u64, pool_capacity: usize) -> Result<Self, Box<dyn Error>> {
        // Validate the size and count even when the caller only uses page operations.
        let _ = Self::SLOTS_PER_PAGE;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        options.custom_flags(libc::O_DIRECT);

        let file_name = path.join(format!("db-size-{SLOT_SIZE}.dbpart"));
        let file = options.open(file_name)?;
        let raw_fd = file.as_raw_fd();
        unsafe {
            fallocate64(raw_fd, 0, 0, (PAGE_SIZE * 2) as i64);
        }

        let pool = Rc::new(PagePool::new(pool_capacity)?);

        let mut engine = Engine::new()?;
        engine.register_buffer(pool.base_ptr(), pool.total_size())?;
        engine.register_files(&[raw_fd])?;

        Ok(Self {
            engine,
            _file: file,
            pool,
            cache: PageCacheManager::new(pool_capacity),
            contexts: ContextTable::new(),
            inflight: InflightPages::new(),
        })
    }

    #[inline]
    pub fn handle_workunit(&mut self, task: WorkUnit, token: OpId) {
        self.engine.push(task, token.0);
    }

    pub fn submit_work(&mut self) -> Result<usize, Box<dyn Error>> {
        self.engine.submit()
    }

    /// Deliver each result immediately and recycle its ID.
    pub fn handle_completions(&mut self, mut consume: impl FnMut(Completion<N>)) {
        self.drain_completions(|completion| {
            consume(completion);
            Recycle::Now
        });
    }

    /// A driver buffering a result must release its ID after delivery or cancellation.
    pub(crate) fn drain_completions(&mut self, mut consume: impl FnMut(Completion<N>) -> Recycle) {
        self.engine.drain_cqes(|user_data, result, _| {
            let id = OpId(user_data);
            let ctx = self.contexts.take(id);
            self.inflight.remove(ctx.page_idx);
            if let Recycle::Now = consume(ctx.complete(id, result, &mut self.cache)) {
                self.contexts.release(id);
            }
        });
    }

    pub(crate) fn release_completion(&mut self, id: OpId) {
        self.contexts.release(id);
    }

    #[inline]
    pub fn read_page_inner(&mut self, idx: u64) -> ReadAction<N> {
        if self.inflight.contains(idx) {
            return ReadAction::Wait;
        }

        let pg_maybe = self.cache.get_page(idx as i64);
        if let Some(pg) = pg_maybe {
            return ReadAction::Already(pg);
        }

        let pg = Page::new(&self.pool);
        let work = WorkUnit::ReadFile(ReadFile {
            buf_index: 0,
            buf: pg.as_mut_ptr(),
            offset: offset_from_pgidx(idx),
            file_index: 0,
            heap: pg.heap_backing(),
        });

        return ReadAction::Work(work, pg);
    }

    pub fn read_page(&mut self, idx: u64) -> Submission<N> {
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

    pub fn write_page_inner(&mut self, page_idx: u64) -> WriteAction<N> {
        if self.inflight.contains(page_idx) {
            return WriteAction::Wait;
        }

        let pg_maybe = self.cache.get_page(page_idx as i64);
        if pg_maybe.is_none() {
            return WriteAction::NoPage;
        }

        let pg = pg_maybe.unwrap();
        if pg.writers().get() != 0 {
            return WriteAction::Wait;
        }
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

    pub fn write_page(&mut self, page_idx: u64) -> Submission<N> {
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

    fn read_slot_page(&mut self, slot_idx: u64) -> (Submission<N>, SlotRange) {
        let page_idx = Self::page_idx_from_slotidx(slot_idx);
        let range = SlotRange {
            slot_idx,
            slot: (slot_idx % Self::SLOTS_PER_PAGE) as u8,
            offset: Self::offset_in_page(slot_idx) as u16,
            len: SLOT_SIZE as u16,
        };
        (self.read_page(page_idx), range)
    }

    pub fn read_slot(&mut self, slot_idx: u64) -> SlotReadAction<N> {
        let (submission, range) = self.read_slot_page(slot_idx);
        match submission {
            Submission::Wait | Submission::NoPage => SlotReadAction::Wait,
            Submission::Pending(id) => SlotReadAction::Pending(id, PendingSlotAction::Read(range)),
            Submission::Ready(page) => {
                let readers = page.readers(range.slot as usize);
                if page.writers().get() & (1u64 << range.slot) != 0 || readers.get() == u8::MAX {
                    return SlotReadAction::Wait;
                }
                readers.set(readers.get() + 1);
                SlotReadAction::Ready(SlotView { page, range })
            }
        }
    }

    pub fn write_slot(&mut self, slot_idx: u32) -> SlotWriteAction<N> {
        let (submission, range) = self.read_slot_page(u64::from(slot_idx));
        match submission {
            Submission::Wait | Submission::NoPage => SlotWriteAction::Wait,
            Submission::Pending(id) => {
                SlotWriteAction::Pending(id, PendingSlotAction::Write(range))
            }
            Submission::Ready(page) => {
                let writers = page.writers();
                let bit = 1u64 << range.slot;
                if writers.get() & bit != 0 || page.readers(range.slot as usize).get() != 0 {
                    return SlotWriteAction::Wait;
                }
                writers.set(writers.get() | bit);
                SlotWriteAction::Ready(SlotWriteGuard { page, range })
            }
        }
    }

    /// The completion keeps the page cached while we recheck slot and page conflicts.
    pub fn resume_slot_read(
        &mut self,
        pending: PendingSlotAction,
        _page: Page<N>,
    ) -> Result<SlotReadAction<N>, IoError> {
        let PendingSlotAction::Read(range) = pending else {
            return Err(std::io::ErrorKind::InvalidInput.into());
        };
        Ok(self.read_slot(range.slot_idx))
    }

    /// The completion keeps the page cached while we recheck slot and page conflicts.
    pub fn resume_slot_write(
        &mut self,
        pending: PendingSlotAction,
        _page: Page<N>,
    ) -> Result<SlotWriteAction<N>, IoError> {
        let PendingSlotAction::Write(range) = pending else {
            return Err(std::io::ErrorKind::InvalidInput.into());
        };
        let slot = u32::try_from(range.slot_idx)
            .map_err(|_| IoError::from(std::io::ErrorKind::InvalidInput))?;
        Ok(self.write_slot(slot))
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn slot_locations_at_page_boundaries() {
        fn check<const SIZE: u64, const N: usize>(
            slot_idx: u64,
            expected_page: u64,
            expected_offset: u64,
        ) {
            let page_idx = Slab::<SIZE, N>::page_idx_from_slotidx(slot_idx);
            let offset = Slab::<SIZE, N>::offset_in_page(slot_idx);
            assert_eq!(
                (page_idx, offset),
                (expected_page, expected_offset),
                "slab size {SIZE}, slot {slot_idx}"
            );
        }

        check::<512, 8>(0, 0, 0);
        check::<512, 8>(7, 0, 3584);
        check::<512, 8>(8, 1, 0);
        // Ten 400-byte slots fit per page, leaving 96 unused bytes.
        check::<400, 10>(9, 0, 3600);
        check::<400, 10>(10, 1, 0);
        check::<400, 10>(11, 1, 400);
        check::<400, 10>(20, 2, 0);
        check::<PAGE_SIZE, 1>(1, 1, 0);
    }

    // These tests queue one operation at a time.
    fn await_completion<const SIZE: u64, const N: usize>(
        slab: &mut Slab<SIZE, N>,
        expected: OpId,
    ) -> Page<N> {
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
        let mut s =
            Slab::<256, 16>::new(Path::new("/tmp/"), 0, 256).expect("was unable to create slab");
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
        unsafe { page.write_bytes(0, data.as_ptr(), data.len()) };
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
        let mut s =
            Slab::<400, 10>::new(Path::new("/tmp/"), 0, 2).expect("was unable to create slab");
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
        let mut s = Slab::<400, 10>::new(Path::new("/tmp/"), 0, 2).unwrap();
        let SlotReadAction::Pending(id, PendingSlotAction::Read(range)) = s.read_slot(11) else {
            panic!("expected a pending read for slot 11");
        };
        assert_eq!((range.offset, range.len), (400, 400));
        assert!(matches!(s.read_slot(11), SlotReadAction::Wait));
        let page = await_completion(&mut s, id);

        let SlotReadAction::Ready(cached) = s.read_slot(11) else {
            panic!("expected a cache hit for slot 11");
        };
        assert_eq!(cached.page.as_ptr(), page.as_ptr());
        assert_eq!(cached.range, range);
        assert!(matches!(
            s.resume_slot_write(PendingSlotAction::Read(range), page),
            Err(err) if err.kind() == std::io::ErrorKind::InvalidInput
        ));
    }

    #[test]
    fn resume_slot_write_uses_the_completed_page_and_pending_range() {
        let mut s = Slab::<400, 10>::new(Path::new("/tmp/"), 0, 2).unwrap();
        let SlotWriteAction::Pending(id, pending) = s.write_slot(11) else {
            panic!("expected a pending write for slot 11");
        };
        let page = await_completion(&mut s, id);
        let original = page.as_ptr();
        let SlotWriteAction::Ready(slot) = s.resume_slot_write(pending, page).unwrap() else {
            panic!("expected a writable slot");
        };
        assert_eq!(slot.page.as_ptr(), original);
        assert_eq!((slot.range.offset, slot.range.len), (400, 400));
    }

    fn drain_until_idle<const SIZE: u64, const N: usize>(
        slab: &mut Slab<SIZE, N>,
    ) -> Vec<Completion<N>> {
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
    fn write_slot_and_drop() {
        let mut s =
            Slab::<256, 16>::new(Path::new("/tmp/"), 0, 256).expect("was unable to create slab");
        let action = s.read_page_inner(0);
        assert!(action.is_work());
        drop(action);
        let action = s.read_page_inner(0);
        assert!(action.is_work());
    }

    #[test]
    fn do_actions() {
        // pub enum actions {
        //     write(u64, &'static [u8]),
        //     read(u64),
        // };
        //
        // let even = "hello".as_bytes();
        // let odd = "world".as_bytes();
        //
        // let mut all_actions: Vec<actions> = vec![];
        //
        // for i in 0..256 {
        //     if i % 2 == 0 {
        //         all_actions.push(actions::write(i, even));
        //     } else {
        //         all_actions.push(actions::write(i, odd));
        //     }
        // }
        //
        // let mut s = Slab::<256, 16>::new(Path::new("/tmp/"), 0, 256).expect("was unable to create slab");
        // for action in all_actions {
        //     match action {
        //         actions::write(idx, val) => {
        //             let action = s.write_slot(idx as u32);
        //         },
        //         actions::read(idx) => {
        //         }
        //     }
        // }
    }
}
