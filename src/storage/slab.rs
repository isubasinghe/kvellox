use libc::{self, fallocate, fallocate64};
use std::error::Error;
use std::fs::{File, OpenOptions};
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
use crate::storage::page::{Page, PageCacheManager, PagePin};
use crate::storage::pool::PagePool;

const RING_DEPTH: usize = 256;

#[repr(u8)]
#[derive(Clone, Copy)]
pub enum SlabOp {
    Read = 0,
    Write = 1,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct WriteData {
    key: *const u8,
    value: *const u8,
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
    ReadWrite,
    Write,
}

/// Stored alongside a Read when the read was issued on behalf of a
/// write to an uncached page. On read CQE we copy the data into the
/// page and issue a WriteFixed.
struct DeferredWrite {
    data: *const u8,
    data_len: u64,
}



/// Per-operation context stored in a fixed-size table indexed by slot.
/// The slot index is used as io_uring user_data — O(1) lookup on CQE.
struct OpContext {
    page_idx: u64,
    caller_token: u64,
    page_pin: PagePin,
    buf: *mut u8,
    kind: OpKind,
    deferred_write: Option<DeferredWrite>,
}

impl OpContext {
    pub fn new_read(page_idx: u64, tok: u64, page_pin: PagePin) -> Self {
        OpContext {
            page_idx,
            caller_token: tok,
            page_pin: page_pin,
            buf: null_mut(),
            kind: OpKind::Read,
            deferred_write: None,
        }
    }
}

/// Fixed-size table of in-flight operation contexts. Slot indices are used
/// as io_uring user_data. Zero allocations on the hot path.
struct ContextTable {
    slots: [MaybeUninit<OpContext>; RING_DEPTH],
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
            slots: unsafe { MaybeUninit::uninit().assume_init() },
            free,
            free_top: RING_DEPTH as u64,
        }
    }

    /// Allocate a slot and store the context. Returns the slot index for
    /// use as io_uring user_data.
    fn alloc(&mut self, ctx: OpContext) -> Option<u64> {
        if self.free_top == 0 {
            return None;
        }
        self.free_top -= 1;
        let idx = self.free[self.free_top as usize];
        self.slots[idx as usize].write(ctx);
        Some(idx)
    }

    /// Take the context out of a slot and return it to the free list.
    fn take(&mut self, idx: u64) -> OpContext {
        let ctx = unsafe { self.slots[idx as usize].assume_init_read() };
        self.free[self.free_top as usize] = idx;
        self.free_top += 1;
        ctx
    }
}

pub struct Slab {
    engine: Engine,
    _file: File, // keeps the fd alive for the duration of the registration
    cache: PageCacheManager,
    contexts: ContextTable,
    pool: Box<PagePool>, // order matters, PageCacheManager drops first before PagePool
    inflight: Vec<u64>,
}

pub enum ReadAction {
    Wait,
    Work(WorkUnit, PagePin),
    /// Indicates that there is 
    /// no work to be done since the page is in the cache
    Already(PagePin)
}

impl ReadAction {
    pub fn is_wait(&self) -> bool {
       if let ReadAction::Wait = self {
           true
       }else {
           false
       }
    }

    pub fn is_work(&self) -> bool {
       if let ReadAction::Work(_,_) = self {
           true
       }else {
           false
       }
    }

    pub fn is_already(&self) -> bool {
       if let ReadAction::Already(_) = self {
           true
       }else {
           false
       }
    }
}

pub enum WriteAction {
    NoPage,
    Wait,
    Work(WorkUnit, PagePin),
    Already(PagePin)
}

impl WriteAction {
    pub fn is_no_page(&self) -> bool {
       if let WriteAction::NoPage = self {
           true
       }else {
           false
       }
    }

    pub fn is_wait(&self) -> bool {
       if let WriteAction::Wait = self {
           true
       }else {
           false
       }
    }

    pub fn is_work(&self) -> bool {
       if let WriteAction::Work(_,_) = self {
           true
       }else {
           false
       }
    }

    pub fn is_already(&self) -> bool {
       if let WriteAction::Already(_) = self {
           true
       }else {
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
        let buf_index = engine.register_buffer(pool.base_ptr(), pool.total_size())?;
        engine.register_files(&[raw_fd])?;

        Ok(Slab {
            engine,
            _file: file,
            pool,
            cache: PageCacheManager::new(pool_capacity),
            contexts: ContextTable::new(),
            inflight: Vec::with_capacity(RING_DEPTH),
        })
    }
    
    #[inline]
    fn inflight(&self, pg_idx: u64) -> bool {
        self.inflight.binary_search(&pg_idx).is_ok()
    }
    
    #[inline]
    fn mark_inflight(&mut self, pg_idx: u64) {
        match self.inflight.binary_search(&pg_idx) {
            Ok(_) => {}
            Err(pos) => self.inflight.insert(pos, pg_idx),
        }
    }

    #[inline]
    pub fn handle_workunit(&mut self, task: WorkUnit, token: u64) {
        self.engine.push(task, token);
    }

    #[inline]
    pub fn read_page_inner(&mut self, idx: u64) -> ReadAction {
        let pg_maybe = self.cache.get_cache_pinned(idx as i64);
        if let Some(pg) = pg_maybe && !pg.is_dirty() {
            return ReadAction::Already(pg);
        }

        if self.inflight(idx) {
            return ReadAction::Wait;
        }

        self.mark_inflight(idx);
        let pg = Page::new(self.pool.as_mut());
        let page_pin = self.cache.insert_and_pin(idx as i64, pg.clone());
        let work = WorkUnit::ReadFile(ReadFile {
            buf_index: 0,
            buf: pg.as_mut_ptr(),
            offset: offset_from_pgidx(idx),
            file_index: 0,
            heap: pg.heap_backing(),
        });

        return ReadAction::Work(work, page_pin);
    
    }

    pub fn read_page(&mut self, idx: u64) -> Option<PagePin> {
        let read_action = self.read_page_inner(idx);
        match read_action {
            ReadAction::Work(work_unit, page_pin) => {
                let ctx = OpContext {
                    page_idx: idx,
                    caller_token: 0,
                    page_pin: page_pin,
                    buf: null_mut(),
                    kind: OpKind::Write,
                    deferred_write: None,
                };
                let maybe_id = self.contexts.alloc(ctx);
                if maybe_id.is_none() {
                    return None;
                }
                let id = maybe_id.unwrap();
                self.handle_workunit(work_unit, id);
                None
            }
            ReadAction::Wait => {
                None
            },
            ReadAction::Already(page) => {
                Some(page)
            }
        }
    }


    pub fn write_page_inner(&mut self, page_idx: u64) -> WriteAction {
        let pg_maybe = self.cache.get_cache_pinned(page_idx as i64);
        if pg_maybe.is_none() {
            return WriteAction::NoPage;
        }
        
        let pg = pg_maybe.unwrap();
        if !pg.is_dirty() {
            return WriteAction::Already(pg)
        }

        if self.inflight(page_idx) {
            return WriteAction::Wait;
        }
        let work = WorkUnit::WriteFile(
            WriteFile { file_index: 0, buf: pg.as_mut_ptr(), offset: offset_from_pgidx(page_idx), buf_index: 0, heap: pg.heap_backing() }
        );
        return WriteAction::Work(work, pg)

    }

    pub fn write_page(&mut self, page_idx: u64) -> Option<PagePin> {
        let write_action = self.write_page_inner(page_idx);
        match write_action {
            WriteAction::Wait => None,
            WriteAction::NoPage => None,
            WriteAction::Work(work, page) => {
                let ctx = OpContext {
                    page_idx: page_idx,
                    caller_token: 0,
                    page_pin: page,
                    buf: null_mut(),
                    kind: OpKind::Write,
                    deferred_write: None
                };
                let maybe_id = self.contexts.alloc(ctx);
                if maybe_id.is_none() {
                    return None;
                }
                let id = maybe_id.unwrap();
                self.handle_workunit(work, id);
                None
            },
            WriteAction::Already(page) => Some(page)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ptr::null_mut;

    use super::*;

    #[test]
    fn write() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 256, 256).expect("was unable to create slab");
        let data = [42u8; 128];

        let d = DeferredWrite {
            data: data.as_ptr(),
            data_len: data.len() as u64,
        };
    }

    #[test]
    fn high_level_write() {
        let mut s = Slab::new(Path::new("/tmp/"), 0, 256, 256).expect("was unable to create slab");
        let data = [42u8; 256];
    }
}
