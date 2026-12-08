use libc::{self, fallocate, fallocate64};
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::mem::MaybeUninit;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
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
    page_idx: u32,
    caller_token: u64,
    page_pin: Option<PagePin>,
    buf: *mut u8,
    kind: OpKind,
    deferred_write: Option<DeferredWrite>,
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

/// Tracks which page_idx have bufferred writes
/// This allows for merging in multiple requests before it hits the io\_uring queue
pub struct InFlightWrites {
    keys: Vec<u32>,
}

/// Tracks which page_idxs have in-flight reads for dedup, and coalesces
/// duplicate read tokens.
struct InFlightReads {
    /// Sorted page_idx keys for binary search dedup.
    keys: Vec<u32>,

    /// Flat list of (page_idx, caller_token) for duplicate reads that arrived
    /// while the first read was still in-flight. Typically near-empty.
    waiters: Vec<(u32, u64)>,
}

pub struct Slab {
    engine: Engine,
    _file: File,     // keeps the fd alive for the duration of the registration
    file_index: u32, // index of the registered slab file
    buf_index: u16,  // index of the registered page pool buffer
    cache: PageCacheManager,
    contexts: ContextTable,
    pool: Box<PagePool>, // order matters, PageCacheManager drops first before PagePool
}
struct ReadWorkInfo {
    page: Option<Page>,
    pin: Option<PagePin>,
    inflight: bool,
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
            file_index: 0,
            buf_index,
            pool,
            cache: PageCacheManager::new(pool_capacity),
            contexts: ContextTable::new(),
        })
    }

    fn inflight(&self, pg_idx: u64) -> bool {
        return false;
    }

    fn mark_inflight(&self, pg_idx: u64) -> bool {
        false
    }

    pub fn read_page(&mut self, req: *const SlabRequest) {}

    #[inline]
    pub fn handle_workunit(&mut self, task: WorkUnit, token: u64) {
        self.engine.push(task, token);
    }

    pub fn page_for_read(&mut self, page_idx: u64) -> ReadWorkInfo {
        let pg_maybe = self.cache.get_page(page_idx as i64);
        match pg_maybe {
            Some(pg) => ReadWorkInfo {
                page: Some(pg),
                pin: None,
                inflight: false,
            },
            None => {
                if self.inflight(page_idx) {
                    return ReadWorkInfo {
                        page: None,
                        pin: None,
                        inflight: true,
                    };
                }
                let pg = Page::new(self.pool.as_mut());
                let page_pin = self.cache.insert_and_pin(page_idx as i64, pg.clone());
                ReadWorkInfo {
                    page: Some(pg),
                    pin: Some(page_pin),
                    inflight: false,
                }
            }
        }
    }

    #[inline]
    pub fn read_page_inner(&mut self, idx: u64) -> Option<(WorkUnit, PagePin)> {
        let info = self.page_for_read(idx);
        if info.inflight {
            return None;
        }
        let must_read = info.pin.is_some();

        if must_read {
            self.mark_inflight(idx);
            let pg = info.page.unwrap();
            let work = WorkUnit::ReadFile(ReadFile {
                buf_index: 0,
                buf: pg.as_mut_ptr(),
                offset: offset_from_pgidx(idx),
                file_index: 0,
                heap: pg.heap_backing(),
            });
            return Some((work, info.pin.unwrap()));
        }
        None
    }

    #[inline]
    pub fn write_page_inner(&mut self, page: Page, page_idx: u64) -> Option<(WorkUnit, PagePin)> {
        let work = WorkUnit::WriteFile(WriteFile {
            file_index: 0,
            buf: page.as_ptr(),
            offset: offset_from_pgidx(page_idx),
            buf_index: 0,
        });
        todo!()
    }

    pub fn write_page(&mut self, page: Page, page_idx: u64) {
        let mut maybe_work = None;
        unsafe {
            maybe_work = self.read_page_inner(page_idx);
        }
        match maybe_work {
            Some(work) => {}
            None => {
                // chain onto existing read-work
            }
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
        let maybe_work = s.read_page_inner(0);
        let mut ctx_id = None;

        let f = |user_data, result, flags| {
            println!("user_data={} result={}, flags={}", user_data, result, flags);
            ctx_id = Some(user_data);
        };
        assert!(maybe_work.is_some());
        let (work_unit, page_pin) = maybe_work.unwrap();

        let ctx = OpContext {
            page_idx: 0,
            caller_token: 0,
            page_pin: Some(page_pin),
            buf: null_mut(),
            kind: OpKind::Write,
            deferred_write: Some(d),
        };
        let maybe_id = s.contexts.alloc(ctx);
        let id = maybe_id.expect("expected something here");

        s.handle_workunit(work_unit, id as u64);
        let out = s.engine.submit().expect("no error happened");
        assert_eq!(out, 1);
        s.engine.drain_cqes(f);
        assert!(ctx_id.is_some());

        let ctx_id = ctx_id.unwrap();
        let ctx = s.contexts.take(ctx_id);
        assert_eq!(ctx.kind, OpKind::Write);
        assert!(ctx.deferred_write.is_some());
    }
}
