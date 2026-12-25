//! Run with `cargo run --example slot_write`. One page, one in-flight request.
//! The driver simulates the device. Only the worker knows how to edit a slot.

const PAGE: usize = 4096;
const SLOT: usize = 512;

// The payload stays in caller-owned storage until the worker copies it into
// the page. After that, the write completion only needs the request token.
enum Next<'a> {
    ModifySlot {
        token: u64,
        slot: usize,
        value: &'a [u8],
    },
    CompleteWrite {
        token: u64,
    },
}

#[derive(Debug, PartialEq)]
enum Action {
    ReadPage,
    WritePage,
    Done(u64),
    Failed(u64),
}

struct Worker<'a> {
    page: [u8; PAGE],
    cached: bool,
    pending: Option<Next<'a>>, // A one-entry ContextTable
}

impl<'a> Worker<'a> {
    fn new() -> Self {
        Self {
            page: [0; PAGE],
            cached: false,
            pending: None,
        }
    }

    fn start(&mut self, token: u64, slot: usize, value: &'a [u8]) -> Action {
        assert!(self.pending.is_none(), "page already in use");
        assert!(slot < PAGE / SLOT && value.len() <= SLOT);
        let next = Next::ModifySlot { token, slot, value };
        if self.cached {
            self.resume(next)
        } else {
            self.pending = Some(next);
            Action::ReadPage
        }
    }

    fn on_cqe(&mut self, result: i32) -> Action {
        let next = self.pending.take().expect("unexpected completion");
        if result != PAGE as i32 {
            self.cached = false;
            let (Next::ModifySlot { token, .. } | Next::CompleteWrite { token }) = next;
            return Action::Failed(token);
        }
        self.resume(next)
    }

    fn resume(&mut self, next: Next<'a>) -> Action {
        match next {
            Next::ModifySlot { token, slot, value } => {
                let offset = slot * SLOT;
                let dst = &mut self.page[offset..offset + SLOT];
                // A toy record. A real encoder could write header, key and value here.
                dst[..value.len()].copy_from_slice(value);
                self.pending = Some(Next::CompleteWrite { token });
                Action::WritePage
            }
            Next::CompleteWrite { token } => {
                self.cached = true;
                Action::Done(token)
            }
        }
    }
}

fn main() {
    let mut worker = Worker::new();
    let mut disk = [b'.'; PAGE];
    for (token, slot, value) in [(1, 3, b"cat"), (2, 4, b"dog")] {
        let mut action = worker.start(token, slot, value);
        loop {
            println!("request {token} -> {action:?}");
            // In the engine, submit the indicated I/O and return to the event
            // loop. Here the two page copies simulate the device transfers.
            match action {
                Action::ReadPage => worker.page.copy_from_slice(&disk),
                Action::WritePage => disk.copy_from_slice(&worker.page),
                Action::Done(id) => {
                    assert_eq!(id, token);
                    break;
                }
                Action::Failed(id) => panic!("request {id} failed"),
            }
            action = worker.on_cqe(PAGE as i32);
        }
    }
    assert_eq!(&disk[3 * SLOT..][..3], b"cat");
    assert_eq!(&disk[4 * SLOT..][..3], b"dog");
    assert_eq!(disk[5 * SLOT], b'.');
}

#[test]
fn miss_then_hit() {
    let mut worker = Worker::new();
    assert_eq!(worker.start(1, 3, b"cat"), Action::ReadPage);
    assert_eq!(worker.on_cqe(PAGE as i32), Action::WritePage);
    assert_eq!(worker.on_cqe(PAGE as i32), Action::Done(1));
    assert_eq!(worker.start(2, 4, b"dog"), Action::WritePage);
    assert_eq!(worker.on_cqe(PAGE as i32), Action::Done(2));
}

#[test]
fn failed_io_invalidates_the_page() {
    let mut worker = Worker::new();
    assert_eq!(worker.start(1, 3, b"cat"), Action::ReadPage);
    assert_eq!(worker.on_cqe(100), Action::Failed(1));
    assert_eq!(worker.start(2, 3, b"dog"), Action::ReadPage);
    assert_eq!(worker.on_cqe(PAGE as i32), Action::WritePage);
    assert_eq!(worker.on_cqe(-5), Action::Failed(2));
    assert_eq!(worker.start(3, 3, b"fox"), Action::ReadPage);
}
