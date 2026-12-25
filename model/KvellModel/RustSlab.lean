import Std

/-! Observable behavior of the earlier Rust slab page API, for one worker and resident
pages (no eviction during a trace). An operation represents the whole interval
from enqueue through CQE handling. Independent pages can complete in any order.
A page version stands for a full page image. Partial and unread buffers have no
observable full image. The model never dereferences a raw pointer. -/
namespace KvellModel.RustSlab

inductive Contents where
  | unread | incomplete | full (version : Nat)
  deriving DecidableEq, Repr

structure Page where
  contents : Contents := .unread
  dirty : Bool := false
  deriving DecidableEq, Repr

/-- Reasons are visible to the model. Rust exposes only Some(pin) or None. -/
inductive Outcome where
  | ready (pin : Page)
  | pending | busy | noPage
  deriving DecidableEq, Repr

def Outcome.rustReturn : Outcome → Option Page
  | .ready p => some p
  | _ => none

inductive Work where
  | read | write
  /-- Cache insertion retained the old cache entry, while the SQE uses the
  freshly allocated buffer. The operation's pin does not own its I/O target. -/
  | readWithoutMatchingPin
  deriving DecidableEq, Repr

structure Operation where
  page : Nat
  work : Work
  callback : Nat
  deriving DecidableEq, Repr

structure State where
  capacity : Nat
  cache : Nat → Option Page := fun _ => none
  active : List Operation := []

def State.store (s : State) (idx : Nat) (p : Page) : State :=
  { s with cache := fun i => if i = idx then some p else s.cache i }

def State.inflight (s : State) (idx : Nat) : Bool :=
  s.active.any (fun op => op.page == idx)

/-- Context allocation and queueing, called after the inner Rust helper.
During a page API call, a single worker has exclusive access to the slab. -/
private def enqueue (s : State) (idx callback : Nat) (work : Work) : State × Outcome :=
  if s.active.length < s.capacity then
    ({ s with active := ⟨idx, work, callback⟩ :: s.active }, .pending)
  else (s, .busy)

/-- Slab::read_page and read_page_inner, including the state left on rejection. -/
def readPage (s : State) (idx callback : Nat) : State × Outcome :=
  if s.inflight idx then (s, .busy)
  else match s.cache idx with
    | some p => if p.dirty then enqueue s idx callback .readWithoutMatchingPin
                else (s, .ready p)
    | none => enqueue (s.store idx {}) idx callback .read

/-- Slab::write_page flushes an existing dirty page. -/
def writePage (s : State) (idx callback : Nat) : State × Outcome :=
  if s.inflight idx then (s, .busy)
  else match s.cache idx with
    | none => (s, .noPage)
    | some p => if p.dirty then enqueue s idx callback .write else (s, .ready p)

/-- Proposed contract for the retry-based read API. Compare the observed
transition against this separately from executing the current Rust rules. -/
def readPostcondition (before : State) (idx callback : Nat) (after : State)
    (outcome : Outcome) : Bool :=
  match outcome with
  | .busy =>
    (before.inflight idx || ((before.cache idx).isNone && before.active.length >= before.capacity)) &&
    before.cache idx == after.cache idx && before.active == after.active
  | .ready p =>
    (match p.contents with | .full _ => true | _ => false) &&
    before.cache idx == some p && after.cache idx == some p &&
    !before.inflight idx && before.active == after.active
  | .pending =>
    (before.cache idx).isNone && !before.inflight idx && before.active.length < before.capacity &&
    after.cache idx == some {} &&
    after.active == ⟨idx, .read, callback⟩ :: before.active
  | .noPage => false

/-- A caller holding a valid pin patches idle page bytes (Page::write_bytes).
The supplied version names the entire resulting image. -/
def patch (s : State) (idx version : Nat) : Option State := do
  let p ← s.cache idx
  guard (!s.inflight idx)
  let .full _ := p.contents | none
  return s.store idx ⟨.full version, true⟩

inductive Transfer where
  | full | shortTransfer | error
  deriving DecidableEq, Repr

/-- The callback receives the page pin. Rust ignores the CQE result and flags.
The page contents reflect only what the kernel transferred. -/
def handleCompletion (s : State) (idx : Nat) (result : Transfer) (diskVersion : Nat) :
    Option (State × (Nat × Page)) := do
  let op ← s.active.find? (fun op => op.page == idx)
  let p ← s.cache idx
  let s := { s with active := s.active.filter (fun pending => pending.page != idx) }
  match op.work with
  | .readWithoutMatchingPin => none -- stop at the buffer lifetime violation
  | .write => return (s, (op.callback, p))
  | .read =>
    let contents := match result with
      | .full => Contents.full diskVersion
      | .shortTransfer => .incomplete
      | .error => p.contents
    let p := { p with contents }
    return (s.store idx p, (op.callback, p))

/-- A call arriving during outstanding I/O leaves the worker state unchanged. -/
theorem overlapping_calls (s : State) (idx callback : Nat) (h : s.inflight idx = true) :
    readPage s idx callback = (s, .busy) ∧ writePage s idx callback = (s, .busy) := by
  simp [readPage, writePage, h]

/-- The Rust return type hides whether this invocation registered a callback. -/
example : Outcome.pending.rustReturn = Outcome.busy.rustReturn := rfl

end KvellModel.RustSlab
