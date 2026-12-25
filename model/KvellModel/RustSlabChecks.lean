import KvellModel.RustSlab

namespace KvellModel.RustSlab.Checks

private def empty : State := { capacity := 1 }

/-- One context is enough to exercise the full-table branch using two pages.
Freeing the context between calls cannot repair the cached unread entry. -/
private def retryAfterExhaustion : Option Outcome := do
  let (occupied, .pending) := readPage empty 0 100 | none
  guard (readPostcondition empty 0 100 occupied .pending)
  let (s, .busy) := readPage occupied 1 101 | none
  guard (!readPostcondition occupied 1 101 s .busy)
  guard (s.active.length == 1 && !s.inflight 1)
  let (s, (100, _)) ← handleCompletion s 0 .full 11 | none
  let (retried, answer) := readPage s 1 102
  guard (!readPostcondition s 1 102 retried answer)
  return answer

example : retryAfterExhaustion = some (.ready ⟨.unread, false⟩) := by decide

/-- Cold read, overlapping calls, successful completion, patch and flush.
Only the accepted requests have callbacks. A completed flush leaves dirty set. -/
private def readPatchFlush : Option (Outcome × List Operation) := do
  let (_, .noPage) := writePage empty 0 0 | none
  let (s, .pending) := readPage empty 0 1 | none
  let (s, .busy) := readPage s 0 2 | none
  let (s, .busy) := writePage s 0 3 | none
  let (s, (1, ⟨.full 10, false⟩)) ← handleCompletion s 0 .full 10 | none
  let (_, .ready ⟨.full 10, false⟩) := readPage s 0 4 | none
  let (_, .ready _) := writePage s 0 5 | none
  let s ← patch s 0 20
  let (s, .pending) := writePage s 0 6 | none
  let (s, .busy) := writePage s 0 7 | none
  let (s, (6, ⟨.full 20, true⟩)) ← handleCompletion s 0 .full 0 | none
  guard s.active.isEmpty
  let (s, answer) := readPage s 0 8
  return (answer, s.active)

example : readPatchFlush = some (.pending, [⟨0, .readWithoutMatchingPin, 8⟩]) := by decide

private def readAfterCompletion (result : Transfer) : Option (Page × Outcome) := do
  let (s, .pending) := readPage empty 0 1 | none
  let (s, (1, delivered)) ← handleCompletion s 0 result 77 | none
  return (delivered, (readPage s 0 2).2)

example : readAfterCompletion .error =
    some (⟨.unread, false⟩, .ready ⟨.unread, false⟩) := by decide
example : readAfterCompletion .shortTransfer =
    some (⟨.incomplete, false⟩, .ready ⟨.incomplete, false⟩) := by decide

/-- A full table rejects a flush without registering its callback. Once
capacity returns, the retry can queue the dirty page. Even a failed flush
invokes that retry's callback with the dirty pin. -/
private def retryFlush : Option (Nat × Page) := do
  let (s, .pending) := readPage empty 0 0 | none
  let (s, _) ← handleCompletion s 0 .full 10
  let s ← patch s 0 20
  let (s, .pending) := readPage s 1 1 | none
  let (s, .busy) := writePage s 0 2 | none
  guard (!s.inflight 0)
  let (s, _) ← handleCompletion s 1 .full 11
  let (s, .pending) := writePage s 0 3 | none
  let (s, reply) ← handleCompletion s 0 .error 0
  guard s.active.isEmpty
  return reply

example : retryFlush = some (3, ⟨.full 20, true⟩) := by decide

end KvellModel.RustSlab.Checks
