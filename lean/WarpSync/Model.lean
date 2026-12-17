namespace WarpSync

abbrev SliceId := Nat
abbrev RowKey := Nat
abbrev RowVal := Nat
abbrev Xid := Nat
abbrev Seq := Nat
abbrev RequestId := Nat

/-- Atomic row operation applied to a table replica. -/
inductive RowOp where
  | upsert (key : RowKey) (val : RowVal)
  | delete (key : RowKey)
  deriving DecidableEq, Repr

/-- Functional state of a replica: maps each row key to its current value (if present). -/
abbrev State := RowKey → Option RowVal

def emptyState : State := fun _ => none

def applyOp (s : State) : RowOp → State
  | .upsert k v => fun k' => if k' = k then some v else s k'
  | .delete k   => fun k' => if k' = k then none else s k'

def applyOps (s : State) (ops : List RowOp) : State :=
  ops.foldl applyOp s

/-- A committed transaction in the outbox log. -/
structure Tx where
  seq       : Seq
  xid       : Xid
  slice     : SliceId
  requestId : Option RequestId
  ops       : List RowOp
  deriving DecidableEq, Repr

/-- Applies a sequence of committed transactions to a base state. -/
def applyTxs (s : State) (txs : List Tx) : State :=
  txs.foldl (fun acc tx => applyOps acc tx.ops) s

/-- Transactions belonging to a single slice. -/
def sliceLog (slice : SliceId) (log : List Tx) : List Tx :=
  log.filter (fun tx => tx.slice == slice)

/-- Transactions visible strictly below an xmin watermark (all older xids are finalized). -/
def visibleBelow (xmin : Xid) (log : List Tx) : List Tx :=
  log.filter (fun tx => tx.xid < xmin)

/-- Delta entries for a slice strictly after `cursor`. -/
def deltasAfter (slice : SliceId) (cursor : Seq) (log : List Tx) : List Tx :=
  (sliceLog slice log).filter (fun tx => cursor < tx.seq)

/-- Snapshot of a slice up to and including `cursor`. -/
def snapshotAt (slice : SliceId) (cursor : Seq) (log : List Tx) : State :=
  applyTxs emptyState ((sliceLog slice log).filter (fun tx => tx.seq ≤ cursor))

/-- Authoritative state of a slice across the whole committed log. -/
def authoritativeState (slice : SliceId) (log : List Tx) : State :=
  applyTxs emptyState (sliceLog slice log)

/-- An in-flight client optimistic mutation awaiting server confirmation or rejection. -/
structure PendingMutation where
  requestId : RequestId
  ops       : List RowOp
  deriving DecidableEq, Repr

/-- Client state for a single slice: base replica, monotonic cursor, and pending overlay queue. -/
structure ClientSlice where
  base    : State
  cursor  : Seq
  pending : List PendingMutation

/-- Effective view seen by the UI: authoritative base state with pending optimistic ops layered on top. -/
def ClientSlice.view (c : ClientSlice) : State :=
  c.pending.foldl (fun acc m => applyOps acc m.ops) c.base

/-- Enqueue a new local optimistic mutation. -/
def ClientSlice.enqueue (c : ClientSlice) (m : PendingMutation) : ClientSlice :=
  { c with pending := c.pending ++ [m] }

/-- Apply an incoming server transaction atomically:
    1. Ignore duplicates / stale frames (`tx.seq ≤ c.cursor`).
    2. Otherwise apply `tx.ops` to `base`, advance `cursor`, and atomically remove any
       matching `requestId` from `pending`. -/
def ClientSlice.applyServerTx (c : ClientSlice) (tx : Tx) : ClientSlice :=
  if tx.seq ≤ c.cursor then
    c
  else
    let nextBase := applyOps c.base tx.ops
    let nextPending :=
      match tx.requestId with
      | none => c.pending
      | some rid => c.pending.filter (fun m => m.requestId != rid)
    { base := nextBase, cursor := tx.seq, pending := nextPending }

/-- Permanently reject a pending optimistic mutation (e.g. 4xx business error): rolls back its overlay. -/
def ClientSlice.rejectPending (c : ClientSlice) (rid : RequestId) : ClientSlice :=
  { c with pending := c.pending.filter (fun m => m.requestId != rid) }

/-- Apply a sequence of server transactions in order. -/
def ClientSlice.applyServerTxs (c : ClientSlice) (txs : List Tx) : ClientSlice :=
  txs.foldl ClientSlice.applyServerTx c

/-- A settlement event for a client slice: either a server transaction or a permanent rejection. -/
inductive SettlementStep where
  | serverTx (tx : Tx)
  | reject (rid : RequestId)
  deriving DecidableEq, Repr

/-- Apply a single settlement step to a client slice. -/
def ClientSlice.applySettlementStep (c : ClientSlice) : SettlementStep → ClientSlice
  | .serverTx tx => c.applyServerTx tx
  | .reject rid  => c.rejectPending rid

/-- Apply a sequence of settlement steps to a client slice. -/
def ClientSlice.applySettlements (c : ClientSlice) (steps : List SettlementStep) : ClientSlice :=
  steps.foldl ClientSlice.applySettlementStep c

/-- Extract the server transactions from a sequence of settlement steps. -/
def SettlementStep.serverTxs (steps : List SettlementStep) : List Tx :=
  steps.filterMap fun
    | .serverTx tx => some tx
    | .reject _    => none

/-- Every server transaction in `steps` arrives with a strictly advancing `seq` relative to `cur`. -/
def StepsFresh : Seq → List SettlementStep → Prop
  | _, [] => True
  | cur, .serverTx tx :: rest => cur < tx.seq ∧ StepsFresh tx.seq rest
  | cur, .reject _ :: rest => StepsFresh cur rest

/-- A `requestId` is settled by `steps` if some step confirms or rejects it. -/
def SettledBy (rid : RequestId) (steps : List SettlementStep) : Prop :=
  ∃ step ∈ steps,
    match step with
    | .serverTx tx => tx.requestId = some rid
    | .reject r    => r = rid

/-- Pruned outbox retaining only transactions at or above `retentionFloor`. -/
def pruneOutbox (retentionFloor : Seq) (log : List Tx) : List Tx :=
  log.filter (fun tx => retentionFloor ≤ tx.seq)

/-- A client cursor behind `retentionFloor` requires a `ResyncRequired` snapshot recovery. -/
def needsResync (clientCursor retentionFloor : Seq) : Prop :=
  clientCursor < retentionFloor

/-- Apply a `ResyncRequired` recovery snapshot: replaces `base` and `cursor`, and clears every
    `requestId` in `settled` from `pending`. -/
def ClientSlice.applyResyncSnapshot (c : ClientSlice) (snap : State) (snapCursor : Seq)
    (settled : List RequestId) : ClientSlice :=
  { base := snap
  , cursor := snapCursor
  , pending := c.pending.filter (fun m => !(settled.contains m.requestId)) }

/-- Subscription lifecycle wrapper around a `ClientSlice`: tracks active vs. unsubscribed cache. -/
structure SliceSubscription where
  slice      : ClientSlice
  subscribed : Bool

/-- Unsubscribing keeps the cached `base`, `cursor`, and `pending` state without dropping rows. -/
def SliceSubscription.unsubscribeKeepCache (s : SliceSubscription) : SliceSubscription :=
  { s with subscribed := false }

/-- Re-subscribing resumes from the cached `cursor` and incrementally replays all deltas `> cursor`. -/
def SliceSubscription.catchUpFromCursor (s : SliceSubscription) (sliceId : SliceId)
    (log : List Tx) : SliceSubscription :=
  { slice := s.slice.applyServerTxs (deltasAfter sliceId s.slice.cursor log)
  , subscribed := true }

/-- Multi-slice client replica: tracks per-slice base states and active slice membership. -/
structure MultiSliceClient where
  activeSlices : List SliceId
  sliceState   : SliceId → State

/-- A row is visible on a multi-slice client iff at least one active slice holds a value for it. -/
def MultiSliceClient.hasRow (c : MultiSliceClient) (k : RowKey) : Prop :=
  ∃ s ∈ c.activeSlices, (c.sliceState s k).isSome

/-- A row is visible on a multi-slice client with value `v` iff an active slice holds `some v`. -/
def MultiSliceClient.hasRowVal (c : MultiSliceClient) (k : RowKey) (v : RowVal) : Prop :=
  ∃ s ∈ c.activeSlices, c.sliceState s k = some v

/-- Revoking `target` removes it from `activeSlices` and wipes its local state. -/
def MultiSliceClient.revokeSlice (c : MultiSliceClient) (target : SliceId) : MultiSliceClient :=
  { activeSlices := c.activeSlices.filter (fun s => s != target)
  , sliceState   := fun s => if s = target then emptyState else c.sliceState s }

/-- Evicting `target` drops its local state and membership while leaving all other active slices intact. -/
def MultiSliceClient.evictSlice (c : MultiSliceClient) (target : SliceId) : MultiSliceClient :=
  { activeSlices := c.activeSlices.filter (fun s => s != target)
  , sliceState   := fun s => if s = target then emptyState else c.sliceState s }

/-- Apply a row operation to slice `s` on a multi-slice client (no-op if not subscribed to `s`). -/
def MultiSliceClient.applySliceOp (c : MultiSliceClient) (s : SliceId) (op : RowOp) :
    MultiSliceClient :=
  if s ∈ c.activeSlices then
    { c with sliceState := fun s' => if s' = s then applyOp (c.sliceState s') op else c.sliceState s' }
  else
    c

/-- Slice move of row `k` from `oldSlice` to `newSlice` with new value `v`:
    `deleteFirst = true` delivers `Delete` on `oldSlice` before `Upsert` on `newSlice`;
    `deleteFirst = false` delivers `Upsert` on `newSlice` before `Delete` on `oldSlice`. -/
def MultiSliceClient.moveRow (c : MultiSliceClient) (oldSlice newSlice : SliceId)
    (k : RowKey) (v : RowVal) (deleteFirst : Bool := true) : MultiSliceClient :=
  if deleteFirst then
    (c.applySliceOp oldSlice (.delete k)).applySliceOp newSlice (.upsert k v)
  else
    (c.applySliceOp newSlice (.upsert k v)).applySliceOp oldSlice (.delete k)

abbrev Subject := Nat

/-- Authoritative authorization policy mapping `(subject, slice)` to access permission. -/
structure AuthPolicy where
  allowed : Subject → SliceId → Bool

/-- Authorization cache mapping `(subject, slice)` to a cached decision (if present). -/
abbrev AuthCache := Subject → SliceId → Option Bool

/-- Combined server authorization state (policy + cache). -/
structure AuthState where
  policy : AuthPolicy
  cache  : AuthCache

/-- Invalidate all cached authorization entries for `slice`. -/
def AuthCache.invalidateSlice (cache : AuthCache) (slice : SliceId) : AuthCache :=
  fun subj s => if s = slice then none else cache subj s

/-- Evaluate authorization for `(subj, slice)`: hits cache if present, else consults policy. -/
def AuthState.checkAuth (auth : AuthState) (subj : Subject) (slice : SliceId) : Bool :=
  match auth.cache subj slice with
  | some decision => decision
  | none          => auth.policy.allowed subj slice

/-- Revoke `subj`'s access to `slice` in the policy and invalidate cached entries for `slice`. -/
def AuthState.revokeAndInvalidate (auth : AuthState) (subj : Subject) (slice : SliceId) :
    AuthState :=
  { policy := { allowed := fun u s => if u = subj ∧ s = slice then false else auth.policy.allowed u s }
  , cache  := auth.cache.invalidateSlice slice }

/-- Reconnect an offline client with authorization check: revokes any slice denied by `auth`
    and wipes its locally cached state. -/
def MultiSliceClient.reconnectWithAuth (c : MultiSliceClient) (auth : AuthState)
    (subj : Subject) : MultiSliceClient :=
  { activeSlices := c.activeSlices.filter (fun s => auth.checkAuth subj s)
  , sliceState   := fun s => if auth.checkAuth subj s then c.sliceState s else emptyState }

end WarpSync
