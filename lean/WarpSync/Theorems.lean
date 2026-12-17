import WarpSync.Model

namespace WarpSync

/-- Helper: applying concatenated transaction lists equals applying one after the other. -/
theorem applyTxs_append (s : State) (xs ys : List Tx) :
    applyTxs s (xs ++ ys) = applyTxs (applyTxs s xs) ys := by
  simp [applyTxs, List.foldl_append]

/-- Helper: splitting a `seq`-sorted list at `cursor` partitions it cleanly into `≤ cursor` and `> cursor`. -/
theorem split_sorted_by_cursor (cursor : Seq) :
    ∀ (xs : List Tx), xs.Pairwise (fun a b => a.seq < b.seq) →
      xs.filter (fun tx => tx.seq ≤ cursor) ++ xs.filter (fun tx => cursor < tx.seq) = xs
  | [], _ => rfl
  | x :: xs, h => by
    have ⟨hhead, htail⟩ := List.pairwise_cons.mp h
    have ih := split_sorted_by_cursor cursor xs htail
    by_cases hle : x.seq ≤ cursor
    · have hnotlt : ¬ (cursor < x.seq) := Nat.not_lt.mpr hle
      simp [List.filter, hle, hnotlt, ih]
    · have hlt : cursor < x.seq := Nat.lt_of_not_ge hle
      have hall : ∀ y ∈ xs, cursor < y.seq := fun y hy => Nat.lt_trans hlt (hhead y hy)
      have hleftEmpty : xs.filter (fun tx => tx.seq ≤ cursor) = [] := by
        rw [List.filter_eq_nil_iff]
        intro y hy
        simp [Nat.not_le.mpr (hall y hy)]
      have hrightAll : xs.filter (fun tx => cursor < tx.seq) = xs := by
        rw [List.filter_eq_self]
        intro y hy
        exact decide_eq_true (hall y hy)
      simp [List.filter, hle, hlt, hleftEmpty, hrightAll]

/-! ### Invariant 1: `xmin`-gated outbox never skips an older committed transaction -/

/-- If a committed transaction `tx` has `xid < w1`, and the watermark advances to `w2 ≥ w1`,
    then `tx` is visible at `w1` and remains visible at `w2`. -/
theorem xmin_monotone_visibility (log : List Tx) (tx : Tx) (w1 w2 : Xid)
    (hmem : tx ∈ log) (hlt : tx.xid < w1) (hw : w1 ≤ w2) :
    tx ∈ visibleBelow w1 log ∧ tx ∈ visibleBelow w2 log := by
  constructor
  · simp [visibleBelow, hmem, hlt]
  · simp [visibleBelow, hmem, Nat.lt_of_lt_of_le hlt hw]

/-- Concurrency safety (no skipped commits): if every newly committed transaction after
    watermark `w` carries `xid ≥ w` (the Postgres `pg_snapshot_xmin` guarantee), then the set
    of committed transactions with `xid < w` is frozen—no future commit can appear below `w`. -/
theorem xmin_no_late_commits (before after : List Tx) (w : Xid)
    (hnew : ∀ tx ∈ after, w ≤ tx.xid) :
    visibleBelow w (before ++ after) = visibleBelow w before := by
  simp only [visibleBelow, List.filter_append]
  have hnil : after.filter (fun tx => tx.xid < w) = [] := by
    rw [List.filter_eq_nil_iff]
    intro tx hmem
    simp [Nat.not_lt.mpr (hnew tx hmem)]
  rw [hnil, List.append_nil]

/-! ### Invariant 2: Snapshot + delta equivalence (exact convergence) -/

/-- Applying `snapshotAt slice cursor log` followed by `deltasAfter slice cursor log`
    produces the exact same state as replaying the entire authoritative `sliceLog`,
    whenever the slice log is strictly ordered by `seq`. -/
theorem snapshot_plus_deltas_converge (slice : SliceId) (cursor : Seq) (log : List Tx)
    (hsorted : (sliceLog slice log).Pairwise (fun a b => a.seq < b.seq)) :
    applyTxs (snapshotAt slice cursor log) (deltasAfter slice cursor log) =
      authoritativeState slice log := by
  unfold snapshotAt deltasAfter authoritativeState
  rw [← applyTxs_append]
  rw [split_sorted_by_cursor cursor (sliceLog slice log) hsorted]

/-- Duplicate or stale transaction frames (`tx.seq ≤ c.cursor`) are strictly idempotent no-ops. -/
theorem applyServerTx_idempotent_on_duplicate (c : ClientSlice) (tx : Tx)
    (hdup : tx.seq ≤ c.cursor) :
    c.applyServerTx tx = c := by
  simp [ClientSlice.applyServerTx, hdup]

/-! ### Invariant 3: Optimistic overlay + atomic `request_id` convergence -/

/-- When a client has no remaining pending mutations, its UI view equals the authoritative base state. -/
theorem view_eq_base_when_settled (c : ClientSlice) (hempty : c.pending = []) :
    c.view = c.base := by
  simp [ClientSlice.view, hempty]

/-- When the sole pending mutation's `requestId` arrives on the server stream (`tx.seq > c.cursor`),
    the client atomically advances `base`, clears `pending`, and its UI view immediately equals
    the authoritative server state with zero dangling overlay entries. -/
theorem optimistic_atomic_reconcile_single (base : State) (cursor : Seq)
    (m : PendingMutation) (tx : Tx)
    (hfresh : cursor < tx.seq)
    (hmatch : tx.requestId = some m.requestId) :
    let c0 : ClientSlice := { base := base, cursor := cursor, pending := [m] }
    let c1 := c0.applyServerTx tx
    c1.pending = [] ∧ c1.view = applyOps base tx.ops ∧ c1.cursor = tx.seq := by
  have hnotle : ¬ (tx.seq ≤ cursor) := Nat.not_le.mpr hfresh
  simp [ClientSlice.applyServerTx, ClientSlice.view, hnotle, hmatch]

/-- Rejecting the sole pending optimistic mutation cleanly restores the UI view to `base`. -/
theorem optimistic_rejection_rolls_back (base : State) (cursor : Seq) (m : PendingMutation) :
    let c0 : ClientSlice := { base := base, cursor := cursor, pending := [m] }
    let c1 := c0.rejectPending m.requestId
    c1.pending = [] ∧ c1.view = base := by
  simp [ClientSlice.rejectPending, ClientSlice.view]

/-- Helper: filtering out a predicate that fails on at least one element strictly shrinks the list. -/
theorem length_filter_lt_of_exists_false {α : Type} (p : α → Bool) :
    ∀ (xs : List α), (∃ x ∈ xs, p x = false) → (xs.filter p).length < xs.length
  | [], ⟨_, h, _⟩ => nomatch h
  | x :: xs, ⟨y, hy, hpy⟩ => by
    simp only [List.mem_cons] at hy
    cases hx : p x
    · simp only [List.filter_cons, hx]
      exact Nat.lt_succ_of_le (List.length_filter_le p xs)
    · rcases hy with rfl | hmem
      · rw [hx] at hpy
        contradiction
      · simp only [List.filter_cons, hx, List.length_cons]
        exact Nat.succ_lt_succ (length_filter_lt_of_exists_false p xs ⟨y, hmem, hpy⟩)

/-- Helper: applying a single server transaction never adds new pending mutations. -/
theorem applyServerTx_pending_subset (c : ClientSlice) (tx : Tx) {m : PendingMutation}
    (hm : m ∈ (c.applyServerTx tx).pending) : m ∈ c.pending := by
  unfold ClientSlice.applyServerTx at hm
  split at hm
  · exact hm
  · cases hrid : tx.requestId with
    | none => simpa [hrid] using hm
    | some rid =>
      simp only [hrid, List.mem_filter] at hm
      exact hm.1

/-- Helper: applying a list of server transactions never adds new pending mutations. -/
theorem applyServerTxs_pending_subset :
    ∀ (txs : List Tx) (c : ClientSlice) {m : PendingMutation},
      m ∈ (c.applyServerTxs txs).pending → m ∈ c.pending
  | [], _, _, hm => hm
  | tx :: rest, c, _, hm => by
    simp only [ClientSlice.applyServerTxs, List.foldl_cons] at hm
    exact applyServerTx_pending_subset c tx (applyServerTxs_pending_subset rest (c.applyServerTx tx) hm)

/-- Helper: applying a single settlement step never adds new pending mutations. -/
theorem applySettlementStep_pending_subset (c : ClientSlice) (step : SettlementStep)
    {m : PendingMutation} (hm : m ∈ (c.applySettlementStep step).pending) : m ∈ c.pending := by
  cases step with
  | serverTx tx => exact applyServerTx_pending_subset c tx hm
  | reject rid =>
    simp only [ClientSlice.applySettlementStep, ClientSlice.rejectPending, List.mem_filter] at hm
    exact hm.1

/-- Helper: applying a sequence of settlement steps never adds new pending mutations. -/
theorem applySettlements_pending_subset :
    ∀ (steps : List SettlementStep) (c : ClientSlice) {m : PendingMutation},
      m ∈ (c.applySettlements steps).pending → m ∈ c.pending
  | [], _, _, hm => hm
  | step :: rest, c, _, hm => by
    simp only [ClientSlice.applySettlements, List.foldl_cons] at hm
    exact applySettlementStep_pending_subset c step
      (applySettlements_pending_subset rest (c.applySettlementStep step) hm)

/-- Helper: any `requestId` settled by a fresh sequence of steps is absent from the final `pending`. -/
theorem applySettlements_removes_settled :
    ∀ (steps : List SettlementStep) (c : ClientSlice) (rid : RequestId),
      StepsFresh c.cursor steps →
      SettledBy rid steps →
      ∀ m ∈ (c.applySettlements steps).pending, m.requestId ≠ rid
  | [], _, _, _, ⟨_, hmem, _⟩, _, _ => nomatch hmem
  | step :: rest, c, rid, hfresh, ⟨s, hs, hsMatch⟩, m, hm => by
    simp only [ClientSlice.applySettlements, List.foldl_cons] at hm
    simp only [List.mem_cons] at hs
    rcases hs with rfl | hrest
    · have hm1 : m ∈ (c.applySettlementStep s).pending :=
        applySettlements_pending_subset rest (c.applySettlementStep s) hm
      cases s with
      | serverTx tx =>
        have hlt : c.cursor < tx.seq := hfresh.1
        have hnotle : ¬ (tx.seq ≤ c.cursor) := Nat.not_le.mpr hlt
        simp only [ClientSlice.applySettlementStep, ClientSlice.applyServerTx, hnotle, ↓reduceIte,
          hsMatch, List.mem_filter, bne_iff_ne, ne_eq] at hm1
        exact hm1.2
      | reject r =>
        subst hsMatch
        simp only [ClientSlice.applySettlementStep, ClientSlice.rejectPending, List.mem_filter,
          bne_iff_ne, ne_eq] at hm1
        exact hm1.2
    · cases step with
      | serverTx tx =>
        have hlt : c.cursor < tx.seq := hfresh.1
        have hnotle : ¬ (tx.seq ≤ c.cursor) := Nat.not_le.mpr hlt
        have hcur : (c.applySettlementStep (.serverTx tx)).cursor = tx.seq := by
          simp [ClientSlice.applySettlementStep, ClientSlice.applyServerTx, hnotle]
        have hfresh' : StepsFresh (c.applySettlementStep (.serverTx tx)).cursor rest := by
          rw [hcur]; exact hfresh.2
        exact applySettlements_removes_settled rest (c.applySettlementStep (.serverTx tx)) rid
          hfresh' ⟨s, hrest, hsMatch⟩ m hm
      | reject r =>
        have hcur : (c.applySettlementStep (.reject r)).cursor = c.cursor := rfl
        have hfresh' : StepsFresh (c.applySettlementStep (.reject r)).cursor rest := by
          rw [hcur]; exact hfresh
        exact applySettlements_removes_settled rest (c.applySettlementStep (.reject r)) rid
          hfresh' ⟨s, hrest, hsMatch⟩ m hm

/-- Helper: fresh settlement steps advance `base` by applying exactly their server transactions. -/
theorem applySettlements_base_eq_serverTxs :
    ∀ (steps : List SettlementStep) (c : ClientSlice),
      StepsFresh c.cursor steps →
      (c.applySettlements steps).base = applyTxs c.base (SettlementStep.serverTxs steps)
  | [], _, _ => rfl
  | .serverTx tx :: rest, c, hfresh => by
    have hnotle : ¬ (tx.seq ≤ c.cursor) := Nat.not_le.mpr hfresh.1
    have hcur : (c.applyServerTx tx).cursor = tx.seq := by
      simp [ClientSlice.applyServerTx, hnotle]
    have hbase : (c.applyServerTx tx).base = applyOps c.base tx.ops := by
      simp [ClientSlice.applyServerTx, hnotle]
    have hfresh' : StepsFresh (c.applyServerTx tx).cursor rest := by
      rw [hcur]; exact hfresh.2
    have ih := applySettlements_base_eq_serverTxs rest (c.applyServerTx tx) hfresh'
    simpa [ClientSlice.applySettlements, ClientSlice.applySettlementStep,
      SettlementStep.serverTxs, applyTxs, hbase] using ih
  | .reject r :: rest, c, hfresh => by
    have hcur : (c.rejectPending r).cursor = c.cursor := rfl
    have hbase : (c.rejectPending r).base = c.base := rfl
    have hfresh' : StepsFresh (c.rejectPending r).cursor rest := by
      rw [hcur]; exact hfresh
    have ih := applySettlements_base_eq_serverTxs rest (c.rejectPending r) hfresh'
    simpa [ClientSlice.applySettlements, ClientSlice.applySettlementStep,
      SettlementStep.serverTxs, hbase] using ih

/-- Arbitrary N concurrent pending mutations: when a fresh server transaction (`tx.seq > c.cursor`)
    with `tx.requestId = some r` arrives for any pending mutation carrying `r`, no mutation with
    `requestId = r` remains in `c1.pending`, `pending` strictly shrinks, `base` advances by `tx.ops`,
    and `cursor` advances to `tx.seq`. -/
theorem optimistic_reconcile_any_pending (c : ClientSlice) (r : RequestId) (tx : Tx)
    (hhas : ∃ m ∈ c.pending, m.requestId = r)
    (hfresh : c.cursor < tx.seq)
    (hmatch : tx.requestId = some r) :
    let c1 := c.applyServerTx tx
    (∀ m ∈ c1.pending, m.requestId ≠ r) ∧
      c1.pending.length < c.pending.length ∧
      c1.base = applyOps c.base tx.ops ∧
      c1.cursor = tx.seq := by
  have hnotle : ¬ (tx.seq ≤ c.cursor) := Nat.not_le.mpr hfresh
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro m hm
    simp only [ClientSlice.applyServerTx, hnotle, ↓reduceIte, hmatch, List.mem_filter,
      bne_iff_ne, ne_eq] at hm
    exact hm.2
  · simp only [ClientSlice.applyServerTx, hnotle, ↓reduceIte, hmatch]
    apply length_filter_lt_of_exists_false
    rcases hhas with ⟨m, hm, hr⟩
    exact ⟨m, hm, by simp [hr]⟩
  · simp [ClientSlice.applyServerTx, hnotle]
  · simp [ClientSlice.applyServerTx, hnotle]

/-- Full settlement of arbitrary N concurrent pending mutations: if every mutation in `c.pending`
    is either confirmed by a fresh server transaction (`seq > cursor`) or rejected via
    `rejectPending`, then once all steps complete `pending = []`, `view = base`, and `base` equals
    applying the confirmed server transactions to the starting `base`. -/
theorem optimistic_full_settlement (c : ClientSlice) (steps : List SettlementStep)
    (hfresh : StepsFresh c.cursor steps)
    (hsettled : ∀ m ∈ c.pending, SettledBy m.requestId steps) :
    let cFinal := c.applySettlements steps
    cFinal.pending = [] ∧
      cFinal.view = cFinal.base ∧
      cFinal.base = applyTxs c.base (SettlementStep.serverTxs steps) := by
  have hempty : (c.applySettlements steps).pending = [] := by
    rw [List.eq_nil_iff_forall_not_mem]
    intro m hm
    have hm0 : m ∈ c.pending := applySettlements_pending_subset steps c hm
    have hne := applySettlements_removes_settled steps c m.requestId hfresh (hsettled m hm0) m hm
    exact hne rfl
  refine ⟨hempty, view_eq_base_when_settled _ hempty, applySettlements_base_eq_serverTxs steps c hfresh⟩

/-- Partial rejection of `r1` removes all pending entries with `requestId = r1` while preserving
    the exact order, membership, and per-request subsequence of all `r ≠ r1`, as well as `base`
    and `cursor`. -/
theorem optimistic_partial_rejection_preserves_other_pending (c : ClientSlice) (r1 : RequestId) :
    let c1 := c.rejectPending r1
    (∀ m ∈ c1.pending, m.requestId ≠ r1) ∧
      c1.pending.Sublist c.pending ∧
      (∀ m, m.requestId ≠ r1 → (m ∈ c1.pending ↔ m ∈ c.pending)) ∧
      (∀ r2, r2 ≠ r1 →
        c1.pending.filter (fun m => m.requestId == r2) =
          c.pending.filter (fun m => m.requestId == r2)) ∧
      c1.base = c.base ∧
      c1.cursor = c.cursor := by
  refine ⟨?_, ?_, ?_, ?_, rfl, rfl⟩
  · intro m hm
    simp only [ClientSlice.rejectPending, List.mem_filter, bne_iff_ne, ne_eq] at hm
    exact hm.2
  · exact List.filter_sublist
  · intro m hne
    simp [ClientSlice.rejectPending, hne]
  · intro r2 hne
    simp only [ClientSlice.rejectPending, List.filter_filter]
    congr 1
    funext m
    by_cases h : m.requestId = r2
    · subst h
      simp [hne]
    · simp [h]

/-! ### Invariant 4: Outbox retention pruning + `ResyncRequired` recovery -/

/-- Helper: applying a strictly `seq`-sorted list of transactions whose `seq` all exceed `c.cursor`
    advances `c.base` by `applyTxs` without skipping any transaction. -/
theorem applyServerTxs_base_of_fresh :
    ∀ (xs : List Tx) (c : ClientSlice),
      xs.Pairwise (fun a b => a.seq < b.seq) →
      (∀ tx ∈ xs, c.cursor < tx.seq) →
      (c.applyServerTxs xs).base = applyTxs c.base xs
  | [], _, _, _ => rfl
  | tx :: rest, c, hsorted, hgt => by
    have ⟨hhead, htail⟩ := List.pairwise_cons.mp hsorted
    have hlt : c.cursor < tx.seq := hgt tx (by simp)
    have hnotle : ¬ (tx.seq ≤ c.cursor) := Nat.not_le.mpr hlt
    have hcur : (c.applyServerTx tx).cursor = tx.seq := by
      simp [ClientSlice.applyServerTx, hnotle]
    have hbase : (c.applyServerTx tx).base = applyOps c.base tx.ops := by
      simp [ClientSlice.applyServerTx, hnotle]
    have hgt' : ∀ t ∈ rest, (c.applyServerTx tx).cursor < t.seq := by
      intro t ht
      rw [hcur]
      exact hhead t ht
    have ih := applyServerTxs_base_of_fresh rest (c.applyServerTx tx) htail hgt'
    simpa [ClientSlice.applyServerTxs, applyTxs, hbase] using ih

/-- Helper: pruning the outbox below `retentionFloor ≤ snapCursor` loses zero deltas after `snapCursor`. -/
theorem deltasAfter_pruneOutbox_eq (slice : SliceId) (retentionFloor snapCursor : Seq)
    (log : List Tx) (hfloor : retentionFloor ≤ snapCursor) :
    deltasAfter slice snapCursor (pruneOutbox retentionFloor log) =
      deltasAfter slice snapCursor log := by
  unfold deltasAfter sliceLog pruneOutbox
  simp only [List.filter_filter]
  congr 1
  funext tx
  by_cases hslice : tx.slice == slice <;> by_cases hlt : snapCursor < tx.seq
  · have hge : retentionFloor ≤ tx.seq := Nat.le_of_lt (Nat.lt_of_le_of_lt hfloor hlt)
    simp [hslice, hlt, hge]
  · simp [hslice, hlt]
  · simp [hslice, hlt]
  · simp [hslice, hlt]

/-- Outbox retention pruning + `ResyncRequired` recovery: after pruning the outbox below
    `retentionFloor ≤ snapCursor`, applying `applyResyncSnapshot` at `snapCursor` followed by all
    deltas `> snapCursor` from the pruned outbox converges to `authoritativeState slice log` AND
    clears every settled `requestId` from `pending`. -/
theorem resync_snapshot_plus_deltas_converge
    (c : ClientSlice) (slice : SliceId) (retentionFloor snapCursor : Seq)
    (log : List Tx) (settled : List RequestId)
    (hfloor : retentionFloor ≤ snapCursor)
    (hsorted : (sliceLog slice log).Pairwise (fun a b => a.seq < b.seq)) :
    let pruned := pruneOutbox retentionFloor log
    let cSnap := c.applyResyncSnapshot (snapshotAt slice snapCursor log) snapCursor settled
    let cFinal := cSnap.applyServerTxs (deltasAfter slice snapCursor pruned)
    cFinal.base = authoritativeState slice log ∧
      (∀ r ∈ settled, ∀ m ∈ cFinal.pending, m.requestId ≠ r) := by
  have hdeltasEq :
      deltasAfter slice snapCursor (pruneOutbox retentionFloor log) =
        deltasAfter slice snapCursor log :=
    deltasAfter_pruneOutbox_eq slice retentionFloor snapCursor log hfloor
  have hdeltasSorted :
      (deltasAfter slice snapCursor log).Pairwise (fun a b => a.seq < b.seq) :=
    hsorted.filter _
  have hdeltasFresh :
      ∀ tx ∈ deltasAfter slice snapCursor log,
        (c.applyResyncSnapshot (snapshotAt slice snapCursor log) snapCursor settled).cursor < tx.seq := by
    intro tx htx
    simp only [ClientSlice.applyResyncSnapshot, deltasAfter, List.mem_filter,
      decide_eq_true_eq] at htx ⊢
    exact htx.2
  constructor
  · rw [hdeltasEq]
    rw [applyServerTxs_base_of_fresh _ _ hdeltasSorted hdeltasFresh]
    exact snapshot_plus_deltas_converge slice snapCursor log hsorted
  · intro r hr m hm
    have hmSnap :
        m ∈ (c.applyResyncSnapshot (snapshotAt slice snapCursor log) snapCursor settled).pending :=
      applyServerTxs_pending_subset _ _ hm
    simp only [ClientSlice.applyResyncSnapshot, List.mem_filter, Bool.not_eq_true'] at hmSnap
    intro heq
    subst heq
    have hcont : settled.contains m.requestId = true := List.elem_eq_true_of_mem hr
    rw [hcont] at hmSnap
    exact Bool.false_ne_true hmSnap.2.symm

/-! ### Invariant 5: Unsubscribe + incremental catch-up + `evictSlice` safety -/

/-- Unsubscribing at `c.cursor` (keeping the warm cache) and later catching up incrementally on
    all deltas `> c.cursor` yields the exact same `base` state as never unsubscribing, and
    converges to `authoritativeState sliceId log`. -/
theorem unsubscribe_then_incremental_catchup_eq_live
    (c : ClientSlice) (sliceId : SliceId) (log : List Tx)
    (hsynced : c.base = snapshotAt sliceId c.cursor log)
    (hsorted : (sliceLog sliceId log).Pairwise (fun a b => a.seq < b.seq)) :
    let live := c.applyServerTxs (deltasAfter sliceId c.cursor log)
    let unsub := ({ slice := c, subscribed := true } : SliceSubscription).unsubscribeKeepCache
    let caughtUp := unsub.catchUpFromCursor sliceId log
    caughtUp.subscribed = true ∧
      caughtUp.slice.base = live.base ∧
      caughtUp.slice.base = authoritativeState sliceId log := by
  have hdeltasSorted :
      (deltasAfter sliceId c.cursor log).Pairwise (fun a b => a.seq < b.seq) :=
    hsorted.filter _
  have hdeltasFresh : ∀ tx ∈ deltasAfter sliceId c.cursor log, c.cursor < tx.seq := by
    intro tx htx
    simp only [deltasAfter, List.mem_filter, decide_eq_true_eq] at htx
    exact htx.2
  have hlive :
      (c.applyServerTxs (deltasAfter sliceId c.cursor log)).base =
        authoritativeState sliceId log := by
    rw [applyServerTxs_base_of_fresh _ _ hdeltasSorted hdeltasFresh, hsynced]
    exact snapshot_plus_deltas_converge sliceId c.cursor log hsorted
  refine ⟨rfl, rfl, hlive⟩

/-- Evicting `target` drops rows exclusively owned by `target` and keeps a row `k` visible iff
    another active slice still holds it. -/
theorem evictSlice_preserves_shared_rows (c : MultiSliceClient) (target : SliceId) (k : RowKey) :
    ((c.evictSlice target).hasRow k ↔
      ∃ s ∈ c.activeSlices, s ≠ target ∧ (c.sliceState s k).isSome) ∧
    ((∀ s ∈ c.activeSlices, s ≠ target → c.sliceState s k = none) →
      ¬ (c.evictSlice target).hasRow k) := by
  have hiff :
      (c.evictSlice target).hasRow k ↔
        ∃ s ∈ c.activeSlices, s ≠ target ∧ (c.sliceState s k).isSome := by
    constructor
    · intro ⟨s, hs, hsome⟩
      simp only [MultiSliceClient.evictSlice, List.mem_filter, bne_iff_ne, ne_eq] at hs hsome
      obtain ⟨hmem, hne⟩ := hs
      simp only [hne, ↓reduceIte] at hsome
      exact ⟨s, hmem, hne, hsome⟩
    · intro ⟨s, hmem, hne, hsome⟩
      refine ⟨s, ?_, ?_⟩
      · simp [MultiSliceClient.evictSlice, hmem, hne]
      · simp [MultiSliceClient.evictSlice, hne, hsome]
  refine ⟨hiff, ?_⟩
  intro hexcl hhas
  rcases hiff.mp hhas with ⟨s, hmem, hne, hsome⟩
  rw [hexcl s hmem hne] at hsome
  exact Bool.false_ne_true hsome

/-! ### Invariant 6: Slice moves (`Delete` from old slice + `Upsert` into new slice) -/

/-- Helper: when `oldSlice ≠ newSlice`, delivering `Delete` on `oldSlice` and `Upsert` on
    `newSlice` commutes—yielding the exact same `MultiSliceClient` regardless of arrival order. -/
theorem moveRow_order_independent (c : MultiSliceClient) (oldSlice newSlice : SliceId)
    (k : RowKey) (v : RowVal) (hne : oldSlice ≠ newSlice) :
    c.moveRow oldSlice newSlice k v true = c.moveRow oldSlice newSlice k v false := by
  have hne' : newSlice ≠ oldSlice := Ne.symm hne
  unfold MultiSliceClient.moveRow MultiSliceClient.applySliceOp
  by_cases hold : oldSlice ∈ c.activeSlices <;> by_cases hnew : newSlice ∈ c.activeSlices
  · simp only [↓reduceIte, Bool.false_eq_true, hold, hnew]
    congr 1
    funext s'
    by_cases h1 : s' = oldSlice
    · subst h1; simp [hne]
    · by_cases h2 : s' = newSlice
      · subst h2; simp [hne']
      · simp [h1, h2]
  · simp [hold, hnew]
  · simp [hold, hnew]
  · simp [hold, hnew]

/-- Slice move convergence for any `MultiSliceClient` subscribing to any subset of slices
    (with `oldSlice ≠ newSlice`):
    1. Subscribed to `oldSlice` only (and no third slice holds `k`) → `k` is removed (`¬ hasRow k`).
    2. Subscribed to `newSlice` only → `k` is present with value `v`.
    3. Subscribed to BOTH `oldSlice` and `newSlice` → `k` is present with value `v` (and removed
       from `oldSlice`), with identical resulting client state regardless of whether `Delete` or
       `Upsert` arrives first. -/
theorem slice_move_convergence (c : MultiSliceClient) (oldSlice newSlice : SliceId)
    (k : RowKey) (v : RowVal) (hne : oldSlice ≠ newSlice) :
    (∀ deleteFirst,
      oldSlice ∈ c.activeSlices →
      newSlice ∉ c.activeSlices →
      (∀ s ∈ c.activeSlices, s ≠ oldSlice → c.sliceState s k = none) →
      ¬ (c.moveRow oldSlice newSlice k v deleteFirst).hasRow k) ∧
    (∀ deleteFirst,
      newSlice ∈ c.activeSlices →
      oldSlice ∉ c.activeSlices →
      (c.moveRow oldSlice newSlice k v deleteFirst).hasRowVal k v ∧
        (c.moveRow oldSlice newSlice k v deleteFirst).sliceState newSlice k = some v) ∧
    (oldSlice ∈ c.activeSlices →
      newSlice ∈ c.activeSlices →
      c.moveRow oldSlice newSlice k v true = c.moveRow oldSlice newSlice k v false ∧
        ∀ deleteFirst,
          (c.moveRow oldSlice newSlice k v deleteFirst).hasRowVal k v ∧
            (c.moveRow oldSlice newSlice k v deleteFirst).sliceState newSlice k = some v ∧
            (c.moveRow oldSlice newSlice k v deleteFirst).sliceState oldSlice k = none) := by
  have hcomm := moveRow_order_independent c oldSlice newSlice k v hne
  refine ⟨?_, ?_, ?_⟩
  · intro deleteFirst hold hnotnew hnoOther hhas
    have hhas' : (c.moveRow oldSlice newSlice k v true).hasRow k := by
      cases deleteFirst
      · rwa [hcomm]
      · exact hhas
    rcases hhas' with ⟨s, hs, hsome⟩
    simp only [MultiSliceClient.moveRow, MultiSliceClient.applySliceOp, ↓reduceIte, hold,
      hnotnew] at hs hsome
    by_cases hsOld : s = oldSlice
    · subst hsOld
      simp [applyOp] at hsome
    · simp only [hsOld, ↓reduceIte] at hsome
      rw [hnoOther s hs hsOld] at hsome
      exact Bool.false_ne_true hsome
  · intro deleteFirst hnew hnotold
    have hval : (c.moveRow oldSlice newSlice k v true).sliceState newSlice k = some v := by
      simp [MultiSliceClient.moveRow, MultiSliceClient.applySliceOp, hnew, hnotold, applyOp]
    have hact : newSlice ∈ (c.moveRow oldSlice newSlice k v true).activeSlices := by
      simp [MultiSliceClient.moveRow, MultiSliceClient.applySliceOp, hnew, hnotold]
    cases deleteFirst
    · rw [← hcomm]
      exact ⟨⟨newSlice, hact, hval⟩, hval⟩
    · exact ⟨⟨newSlice, hact, hval⟩, hval⟩
  · intro hold hnew
    refine ⟨hcomm, ?_⟩
    intro deleteFirst
    have hnewVal : (c.moveRow oldSlice newSlice k v true).sliceState newSlice k = some v := by
      simp [MultiSliceClient.moveRow, MultiSliceClient.applySliceOp, hold, hnew, applyOp]
    have holdVal : (c.moveRow oldSlice newSlice k v true).sliceState oldSlice k = none := by
      simp [MultiSliceClient.moveRow, MultiSliceClient.applySliceOp, hold, hnew, hne, applyOp]
    have hact : newSlice ∈ (c.moveRow oldSlice newSlice k v true).activeSlices := by
      simp [MultiSliceClient.moveRow, MultiSliceClient.applySliceOp, hold, hnew]
    cases deleteFirst
    · rw [← hcomm]
      exact ⟨⟨newSlice, hact, hnewVal⟩, hnewVal, holdVal⟩
    · exact ⟨⟨newSlice, hact, hnewVal⟩, hnewVal, holdVal⟩

/-! ### Invariant 7: Slice revocation & offline reconnect authorization safety -/

/-- Revoking `target` guarantees `target` is no longer active and has no remaining state,
    and a row `k` remains visible on the client iff some *other* active slice still holds it. -/
theorem slice_revocation_clean (c : MultiSliceClient) (target : SliceId) (k : RowKey) :
    (c.revokeSlice target).hasRow k ↔
      ∃ s ∈ c.activeSlices, s ≠ target ∧ (c.sliceState s k).isSome := by
  constructor
  · intro ⟨s, hs, hsome⟩
    simp only [MultiSliceClient.revokeSlice, List.mem_filter, bne_iff_ne, ne_eq] at hs hsome
    obtain ⟨hmem, hne⟩ := hs
    simp only [hne, ↓reduceIte] at hsome
    exact ⟨s, hmem, hne, hsome⟩
  · intro ⟨s, hmem, hne, hsome⟩
    refine ⟨s, ?_, ?_⟩
    · simp [MultiSliceClient.revokeSlice, hmem, hne]
    · simp [MultiSliceClient.revokeSlice, hne, hsome]

/-- Revocation + cache invalidation + offline reconnect safety: after `revokeAndInvalidate subj slice`
    (setting policy to `false` and clearing the auth cache for `slice`), reconnecting authorizes
    `slice` as `false`, removes `slice` from `activeSlices`, wipes all cached offline state for
    `slice`, and leaves zero stale rows from `slice` (any remaining visible row must come from
    another still-authorized active slice). -/
theorem revocation_invalidates_cache_and_prevents_stale_access
    (auth : AuthState) (c : MultiSliceClient) (subj : Subject) (slice : SliceId) :
    let auth' := auth.revokeAndInvalidate subj slice
    let c' := c.reconnectWithAuth auth' subj
    auth'.cache subj slice = none ∧
      auth'.checkAuth subj slice = false ∧
      slice ∉ c'.activeSlices ∧
      c'.sliceState slice = emptyState ∧
      (∀ k, c'.hasRow k →
        ∃ s ∈ c.activeSlices, s ≠ slice ∧ auth'.checkAuth subj s = true ∧ (c.sliceState s k).isSome) ∧
      (∀ k, (∀ s ∈ c.activeSlices, s ≠ slice → c.sliceState s k = none) → ¬ c'.hasRow k) := by
  have hcache : (auth.revokeAndInvalidate subj slice).cache subj slice = none := by
    simp [AuthState.revokeAndInvalidate, AuthCache.invalidateSlice]
  have hcheck : (auth.revokeAndInvalidate subj slice).checkAuth subj slice = false := by
    simp [AuthState.checkAuth, AuthState.revokeAndInvalidate, AuthCache.invalidateSlice]
  have hnotmem : slice ∉ (c.reconnectWithAuth (auth.revokeAndInvalidate subj slice) subj).activeSlices := by
    simp [MultiSliceClient.reconnectWithAuth, hcheck]
  have hwiped : (c.reconnectWithAuth (auth.revokeAndInvalidate subj slice) subj).sliceState slice = emptyState := by
    simp [MultiSliceClient.reconnectWithAuth, hcheck]
  have hvis :
      ∀ k, (c.reconnectWithAuth (auth.revokeAndInvalidate subj slice) subj).hasRow k →
        ∃ s ∈ c.activeSlices,
          s ≠ slice ∧
          (auth.revokeAndInvalidate subj slice).checkAuth subj s = true ∧
          (c.sliceState s k).isSome := by
    intro k ⟨s, hs, hsome⟩
    simp only [MultiSliceClient.reconnectWithAuth, List.mem_filter] at hs hsome
    obtain ⟨hmem, hallow⟩ := hs
    have hne : s ≠ slice := by
      intro heq
      subst heq
      rw [hcheck] at hallow
      exact Bool.false_ne_true hallow
    simp only [hallow, ↓reduceIte] at hsome
    exact ⟨s, hmem, hne, hallow, hsome⟩
  refine ⟨hcache, hcheck, hnotmem, hwiped, hvis, ?_⟩
  intro k hexcl hhas
  rcases hvis k hhas with ⟨s, hmem, hne, _, hsome⟩
  rw [hexcl s hmem hne] at hsome
  exact Bool.false_ne_true hsome

end WarpSync
