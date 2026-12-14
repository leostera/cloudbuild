/-
  CloudBuild Formal Proofs (Lean 4.36.0)
  Machine-checked unbounded theorems (zero `sorry`, zero external dependencies) for:
    1. Load-first mesh routing (`mesh-router.ts` & `local_mesh.rs`):
       - Warm-workspace saturation gating (`load / cores > 0.80 => warmBonus = 0`)
       - Soft overload exclusion (`load / cores > 1.25`) for arbitrary fleet size & scoring
       - Fallback liveness when all eligible peers are overloaded
       - Direct LAN probe-bypass impossibility & `avoid_node` / `selfId` exclusion safety
    2. RBE Tiered CAS resilience (`crates/cloudbuild-rbe/src/cas.rs`):
       - No false `NotFound` (`MISSING`) under arbitrary tier failures or cooldowns
       - `ByteStream.Write` local durability soundness (`contains_cas_local`)
       - Circuit breaker failure-streak bound (`fail_streak < threshold`)
-/

namespace CloudBuild

--------------------------------------------------------------------------------
-- Part 1: Load-First Mesh Routing (Unbounded over fleet size, cores, and load)
--------------------------------------------------------------------------------

structure Peer where
  id : String
  online : Bool
  cores : Nat
  load : Nat           -- scaled integer load (e.g. load_avg_1m * 100)
  coresScale : Nat     -- matching scale (e.g. cores * 100, >= 1)
  activeJobs : Nat
  maxConcurrency : Nat
  freeRam : Nat
  totalRam : Nat
  warm : Bool
  direct : Bool
  deriving Repr, DecidableEq

/-- `load / cores > 1.25` without floating-point rounding error: `4 * load > 5 * coresScale`. -/
def isOverloaded (p : Peer) : Bool :=
  decide (4 * p.load > 5 * p.coresScale)

/-- `load / cores <= 0.80` without floating-point rounding error: `5 * load <= 4 * coresScale`. -/
def withinWarmBudget (p : Peer) : Bool :=
  decide (5 * p.load ≤ 4 * p.coresScale)

/-- Warm workspace bonus (0 when saturated above 80% CPU load). -/
def warmBonus (p : Peer) : Nat :=
  if withinWarmBudget p && p.warm then 15 else 0

def isEligible (p : Peer) : Bool :=
  p.online && decide (p.activeJobs < p.maxConcurrency)

def isHealthyEligible (p : Peer) : Bool :=
  isEligible p && !isOverloaded p

/-- Exact two-tier candidate pool mirroring `routeBuild` (`mesh-router.ts`) and
    `select_direct_peer_with_inflight` (`local_mesh.rs`). -/
def candidatePool (peers : List Peer) : List Peer :=
  if ((peers.filter isEligible).filter (fun p => !isOverloaded p)).isEmpty then
    peers.filter isEligible
  else
    (peers.filter isEligible).filter (fun p => !isOverloaded p)

/-- Pick the highest-scoring peer from a non-empty list according to any scoring function `score`. -/
def pickBest (score : Peer → Int) : List Peer → Option Peer
  | [] => none
  | p :: ps =>
    some <| ps.foldl (fun best cur => if score cur > score best then cur else best) p

def routeSelect (score : Peer → Int) (peers : List Peer) : Option Peer :=
  pickBest score (candidatePool peers)

/-- Helper: `foldl` choosing between `best` and `cur` always returns an element of `init :: xs`. -/
private theorem foldl_best_mem (score : Peer → Int) :
    ∀ (xs : List Peer) (init : Peer),
      (xs.foldl (fun best cur => if score cur > score best then cur else best) init) ∈ init :: xs
  | [], init => by simp
  | x :: xs, init => by
    simp only [List.foldl]
    split
    · have ih := foldl_best_mem score xs x
      exact List.mem_cons_of_mem init ih
    · have ih := foldl_best_mem score xs init
      cases List.mem_cons.mp ih with
      | inl h => rw [h]; exact List.mem_cons_self
      | inr h => exact List.mem_cons_of_mem init (List.mem_cons_of_mem x h)

private theorem pickBest_mem (score : Peer → Int) {xs : List Peer} {p : Peer}
    (h : pickBest score xs = some p) : p ∈ xs := by
  cases xs with
  | nil => simp [pickBest] at h
  | cons hd tl =>
    simp [pickBest] at h
    subst h
    exact foldl_best_mem score tl hd

private theorem pickBest_ne_none (score : Peer → Int) {xs : List Peer}
    (hne : xs ≠ []) : pickBest score xs ≠ none := by
  cases xs with
  | nil => contradiction
  | cons hd tl => simp [pickBest]

/-- Theorem 1: Warm workspace bonus is ALWAYS 0 whenever CPU load exceeds 80% of cores. -/
theorem warm_bonus_zero_above_80_pct (p : Peer) (hsat : 5 * p.load > 4 * p.coresScale) :
    warmBonus p = 0 := by
  have hnot : ¬ (5 * p.load ≤ 4 * p.coresScale) := Nat.not_le_of_gt hsat
  simp [warmBonus, withinWarmBudget, hnot]

/-- Theorem 2 (Core Overload-Avoidance Safety):
    For ANY fleet `peers` and ANY scoring function `score`, if at least one healthy eligible peer
    exists, `routeSelect` ALWAYS picks an eligible, NON-overloaded peer. -/
theorem route_never_picks_overloaded_when_healthy_exists
    (score : Peer → Int) (peers : List Peer)
    (hHealthy : ∃ h ∈ peers, isHealthyEligible h = true) :
    ∃ best, routeSelect score peers = some best ∧
      isEligible best = true ∧ isOverloaded best = false := by
  rcases hHealthy with ⟨h, hmem, hok⟩
  have hElig : isEligible h = true := by
    simp [isHealthyEligible] at hok; exact hok.1
  have hNotOver : isOverloaded h = false := by
    simp [isHealthyEligible] at hok; exact hok.2
  have hInHealthy : h ∈ (peers.filter isEligible).filter (fun p => !isOverloaded p) := by
    simp [List.mem_filter, hmem, hElig, hNotOver]
  have hHealthyNe : (peers.filter isEligible).filter (fun p => !isOverloaded p) ≠ [] := by
    intro hNil; simp [hNil] at hInHealthy
  have hEmptyFalse : ((peers.filter isEligible).filter (fun p => !isOverloaded p)).isEmpty = false := by
    cases hlist : (peers.filter isEligible).filter (fun p => !isOverloaded p) with
    | nil => exact absurd hlist hHealthyNe
    | cons _ _ => rfl
  have hPool : candidatePool peers = (peers.filter isEligible).filter (fun p => !isOverloaded p) := by
    unfold candidatePool
    rw [hEmptyFalse]
    rfl
  have hPoolNe : candidatePool peers ≠ [] := by
    rw [hPool]; exact hHealthyNe
  have hNeNone := pickBest_ne_none score hPoolNe
  cases hPick : routeSelect score peers with
  | none => exact absurd hPick hNeNone
  | some best =>
    have hMemPool : best ∈ candidatePool peers := pickBest_mem score hPick
    rw [hPool] at hMemPool
    have h1 := List.mem_filter.mp hMemPool
    have h2 := List.mem_filter.mp h1.1
    refine ⟨best, rfl, h2.2, ?_⟩
    simpa using h1.2

/-- Theorem 3 (Fallback Liveness):
    For ANY fleet `peers` and ANY scoring function `score`, if at least one eligible peer exists
    (even when ALL peers are overloaded), `routeSelect` always succeeds and returns an eligible peer. -/
theorem route_always_succeeds_when_eligible_nonempty
    (score : Peer → Int) (peers : List Peer)
    (hEligExists : ∃ e ∈ peers, isEligible e = true) :
    ∃ best, routeSelect score peers = some best ∧ isEligible best = true := by
  rcases hEligExists with ⟨e, hmem, helig⟩
  have hInElig : e ∈ peers.filter isEligible := List.mem_filter.mpr ⟨hmem, helig⟩
  have hPoolSub : ∀ x ∈ candidatePool peers, isEligible x = true := by
    intro x hx
    unfold candidatePool at hx
    split at hx
    · exact (List.mem_filter.mp hx).2
    · exact (List.mem_filter.mp (List.mem_filter.mp hx).1).2
  have hPoolNe : candidatePool peers ≠ [] := by
    unfold candidatePool
    split
    · intro hNil; simp [hNil] at hInElig
    · rename_i hNotEmpty
      intro hNil
      rw [hNil] at hNotEmpty
      simp at hNotEmpty
  have hNeNone := pickBest_ne_none score hPoolNe
  cases hPick : routeSelect score peers with
  | none => exact absurd hPick hNeNone
  | some best =>
    have hMem := pickBest_mem score hPick
    exact ⟨best, rfl, hPoolSub best hMem⟩

/-- Direct LAN router guard mirroring `select_direct_peer_with_inflight` (`local_mesh.rs`):
    - Yields to Hub (`none`) whenever dynamic capability probes are non-empty.
    - Excludes non-direct peers, `selfId`, and `avoidId` when not explicitly pinned. -/
def localDirectPred (selfId avoidId : Option String) (p : Peer) : Bool :=
  p.direct &&
  (match selfId with | some s => p.id != s | none => true) &&
  (match avoidId with | some a => p.id != a | none => true)

def localDirectSelect (score : Peer → Int) (hasProbes : Bool)
    (selfId avoidId : Option String) (peers : List Peer) : Option Peer :=
  if hasProbes then
    none
  else
    routeSelect score (peers.filter (localDirectPred selfId avoidId))

/-- Theorem 4a (Dynamic Probe Non-Bypass):
    When dynamic probes are present, direct LAN routing ALWAYS yields to Hub (`none`). -/
theorem local_direct_never_bypasses_probes
    (score : Peer → Int) (selfId avoidId : Option String) (peers : List Peer) :
    localDirectSelect score true selfId avoidId peers = none := by
  rfl

/-- Theorem 4b (`direct`, `selfId`, and `avoidId` Safety):
    Whenever direct LAN routing selects `best`, `best` is LAN-direct, never equals `selfId`,
    and never equals `avoidId`. -/
theorem local_direct_respects_self_and_avoid
    (score : Peer → Int) (selfId avoidId : Option String) (peers : List Peer) {best : Peer}
    (h : localDirectSelect score false selfId avoidId peers = some best) :
    best.direct = true ∧
    (∀ s, selfId = some s → best.id ≠ s) ∧
    (∀ a, avoidId = some a → best.id ≠ a) := by
  simp only [localDirectSelect, Bool.false_eq_true, ↓reduceIte, routeSelect] at h
  have hMemPool := pickBest_mem score h
  have hInFiltered : best ∈ peers.filter (localDirectPred selfId avoidId) := by
    unfold candidatePool at hMemPool
    split at hMemPool
    · exact (List.mem_filter.mp hMemPool).1
    · exact (List.mem_filter.mp (List.mem_filter.mp hMemPool).1).1
  have hPred : localDirectPred selfId avoidId best = true := (List.mem_filter.mp hInFiltered).2
  unfold localDirectPred at hPred
  simp only [Bool.and_eq_true] at hPred
  rcases hPred with ⟨⟨hDirect, hSelf⟩, hAvoid⟩
  refine ⟨hDirect, ?_, ?_⟩
  · intro s hs; subst hs; simpa using hSelf
  · intro a ha; subst ha; simpa using hAvoid

--------------------------------------------------------------------------------
-- Part 2: RBE Tiered CAS Resilience (`crates/cloudbuild-rbe/src/cas.rs`)
--------------------------------------------------------------------------------

inductive TierKind where
  | local
  | remote
  deriving Repr, DecidableEq

inductive TierResult where
  | found
  | corrupt
  | notFound
  | transientErr
  | coolingDown
  deriving Repr, DecidableEq

structure TierProbe where
  kind : TierKind
  outcome : TierResult
  deriving Repr, DecidableEq

inductive CasGetOutcome where
  | found
  | notFound
  | transientErr
  deriving Repr, DecidableEq

/-- Exact waterfall semantics of `TieredCasStore::get_cas`:
    walks tiers in order; corrupted blobs are rejected (never served!), increment the tier's
    failure streak, mark remote error, and continue the waterfall to later tiers! -/
def tieredGetLoop (sawRemoteErr : Bool) : List TierProbe → CasGetOutcome
  | [] => if sawRemoteErr then .transientErr else .notFound
  | t :: rest =>
    match t.outcome with
    | .found => .found
    | .notFound => tieredGetLoop sawRemoteErr rest
    | .corrupt =>
      let err' := sawRemoteErr || (t.kind == .remote)
      tieredGetLoop err' rest
    | .transientErr =>
      let err' := sawRemoteErr || (t.kind == .remote)
      tieredGetLoop err' rest
    | .coolingDown =>
      let err' := sawRemoteErr || (t.kind == .remote)
      tieredGetLoop err' rest

def tieredGet (tiers : List TierProbe) : CasGetOutcome :=
  tieredGetLoop false tiers

private theorem tieredGetLoop_true_never_notFound :
    ∀ (tiers : List TierProbe), tieredGetLoop true tiers ≠ .notFound
  | [] => by simp [tieredGetLoop]
  | t :: rest => by
    cases ho : t.outcome <;> simp [tieredGetLoop, ho]
    · exact tieredGetLoop_true_never_notFound rest
    · exact tieredGetLoop_true_never_notFound rest
    · exact tieredGetLoop_true_never_notFound rest
    · exact tieredGetLoop_true_never_notFound rest

/-- Theorem 5 (No False `MISSING` Across Arbitrary Tier Waterfalls):
    For ANY list of cache tiers `tiers`, if ANY remote tier fails (`transientErr`), returns
    corrupted bytes (`corrupt`), or is in `coolingDown`, `tieredGet tiers` NEVER returns
    `.notFound` (it can only return `.found` from another healthy tier or `.transientErr`). -/
theorem tiered_get_never_false_missing (tiers : List TierProbe)
    (hRemoteFault : ∃ t ∈ tiers, t.kind = .remote ∧
      (t.outcome = .transientErr ∨ t.outcome = .coolingDown ∨ t.outcome = .corrupt)) :
    tieredGet tiers ≠ .notFound := by
  unfold tieredGet
  induction tiers with
  | nil =>
    rcases hRemoteFault with ⟨_, hmem, _⟩
    cases hmem
  | cons hd tl ih =>
    rcases hRemoteFault with ⟨t, hmem, hkind, hout⟩
    cases List.mem_cons.mp hmem with
    | inl hEq =>
      subst hEq
      rcases hout with hErr | hCool | hCorrupt
      · simp [tieredGetLoop, hErr, hkind]
        exact tieredGetLoop_true_never_notFound tl
      · simp [tieredGetLoop, hCool, hkind]
        exact tieredGetLoop_true_never_notFound tl
      · simp [tieredGetLoop, hCorrupt, hkind]
        exact tieredGetLoop_true_never_notFound tl
    | inr hInTl =>
      cases hHd : hd.outcome <;> simp [tieredGetLoop, hHd]
      · cases hK : hd.kind
        · change tieredGetLoop false tl ≠ .notFound; exact ih ⟨t, hInTl, hkind, hout⟩
        · change tieredGetLoop true tl ≠ .notFound; exact tieredGetLoop_true_never_notFound tl
      · exact ih ⟨t, hInTl, hkind, hout⟩
      · cases hK : hd.kind
        · change tieredGetLoop false tl ≠ .notFound; exact ih ⟨t, hInTl, hkind, hout⟩
        · change tieredGetLoop true tl ≠ .notFound; exact tieredGetLoop_true_never_notFound tl
      · cases hK : hd.kind
        · change tieredGetLoop false tl ≠ .notFound; exact ih ⟨t, hInTl, hkind, hout⟩
        · change tieredGetLoop true tl ≠ .notFound; exact tieredGetLoop_true_never_notFound tl

/-- Theorem 8 (Corrupt-Tier Survival / Waterfall Recovery):
    If an earlier tier (e.g. L1 disk or L2 LAN peer) returns `.corrupt` while a later tier
    (e.g. L3 R2) holds `.found`, `tieredGet` ALWAYS recovers and returns `.found`! -/
theorem tiered_get_recovers_past_corrupt_tiers (prefixTiers suffixTiers : List TierProbe)
    (hNoEarlyHit : ∀ t ∈ prefixTiers, t.outcome ≠ .found) :
    ∀ b, tieredGetLoop b (prefixTiers ++ ⟨.remote, .found⟩ :: suffixTiers) = .found := by
  induction prefixTiers with
  | nil =>
    intro b
    simp [tieredGetLoop]
  | cons hd tl ih =>
    intro b
    have hNotFound : hd.outcome ≠ .found := hNoEarlyHit hd List.mem_cons_self
    have hTl : ∀ t ∈ tl, t.outcome ≠ .found := fun t ht =>
      hNoEarlyHit t (List.mem_cons_of_mem hd ht)
    cases hHd : hd.outcome
    · exact absurd hHd hNotFound
    · simp [tieredGetLoop, hHd]; exact ih hTl _
    · simp [tieredGetLoop, hHd]; exact ih hTl _
    · simp [tieredGetLoop, hHd]; exact ih hTl _
    · simp [tieredGetLoop, hHd]; exact ih hTl _

/-- `ByteStream.Write` short-circuit predicate (`contains_cas_local`) vs post-write L1 state. -/
def shouldSkipByteStreamWrite (l1Has : Bool) (_remoteKnownPresent : Bool) : Bool :=
  l1Has

def l1AfterByteStreamWrite (l1Has : Bool) (remoteKnownPresent : Bool) : Bool :=
  if shouldSkipByteStreamWrite l1Has remoteKnownPresent then l1Has else true

/-- Theorem 6 (`ByteStream.Write` Local Durability Soundness):
    Regardless of stale remote `known_present`, after `ByteStream.Write`, L1 ALWAYS holds the blob. -/
theorem bytestream_write_always_populates_l1 (l1Has remoteKnownPresent : Bool) :
    l1AfterByteStreamWrite l1Has remoteKnownPresent = true := by
  cases l1Has <;> simp [l1AfterByteStreamWrite, shouldSkipByteStreamWrite]

/-- Theorem 7 (Circuit Breaker Streak Bound):
    For any `threshold >= 1`, recording a failure (`recordFailure`) preserves `streak < threshold`. -/
def recordFailure (threshold streak : Nat) : Nat × Bool :=
  if streak + 1 ≥ threshold then (0, true) else (streak + 1, false)

theorem recordFailure_preserves_bound (threshold streak : Nat) (hT : threshold ≥ 1) :
    (recordFailure threshold streak).1 < threshold := by
  unfold recordFailure
  split <;> omega

end CloudBuild
