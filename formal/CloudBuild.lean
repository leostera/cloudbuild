/-
  CloudBuild Mechanized Formal Proofs (Lean 4.36.0)
  Zero `sorry`, zero warnings, zero external dependencies.

  Machine-checked unbounded theorems covering every core distributed algorithm in `cloudbuild`:
    1. Load-First Mesh Routing & Burst Spreading (`mesh-router.ts` & `local_mesh.rs`):
       - Warm-workspace saturation gating (`load / cores > 0.80 => warmBonus = 0`)
       - Soft overload exclusion (`load / cores > 1.25`) for arbitrary fleet size & scoring
       - Fallback liveness when all eligible peers are overloaded
       - Direct LAN probe-bypass impossibility & `selfId`/`avoidId` safety
       - Global score optimality (`routeSelect` picks a true maximum in `candidatePool`)
       - Piecewise `cpuScore` antitonicity (no score inversion across the `1.0x` kink or clamp)
       - Burst-spreading strict monotonicity (adding a pending job strictly decreases score)
       - Permutation / list-order independence under deterministic `(score, id)` tie-breaking
       - Necessity of the two-tier overload filter (explicit machine-checked witness)
    2. RBE Tiered CAS Waterfall & Circuit Breaker (`crates/cloudbuild-rbe/src/cas.rs`):
       - No false `NotFound` (`MISSING`) under arbitrary tier faults/cooldowns/corruptions
       - Corrupt-tier waterfall survival & recovery from later healthy tiers
       - `ByteStream.Write` local durability soundness (`contains_cas_local`)
       - Circuit breaker failure-streak bound (`fail_streak < threshold`)
    3. Relay Loop Prevention & Termination (`crates/cloudbuild/src/relay.rs`):
       - Cycle-freedom (no node ever visited twice) & strict hop-budget bound
    4. Dynamic Capability Probes (`workers/cloudbuild-worker/src/mesh-hub.ts`):
       - Shell-probe prerequisite gating (`shell:*` tag required)
       - Reconnect cache invalidation (zero stale positive entries across reconnect)
    5. VFS & Disk CAS Retention / Eviction (`crates/cloudbuild-vfs`, `DiskCasStore`):
       - Publish-before-manifest completeness (every referenced blob is live in R2)
       - LRU eviction safety (never evicts pinned or hot `< 120s` blobs)
-/

namespace CloudBuild

--------------------------------------------------------------------------------
-- Part 1: Load-First Mesh Routing, Scoring Math & Burst Spreading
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

/-- Exact piecewise integer CPU score matching `mesh-router.ts` & `local_mesh.rs`
    (scaled by `coresScale` to avoid division rounding):
      - `load <= coresScale`: `+45 * (coresScale - load)`  (>= 0)
      - `load >  coresScale`: `-40 * min(load - coresScale, 3 * coresScale)`  (< 0) -/
def cpuScoreScaled (load coresScale : Nat) : Int :=
  if load ≤ coresScale then
    45 * ((coresScale - load : Nat) : Int)
  else
    -40 * ((Nat.min (load - coresScale) (3 * coresScale) : Nat) : Int)

/-- Exact slot headroom score (scaled by `maxConcurrency > 0`):
    `25 * (maxConcurrency - activeJobs)` (when `activeJobs <= maxConcurrency`). -/
def slotScoreScaled (activeJobs maxConcurrency : Nat) : Int :=
  25 * ((maxConcurrency - activeJobs : Nat) : Int)

/-- Exact combined score on a uniform-scale peer (scaled by `coresScale = maxConcurrency` units,
    preserving exact relative ordering of `cpuScore + slotScore + memScore + warmBonus`). -/
def peerScore (p : Peer) : Int :=
  cpuScoreScaled p.load p.coresScale
  + slotScoreScaled p.activeJobs p.maxConcurrency
  + ((15 * p.freeRam : Nat) : Int)
  + ((warmBonus p * p.coresScale : Nat) : Int)

/-- Exact two-tier candidate pool mirroring `routeBuild` (`mesh-router.ts`) and
    `select_direct_peer_with_inflight` (`local_mesh.rs`). -/
def candidatePool (peers : List Peer) : List Peer :=
  if ((peers.filter isEligible).filter (fun p => !isOverloaded p)).isEmpty then
    peers.filter isEligible
  else
    (peers.filter isEligible).filter (fun p => !isOverloaded p)

/-- Pick a highest-scoring peer from a non-empty list. -/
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
    · exact List.mem_cons_of_mem init (foldl_best_mem score xs x)
    · cases List.mem_cons.mp (foldl_best_mem score xs init) with
      | inl h => rw [h]; exact List.mem_cons_self
      | inr h => exact List.mem_cons_of_mem init (List.mem_cons_of_mem x h)

/-- Helper: `foldl` choosing the higher score beats `init` and every element of `xs`. -/
private theorem foldl_best_ge (score : Peer → Int) :
    ∀ (xs : List Peer) (init : Peer),
      score init ≤ score (xs.foldl (fun best cur => if score cur > score best then cur else best) init) ∧
      ∀ q ∈ xs, score q ≤ score (xs.foldl (fun best cur => if score cur > score best then cur else best) init)
  | [], init => ⟨Int.le_refl _, fun _ h => by cases h⟩
  | x :: xs, init => by
    simp only [List.foldl]
    split
    · rename_i hgt
      have ⟨hinit', hrest⟩ := foldl_best_ge score xs x
      refine ⟨Int.le_trans (Int.le_of_lt hgt) hinit', ?_⟩
      intro q hq
      cases List.mem_cons.mp hq with
      | inl heq => subst heq; exact hinit'
      | inr hin => exact hrest q hin
    · rename_i hnotgt
      have hle : score x ≤ score init := Int.not_lt.mp hnotgt
      have ⟨hinit', hrest⟩ := foldl_best_ge score xs init
      refine ⟨hinit', ?_⟩
      intro q hq
      cases List.mem_cons.mp hq with
      | inl heq => subst heq; exact Int.le_trans hle hinit'
      | inr hin => exact hrest q hin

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

/-- Theorem 4 (Global Score Optimality):
    If `routeSelect score peers = some best`, then `best` achieves the global maximum score
    across EVERY peer in `candidatePool peers`! -/
theorem routeSelect_is_optimal (score : Peer → Int) (peers : List Peer) {best : Peer}
    (h : routeSelect score peers = some best) :
    ∀ q ∈ candidatePool peers, score q ≤ score best := by
  unfold routeSelect at h
  cases hPool : candidatePool peers with
  | nil => simp [hPool, pickBest] at h
  | cons hd tl =>
    simp [hPool, pickBest] at h
    subst h
    have ⟨hhd, htl⟩ := foldl_best_ge score tl hd
    intro q hq
    cases List.mem_cons.mp hq with
    | inl heq => subst heq; exact hhd
    | inr hin => exact htl q hin

/-- Theorem 5 (`cpuScoreScaled` Antitonicity / No Score Inversion Across `1.0x` Kink):
    For ALL `l1 ≤ l2` and ALL `coresScale`, `cpuScoreScaled l2 coresScale ≤ cpuScoreScaled l1 coresScale`.
    Higher CPU load NEVER earns a higher CPU score, including across the `1.0x` boundary and clamp! -/
theorem cpuScore_antitone_in_load (l1 l2 coresScale : Nat) (hle : l1 ≤ l2) :
    cpuScoreScaled l2 coresScale ≤ cpuScoreScaled l1 coresScale := by
  unfold cpuScoreScaled
  split
  · split
    · omega
    · omega
  · split
    · simp only [Nat.min_def]; split <;> omega
    · simp only [Nat.min_def]; split <;> split <;> omega

/-- Theorem 6 (`warmBonus` Antitonicity in Load):
    Increasing load NEVER increases `warmBonus`. -/
theorem warmBonus_antitone_in_load (p q : Peer)
    (hsame : q.coresScale = p.coresScale ∧ q.warm = p.warm)
    (hle : p.load ≤ q.load) :
    warmBonus q ≤ warmBonus p := by
  rcases hsame with ⟨hc, hw⟩
  unfold warmBonus withinWarmBudget
  rw [hc, hw]
  by_cases h1 : 5 * q.load ≤ 4 * p.coresScale
  · have h2 : 5 * p.load ≤ 4 * p.coresScale := by omega
    simp [h1, h2]
  · simp [h1]

/-- Record a pending burst dispatch on peer `p` (matching `local_mesh.rs`: `activeJobs + 1`, `load + delta`). -/
def addPendingDispatch (p : Peer) (loadDelta : Nat) : Peer :=
  { p with activeJobs := p.activeJobs + 1, load := p.load + loadDelta }

/-- Theorem 7 (Burst-Spreading Strict Monotonicity):
    Dispatching a job to any eligible peer (`activeJobs < maxConcurrency`) STRICTLY lowers its
    `peerScore` (`peerScore (addPendingDispatch p d) < peerScore p`).
    Corollary: given two identical idle peers, a 2-job burst MUST spread 1+1 instead of 2+0! -/
theorem burst_dispatch_strictly_lowers_score (p : Peer) (loadDelta : Nat)
    (hSlot : p.activeJobs < p.maxConcurrency) :
    peerScore (addPendingDispatch p loadDelta) < peerScore p := by
  have hCpu : cpuScoreScaled (p.load + loadDelta) p.coresScale ≤ cpuScoreScaled p.load p.coresScale :=
    cpuScore_antitone_in_load p.load (p.load + loadDelta) p.coresScale (Nat.le_add_right _ _)
  have hWarm : warmBonus (addPendingDispatch p loadDelta) ≤ warmBonus p :=
    warmBonus_antitone_in_load p (addPendingDispatch p loadDelta) ⟨rfl, rfl⟩ (Nat.le_add_right _ _)
  have hWarmScaled : warmBonus (addPendingDispatch p loadDelta) * p.coresScale ≤ warmBonus p * p.coresScale :=
    Nat.mul_le_mul_right p.coresScale hWarm
  have hSlotStrict : slotScoreScaled (p.activeJobs + 1) p.maxConcurrency < slotScoreScaled p.activeJobs p.maxConcurrency := by
    unfold slotScoreScaled
    omega
  change cpuScoreScaled (p.load + loadDelta) p.coresScale
    + slotScoreScaled (p.activeJobs + 1) p.maxConcurrency
    + ((15 * p.freeRam : Nat) : Int)
    + ((warmBonus (addPendingDispatch p loadDelta) * p.coresScale : Nat) : Int)
    < cpuScoreScaled p.load p.coresScale
    + slotScoreScaled p.activeJobs p.maxConcurrency
    + ((15 * p.freeRam : Nat) : Int)
    + ((warmBonus p * p.coresScale : Nat) : Int)
  omega

/-- Deterministic total comparison mirroring `mesh-router.ts` (`score` desc, `node_id` asc). -/
def betterPeer (score : Peer → Int) (a b : Peer) : Bool :=
  decide (score a > score b ∨ (score a = score b ∧ a.id < b.id))

def pickBestDet (score : Peer → Int) : List Peer → Option Peer
  | [] => none
  | p :: ps =>
    some <| ps.foldl (fun best cur => if betterPeer score cur best then cur else best) p

/-- Strict total order relation corresponding to `betterPeer`. -/
def PeerBeats (score : Peer → Int) (a b : Peer) : Prop :=
  score a > score b ∨ (score a = score b ∧ a.id < b.id)

private theorem peerBeats_trans (score : Peer → Int) {a b c : Peer}
    (h1 : PeerBeats score a b) (h2 : PeerBeats score b c) : PeerBeats score a c := by
  rcases h1 with hgt1 | ⟨heq1, hid1⟩ <;> rcases h2 with hgt2 | ⟨heq2, hid2⟩
  · exact Or.inl (Int.lt_trans hgt2 hgt1)
  · exact Or.inl (heq2 ▸ hgt1)
  · exact Or.inl (heq1.symm ▸ hgt2)
  · exact Or.inr ⟨heq1.trans heq2, Std.lt_trans hid1 hid2⟩

private theorem peerBeats_asymm (score : Peer → Int) {a b : Peer}
    (h1 : PeerBeats score a b) (h2 : PeerBeats score b a) : False := by
  have h := peerBeats_trans score h1 h2
  rcases h with hgt | ⟨_, hid⟩
  · exact Int.lt_irrefl _ hgt
  · exact Std.lt_irrefl hid

private theorem peerBeats_trichotomy (score : Peer → Int) (a b : Peer) :
    PeerBeats score a b ∨ PeerBeats score b a ∨ (score a = score b ∧ a.id = b.id) := by
  by_cases hgt : score a > score b
  · exact Or.inl (Or.inl hgt)
  · by_cases hlt : score b > score a
    · exact Or.inr (Or.inl (Or.inl hlt))
    · have heq : score a = score b := by omega
      by_cases hid1 : a.id < b.id
      · exact Or.inl (Or.inr ⟨heq, hid1⟩)
      · by_cases hid2 : b.id < a.id
        · exact Or.inr (Or.inl (Or.inr ⟨heq.symm, hid2⟩))
        · have hidEq : a.id = b.id := by
            have h1 : b.id ≤ a.id := Std.not_lt.mp hid1
            have h2 : a.id ≤ b.id := Std.not_lt.mp hid2
            exact Std.le_antisymm h2 h1
          exact Or.inr (Or.inr ⟨heq, hidEq⟩)

private theorem foldl_det_mem (score : Peer → Int) :
    ∀ (xs : List Peer) (init : Peer),
      (xs.foldl (fun best cur => if betterPeer score cur best then cur else best) init) ∈ init :: xs
  | [], init => by simp
  | x :: xs, init => by
    simp only [List.foldl]
    split
    · exact List.mem_cons_of_mem init (foldl_det_mem score xs x)
    · cases List.mem_cons.mp (foldl_det_mem score xs init) with
      | inl h => rw [h]; exact List.mem_cons_self
      | inr h => exact List.mem_cons_of_mem init (List.mem_cons_of_mem x h)

private theorem foldl_det_not_beaten (score : Peer → Int) :
    ∀ (xs : List Peer) (init : Peer),
      let w := xs.foldl (fun best cur => if betterPeer score cur best then cur else best) init
      (¬ PeerBeats score init w) ∧ ∀ q ∈ xs, ¬ PeerBeats score q w
  | [], init =>
    ⟨fun h => peerBeats_asymm score h h, fun _ hmem => by cases hmem⟩
  | x :: xs, init => by
    simp only [List.foldl]
    split
    · rename_i hbt
      have hXbeatsInit : PeerBeats score x init := by
        simpa [betterPeer, PeerBeats] using hbt
      have ⟨hx, hrest⟩ := foldl_det_not_beaten score xs x
      refine ⟨?_, ?_⟩
      · intro hInitBeatsW
        exact hx (peerBeats_trans score hXbeatsInit hInitBeatsW)
      · intro q hq
        cases List.mem_cons.mp hq with
        | inl heq => subst heq; exact hx
        | inr hin => exact hrest q hin
    · rename_i hnotbt
      have hNotXbeatsInit : ¬ PeerBeats score x init := by
        simpa [betterPeer, PeerBeats] using hnotbt
      have ⟨hinit, hrest⟩ := foldl_det_not_beaten score xs init
      refine ⟨hinit, ?_⟩
      intro q hq
      cases List.mem_cons.mp hq with
      | inl heq =>
        subst heq
        intro hXbeatsW
        rcases peerBeats_trichotomy score q init with h1 | h2 | ⟨hs, hid⟩
        · exact hNotXbeatsInit h1
        · exact hinit (peerBeats_trans score h2 hXbeatsW)
        · -- q and init have identical score and id, so q beats w implies init beats w!
          rcases hXbeatsW with hgt | ⟨hseq, hideq⟩
          · exact hinit (Or.inl (hs ▸ hgt))
          · exact hinit (Or.inr ⟨hs.symm.trans hseq, hid ▸ hideq⟩)
      | inr hin => exact hrest q hin

/-- Theorem 8 (Permutation / List-Order Independence of Deterministic Routing):
    Given any two peer lists `xs` and `ys` containing the same peers (in ANY order!),
    `pickBestDet` selects the EXACT same `node_id` (and score) on both lists! -/
theorem pickBestDet_order_independent (score : Peer → Int) (xs ys : List Peer)
    (hSame : ∀ p, p ∈ xs ↔ p ∈ ys) {a b : Peer}
    (ha : pickBestDet score xs = some a) (hb : pickBestDet score ys = some b) :
    score a = score b ∧ a.id = b.id := by
  have haMem : a ∈ xs := by
    cases xs with
    | nil => simp [pickBestDet] at ha
    | cons hd tl => simp [pickBestDet] at ha; subst ha; exact foldl_det_mem score tl hd
  have hbMem : b ∈ ys := by
    cases ys with
    | nil => simp [pickBestDet] at hb
    | cons hd tl => simp [pickBestDet] at hb; subst hb; exact foldl_det_mem score tl hd
  have haMax : ∀ q ∈ xs, ¬ PeerBeats score q a := by
    cases xs with
    | nil => simp [pickBestDet] at ha
    | cons hd tl =>
      simp [pickBestDet] at ha; subst ha
      have ⟨h1, h2⟩ := foldl_det_not_beaten score tl hd
      intro q hq
      cases List.mem_cons.mp hq with
      | inl heq => subst heq; exact h1
      | inr hin => exact h2 q hin
  have hbMax : ∀ q ∈ ys, ¬ PeerBeats score q b := by
    cases ys with
    | nil => simp [pickBestDet] at hb
    | cons hd tl =>
      simp [pickBestDet] at hb; subst hb
      have ⟨h1, h2⟩ := foldl_det_not_beaten score tl hd
      intro q hq
      cases List.mem_cons.mp hq with
      | inl heq => subst heq; exact h1
      | inr hin => exact h2 q hin
  have hNotBbeatsA : ¬ PeerBeats score b a := haMax b ((hSame b).mpr hbMem)
  have hNotAbeatsB : ¬ PeerBeats score a b := hbMax a ((hSame a).mp haMem)
  rcases peerBeats_trichotomy score a b with h1 | h2 | heq
  · exact absurd h1 hNotAbeatsB
  · exact absurd h2 hNotBbeatsA
  · exact heq

/-- Theorem 9 (Necessity of Two-Tier Overload Filter — Explicit Witness):
    Without `candidatePool`'s healthy filter, a mildly overloaded peer (`1.375x`, 100% RAM, 0 jobs)
    strictly outscores a healthy peer (`1.0x`, 0% RAM, 1 job)! Proves why two-tier filtering is
    mathematically necessary in both `mesh-router.ts` and `local_mesh.rs`. -/
theorem two_tier_filter_strictly_necessary :
    ∃ overloaded healthy : Peer,
      isEligible overloaded = true ∧
      isOverloaded overloaded = true ∧
      isHealthyEligible healthy = true ∧
      peerScore overloaded > peerScore healthy := by
  let overloaded : Peer := {
    id := "overloaded", online := true, cores := 8, load := 11, coresScale := 8,
    activeJobs := 0, maxConcurrency := 2, freeRam := 8, totalRam := 8, warm := false, direct := true
  }
  let healthy : Peer := {
    id := "healthy", online := true, cores := 8, load := 8, coresScale := 8,
    activeJobs := 1, maxConcurrency := 2, freeRam := 0, totalRam := 8, warm := false, direct := true
  }
  exact ⟨overloaded, healthy, by decide, by decide, by decide, by decide⟩

/-- Direct LAN router guard mirroring `select_direct_peer_with_inflight` (`local_mesh.rs`). -/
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

/-- Theorem 10a (Dynamic Probe Non-Bypass):
    When dynamic probes are present, direct LAN routing ALWAYS yields to Hub (`none`). -/
theorem local_direct_never_bypasses_probes
    (score : Peer → Int) (selfId avoidId : Option String) (peers : List Peer) :
    localDirectSelect score true selfId avoidId peers = none := by
  rfl

/-- Theorem 10b (`direct`, `selfId`, and `avoidId` Safety):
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
-- Part 2: RBE Tiered CAS Waterfall & Circuit Breaker (`crates/cloudbuild-rbe/src/cas.rs`)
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

/-- Theorem 11 (No False `MISSING` Across Arbitrary Tier Waterfalls):
    If ANY remote tier fails, returns corrupted bytes, or is in cooldown,
    `tieredGet` NEVER returns `.notFound`. -/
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

/-- Theorem 12 (Corrupt-Tier Waterfall Survival & Recovery):
    If any prefix of tiers misses, fails, or returns `.corrupt` while a later tier holds `.found`,
    `tieredGet` ALWAYS recovers `.found`. -/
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

def shouldSkipByteStreamWrite (l1Has : Bool) (_remoteKnownPresent : Bool) : Bool :=
  l1Has

def l1AfterByteStreamWrite (l1Has : Bool) (remoteKnownPresent : Bool) : Bool :=
  if shouldSkipByteStreamWrite l1Has remoteKnownPresent then l1Has else true

/-- Theorem 13 (`ByteStream.Write` Local Durability Soundness):
    Regardless of stale remote `known_present`, after `ByteStream.Write`, L1 ALWAYS holds the blob. -/
theorem bytestream_write_always_populates_l1 (l1Has remoteKnownPresent : Bool) :
    l1AfterByteStreamWrite l1Has remoteKnownPresent = true := by
  cases l1Has <;> simp [l1AfterByteStreamWrite, shouldSkipByteStreamWrite]

def recordFailure (threshold streak : Nat) : Nat × Bool :=
  if streak + 1 ≥ threshold then (0, true) else (streak + 1, false)

/-- Theorem 14 (Circuit Breaker Streak Bound):
    For any `threshold >= 1`, `recordFailure` preserves `streak < threshold`. -/
theorem recordFailure_preserves_bound (threshold streak : Nat) (hT : threshold ≥ 1) :
    (recordFailure threshold streak).1 < threshold := by
  unfold recordFailure
  split <;> omega

--------------------------------------------------------------------------------
-- Part 3: Relay Loop Prevention & Termination (`crates/cloudbuild/src/relay.rs`)
--------------------------------------------------------------------------------

structure RelayEnvelope where
  hops : Nat
  visited : List String
  deriving Repr, DecidableEq

/-- Forward a relay request to `nextNode` ONLY if `hops < maxHops` and `nextNode ∉ visited`. -/
def relayForward (maxHops : Nat) (env : RelayEnvelope) (nextNode : String) :
    Option RelayEnvelope :=
  if env.hops < maxHops && !(env.visited.contains nextNode) then
    some { hops := env.hops + 1, visited := nextNode :: env.visited }
  else
    none

/-- Theorem 15 (Relay Cycle-Freedom & Strict Hop Budget):
    Forwarding preserves `Nodup visited` (no node ever visited twice), strictly advances `hops`,
    and NEVER exceeds `maxHops` (guaranteeing termination in <= `maxHops` hops). -/
theorem relay_forward_loop_free_and_bounded (maxHops : Nat) (env env' : RelayEnvelope) (nextNode : String)
    (hNodup : env.visited.Nodup)
    (hFwd : relayForward maxHops env nextNode = some env') :
    env'.visited.Nodup ∧ env'.hops ≤ maxHops ∧ env'.hops = env.hops + 1 := by
  unfold relayForward at hFwd
  split at hFwd
  · rename_i hCond
    simp only [Option.some.injEq] at hFwd
    subst hFwd
    simp only [Bool.and_eq_true, decide_eq_true_eq, Bool.not_eq_true'] at hCond
    rcases hCond with ⟨hLt, hNotContains⟩
    have hNotMem : nextNode ∉ env.visited := by
      intro hMem
      have hTrue : env.visited.contains nextNode = true := List.contains_iff_mem.mpr hMem
      rw [hTrue] at hNotContains
      cases hNotContains
    refine ⟨List.nodup_cons.mpr ⟨hNotMem, hNodup⟩, ?_, rfl⟩
    change env.hops + 1 ≤ maxHops
    omega
  · cases hFwd

--------------------------------------------------------------------------------
-- Part 4: Dynamic Capability Probes (`workers/cloudbuild-worker/src/mesh-hub.ts`)
--------------------------------------------------------------------------------

inductive ProbeKind where
  | which (bin : String)
  | command (bin : String)
  | file (path : String)
  | shell (shellTag : String)
  deriving Repr, DecidableEq

def canDispatchProbe (nodeTags : List String) (probe : ProbeKind) : Bool :=
  match probe with
  | .shell reqTag => nodeTags.contains reqTag
  | _ => true

/-- Theorem 16 (Shell Probe Prerequisite Gating):
    A `shell` probe requiring `reqTag` is NEVER dispatched to a node that lacks `reqTag`. -/
theorem shell_probe_requires_shell_tag (nodeTags : List String) (reqTag : String)
    (h : canDispatchProbe nodeTags (.shell reqTag) = true) :
    reqTag ∈ nodeTags := by
  simpa [canDispatchProbe] using h

/-- Node reconnect clears all cached probe verdicts for that node (`mesh-hub.ts`). -/
def onNodeReconnect (cache : List (String × Bool)) (nodeId : String) : List (String × Bool) :=
  cache.filter (fun entry => entry.1 != nodeId)

/-- Theorem 17 (Zero Stale Positive Probes Across Reconnect):
    After `onNodeReconnect cache nodeId`, ZERO entries for `nodeId` remain in the probe cache. -/
theorem reconnect_clears_node_probe_cache (cache : List (String × Bool)) (nodeId : String)
    (v : Bool) :
    (nodeId, v) ∉ onNodeReconnect cache nodeId := by
  intro hmem
  unfold onNodeReconnect at hmem
  have hpred := (List.mem_filter.mp hmem).2
  simp at hpred

--------------------------------------------------------------------------------
-- Part 5: VFS Publish-Before-Manifest & Disk CAS LRU Eviction Protection
--------------------------------------------------------------------------------

/-- `CacheLedger` publish gate: every blob referenced by a manifest must be live in R2. -/
def canPublishManifest (liveR2Blobs manifestRefs : List String) : Bool :=
  manifestRefs.all (fun b => liveR2Blobs.contains b)

/-- Theorem 18 (Publish-Before-Manifest Completeness):
    If `canPublishManifest liveR2Blobs manifestRefs = true`, then EVERY blob referenced by the
    manifest exists in `liveR2Blobs` (no dangling manifest references). -/
theorem manifest_publish_all_blobs_live (liveR2Blobs manifestRefs : List String)
    (h : canPublishManifest liveR2Blobs manifestRefs = true) :
    ∀ b ∈ manifestRefs, b ∈ liveR2Blobs := by
  intro b hb
  unfold canPublishManifest at h
  have hall := List.all_eq_true.mp h b hb
  simpa using hall

structure CacheEntry where
  id : String
  pinned : Bool
  ageSecs : Nat
  deriving Repr, DecidableEq

/-- Exact eviction filter matching `DiskCasStore::enforce_quota_in_dir` (`HOT_GRACE_SECS = 120`)
    and `cloudbuild-vfs` active-read pin protection. -/
def evictableCandidates (hotGraceSecs : Nat) (entries : List CacheEntry) : List CacheEntry :=
  entries.filter (fun e => !e.pinned && decide (e.ageSecs ≥ hotGraceSecs))

/-- Theorem 19 (LRU Eviction Safety — Pin & Hot-Blob Protection):
    No pinned active-read entry and no hot entry (`ageSecs < hotGraceSecs`) can EVER be selected
    for eviction! -/
theorem lru_eviction_never_evicts_pinned_or_hot (hotGraceSecs : Nat)
    (entries : List CacheEntry) {e : CacheEntry}
    (he : e ∈ evictableCandidates hotGraceSecs entries) :
    e.pinned = false ∧ e.ageSecs ≥ hotGraceSecs := by
  unfold evictableCandidates at he
  have hpred := (List.mem_filter.mp he).2
  simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at hpred
  exact hpred

--------------------------------------------------------------------------------
-- Part 6: Elastic Cloud Overflow (`CLUSTER_CLOUD_OVERFLOW_RATIO = 0.85`)
--------------------------------------------------------------------------------

inductive OverflowDecision where
  | cloud
  | localPeer (p : Peer)
  | reject
  deriving Repr, DecidableEq

/-- Aggregate cluster load across a list of peers (`sum(load) / sum(coresScale) > 0.85`
    written exactly without floating point: `20 * sum(load) > 17 * sum(coresScale)`). -/
def totalLoad (peers : List Peer) : Nat :=
  peers.foldl (fun acc p => acc + p.load) 0

def totalCoresScale (peers : List Peer) : Nat :=
  peers.foldl (fun acc p => acc + p.coresScale) 0

def isClusterHot (peers : List Peer) : Bool :=
  decide (20 * totalLoad peers > 17 * totalCoresScale peers)

/-- Exact elastic cloud overflow decision mirroring `routeBuild` (`mesh-router.ts`) and
    `select_direct_peer_with_inflight` (`local_mesh.rs`). -/
def routeWithCloudOverflow (score : Peer → Int) (canUseCloud : Bool) (peers : List Peer) :
    OverflowDecision :=
  let eligible := peers.filter isEligible
  if eligible.isEmpty then
    if canUseCloud then .cloud else .reject
  else
    let healthy := eligible.filter (fun p => !isOverloaded p)
    if (healthy.isEmpty || isClusterHot eligible) && canUseCloud then
      .cloud
    else
      match pickBest score (if healthy.isEmpty then eligible else healthy) with
      | some best => .localPeer best
      | none => .reject

/-- Theorem 20a (Elastic Cloud Overflow Safety):
    Whenever aggregate load across eligible peers exceeds 85% (or every eligible peer is
    overloaded) AND the job is cloud-compatible (`canUseCloud = true`), routing ALWAYS defers
    to `.cloud` instead of overcommitting local machines! -/
theorem cloud_overflow_defers_when_cluster_hot
    (score : Peer → Int) (peers : List Peer)
    (hHotOrOver :
      ((peers.filter isEligible).filter (fun p => !isOverloaded p)).isEmpty = true ∨
      isClusterHot (peers.filter isEligible) = true) :
    routeWithCloudOverflow score true peers = .cloud := by
  unfold routeWithCloudOverflow
  dsimp only
  cases hElig : (peers.filter isEligible).isEmpty
  · simp only [Bool.false_eq_true, ↓reduceIte, Bool.and_true]
    rcases hHotOrOver with hEmpty | hHot
    · rw [hEmpty]; rfl
    · rw [hHot, Bool.or_true]; rfl
  · rfl

/-- Theorem 20b (Host-Only Reservation):
    When a job CANNOT run on cloud containers (`canUseCloud = false`, e.g. macOS/Windows/GPU),
    even if the cluster is above 85% load, it NEVER leaks to `.cloud` and still routes to an
    eligible local peer whenever one exists! -/
theorem cloud_overflow_never_leaks_host_only_jobs
    (score : Peer → Int) (peers : List Peer)
    (hElig : ∃ e ∈ peers, isEligible e = true) :
    ∃ best, routeWithCloudOverflow score false peers = .localPeer best ∧ isEligible best = true := by
  rcases hElig with ⟨e, hmem, helig⟩
  have hInElig : e ∈ peers.filter isEligible := List.mem_filter.mpr ⟨hmem, helig⟩
  have hEligNe : peers.filter isEligible ≠ [] := by
    intro hNil; simp [hNil] at hInElig
  have hEligNotEmpty : (peers.filter isEligible).isEmpty = false := by
    cases h : peers.filter isEligible with
    | nil => exact absurd h hEligNe
    | cons _ _ => rfl
  unfold routeWithCloudOverflow
  simp only [hEligNotEmpty, Bool.false_eq_true, ↓reduceIte, Bool.and_false]
  change ∃ best,
    (match pickBest score (candidatePool peers) with
      | some best => OverflowDecision.localPeer best
      | none => OverflowDecision.reject) = .localPeer best ∧ isEligible best = true
  have ⟨best, hRoute, hBestElig⟩ :=
    route_always_succeeds_when_eligible_nonempty score peers ⟨e, hmem, helig⟩
  unfold routeSelect at hRoute
  rw [hRoute]
  exact ⟨best, rfl, hBestElig⟩

end CloudBuild
