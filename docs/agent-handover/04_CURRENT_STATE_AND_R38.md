# SyncPlay Protocol — Operational Baseline & Next Task: Milestone M5.0-R18-R38

**Document ID:** `docs/agent-handover/04_CURRENT_STATE_AND_R38.md`
**Target Recipient:** Gemini Hydrogen 4
**Authoring Agent:** Outgoing Long-Running Lead Systems Architect
**Current Git Commit:** `8a13920df38c5d8e78a6358498d5c4146a489718` (Commit `8a13920`)
**Parent Git Commit:** `2813762df4328e649e00c183a5d024a7711ae289` (Commit `2813762`, M5.0-R18-R36)
**Branch:** `main`
**Working Tree Status:** Strictly clean (0 uncommitted changes, 0 untracked files)
**Active Document:** `docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md` (5,291 lines)
**Active Report:** `docs/PHASE7_5_M5_0_R18_R37_CORRECTION_REPORT.md` (593 lines)
**Authorization Boundary:** Strictly documentation-only. Milestone M5.1 / M5.1a is **STRICTLY BLOCKED**.

---

## 1. Exact Operational Baseline

Gemini Hydrogen 4 begins with the repository in a verified, clean state at commit `8a13920`.

### 1.1 Verified Git Status
- **Branch:** `main`
- **HEAD:** `8a13920 docs(phase-7.5-m5.0): r18-r37 exact custody validation and atomic recovery adoption`
- **Direct Parent:** `2813762 docs(phase-7.5-m5.0): r18-r36 species-independent custody and exact reconciliation adoption`
- **Working Tree:** Clean. No modified or untracked files.

### 1.2 Decision Document Metrics (R37 Baseline)
- **File:** `docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md`
- **Line Count:** Exactly 5,291 lines.
- **Trailing Whitespace:** 0 lines across the entire document.
- **Failure Matrix Cases:** Exactly 285 deterministic cases (Cases 1–285 in Section 15).
- **Test Specifications:** Exactly 285 future test specifications (T01–T285 in Section 19).
- **Brain Artifact Mirror:** Fully mirrored to `C:\Users\tejde\.gemini\antigravity\brain\3bf4b5b5-979b-42f3-9da6-e1707f7e3af1\PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md`.

---

## 2. Outstanding R37 Audit Findings (The R38 Problem Set)

Following the completion of R37, an independent recovery-systems audit reviewed the normative pseudocode and architectural specifications, identifying **8 specific correctness findings** that must be resolved in **Sub-Milestone M5.0-R18-R38**:

### Finding 1: `#replaceCoreStateAtomic` Mismatch Must Be an Absolute No-Op
- **Current Defect in R37 Pseudocode:**
  In Section 12.11/12.12 of the decision document, `#replaceCoreStateAtomic` contains:
  ```typescript
  let nextAttempt = currentState.activeAttempt;
  if (expectedAttemptToClear !== null) {
      if (currentState.activeAttempt === expectedAttemptToClear) {
          nextAttempt = null;
      } else {
          nextAttempt = currentState.activeAttempt; // Preserves attempt, BUT PROCEEDS!
      }
  }
  this.#state = Object.freeze({ root: nextRoot, gateState: nextGateState, ... });
  ```
  If `expectedAttemptToClear` does not match `currentState.activeAttempt` (e.g. Attempt A was superseded by Attempt B, but Attempt A's completion callback calls the state transition), the method preserves Attempt B but **still updates `#custodyRoot`, `#custodyGateState`, and `#publicationSequence`**.
- **Required R38 Correction:**
  A mismatch on `expectedAttemptToClear` indicates that the caller is operating under a stale or invalid attempt context. The method MUST NOT transition state. It must throw or return false as an **absolute no-op**:
  ```typescript
  if (expectedAttemptToClear !== null && currentState.activeAttempt !== expectedAttemptToClear) {
      throw new Error('CUSTODY_STATE_ATTEMPT_MISMATCH: expected active attempt does not match current state');
  }
  ```

---

### Finding 2: Startup Recovery Leadership Pre-Swap Revalidation
- **Current Defect in R37 Pseudocode:**
  In `_recoverAuthoritativeRootNoActiveAttempt`, leadership checks (coordinator not stopped, lease not expired) are performed at the beginning of the method. The method then performs asynchronous/synchronous candidate deep-cloning and digest computation, and immediately calls `#replaceCoreStateAtomic`.
- **Required R38 Correction:**
  Immediately adjacent to the state transition call, the procedure must perform a final pre-swap assertion of leadership eligibility (verifying coordinator is not stopped and lease expiry with guard margin is still valid). A coordinator that lost its lease or stepped down during cloning/digest verification must be fenced from installing state.

---

### Finding 3: Intrinsic Dependency Table Completeness
- **Current Defect in R37 Specification:**
  The Intrinsic Dependency Table in Section 12.9 enumerates major primitives, but must be audited against every single built-in constructor, prototype getter, and static method invoked in the normative pseudocode (e.g. `Array.isArray`, `String`, `Number.isSafeInteger`, `RegExp.prototype.test`, `Set`, `Map`).
- **Required R38 Correction:**
  Expand and cross-verify the table so that every intrinsic operation utilized across validation, cloning, cycle detection, hashing, and adoption is explicitly listed with its rationale and attack-surface justification.

---

### Finding 4: Ordinary-Array Input Validation Contract
- **Current Defect in R37 Specification:**
  While the document defines an ordinary-object trust boundary, array inputs must strictly adhere to the claimed contract: reject cross-realm array proxies, non-standard prototypes, and non-array views.
- **Required R38 Correction:**
  Codify strict ordinary-array validation asserting `Array.isArray(val)` and `Object.getPrototypeOf(val) === Array.prototype`, guaranteeing zero proxy interception or subclass prototype pollution.

---

### Finding 5: Complete Reconciliation Response Normalization
- **Current Defect in R37 Specification:**
  R37 introduced `normalizePublicationIdentity(input)` which normalizes the 8-dimensional identity tuple. However, the store's outer reconciliation response object (`CustodyReconciliationResult`) is not fully normalized, leaving outer properties (such as `status`, `committedSequence`, `committedRootDigest`) vulnerable to accessor getters or extra keys.
- **Required R38 Correction:**
  Codify `normalizeReconciliationResponse(response)`, validating that the entire response object has a plain prototype, exactly the required own data properties for its discriminated union branch, zero symbols, and zero accessors.

---

### Finding 6: Strict Lowercase Hex Digest Verification
- **Current Defect in R37 Specification:**
  Some sections check digest strings using length checks or loose string type checks without strictly asserting `/^[0-9a-f]{64}$/`.
- **Required R38 Correction:**
  Apply strict canonical 64-character lowercase hexadecimal regex validation (`/^[0-9a-f]{64}$/`) uniformly across candidate digests, store digests, prior root digests, and reconciliation records.

---

### Finding 7: Attempt-Bound Conditional Cleanup
- **Current Defect in R37 Specification:**
  In `clearActiveAttemptIfMatches(expectedAttemptId)`, the method compared `current.attemptId === expectedAttemptId`.
- **Required R38 Correction:**
  Bind cleanup strictly to exact attempt context equality (`current === expectedAttemptContext` or exact attempt object reference), preventing string collision across terms or boot generations.

---

### Finding 8: Step-Down Local vs. Durable Distinction
- **Current Defect in R37 Specification:**
  When a coordinator steps down (`COORDINATOR_STOPPED`), it purges its in-memory queue. The specification must explicitly distinguish between local process cleanup (discarding in-flight queue items) and durable store reconciliation evidence (which must persist across step-down so the successor coordinator can reconcile uncertain attempts).
- **Required R38 Correction:**
  Document and codify the boundary ensuring that stepping down clears only local process-memory queues, while durable store records and tombstones remain immutable and available to successor nodes.

---

## 3. R38 Scope & Explicit Acceptance Criteria

To achieve holistic acceptance of Phase 7.5 M5.0, Sub-Milestone M5.0-R18-R38 must satisfy the following criteria:

1. **Strictly Documentation-Only:** All corrections must be made in `docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md` and documented in `docs/PHASE7_5_M5_0_R18_R38_CORRECTION_REPORT.md`.
2. **Zero Code Changes:** ZERO modifications to `packages/*/src/**/*.ts`, `services/*/src/**/*.ts`, `packages/**/__tests__/**/*.ts`, or package configuration.
3. **Resolve Findings 1–8:** Implement the 8 specific corrections in normative pseudocode, invariants, and explanatory sections.
4. **Failure Matrix Expansion:** Add targeted cases to Section 15 Failure Matrix covering the 8 corrected scenarios.
5. **Future Test Specifications:** Add targeted test specifications to Section 19 (e.g. Tests T286+), explicitly labeled **FUTURE TEST SPECIFICATION — NOT EXECUTED**.
6. **Preserve Accepted Architecture:** Do NOT reopen settled decisions (species-independent byte custody, captured prototype reference, 8D publication identity, universal clone-before-hash, atomic coordinator state).
7. **Clean Verification:** 0 trailing whitespace lines, sequential test numbering, and zero markdown lint errors.

---

## 4. What R38 Must NOT Reopen or Modify

Gemini Hydrogen 4 is strictly instructed NOT to reopen the following settled decisions:
- The 8-dimensional `PublicationIdentity` tuple.
- The elimination of `TypedArray.prototype.slice()` in favor of `CapturedUint8Array` + captured `%TypedArray%.prototype.set`.
- The captured prototype reference `capturedUint8ArrayPrototype = CapturedUint8Array.prototype`.
- The intrinsic allocation probe for detached ArrayBuffers (`try { new CapturedUint8Array(buffer, 0, 0); } catch { ... }`).
- The universal clone-before-hash adoption rule across all branches.
- The single immutable `CoordinatorCustodyState` record.

---

## 5. Milestone Authorization Status

> **MANDATORY AUTHORIZATION NOTICE:**
> Sub-Milestone M5.0-R18-R38 is authorized strictly as a documentation-only architectural correction.
> Milestone M5.1, including M5.1a (production runtime implementation), remains **STRICTLY BLOCKED AND UNAUTHORIZED** pending holistic M5.0 independent acceptance and explicit Engineering Authority approval.
