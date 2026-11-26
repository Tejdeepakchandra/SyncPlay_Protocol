# Agent Operating Instructions — SyncPlay Protocol

**Target Audience:** All AI Coding Agents, Protocol Engineers, and Systems Architects (including Gemini Hydrogen 4)
**Repository:** SyncPlay Protocol
**Direct Entry Point:** [`docs/agent-handover/00_START_HERE.md`](./docs/agent-handover/00_START_HERE.md)

---

## 1. Mandatory Pre-Flight Protocol

Before performing any substantive engineering work, proposing changes, or modifying files in this repository, every incoming agent MUST:

1. **Read the Knowledge Handover Entry Document:**
   Thoroughly read [`docs/agent-handover/00_START_HERE.md`](./docs/agent-handover/00_START_HERE.md) and understand the system architecture, source-of-truth hierarchy, and failure history.
2. **Read the Relevant Authoritative Architecture Documents:**
   Before modifying or proposing changes to any subsystem, inspect the corresponding authoritative specification (e.g. `docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md` for recovery arbitration).
3. **Verify the Actual Git Baseline & Working-Tree State:**
   Execute `git status` and `git log -1` directly. Never assume the repository state from conversation summaries.
4. **Complete the Knowledge Validation Exercise:**
   Review the 25 architectural questions and answer rubric in `docs/agent-handover/00_START_HERE.md` to ensure deep comprehension of system failure scenarios.

---

## 2. Absolute Architectural Guardrails

Every agent working on SyncPlay Protocol must strictly enforce these invariants:

1. **Strictly Distinguish Implementation, Design, Proposal, and Future Work:**
   Never represent an architectural design or specification as implemented code. Never represent a future test specification (e.g. M5.1 Tests T01–T285) as an executed test.
2. **Never Invent Test Results or Fabricate Repository Inspections:**
   If a test was not run, report `TESTS NOT EXECUTED`. If a file was not read, do not claim to have inspected it.
3. **Preserve Accepted & Frozen Invariants:**
   - Bootstrap server is strictly a signaling and discovery relay; it NEVER holds or arbitrates playback truth.
   - WebRTC provides transport, NOT consensus or ordering.
   - Never use physical wall-clock timestamps for causal ordering; use Lamport logical clocks with deterministic tie-breaking.
   - Maintain strict distinction between `messageId` (transmission packet) and `logicalEventId` (logical operation).
   - In custody code, NEVER use `Uint8Array.prototype.slice()` (prevents ECMAScript species constructor exploitation).
   - Never inspect dynamic `Uint8Array.prototype`; always use module-captured `capturedUint8ArrayPrototype`.
   - Never mutate external store references; always deep-clone before computing SHA-256 digests (Universal Clone-Before-Hash).
4. **Never Reopen Frozen Decisions Casually:**
   Do not revert, modify, or debate accepted decisions unless you identify a formal mathematical, logical, or runtime contradiction with verified evidence.
5. **Observe Documentation-Only Boundaries:**
   When a milestone or task is designated documentation-only (e.g. Phase 7.5 M5.0), ZERO production code (`packages/*/src/**/*.ts`), ZERO test code (`packages/**/__tests__/**/*.ts`), and ZERO package configuration files may be modified.
6. **Milestone M5.1 / M5.1a Authorization Boundary:**
   Production runtime implementation of Milestone M5.1 (including M5.1a) is **STRICTLY BLOCKED AND UNAUTHORIZED** until M5.0 achieves holistic independent acceptance and Engineering Authority grants explicit implementation approval.
7. **Ask Before Crossing Milestone Boundaries:**
   Never begin subsequent phases, sub-milestones, or production code implementation without explicit authorization from the user.
8. **Do Not Commit Automatically:**
   Present file diffs and request user approval before executing git commits.

---

## 3. Handover Documentation Suite Reference

For deep technical context, navigate the handover suite in `docs/agent-handover/`:

- [`00_START_HERE.md`](./docs/agent-handover/00_START_HERE.md): Project purpose, source of truth, reading order, and 25-question validation exercise.
- [`01_SYSTEM_ARCHITECTURE.md`](./docs/agent-handover/01_SYSTEM_ARCHITECTURE.md): Complete system architecture, component boundaries, algorithms, and data flows.
- [`02_PHASE_HISTORY_AND_EVIDENCE.md`](./docs/agent-handover/02_PHASE_HISTORY_AND_EVIDENCE.md): Chronological history of Phases 0–7.5 partitioned into implemented, tested, and designed.
- [`03_DECISIONS_AND_FAILED_APPROACHES.md`](./docs/agent-handover/03_DECISIONS_AND_FAILED_APPROACHES.md): Archive of failed designs, bugs discovered, and why specific invariants exist.
- [`04_CURRENT_STATE_AND_R38.md`](./docs/agent-handover/04_CURRENT_STATE_AND_R38.md): Exact operational baseline, 8 outstanding R37 review findings, and R38 requirements.
- [`05_DOCUMENT_INDEX.md`](./docs/agent-handover/05_DOCUMENT_INDEX.md): Categorized index of all 167 repository Markdown files.
