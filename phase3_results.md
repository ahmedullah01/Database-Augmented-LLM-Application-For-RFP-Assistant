# Phase 3 Results: AI-Assisted Proposal Drafting

Project: AI Proposal Assistant (SQL + Power BI + LLM)
Test case: FBR RFP ("Hiring of Chartered Accountancy Firms for Third-Party Comprehensive Audit of Customs Bonded Warehouses", Ref: P173328 / 4(4)-S(Admn)/2026 — Focus: Lot 5, Private Bonded Warehouses Sindh & Balochistan, 72 sites, 90-day main audit)
Data: MySQL records are 100% synthetic; no confidential client or employer data was used.

## 1. Workflow tested

1. RFP text -> structured summary (scope, deliverables, mandatory requirements, evaluation criteria, risks)
2. MySQL -> winning sections from past proposals, pricing context, team experience records
3. Summary + retrieved material -> proposal draft
4. Draft -> evaluator-style review against the RFP
5. Review findings + strict manual-input guardrails -> revised draft and `05_manual_inputs_checklist.md`

## 2. What worked

- The AI covered every scope item, exclusion, deliverable and the 90-day main duration from the RFP.
- It followed the structure of past winning proposals while tailoring content to the client.
- Instead of leaking team names or inventing CVs/fees, the updated draft enforces `[MANUAL INPUT REQUIRED: ...]` placeholders and extracts them into `05_manual_inputs_checklist.md`.
- It flagged genuine ambiguities in the RFP (such as annexures, tolerances, data SLAs, and timeline/security clauses).
- The evaluator separated "proposed methodology" from "unsupported facts", which made the review more useful.

## 3. What went wrong (and how it was found)

| # | Issue | Found by | Fix |
|---|---|---|---|
| 1 | First review gave a weighted score of 29.5/100, driven by criteria with no information (team, fee) | Human reading of the score | Prompt changed: score only criteria with enough information, give ranges, list the rest as "Missing inputs" |
| 2 | An internal remark ("should be clarified before the assessment begins") appeared inside the client-facing text | Human review | Prompt rule: internal notes go in a separate section; clarification questions are a separate output |
| 3 | Approach had 3 stages, timeline and fee table had 4 phases | Human review | Prompt rule: one consistent set of stages everywhere; reviewer checks consistency |
| 4 | Extra scope items added (privileged access management, authentication controls) | Evaluator and human review | Prompt rule: do not add in-scope items not in the RFP; list them as internal notes |
| 5 | Week-by-week plan (weeks 3-7, 8-9, 10) invented by the AI | Human review | Prompt rule: do not invent the plan; mark [MANUAL INPUT REQUIRED: team to plan detailed weekly schedule] |
| 6 | Proposal submission date was presented as "Recorded Date" and treated as assignment completion | Human review | Query renamed the column `proposal_date`; prompt forbids calling it a completion date |
| 7 | An IT audit record could be mistaken for unrelated sector experience | Evaluator | Experience is kept separate by service type and blocked from leaking unverified names into client drafts |

## 4. Data model limitation (honest finding)

The database records proposals won, not engagements completed. For real use, it needs:
- `engagement_status` (Completed / Ongoing)
- `completion_date`
- `reference_permission` (has the client agreed to be named as a reference?)
Without these, the system cannot reliably verify completed engagements across required lookback windows (e.g., 7-year RFP experience windows or prior test windows) without manual verification.

## 5. Lessons

1. LLM scores are estimates, not measurements. Ask for ranges and separate "missing information" from "poor quality".
2. Retrieval from your own records (SQL) reduces invention of facts, but only as well as the data model allows.
3. Constraints written into prompts ("do not invent", "one consistent structure", `[MANUAL INPUT REQUIRED: ...]`) fix repeat errors, but a human must still check every run.
4. The AI cannot supply evidence: CVs, signed documents, verified references and the final fee are human decisions.
5. Pricing should stay a human decision. Win-rate and fee data inform it; they do not decide it.

## 6. Time comparison (fill in yourself)

- Estimated time to write a comparable draft manually:  ______ hours
- Time with AI assistance, including my review and fixes: ______ hours
- Parts where AI saved the most time: ______
- Parts where AI created extra work: ______

## 7. Next step

`proposal_assistant.py` is set up for the 4-step pipeline (`01_rfp_summary.md` -> `02_draft.md` -> `03_review.md` -> `04_internal_questions_and_matrix.md`) plus `05_manual_inputs_checklist.md`. Next, run the Before vs. After comparison, record a demo, and write the solution brief (Phase 4).