# Reviewer findings sent to the repair step

Only findings whose quote really occurs in the draft are used. 03_review.md reviews the draft BEFORE these fixes; 06_lint_final.md and 02_draft.md are after them.

## Used
- **Section 1 (Executive Summary)** * **Exact Quote:** `"Our methodology provides three structural differentiators:"` * **Violation:** Marketing/sales rhetoric ("structural differentiators") inappropriate for a neutral public procurement technical proposal.
- **Section 4(c) (Component a)** * **Exact Quote:** `"Outputs include site-specific compliance checklists, confirmed baseline universes, and regulatory matrix logs retained in the Stage 1 audit file."` * **Violation:** "Regulatory matrix logs" and "Stage 1 audit file" are invented document types not found in the RFP SUMMARY and not tagged with `[PROPOSED: ...; team to confirm]`.
- **Section 4(d) (Risk Matrix - Row 1)** * **Exact Quote:** `"Jointly signed count sheets, photographic logs, gate passes, delivery orders, and quantitative GD bridge schedules."` * **Violation:** "Photographic logs" is an untagged evidence type not mentioned anywhere in the RFP SUMMARY.
- **Section 4(d) (Risk Matrix - Row 2)** * **Exact Quote:** `"Statutory rate comparison sheets, ex-bond GD extracts, valuation assessments, and tax difference schedules."` * **Violation:** "Statutory rate comparison sheets" and "tax difference schedules" are untagged document types not found in the RFP SUMMARY.
- **Section 4(d) (Risk Matrix - Row 3)** * **Exact Quote:** `"Bank guarantee register, verified WeBOC transfer GDs, financial institution confirmations, and security reconciliation logs."` * **Violation:** "Bank guarantee register", "financial institution confirmations", and "security reconciliation logs" are document/evidence types not found in the RFP SUMMARY and not tagged.
- **Section 4(d) (Risk Matrix - Row 4)** * **Exact Quote:** `"Written access refusal report, communication proofs, Customs officer witness memorandum, and formal site coverage sheet."` * **Violation:** "Written access refusal report", "Customs officer witness memorandum", and "formal site coverage sheet" are untagged document types not found in the RFP SUMMARY (the RFP specifies "coverage record" and reporting immediately to Customs authorities).
- **Section 4(d) (Risk Matrix - Row 5)** * **Exact Quote:** `"Data extraction reconciliation logs, control total sign-offs, data verification scripts, and PRAL transmission slips."` * **Violation:** "Control total sign-offs" and "PRAL transmission slips" are untagged document types not found in the RFP SUMMARY.
- **Section 6 (Engagement Partner & Audit Team Competence)** * **Exact Quote:** `"The audit team is structured to fulfil every qualification and experience threshold mandated by Section 5.4 and Categories 6 and 7 of the RFP:"` * **Violation:** Capability assertion asserting that the team fulfills thresholds when all key personnel entries remain unpopulated placeholders (`[MANUAL INPUT REQUIRED]`). ---

## Dropped (quote not found in the draft)
- none

Result: the edits were rejected because they made the rule check worse.