# Database-Augmented Large Language Model (LLM) Application for an RFP Assistant

A Python-based, database-augmented LLM application built to automate and standardize Request for Proposal (RFP) analysis, structured proposal drafting, deterministic rule validation, and bid-team review workflows for consulting and audit engagements.

---

## Overview

Responding to complex government and enterprise RFPs requires strict adherence to evaluation criteria, exact clause traceability, zero fabricated claims, and clear separation between client-facing content and internal bid intelligence. This application combines a **MySQL relational database** of historical proposals with **Google Gemini** (and optional **Groq** fallback) to generate grounded, compliance-checked proposal artifacts while keeping sensitive internal records and unverified placeholders isolated for human sign-off.

---

## Key Capabilities & What Was Built

* **Selective RFP Ingestion (`PyMuPDF`):** Extracts text from targeted page ranges of multi-hundred-page RFP PDFs or plain-text files while enforcing character limits to protect API token quotas.
* **MySQL Knowledge Retrieval Layer:** Queries a relational `proposal_assistant` database for:
* Winning proposal sections filtered by service line and client industry for structural and tonal grounding.
* Historical fee, duration, and fee-to-budget benchmarks from won and lost bids (strictly restricted to internal notes).
* Prior proposal submission records and staff rosters used for internal candidate mapping and automated leak prevention.


* **Structured Proposal & Artifact Generation:** Produces a complete suite of bid deliverables per run:
* **RFP Analytical Summary:** Extracts scope boundaries, deliverables, timelines, mandatory eligibility checklists, evaluation weights, and commercial terms.
* **Client-Facing Proposal Draft (Sections 1–8):** Enforces formal advisory tone, lot-specific focus, consistent stage modeling, and strict placeholder tags (`[MANUAL INPUT REQUIRED: ...]`, `[PROPOSED: ...]`, `[OUTSIDE RFP: ...]`).
* **Internal Bid Notes (Section 9):** Isolates unverified database records, staff suggestions, pricing comparability analysis, and unchecked submission checklists from client text.
* **Strict Evaluator Review & Scoring:** Audits the draft against RFP requirements with quote-backed deductions, technical marking readiness, and prioritized fixes.
* **Clarification Questions & Compliance Matrix:** Generates formal portal clarification questions (filtering out items already answered in the RFP) alongside a clause-by-clause action matrix.


* **Deterministic Rule Checker & Bounded Auto-Repair:**
* Runs non-AI regex and structural checks to catch leaked staff/client names, untagged numbers or statutory citations, unsupported role experience minimums, capability hype, duplicate/truncated sections, and missing deliverables.
* Applies mechanical fixes and bounded `FIND/REPLACE/APPEND` AI repair rounds that are accepted only when the rule compliance score strictly improves.


* **Manual-Input & Outside-Term Extraction:** Automatically compiles an actionable checklist of every placeholder tag requiring human input and flags abbreviations not present in the source RFP pages.

---

## Tech Stack

* **Language:** Python 3.10+
* **Database:** MySQL (`mysql-connector-python`)
* **LLM Providers:** Google GenAI SDK (`google-genai` — Gemini Flash models with automatic fallback) & Groq SDK (`groq` — Llama 3.3 70B)
* **Document Parsing:** PyMuPDF (`pymupdf` / `fitz`)

---

## Setup & Installation

### 1. Install Dependencies

```bash
pip install google-genai mysql-connector-python pymupdf
pip install groq  # Optional: only required if using --provider groq

```

### 2. Configure Environment Variables

```bash
# Windows (Command Prompt)
setx MYSQL_HOST "localhost"
setx MYSQL_USER "root"
setx MYSQL_PASSWORD "your_mysql_password"
setx GEMINI_API_KEY "your_gemini_api_key"
setx GROQ_API_KEY "your_groq_api_key"

```

---

## Usage

```bash
python proposal_assistant.py \
  --rfp FBR_RFP.pdf \
  --pages "4-5,17-31,79-93" \
  --service "Internal Controls Review" \
  --industry Logistics \
  --focus "Lot 5 - Private bonded warehouses Sindh and Balochistan" \
  --name fbr

```

